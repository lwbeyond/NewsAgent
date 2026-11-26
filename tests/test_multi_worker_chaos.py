"""Deterministic multi-worker chaos against a real Redis.

The worker loop copies ``worker.main.run_message_loop`` (reclaim, else read)
with a stop event. It does not call ``update_worker_runtime`` or
``apply_runtime_overrides``, so the shared ``worker:runtime`` and
``ops:runtime_config`` keys are never written.

``process_job`` releases the lease in ``finally`` even when the pipeline
raises ``BaseException``. A hard crash is simulated by raising ``HardCrash``
and no-op'ing ``release_job_lease`` for that consumer only, which leaves the
lease key in place the way a killed process would.
"""
from __future__ import annotations

import io
import json
import random
import threading
import time
import traceback
import unittest
from dataclasses import dataclass
from unittest.mock import patch

from tests.redis_test_support import RedisTestCase
from worker.config import Config
from worker.models import StreamMessage
from worker.observability.events import update_worker_runtime
from worker.pipeline import runner
from worker.queue.redis_stream import (
    RedisClient,
    acquire_job_lease,
    ensure_group,
    hgetall,
    hset,
    job_lease_key,
    read_one,
    reclaim_pending,
    xack,
)

TERMINAL_STATUSES = {"completed", "failed", "dead_lettered"}
REDIS_ADDR_TIMEOUT = 3.0


class HardCrash(BaseException):
    """Kills one worker thread. ``process_job`` still runs its ``finally``."""


@dataclass
class Interval:
    job_id: str
    worker: str
    message_id: str
    source: str
    start: float
    end: float


@dataclass
class BusyEvent:
    job_id: str
    worker: str
    message_id: str
    source: str
    at: float


class _StdoutRouter:
    """Per-thread stdout so concurrent ``process_job`` prints do not mix."""

    def __init__(self, underlying):
        self.underlying = underlying
        self.local = threading.local()
        self._lock = threading.Lock()

    def write(self, data):
        buf = getattr(self.local, "buf", None)
        if buf is not None:
            return buf.write(data)
        with self._lock:
            return self.underlying.write(data)

    def flush(self):
        buf = getattr(self.local, "buf", None)
        if buf is not None:
            return buf.flush()
        with self._lock:
            return self.underlying.flush()

    def __getattr__(self, name):
        return getattr(self.underlying, name)


class _WorkerThread(threading.Thread):
    def __init__(self, harness: "MultiWorkerChaosTests", cfg: Config) -> None:
        super().__init__(name=cfg.consumer_name)
        self.harness = harness
        self.cfg = cfg
        self.client = RedisClient(cfg.redis_addr, timeout=REDIS_ADDR_TIMEOUT)
        self.death: str | None = None
        self.death_detail = ""
        self._marked = False

    def run(self) -> None:
        try:
            self._loop()
        except HardCrash:
            self.death = "HardCrash"
        except Exception as exc:
            self.death = type(exc).__name__
            self.death_detail = traceback.format_exc()

    def _mark_entered(self) -> None:
        if self._marked:
            return
        self._marked = True
        with self.harness.lock:
            self.harness.entered += 1

    def _loop(self) -> None:
        if self.harness.ensure_on_start:
            ensure_group(self.client, self.cfg)
        self._mark_entered()
        while not self.harness.stop.is_set():
            # A min-idle of 0 reclaims the same id on every pass. RedisClient
            # opens a socket per command, so an uncapped spin exhausts Windows
            # ephemeral ports. The cap is test-only; production has no cap.
            if self.harness.busy_cap and self.name in self.harness.busy_cap_names:
                with self.harness.lock:
                    spun = len(self.harness.busy) >= self.harness.busy_cap
                if spun:
                    if self.harness.stop.wait(0.05):
                        return
                    continue
            reclaimed = reclaim_pending(self.client, self.cfg)
            if reclaimed:
                for message in reclaimed:
                    if self.harness.stop.is_set():
                        return
                    self._handle(message)
                continue
            if self.harness.stop.is_set():
                return
            message = read_one(self.client, self.cfg)
            if message is None:
                continue
            self._handle(message)

    def _handle(self, message: StreamMessage) -> None:
        buf = io.StringIO()
        router = self.harness.router
        router.local.buf = buf
        started = time.monotonic()
        try:
            runner.process_job(
                redis=self.client,
                cfg=self.cfg,
                retriever=None,
                retrieval_backend="memory",
                message=message,
            )
        finally:
            router.local.buf = None
            self.harness._ingest(buf.getvalue(), started)


class _RecordingRedis:
    def __init__(self) -> None:
        self.commands: list[tuple[str, ...]] = []

    def command(self, *args: str):
        self.commands.append(tuple(str(arg) for arg in args))
        return "OK"


class MultiWorkerChaosTests(RedisTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.threads: list[_WorkerThread] = []
        self.intervals: list[Interval] = []
        self.busy: list[BusyEvent] = []
        self.terminal: list[tuple[str, str, str]] = []
        self.crash_at: dict[str, tuple[str, float]] = {}
        self.starts: list[tuple[str, str, float]] = []
        self.entered = 0
        self.duration = 0.01
        self.durations: dict[str, float] = {}
        self.hold_until_contended = False
        self.crash_jobs: dict[str, str] = {}
        self.noop_release: set[str] = set()
        self.ensure_on_start = False
        self.busy_cap = 0
        self.busy_cap_names: set[str] = set()
        self._patches: list = []
        self._real_release = runner.release_job_lease
        self._real_locked = runner._process_job_locked
        self.router = _StdoutRouter(self._real_stdout())
        self._stdout_installed = False
        self._install_stdout()
        self.addCleanup(self._shutdown)

    def _real_stdout(self):
        import sys

        stdout = sys.stdout
        while isinstance(stdout, _StdoutRouter):
            stdout = stdout.underlying
        return stdout

    def _install_stdout(self) -> None:
        import sys

        if not isinstance(sys.stdout, _StdoutRouter):
            sys.stdout = self.router
        self._stdout_installed = True

    def _restore_stdout(self) -> None:
        import sys

        if self._stdout_installed and isinstance(sys.stdout, _StdoutRouter):
            sys.stdout = self.router.underlying
        self._stdout_installed = False

    def _shutdown(self) -> None:
        try:
            self._stop(15)
        finally:
            self._unpatch()
            self._restore_stdout()

    def _stop(self, timeout: float) -> None:
        self.stop.set()
        deadline = time.monotonic() + timeout
        for thread in self.threads:
            remaining = deadline - time.monotonic()
            thread.join(max(0.0, remaining))
        alive = [thread.name for thread in self.threads if thread.is_alive()]
        if alive:
            self.fail(f"workers still alive after {timeout}s: {alive}; {self._diag()}")

    def _unpatch(self) -> None:
        for item in reversed(self._patches):
            item.stop()
        self._patches = []

    def _diag(self) -> str:
        deaths = [(thread.name, thread.death) for thread in self.threads]
        try:
            pending = self.pending_detail()
        except Exception as exc:  # noqa: BLE001 - diagnostics only
            pending = repr(exc)
        with self.lock:
            jobs = sorted({item.job_id for item in self.intervals})
        return (
            f"intervals={len(self.intervals)} jobs={jobs} busy={len(self.busy)} "
            f"terminal={len(self.terminal)} entered={self.entered} deaths={deaths} "
            f"pending={pending!r}"
        )

    def wait_until(self, predicate, timeout: float, what: str) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            if any(thread.death not in {None, "HardCrash", "KeyError"} for thread in self.threads):
                self.fail(f"worker failed while waiting for {what}; {self._diag()}")
            time.sleep(0.01)
        self.fail(f"timed out after {timeout}s waiting for {what}; {self._diag()}")

    def make_job(self, job_id: str | None = None, status: str = "queued") -> str:
        if job_id is None:
            job_id = self.new_job_id()
        else:
            self._extra_keys.append(job_lease_key(job_id))
        self._extra_keys.extend([f"job:{job_id}", f"job:{job_id}:events"])
        hset(self.redis, f"job:{job_id}", {"status": status, "sentinel": "keep"})
        return job_id

    def enqueue(self, job_id: str, **fields: str) -> str:
        payload = {"job_id": job_id}
        payload.update({key: str(value) for key, value in fields.items()})
        return self.add(**payload)

    def seed_jobs(self, count: int, status: str = "queued") -> list[tuple[str, str]]:
        rows = []
        for _ in range(count):
            job_id = self.make_job(status=status)
            rows.append((job_id, self.enqueue(job_id)))
        return rows

    def arm(
        self,
        *,
        duration: float = 0.01,
        durations: dict[str, float] | None = None,
        hold_until_contended: bool = False,
    ) -> None:
        self.duration = duration
        if durations is not None:
            self.durations = durations
        self.hold_until_contended = hold_until_contended
        if self._patches:
            return
        self._real_release = runner.release_job_lease
        self._real_locked = runner._process_job_locked
        self._patches = [
            patch.object(runner, "_process_job_locked", side_effect=self._simulated),
            patch.object(runner, "release_job_lease", side_effect=self._release),
        ]
        for item in self._patches:
            item.start()

    def start_workers(
        self,
        names: list[str],
        *,
        ttl_ms: int,
        min_idle_ms: int = 200,
        batch: int = 10,
        block_ms: int = 50,
        crash_jobs: dict[str, str] | None = None,
        per_worker: dict[str, dict] | None = None,
        create_group: bool = True,
    ) -> None:
        if not self._patches:
            self.arm()
        if create_group:
            self.setup_group()
        per_worker = per_worker or {}
        for name, spec in (crash_jobs or {}).items():
            self.crash_jobs[name] = spec
            self.noop_release.add(name)
        for name in names:
            local = per_worker.get(name, {})
            cfg = self.cfg_with(
                consumer_name=name,
                job_lease_ttl_ms=int(local.get("ttl_ms", ttl_ms)),
                reclaim_min_idle_ms=int(local.get("min_idle_ms", min_idle_ms)),
                reclaim_batch_size=int(local.get("batch", batch)),
                block_ms=int(local.get("block_ms", block_ms)),
            )
            thread = _WorkerThread(self, cfg)
            thread.start()
            self.threads.append(thread)

    def wait_entered(self, count: int, timeout: float = 2.0) -> None:
        self.wait_until(lambda: self.entered >= count, timeout, f"{count} workers to enter the loop")

    def worker(self, name: str) -> _WorkerThread:
        for thread in self.threads:
            if thread.name == name:
                return thread
        self.fail(f"no worker named {name}; {self._diag()}")

    def _intervals(self) -> list[Interval]:
        with self.lock:
            return list(self.intervals)

    def _busy_for(self, job_id: str) -> list[BusyEvent]:
        with self.lock:
            return [item for item in self.busy if item.job_id == job_id]

    def _terminal_count(self) -> int:
        with self.lock:
            return len(self.terminal)

    def _done_jobs(self) -> set[str]:
        return {item.job_id for item in self._intervals()}

    def _overlap_pairs(self, intervals: list[Interval]) -> list[tuple[Interval, Interval]]:
        by_job: dict[str, list[Interval]] = {}
        for item in intervals:
            by_job.setdefault(item.job_id, []).append(item)
        pairs = []
        for rows in by_job.values():
            rows.sort(key=lambda item: (item.start, item.end))
            for earlier, later in zip(rows, rows[1:]):
                if earlier.end > later.start:
                    pairs.append((earlier, later))
        return pairs

    def _assert_exactly_once(self, job_ids: list[str], *, allow_deaths: set[str] | None = None) -> None:
        intervals = self._intervals()
        counts: dict[str, int] = {}
        for item in intervals:
            counts[item.job_id] = counts.get(item.job_id, 0) + 1
        self.assertEqual(counts, {job_id: 1 for job_id in job_ids}, self._diag())
        self.assertEqual(self._overlap_pairs(intervals), [], self._diag())
        self.assertEqual(self.pending_detail(), [], self._diag())
        for job_id in job_ids:
            self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)), job_id)
            job = hgetall(self.redis, f"job:{job_id}")
            self.assertEqual(job.get("status"), "completed", job)
            self.assertEqual(job.get("sentinel"), "keep", job)
        allowed = allow_deaths or set()
        deaths = [(thread.name, thread.death) for thread in self.threads if thread.death and thread.name not in allowed]
        self.assertEqual(deaths, [], self._diag())

    def _duration_for(self, job_id: str) -> float:
        return self.durations.get(job_id, self.duration)

    def _should_crash(self, consumer: str, job_id: str) -> bool:
        spec = self.crash_jobs.get(consumer)
        if spec is None:
            return False
        if spec == "*":
            return True
        return spec == job_id

    def _simulated(self, redis, cfg: Config, retriever, retrieval_backend, message: StreamMessage) -> None:
        job_id = message.fields["job_id"]
        job = hgetall(redis, f"job:{job_id}")
        if job.get("status") in TERMINAL_STATUSES:
            with self.lock:
                self.terminal.append((job_id, message.message_id, cfg.consumer_name))
            return self._real_locked(redis, cfg, retriever, retrieval_backend, message)
        if self._should_crash(cfg.consumer_name, job_id):
            with self.lock:
                self.crash_at[job_id] = (cfg.consumer_name, time.monotonic())
            raise HardCrash(job_id)
        start = time.monotonic()
        with self.lock:
            self.starts.append((job_id, cfg.consumer_name, start))
        if self.hold_until_contended:
            deadline = start + 1.2
            while time.monotonic() < deadline:
                with self.lock:
                    holders = {worker for held_job, worker, _at in self.starts if held_job == job_id}
                if len(holders) >= 2:
                    time.sleep(0.05)
                    break
                time.sleep(0.01)
        else:
            delay = self._duration_for(job_id)
            if delay > 0:
                time.sleep(delay)
        hset(
            redis,
            f"job:{job_id}",
            {"status": "completed", "claimed_by": cfg.consumer_name},
        )
        xack(redis, cfg, message.message_id)
        end = time.monotonic()
        with self.lock:
            self.intervals.append(
                Interval(
                    job_id=job_id,
                    worker=cfg.consumer_name,
                    message_id=message.message_id,
                    source=message.source,
                    start=start,
                    end=end,
                )
            )

    def _release(self, redis, job_id: str, token: str) -> bool:
        consumer = str(token).split(":", 1)[0]
        if consumer in self.noop_release:
            return False
        return bool(self._real_release(redis, job_id, token))

    def _ingest(self, text: str, at: float) -> None:
        found: list[BusyEvent] = []
        for line in text.splitlines():
            stripped = line.strip()
            if not stripped:
                continue
            try:
                payload = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            if not isinstance(payload, dict) or payload.get("event") != "job_lease_busy":
                continue
            found.append(
                BusyEvent(
                    job_id=str(payload.get("job_id", "")),
                    worker=str(payload.get("consumer", "")),
                    message_id=str(payload.get("message_id", "")),
                    source=str(payload.get("source", "")),
                    at=at,
                )
            )
        if found:
            with self.lock:
                self.busy.extend(found)

    def _pending_map(self) -> dict[str, tuple[str, int]]:
        rows: dict[str, tuple[str, int]] = {}
        for row in self.pending_detail():
            rows[str(row[0])] = (str(row[1]), int(row[3]))
        return rows

    def _assert_terminal_hash(self, job_id: str, status: str) -> None:
        self.assertEqual(
            hgetall(self.redis, f"job:{job_id}"),
            {"status": status, "sentinel": "keep"},
        )

    # ---- (a) exclusive execution ------------------------------------------

    def test_three_workers_thirty_jobs_exactly_once_no_overlap(self) -> None:
        self.arm(duration=0.005)
        self.start_workers(["worker-A", "worker-B", "worker-C"], ttl_ms=8000, min_idle_ms=1000)
        self.wait_entered(3)
        time.sleep(0.06)
        rows = self.seed_jobs(30)
        job_ids = [job_id for job_id, _message_id in rows]
        self.wait_until(lambda: len(self._done_jobs()) >= 30 and not self.pending_detail(), 8, "30 jobs")
        self._stop(2)
        self._assert_exactly_once(job_ids)
        self.assertGreaterEqual(len({item.worker for item in self._intervals()}), 2, self._diag())
        self.assertEqual(int(self.redis.command("XLEN", self.cfg.stream_key)), 30)
        self.assertEqual(int(self.redis.command("XLEN", self.cfg.dead_letter_stream)), 0)
        self.assertEqual(self.terminal, [])

    def test_seeded_random_short_durations_stay_exactly_once(self) -> None:
        rng = random.Random(20260428)
        rows = []
        self.setup_group()
        durations = {}
        for _ in range(12):
            job_id = self.make_job()
            durations[job_id] = rng.uniform(0.0, 0.012)
            rows.append((job_id, job_id))
        rng.shuffle(rows)
        self.arm(durations=durations)
        self.start_workers(["worker-A", "worker-B", "worker-C"], ttl_ms=8000, min_idle_ms=1000)
        self.wait_entered(3)
        for job_id, _ignored in rows:
            self.enqueue(job_id)
        job_ids = [job_id for job_id, _ignored in rows]
        self.wait_until(lambda: self._done_jobs() == set(job_ids) and not self.pending_detail(), 6, "random jobs")
        self._stop(2)
        self._assert_exactly_once(job_ids)

    def test_five_workers_one_job_is_exclusive(self) -> None:
        self.arm(duration=0.04)
        names = ["worker-A", "worker-B", "worker-C", "worker-D", "worker-E"]
        self.start_workers(names, ttl_ms=8000, min_idle_ms=1000)
        self.wait_entered(5)
        time.sleep(0.05)
        job_id = self.make_job()
        self.enqueue(job_id)
        self.wait_until(lambda: self._done_jobs() == {job_id} and not self.pending_detail(), 4, "one job")
        self._stop(2)
        self._assert_exactly_once([job_id])
        self.assertEqual(len(self._intervals()), 1)
        self.assertEqual(self._busy_for(job_id), [])

    def test_short_jobs_are_not_reclaimed(self) -> None:
        self.arm(duration=0.02)
        self.start_workers(["worker-A", "worker-B"], ttl_ms=8000, min_idle_ms=5000)
        self.wait_entered(2)
        time.sleep(0.05)
        rows = self.seed_jobs(6)
        job_ids = [job_id for job_id, _message_id in rows]
        self.wait_until(lambda: self._done_jobs() == set(job_ids), 4, "short jobs")
        self._stop(2)
        self._assert_exactly_once(job_ids)
        self.assertTrue(all(item.source == "new" for item in self._intervals()), self._intervals())
        self.assertEqual(self.busy, [])

    def test_reclaim_batch_is_processed_before_a_new_message(self) -> None:
        self.setup_group()
        stale = self.seed_jobs(2)
        fresh_id = self.make_job()
        fresh_message = self.enqueue(fresh_id)
        for _job_id, message_id in stale:
            self.deliver("ghost")
            self.set_idle(message_id, "ghost", 20000)
        # seed_jobs already XADDs; deliver() reads one new entry per call.
        # The two delivers above consumed the two stale ids. The fresh id is
        # still unread, so reclaim must not require it to be pending.
        self.arm(duration=0.01)
        self.start_workers(["worker-A"], ttl_ms=8000, min_idle_ms=50, batch=10)
        self.wait_until(lambda: len(self._intervals()) >= 3, 4, "stale then new")
        self._stop(2)
        order = [item.message_id for item in self._intervals()]
        self.assertEqual(order[:2], [message_id for _job_id, message_id in stale])
        self.assertEqual(order[2], fresh_message)
        self.assertEqual([item.source for item in self._intervals()], ["reclaimed", "reclaimed", "new"])
        self._assert_exactly_once([job_id for job_id, _message_id in stale] + [fresh_id])

    # ---- (b) hard crash and lease ttl -------------------------------------

    def test_baseexception_inside_locked_still_releases_the_lease(self) -> None:
        # process_job's finally calls release even for BaseException. A thread
        # exception is therefore not a hard crash; the chaos tests no-op
        # release for the crashed consumer to leave the key behind.
        job_id = self.make_job()
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=5000)
        message = StreamMessage(message_id="1-1", fields={"job_id": job_id}, source="new")
        seen: dict[str, str] = {}

        def boom(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            token = redis.command("GET", job_lease_key(job_id))
            seen["token"] = str(token)
            raise HardCrash("killed")

        with patch.object(runner, "_process_job_locked", side_effect=boom):
            with self.assertRaises(HardCrash):
                runner.process_job(self.redis, cfg, None, "memory", message)
        self.assertTrue(seen["token"].startswith("worker-A:1-1:"))
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_hard_crash_takeover_waits_until_lease_ttl(self) -> None:
        ttl_ms = 700
        self.arm(duration=0.02)
        self.start_workers(
            ["worker-A"],
            ttl_ms=ttl_ms,
            min_idle_ms=80,
            block_ms=30,
            crash_jobs={"worker-A": "*"},
        )
        job_id = self.make_job()
        self.enqueue(job_id)
        self.wait_until(lambda: self.worker("worker-A").death == "HardCrash", 2, "worker-A crash")
        _consumer, crash_at = self.crash_at[job_id]
        lease = str(self.redis.command("GET", job_lease_key(job_id)))
        self.assertTrue(lease.startswith("worker-A:"), lease)
        self.start_workers(
            ["worker-B", "worker-C"],
            ttl_ms=5000,
            min_idle_ms=80,
            block_ms=30,
        )
        self.wait_until(lambda: len(self._busy_for(job_id)) >= 1, 1.5, "lease_busy before expiry")
        self.assertGreater(int(self.redis.command("PTTL", job_lease_key(job_id))), 0)
        self.wait_until(lambda: job_id in self._done_jobs() and not self.pending_detail(), 3, "takeover")
        self._stop(2)
        interval = self._intervals()[0]
        self.assertEqual(len(self._intervals()), 1)
        self.assertGreaterEqual(interval.start, crash_at + (ttl_ms / 1000) - 0.15, self._diag())
        self.assertLess(interval.start, crash_at + (ttl_ms / 1000) + 1.2, self._diag())
        self.assertEqual(interval.source, "reclaimed")
        self.assertNotEqual(interval.worker, "worker-A")
        self.assertTrue(any(crash_at < event.at < interval.start for event in self._busy_for(job_id)))
        self.assertTrue(all(event.worker in {"worker-B", "worker-C"} for event in self._busy_for(job_id)))
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(hgetall(self.redis, f"job:{job_id}")["sentinel"], "keep")
        self.assertIsNone(self.worker("worker-B").death)
        self.assertIsNone(self.worker("worker-C").death)

    def test_other_jobs_finish_while_a_crashed_lease_is_held(self) -> None:
        ttl_ms = 650
        self.arm(duration=0.02)
        self.start_workers(
            ["worker-A"],
            ttl_ms=ttl_ms,
            min_idle_ms=80,
            block_ms=30,
            crash_jobs={"worker-A": "*"},
        )
        stuck = self.make_job()
        self.enqueue(stuck)
        self.wait_until(lambda: self.worker("worker-A").death == "HardCrash", 2, "crash")
        self.start_workers(["worker-B", "worker-C"], ttl_ms=5000, min_idle_ms=80, block_ms=30)
        other = self.make_job()
        self.enqueue(other)
        self.wait_until(lambda: other in self._done_jobs(), 2, "other job")
        self.assertIsNotNone(self.redis.command("GET", job_lease_key(stuck)))
        self.assertNotIn(stuck, self._done_jobs())
        self.wait_until(lambda: stuck in self._done_jobs() and not self.pending_detail(), 3, "stuck recovery")
        self._stop(2)
        self.assertEqual(self.worker("worker-A").death, "HardCrash")
        self._assert_exactly_once([stuck, other], allow_deaths={"worker-A"})
        stuck_interval = next(item for item in self._intervals() if item.job_id == stuck)
        other_interval = next(item for item in self._intervals() if item.job_id == other)
        self.assertLess(other_interval.end, stuck_interval.start)
        self.assertGreaterEqual(
            stuck_interval.start,
            self.crash_at[stuck][1] + (ttl_ms / 1000) - 0.15,
        )

    def test_two_hard_crashes_are_recovered_once_each(self) -> None:
        ttl_ms = 500
        self.arm(duration=0.02)
        self.start_workers(
            ["worker-A", "worker-B"],
            ttl_ms=ttl_ms,
            min_idle_ms=60,
            block_ms=30,
            crash_jobs={"worker-A": "*", "worker-B": "*"},
        )
        self.wait_entered(2)
        time.sleep(0.05)
        first = self.make_job()
        second = self.make_job()
        self.enqueue(first)
        self.enqueue(second)
        self.wait_until(
            lambda: self.worker("worker-A").death == "HardCrash" and self.worker("worker-B").death == "HardCrash",
            2,
            "both crashes",
        )
        self.assertIn(first, self.crash_at)
        self.assertIn(second, self.crash_at)
        self.start_workers(["worker-C"], ttl_ms=5000, min_idle_ms=60, block_ms=30)
        self.wait_until(
            lambda: self._done_jobs() == {first, second} and not self.pending_detail(),
            3,
            "both recovered",
        )
        self._stop(2)
        self.assertEqual(self.worker("worker-A").death, "HardCrash")
        self.assertEqual(self.worker("worker-B").death, "HardCrash")
        self._assert_exactly_once([first, second], allow_deaths={"worker-A", "worker-B"})
        for job_id in (first, second):
            interval = next(item for item in self._intervals() if item.job_id == job_id)
            self.assertEqual(interval.worker, "worker-C")
            self.assertEqual(interval.source, "reclaimed")
            self.assertGreaterEqual(interval.start, self.crash_at[job_id][1] + (ttl_ms / 1000) - 0.15)
            self.assertTrue(self._busy_for(job_id))

    def test_crash_noop_does_not_release_a_peer_lease(self) -> None:
        self.arm(duration=0.02)
        self.start_workers(
            ["worker-A"],
            ttl_ms=8000,
            min_idle_ms=5000,
            crash_jobs={"worker-A": "*"},
        )
        crashed = self.make_job()
        self.enqueue(crashed)
        self.wait_until(lambda: self.worker("worker-A").death == "HardCrash", 2, "crash")
        crashed_token = str(self.redis.command("GET", job_lease_key(crashed)))
        self.assertTrue(crashed_token.startswith("worker-A:"))
        self.start_workers(["worker-B"], ttl_ms=8000, min_idle_ms=5000)
        other = self.make_job()
        self.enqueue(other)
        self.wait_until(lambda: other in self._done_jobs(), 3, "peer job")
        self._stop(2)
        self.assertEqual(self.redis.command("GET", job_lease_key(crashed)), crashed_token)
        self.assertGreater(int(self.redis.command("PTTL", job_lease_key(crashed))), 1000)
        self.assertIsNone(self.redis.command("GET", job_lease_key(other)))
        interval = self._intervals()[0]
        self.assertEqual(interval.job_id, other)
        pending = self._pending_map()
        self.assertEqual(len(pending), 1)
        self.assertNotIn(interval.message_id, pending)
        self.assertEqual(next(iter(pending.values()))[0], "worker-A")
        self.assertIsNone(self.worker("worker-B").death)

    # ---- (c) work longer than the lease -----------------------------------

    def test_long_job_is_acked_at_least_once(self) -> None:
        self.arm(duration=0.45)
        self.start_workers(
            ["worker-A", "worker-B"],
            ttl_ms=180,
            min_idle_ms=40,
            block_ms=20,
        )
        job_id = self.make_job()
        self.enqueue(job_id)
        self.wait_until(lambda: job_id in self._done_jobs() and not self.pending_detail(), 3, "long job ack")
        self._stop(2)
        self.assertGreaterEqual(len(self._intervals()), 1)
        self.assertTrue(all(item.job_id == job_id for item in self._intervals()))
        self.assertEqual(self.pending_detail(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(hgetall(self.redis, f"job:{job_id}")["status"], "completed")
        self.assertEqual(
            [(thread.name, thread.death) for thread in self.threads if thread.death],
            [],
        )

    def test_long_job_intervals_do_not_overlap(self) -> None:
        """A live pipeline must keep the job lease until it returns.

        BUG: acquire_job_lease sets PX and nothing renews it
        (worker/queue/redis_stream.py). process_job only releases in finally
        (worker/pipeline/runner.py). reclaim_pending will hand the still-pending
        id to another worker once reclaim_min_idle_ms elapses (worker/main.py),
        and that worker enters _process_job_locked after the key expires.
        Correct behaviour: intervals for one job_id do not overlap.
        """
        self.arm(duration=0.05, hold_until_contended=True)
        self.start_workers(
            ["worker-A", "worker-B"],
            ttl_ms=180,
            min_idle_ms=30,
            block_ms=20,
        )
        job_id = self.make_job()
        self.enqueue(job_id)
        self.wait_until(lambda: job_id in self._done_jobs() and not self.pending_detail(), 3, "overlap window")
        self.wait_until(lambda: len(self._intervals()) >= 1, 2, "interval closed")
        self._stop(2)
        self.assertEqual(self._overlap_pairs(self._intervals()), [])

    # ---- (d) duplicate messages and terminal ack --------------------------

    def test_duplicate_job_is_not_run_concurrently_and_second_acks_without_work(self) -> None:
        self.arm(duration=0.2)
        self.start_workers(["worker-A", "worker-B"], ttl_ms=8000, min_idle_ms=40, block_ms=30)
        self.wait_entered(2)
        time.sleep(0.06)
        job_id = self.make_job(status="running")
        first = self.enqueue(job_id)
        self.wait_until(lambda: any(item[0] == job_id for item in self.starts), 2, "first copy started")
        second = self.enqueue(job_id)
        self.wait_until(
            lambda: len(self._intervals()) == 1 and self._terminal_count() >= 1 and not self.pending_detail(),
            3,
            "both copies acked",
        )
        self._stop(2)
        intervals = self._intervals()
        self.assertEqual(len(intervals), 1, self._diag())
        self.assertEqual(intervals[0].message_id, first)
        self.assertEqual(self._overlap_pairs(intervals), [])
        self.assertGreaterEqual(len(self._busy_for(job_id)), 1)
        self.assertEqual(
            [(item[1], item[0]) for item in self.terminal],
            [(second, job_id)],
        )
        job = hgetall(self.redis, f"job:{job_id}")
        self.assertEqual(job["status"], "completed")
        self.assertEqual(job["sentinel"], "keep")
        self.assertEqual(job["claimed_by"], intervals[0].worker)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(self.pending_detail(), [])

    def test_five_copies_one_execution_rest_acked_by_terminal_status(self) -> None:
        self.arm(duration=0.12)
        self.start_workers(
            ["worker-A", "worker-B", "worker-C"],
            ttl_ms=8000,
            min_idle_ms=40,
            block_ms=30,
        )
        self.wait_entered(3)
        time.sleep(0.06)
        job_id = self.make_job()
        message_ids = [self.enqueue(job_id) for _ in range(5)]
        self.wait_until(
            lambda: len(self._intervals()) == 1 and self._terminal_count() >= 4 and not self.pending_detail(),
            4,
            "five copies",
        )
        self._stop(2)
        intervals = self._intervals()
        self.assertEqual(len(intervals), 1, self._diag())
        self.assertIn(intervals[0].message_id, message_ids)
        self.assertEqual(len(self.terminal), 4, self.terminal)
        self.assertEqual({item[1] for item in self.terminal} | {intervals[0].message_id}, set(message_ids))
        self.assertNotIn(intervals[0].message_id, {item[1] for item in self.terminal})
        self.assertEqual(self._overlap_pairs(intervals), [])
        self.assertEqual(hgetall(self.redis, f"job:{job_id}")["sentinel"], "keep")
        self.assertEqual(self.pending_detail(), [])

    def test_failed_status_uses_real_locked_ack_path(self) -> None:
        self.arm(duration=0.2)
        job_id = self.make_job(status="failed")
        hset(self.redis, f"job:{job_id}", {"status": "failed", "sentinel": "keep"})
        self.start_workers(["worker-A"], ttl_ms=5000, min_idle_ms=1000)
        message_id = self.enqueue(job_id)
        self.wait_until(
            lambda: self._terminal_count() == 1 and not self.pending_detail(),
            3,
            "failed ack",
        )
        self._stop(2)
        self.assertEqual(self._intervals(), [])
        self.assertEqual(self.terminal, [(job_id, message_id, "worker-A")])
        self._assert_terminal_hash(job_id, "failed")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertIsNone(self.worker("worker-A").death)

    def test_running_status_is_executed_once_then_a_copy_is_a_terminal_ack(self) -> None:
        self.arm(duration=0.15)
        self.start_workers(["worker-A", "worker-B"], ttl_ms=8000, min_idle_ms=40, block_ms=30)
        self.wait_entered(2)
        time.sleep(0.05)
        job_id = self.make_job(status="running")
        self.enqueue(job_id)
        self.wait_until(lambda: any(item[0] == job_id for item in self.starts), 2, "running job started")
        copy_id = self.enqueue(job_id)
        self.wait_until(
            lambda: len(self._intervals()) == 1 and self._terminal_count() >= 1 and not self.pending_detail(),
            3,
            "running copy acked",
        )
        self._stop(2)
        self.assertEqual(len(self._intervals()), 1)
        self.assertEqual([item[1] for item in self.terminal], [copy_id])
        self.assertEqual(hgetall(self.redis, f"job:{job_id}")["status"], "completed")

    # ---- (e) reclaim storm -------------------------------------------------

    def test_reclaim_storm_single_execution_with_busy_and_delivery_growth(self) -> None:
        """Slow owner, two reclaimers, lease still valid.

        XAUTOCLAIM does not look at the job lease, so the idle peers keep
        taking the PEL entry, get job_lease_busy, and bump the delivery
        counter. The owner still finishes once.

        Measured on Redis 7.4 with a 450ms hold and 80ms min-idle (2 peers):
        lease_busy=4, max PEL delivery=5. One busy event per reclaim after the
        original read, so delivery stays one ahead of the busy count. Bounds
        below are loose so a slower scheduler still passes.
        """
        self.arm(duration=0.45)
        self.start_workers(["worker-A"], ttl_ms=8000, min_idle_ms=80, block_ms=30)
        job_id = self.make_job()
        self.enqueue(job_id)
        self.wait_until(lambda: any(item[0] == job_id for item in self.starts), 2, "owner started")
        self.start_workers(["worker-B", "worker-C"], ttl_ms=8000, min_idle_ms=80, block_ms=30)
        peak = {"delivery": 0}

        def observe() -> bool:
            for _message_id, (_owner, count) in self._pending_map().items():
                if count > peak["delivery"]:
                    peak["delivery"] = count
            return job_id in self._done_jobs() and not self.pending_detail()

        self.wait_until(observe, 3, "storm to finish")
        self._stop(2)
        intervals = self._intervals()
        self.assertEqual([item.worker for item in intervals], ["worker-A"], self._diag())
        self.assertEqual(len(intervals), 1)
        self.assertEqual(self._overlap_pairs(intervals), [])
        busy = self._busy_for(job_id)
        # lease_busy ~= one per idle reset; delivery includes the original read.
        # Local measurement: busy=4, peak delivery=5.
        self.assertGreaterEqual(len(busy), 2, self._diag())
        self.assertGreaterEqual(peak["delivery"], 2, self._diag())
        self.assertTrue(all(event.worker in {"worker-B", "worker-C"} for event in busy))
        self.assertTrue(all(event.source == "reclaimed" for event in busy))
        self.assertEqual(self.pending_detail(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_zero_min_idle_spin_does_not_block_peers(self) -> None:
        self.setup_group()
        blocked = self.make_job()
        blocked_message = self.enqueue(blocked)
        self.deliver("ghost")
        self.assertTrue(
            acquire_job_lease(self.redis, self.cfg_with(job_lease_ttl_ms=30000), blocked, "outsider")
        )
        self.arm(duration=0.01)
        # batch 1: min-idle 0 keeps returning the oldest PEL id, so A never
        # reaches read_one and never steals newer deliveries. A larger batch
        # would claim peers' fresh reads too (idle >= 0). Cap the busy events
        # so the spin does not open a socket per reclaim until TIME_WAIT
        # exhausts ephemeral ports.
        self.busy_cap = 8
        self.busy_cap_names = {"worker-A"}
        self.start_workers(
            ["worker-A"],
            ttl_ms=30000,
            per_worker={"worker-A": {"min_idle_ms": 0, "block_ms": 50, "batch": 1}},
        )
        self.wait_until(lambda: len(self._busy_for(blocked)) >= 1, 2, "spin started")
        self.start_workers(
            ["worker-B", "worker-C"],
            ttl_ms=8000,
            min_idle_ms=5000,
            block_ms=30,
        )
        rows = self.seed_jobs(4)
        job_ids = [job_id for job_id, _message_id in rows]
        self.wait_until(lambda: self._done_jobs() == set(job_ids), 4, "peers drained new jobs")
        self._stop(2)
        intervals = self._intervals()
        self.assertEqual({item.job_id for item in intervals}, set(job_ids))
        self.assertEqual(len(intervals), len(job_ids))
        self.assertEqual(self._overlap_pairs(intervals), [])
        self.assertEqual(
            self.worker("worker-A").cfg.reclaim_min_idle_ms,
            0,
            [item.worker for item in intervals],
        )
        self.assertNotIn("worker-A", {item.worker for item in intervals}, [item.worker for item in intervals])
        self.assertGreaterEqual(len(self._busy_for(blocked)), 1)
        self.assertEqual(self.redis.command("GET", job_lease_key(blocked)), "outsider")
        pending = self._pending_map()
        self.assertEqual(list(pending), [blocked_message])
        for job_id in job_ids:
            self.assertEqual(hgetall(self.redis, f"job:{job_id}")["status"], "completed")
            self.assertEqual(hgetall(self.redis, f"job:{job_id}")["sentinel"], "keep")
            self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertIsNone(self.worker("worker-B").death)
        self.assertIsNone(self.worker("worker-C").death)

    # ---- (f) poison messages ----------------------------------------------

    def test_poison_does_not_kill_its_worker_and_peers_finish_valid_jobs(self) -> None:
        self.arm(duration=0.01)
        self.start_workers(
            ["worker-A", "worker-B", "worker-C"],
            ttl_ms=8000,
            min_idle_ms=30000,
            block_ms=30,
        )
        self.wait_entered(3)
        time.sleep(0.06)
        rows = self.seed_jobs(4)
        poison = self.add(kind="poison", note="missing-job-id")
        rows.extend(self.seed_jobs(4))
        job_ids = [job_id for job_id, _message_id in rows]
        self.wait_until(
            lambda: self._done_jobs() == set(job_ids) and poison not in self._pending_map(),
            4,
            "valid jobs and poison acked",
        )
        self._stop(2)
        self.assertTrue(all(thread.death is None for thread in self.threads), self._diag())
        self.assertEqual(len(self._intervals()), 8)
        self.assertNotIn(poison, self._pending_map())
        counts: dict[str, int] = {}
        for item in self._intervals():
            counts[item.job_id] = counts.get(item.job_id, 0) + 1
        self.assertEqual(counts, {job_id: 1 for job_id in job_ids})
        self.assertEqual(self._overlap_pairs(self._intervals()), [])

    def _assert_poison_isolated(self, job_ids: list[str], poison: str) -> None:
        counts: dict[str, int] = {}
        for item in self._intervals():
            counts[item.job_id] = counts.get(item.job_id, 0) + 1
        self.assertEqual(counts, {job_id: 1 for job_id in job_ids})
        self.assertEqual(self._overlap_pairs(self._intervals()), [])
        pending = self._pending_map()
        self.assertEqual(list(pending), [poison])
        self.assertEqual(int(self.redis.command("XLEN", self.cfg.dead_letter_stream)), 0)

    def test_poison_does_not_kill_workers_or_leave_the_entry(self) -> None:
        """A missing job_id must not take down a worker or sit in the PEL.

        BUG: process_job reads message.fields["job_id"] before try/finally
        (worker/pipeline/runner.py) and run_message_loop does not catch it
        (worker/main.py). The entry stays pending, so the next reclaim kills
        another worker. Correct behaviour: dead-letter or ack that entry, keep
        every worker alive, and still run the valid jobs once.
        """
        self.arm(duration=0.01)
        self.start_workers(["worker-A", "worker-B"], ttl_ms=8000, min_idle_ms=30000, block_ms=30)
        self.wait_entered(2)
        time.sleep(0.05)
        rows = self.seed_jobs(2)
        poison = self.add(kind="poison")
        job_ids = [job_id for job_id, _message_id in rows]
        self.wait_until(
            lambda: self._done_jobs() == set(job_ids) and poison not in self._pending_map(),
            3,
            "valid jobs and poison acked",
        )
        self._stop(2)
        self.assertTrue(all(thread.death is None for thread in self.threads))
        self.assertNotIn(poison, self._pending_map())
        self.assertEqual(self._done_jobs(), set(job_ids))

    def test_poison_head_of_reclaim_batch_does_not_strand_siblings(self) -> None:
        # A missing job_id at the head of a reclaim batch is acked and the
        # rest of that batch still runs in this worker.
        self.setup_group()
        poison = self.add(kind="poison", note="head")
        job_ids = [self.make_job(), self.make_job()]
        message_ids = [self.enqueue(job_id) for job_id in job_ids]
        self.assertLess(poison, message_ids[0])
        self.assertLess(message_ids[0], message_ids[1])
        self.deliver("ghost", count=3)
        for message_id in (poison, *message_ids):
            self.set_idle(message_id, "ghost", 20000)
        self.arm(duration=0.05)
        self.start_workers(["worker-B"], ttl_ms=8000, min_idle_ms=50, batch=10)
        self.wait_until(
            lambda: self._done_jobs() == set(job_ids) and poison not in self._pending_map(),
            3,
            "batch poison isolated",
        )
        self._stop(2)
        self.assertIsNone(self.worker("worker-B").death)
        self.assertEqual([item.message_id for item in self._intervals()], message_ids)
        self.assertNotIn(poison, self._pending_map())
        self.assertEqual(self._done_jobs(), set(job_ids))

    def test_poison_with_batch_size_one_does_not_strand_later_siblings(self) -> None:
        self.setup_group()
        poison = self.add(kind="poison", note="head")
        job_ids = [self.make_job(), self.make_job()]
        message_ids = [self.enqueue(job_id) for job_id in job_ids]
        self.deliver("ghost", count=3)
        for message_id in (poison, *message_ids):
            self.set_idle(message_id, "ghost", 20000)
        self.arm(duration=0.01)
        self.start_workers(["worker-B"], ttl_ms=8000, min_idle_ms=50, batch=1)
        self.wait_until(
            lambda: self._done_jobs() == set(job_ids) and poison not in self._pending_map(),
            3,
            "single poison claim",
        )
        self._stop(2)
        self.assertIsNone(self.worker("worker-B").death)
        self.assertEqual(self._done_jobs(), set(job_ids))
        self.assertNotIn(poison, self._pending_map())
        self.assertEqual({item.worker for item in self._intervals()}, {"worker-B"})

    def test_poison_last_in_batch_commits_earlier_siblings_then_dies(self) -> None:
        self.setup_group()
        job_ids = [self.make_job(), self.make_job()]
        message_ids = [self.enqueue(job_id) for job_id in job_ids]
        poison = self.add(kind="poison", note="tail")
        self.assertLess(message_ids[1], poison)
        self.deliver("ghost", count=3)
        for message_id in (*message_ids, poison):
            self.set_idle(message_id, "ghost", 20000)
        self.arm(duration=0.01)
        self.start_workers(["worker-B"], ttl_ms=8000, min_idle_ms=50, batch=10)
        self.wait_until(
            lambda: self._done_jobs() == set(job_ids) and poison not in self._pending_map(),
            3,
            "tail poison",
        )
        self._stop(2)
        self.assertIsNone(self.worker("worker-B").death)
        self.assertEqual([item.message_id for item in self._intervals()], message_ids)
        self.assertNotIn(poison, self._pending_map())
        for job_id in job_ids:
            self.assertEqual(hgetall(self.redis, f"job:{job_id}")["status"], "completed")

    # ---- more isolation ----------------------------------------------------

    def test_stale_backlog_with_batch_size_one_is_exactly_once(self) -> None:
        self.setup_group()
        rows = self.seed_jobs(8)
        self.deliver("ghost", count=8)
        for _job_id, message_id in rows:
            self.set_idle(message_id, "ghost", 20000)
        self.arm(duration=0.01)
        self.start_workers(
            ["worker-A", "worker-B", "worker-C"],
            ttl_ms=8000,
            min_idle_ms=500,
            batch=1,
        )
        job_ids = [job_id for job_id, _message_id in rows]
        self.wait_until(lambda: self._done_jobs() == set(job_ids) and not self.pending_detail(), 4, "backlog")
        self._stop(2)
        self._assert_exactly_once(job_ids)
        self.assertTrue(all(item.source == "reclaimed" for item in self._intervals()))

    def test_peers_read_new_jobs_while_one_worker_drains_a_reclaim_batch(self) -> None:
        self.setup_group()
        stale_rows = self.seed_jobs(4)
        self.deliver("ghost", count=4)
        for _job_id, message_id in stale_rows:
            self.set_idle(message_id, "ghost", 500)
        fresh_rows = self.seed_jobs(4)
        self.arm(duration=0.08)
        self.start_workers(
            ["worker-A", "worker-B", "worker-C"],
            ttl_ms=10000,
            block_ms=30,
            per_worker={
                "worker-A": {"min_idle_ms": 100, "batch": 10},
                "worker-B": {"min_idle_ms": 10000, "batch": 10},
                "worker-C": {"min_idle_ms": 10000, "batch": 10},
            },
        )
        stale_ids = [job_id for job_id, _message_id in stale_rows]
        fresh_ids = [job_id for job_id, _message_id in fresh_rows]
        self.wait_until(lambda: self._done_jobs() == set(stale_ids + fresh_ids), 4, "mixed backlog")
        self._stop(2)
        self._assert_exactly_once(stale_ids + fresh_ids)
        stale_workers = {item.worker for item in self._intervals() if item.job_id in stale_ids}
        fresh_workers = {item.worker for item in self._intervals() if item.job_id in fresh_ids}
        self.assertEqual(stale_workers, {"worker-A"})
        self.assertTrue(fresh_workers & {"worker-B", "worker-C"}, fresh_workers)

    def test_second_wave_is_consumed_after_the_first_drains(self) -> None:
        self.arm(duration=0.01)
        self.start_workers(["worker-A", "worker-B", "worker-C"], ttl_ms=8000, min_idle_ms=1000)
        self.wait_entered(3)
        first = [job_id for job_id, _message_id in self.seed_jobs(4)]
        self.wait_until(lambda: self._done_jobs() == set(first), 4, "first wave")
        second = [job_id for job_id, _message_id in self.seed_jobs(4)]
        self.wait_until(lambda: self._done_jobs() == set(first + second) and not self.pending_detail(), 4, "second wave")
        self._stop(2)
        self._assert_exactly_once(first + second)

    def test_concurrent_ensure_group_is_safe_and_jobs_run_once(self) -> None:
        self.ensure_on_start = True
        self.arm(duration=0.01)
        self.start_workers(
            ["worker-A", "worker-B", "worker-C"],
            ttl_ms=8000,
            min_idle_ms=1000,
            create_group=False,
        )
        self.wait_entered(3)
        rows = self.seed_jobs(8)
        job_ids = [job_id for job_id, _message_id in rows]
        self.wait_until(lambda: self._done_jobs() == set(job_ids) and not self.pending_detail(), 4, "after ensure")
        self._stop(2)
        self._assert_exactly_once(job_ids)
        groups = self.redis.command("XINFO", "GROUPS", self.cfg.stream_key)
        names = []
        for group in groups:
            fields = {str(group[index]): group[index + 1] for index in range(0, len(group), 2)}
            names.append(str(fields.get("name")))
        self.assertIn(self.cfg.group_name, names)

    def test_stop_event_joins_idle_workers_quickly(self) -> None:
        self.arm()
        self.start_workers(["worker-A", "worker-B", "worker-C"], ttl_ms=8000, block_ms=50)
        self.wait_entered(3)
        time.sleep(0.05)
        started = time.monotonic()
        self._stop(2)
        self.assertLess(time.monotonic() - started, 1.0)
        self.assertTrue(all(thread.death is None for thread in self.threads))

    def test_inflight_job_completes_after_stop(self) -> None:
        self.arm(duration=0.25)
        self.start_workers(["worker-A"], ttl_ms=8000, min_idle_ms=5000, block_ms=30)
        job_id = self.make_job()
        self.enqueue(job_id)
        self.wait_until(lambda: any(item[0] == job_id for item in self.starts), 2, "inflight start")
        self.stop.set()
        self.wait_until(lambda: job_id in self._done_jobs(), 2, "inflight finish")
        self._stop(2)
        self.assertFalse(self.worker("worker-A").is_alive())
        self._assert_exactly_once([job_id])

    def test_unicode_job_id_runs_once_across_workers(self) -> None:
        job_id = f"test-{self.run_id}-评论"
        self.make_job(job_id)
        self.arm(duration=0.02)
        self.start_workers(["worker-A", "worker-B", "worker-C"], ttl_ms=8000, min_idle_ms=1000)
        self.wait_entered(3)
        time.sleep(0.05)
        self.enqueue(job_id)
        self.wait_until(lambda: self._done_jobs() == {job_id} and not self.pending_detail(), 3, "unicode job")
        self._stop(2)
        self._assert_exactly_once([job_id])
        self.assertEqual(hgetall(self.redis, f"job:{job_id}")["sentinel"], "keep")

    def test_two_workers_do_not_clobber_one_runtime_hash(self) -> None:
        """Each live worker must keep its own heartbeat.

        BUG: update_worker_runtime always HSETs the literal key worker:runtime
        and then EXPIRE 300 (worker/observability/events.py). The gateway reads
        that one hash for /ops (gateway/internal/api/handlers_ops.go). The
        second default worker replaces consumer and the rest of the snapshot.
        Correct behaviour: distinct keys (or a merged per-consumer field) so
        both heartbeats exist at once. This uses a fake client and does not
        write the real worker:runtime key.
        """
        redis = _RecordingRedis()
        update_worker_runtime(redis, self.cfg_with(consumer_name="worker-A"), "memory")
        update_worker_runtime(redis, self.cfg_with(consumer_name="worker-B"), "memory")
        hsets = [command for command in redis.commands if command[0] == "HSET"]
        self.assertEqual(len(hsets), 2)
        consumers = []
        for command in hsets:
            fields = {command[index]: command[index + 1] for index in range(2, len(command), 2)}
            consumers.append(fields["consumer"])
        self.assertEqual(consumers, ["worker-A", "worker-B"])
        self.assertEqual({command[1] for command in hsets}, {"worker:runtime:worker-A", "worker:runtime:worker-B"})

    def test_empty_job_id_does_not_take_the_global_lease(self) -> None:
        """A blank job_id must not own the global lease key lease:job:.

        BUG: process_job uses message.fields["job_id"] with no blank check
        (worker/pipeline/runner.py). "" is present, so acquire_job_lease writes
        lease:job: and the pipeline then uses the hash key job:. Correct
        behaviour: reject a blank id without creating either key.
        """
        blank_lease = job_lease_key("")
        self._extra_keys.extend(["job:", blank_lease, "job::events"])
        self.arm(duration=0.15)
        self.start_workers(["worker-A"], ttl_ms=5000, min_idle_ms=5000)
        self.wait_entered(1)
        blank_id = self.add(job_id="", kind="blank")
        seen = {"hit": False}
        deadline = time.monotonic() + 1.2
        while time.monotonic() < deadline:
            if self.redis.command("EXISTS", blank_lease) or self._intervals():
                seen["hit"] = True
                break
            time.sleep(0.02)
        self._stop(2)
        self.assertFalse(seen["hit"])
        self.assertIsNone(self.worker("worker-A").death)
        self.assertNotIn(blank_id, self._pending_map())
        self.assertEqual(int(self.redis.command("EXISTS", "job:", blank_lease) or 0), 0)
