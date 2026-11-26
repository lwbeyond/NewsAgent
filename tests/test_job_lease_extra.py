"""Adversarial lease tests the first pass did not cover.

Real Redis, unique keys per test (tests.redis_test_support.RedisTestCase).
The agent pipeline is patched except where the assertion is about
_process_job_locked's own status guard, retry, or dead-letter path.
"""
from __future__ import annotations

import io
import json
import threading
import time
import unittest
import uuid
from contextlib import redirect_stdout
from unittest.mock import patch

from tests.redis_test_support import RedisTestCase
from worker.config import Config
from worker.models import CacheHit, StreamMessage
from worker.observability.events import set_status
from worker.pipeline import runner
from worker.queue.redis_stream import (
    RedisClient,
    RedisConnectionError,
    acquire_job_lease,
    ensure_group,
    hgetall,
    hset,
    job_lease_key,
    read_one,
    reclaim_pending,
    release_job_lease,
)


class _RetryRedis:
    """Retry the raw client when Windows runs out of ephemeral ports (WSAEADDRINUSE)."""

    def __init__(self, inner: RedisClient) -> None:
        self._inner = inner

    def command(self, *args: str):
        delay = 0.02
        last: BaseException | None = None
        for attempt in range(8):
            try:
                return self._inner.command(*args)
            except RedisConnectionError as exc:
                last = exc
                text = str(exc)
                if "10048" not in text and "10061" not in text:
                    raise
                if attempt == 7:
                    break
                time.sleep(delay)
                delay = min(delay * 2, 0.25)
        assert last is not None
        raise last


def _json_events(text: str) -> list[dict]:
    events: list[dict] = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped:
            events.append(json.loads(stripped))
    return events


def _pairs(flat: list) -> dict[str, str]:
    return {str(flat[index]): str(flat[index + 1]) for index in range(0, len(flat), 2)}


class _Embedder:
    def embed(self, text: str) -> list[float]:
        return [0.0, 1.0]


class _Retriever:
    def __init__(self) -> None:
        self.embedder = _Embedder()


class JobLeaseExtraTests(RedisTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.redis = _RetryRedis(self.redis)

    def _new_job(self) -> str:
        job_id = self.new_job_id()
        self._extra_keys.extend([f"job:{job_id}", f"job:{job_id}:events"])
        return job_id

    def _track(self, job_id: str) -> str:
        self._extra_keys.extend(
            [f"job:{job_id}", f"job:{job_id}:events", job_lease_key(job_id)]
        )
        return job_id

    def _hset_job(self, job_id: str, fields: dict[str, str]) -> None:
        hset(self.redis, f"job:{job_id}", fields)

    def _job(self, job_id: str) -> dict[str, str]:
        return hgetall(self.redis, f"job:{job_id}")

    def _ensure_group(self) -> None:
        if getattr(self, "_group_ready", False):
            return
        self.setup_group()
        self._group_ready = True

    def _enqueue(
        self,
        job_id: str,
        *,
        source: str = "new",
        consumer: str | None = None,
        **fields: str,
    ) -> StreamMessage:
        self._ensure_group()
        payload = {"job_id": job_id}
        payload.update({key: str(value) for key, value in fields.items()})
        message_id = self.add(**payload)
        self.deliver(consumer or self.cfg.consumer_name)
        return StreamMessage(message_id=message_id, fields=dict(payload), source=source)

    def _pending_ids(self) -> list[str]:
        return [str(row[0]) for row in self.pending_detail()]

    def _xlen(self, key: str) -> int:
        return int(self.redis.command("XLEN", key) or 0)

    def _stream_entries(self, key: str) -> list[tuple[str, dict[str, str]]]:
        raw = self.redis.command("XRANGE", key, "-", "+") or []
        return [(str(item[0]), _pairs(item[1])) for item in raw]

    def _run(self, cfg: Config, message: StreamMessage, retriever=None) -> str:
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            runner.process_job(self.redis, cfg, retriever, "memory", message)
        return buffer.getvalue()

    def _open_cfg(self, suffix: str, **overrides) -> Config:
        cfg = self.cfg_with(
            stream_key=f"test:{self.run_id}:s{suffix}",
            dead_letter_stream=f"test:{self.run_id}:d{suffix}",
            group_name=f"g-{self.run_id}-{suffix}",
            **overrides,
        )
        ensure_group(self.redis, cfg)
        return cfg

    def _enqueue_on(self, cfg: Config, job_id: str, **fields: str) -> StreamMessage:
        payload = {"job_id": job_id}
        payload.update({key: str(value) for key, value in fields.items()})
        args = ["XADD", cfg.stream_key, "*"]
        for key, value in payload.items():
            args.extend([key, value])
        message_id = str(self.redis.command(*args))
        self.redis.command(
            "XREADGROUP",
            "GROUP",
            cfg.group_name,
            cfg.consumer_name,
            "COUNT",
            "1",
            "STREAMS",
            cfg.stream_key,
            ">",
        )
        return StreamMessage(message_id=message_id, fields=dict(payload), source="new")

    def _pending_on(self, cfg: Config) -> list[str]:
        rows = self.redis.command("XPENDING", cfg.stream_key, cfg.group_name, "-", "+", "100") or []
        return [str(row[0]) for row in rows]

    def _wait_until(self, predicate, timeout: float = 1.2) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        self.fail(f"condition not met within {timeout}s")

    def _join(self, thread: threading.Thread, timeout: float) -> None:
        thread.join(timeout)
        self.assertFalse(thread.is_alive(), "worker thread did not finish")

    # ---- TTL versus runtime ----------------------------------------------

    def _drive_overlap(
        self,
        *,
        ttl_ms: int,
        hold_s: float,
        intruder_sleep_s: float,
        wait_for_expiry: bool,
    ) -> dict:
        job_id = self._new_job()
        message = StreamMessage(message_id="70-0", fields={"job_id": job_id}, source="new")
        cfg_a = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=ttl_ms)
        cfg_b = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=ttl_ms)
        state: dict = {
            "current": 0,
            "peak": 0,
            "intervals": {},
            "tokens": {},
            "errors": [],
            "busy": None,
            "job_id": job_id,
        }
        started = threading.Event()
        lock = threading.Lock()

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            name = locked_cfg.consumer_name
            begin = time.monotonic()
            with lock:
                state["current"] += 1
                state["peak"] = max(state["peak"], state["current"])
                state["intervals"][name] = [begin, None]
                state["tokens"][name] = redis.command("GET", job_lease_key(job_id))
            try:
                if name == "worker-A":
                    started.set()
                    time.sleep(hold_s)
                else:
                    time.sleep(intruder_sleep_s)
            finally:
                end = time.monotonic()
                with lock:
                    state["current"] -= 1
                    state["intervals"][name][1] = end

        def run(cfg: Config) -> None:
            try:
                buffer = io.StringIO()
                with redirect_stdout(buffer):
                    runner.process_job(self.redis, cfg, None, "memory", message)
                text = buffer.getvalue().strip()
                if text:
                    state["busy"] = _json_events(text)
            except BaseException as exc:  # noqa: BLE001 - reported on the main thread
                state["errors"].append(exc)

        def run_b() -> None:
            if not started.wait(2):
                state["errors"].append(TimeoutError("worker A did not enter"))
                return
            if wait_for_expiry:
                key = job_lease_key(job_id)
                deadline = time.monotonic() + hold_s + 1.0
                while time.monotonic() < deadline:
                    if self.redis.command("GET", key) is None:
                        break
                    time.sleep(0.01)
                else:
                    state["errors"].append(TimeoutError("lease did not expire during the hold"))
                    return
            run(cfg_b)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            thread_a = threading.Thread(target=run, args=(cfg_a,), daemon=True)
            thread_b = threading.Thread(target=run_b, daemon=True)
            thread_a.start()
            thread_b.start()
            self._join(thread_a, hold_s + intruder_sleep_s + 2.5)
            self._join(thread_b, hold_s + intruder_sleep_s + 2.5)
        self.assertEqual(state["errors"], [])
        return state

    def test_long_ttl_never_runs_concurrently(self) -> None:
        hold_s = 0.35
        state = self._drive_overlap(
            ttl_ms=10_000,
            hold_s=hold_s,
            intruder_sleep_s=0.0,
            wait_for_expiry=False,
        )
        self.assertEqual(state["peak"], 1)
        self.assertEqual(list(state["intervals"]), ["worker-A"])
        self.assertNotIn("worker-B", state["intervals"])
        busy = state["busy"]
        self.assertEqual(len(busy), 1)
        self.assertEqual(busy[0]["event"], "job_lease_busy")
        self.assertEqual(busy[0]["consumer"], "worker-B")
        self.assertEqual(busy[0]["job_id"], state["job_id"])
        self.assertEqual(busy[0]["message_id"], "70-0")
        self.assertEqual(busy[0]["source"], "new")
        token = state["tokens"]["worker-A"]
        self.assertTrue(str(token).startswith("worker-A:70-0:"))
        self.assertIsNone(self.redis.command("GET", job_lease_key(state["job_id"])))

    def test_short_ttl_is_renewed_so_the_second_worker_stays_out(self) -> None:
        # The holder renews through the original PX. B arrives after that TTL
        # while A is still inside _process_job_locked, and must stay out.
        ttl_ms = 200
        hold_s = 0.80
        job_id = self._new_job()
        message = StreamMessage(message_id="70-0", fields={"job_id": job_id}, source="new")
        cfg_a = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=ttl_ms)
        cfg_b = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=ttl_ms)
        state: dict = {"peak": 0, "current": 0, "entered": [], "busy": None, "errors": []}
        started = threading.Event()
        lock = threading.Lock()

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            name = locked_cfg.consumer_name
            with lock:
                state["entered"].append(name)
                state["current"] += 1
                state["peak"] = max(state["peak"], state["current"])
            try:
                if name == "worker-A":
                    started.set()
                    time.sleep(hold_s)
                else:
                    time.sleep(0.05)
            finally:
                with lock:
                    state["current"] -= 1

        def run(cfg: Config) -> None:
            try:
                buffer = io.StringIO()
                with redirect_stdout(buffer):
                    runner.process_job(self.redis, cfg, None, "memory", message)
                text = buffer.getvalue().strip()
                if text:
                    state["busy"] = _json_events(text)
            except BaseException as exc:  # noqa: BLE001
                state["errors"].append(exc)

        def run_b() -> None:
            if not started.wait(2):
                state["errors"].append(TimeoutError("worker A did not enter"))
                return
            time.sleep((ttl_ms / 1000.0) + 0.25)
            run(cfg_b)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            thread_a = threading.Thread(target=run, args=(cfg_a,))
            thread_b = threading.Thread(target=run_b)
            thread_a.start()
            thread_b.start()
            self._join(thread_a, 3)
            self._join(thread_b, 3)

        self.assertEqual(state["errors"], [])
        self.assertEqual(state["entered"], ["worker-A"])
        self.assertEqual(state["peak"], 1)
        busy = state["busy"]
        self.assertIsNotNone(busy)
        self.assertEqual(busy[-1]["event"], "job_lease_busy")
        self.assertEqual(busy[-1]["consumer"], "worker-B")
        self.assertEqual(busy[-1]["job_id"], job_id)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    # ---- status guard -----------------------------------------------------

    def test_running_status_without_a_live_lease_is_taken_over(self) -> None:
        # status=running is not terminal. A live lease makes acquire skip the
        # job. When the previous owner's lease is gone, the next worker takes
        # over and reruns the job to completion.
        job_id = self._new_job()
        self._hset_job(
            job_id,
            {
                "status": "running",
                "title": "Live job",
                "text": "body",
                "style": "sarcastic",
                "sentinel": "keep",
                "output": "stale-output",
                "claimed_by": "worker-dead",
            },
        )
        message = self._enqueue(job_id, source="reclaimed")
        cfg = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=8000, mock_stage_sleep_ms=0)

        def hit(redis, job, llm_backend, enabled):
            return CacheHit(
                cache_type="exact",
                output="cache-output",
                retrieval="[]",
                retrieval_backend="memory",
                llm_provider="mock",
                llm_mode="mock",
            )

        with patch.object(runner, "lookup_exact_cache", side_effect=hit):
            text = self._run(cfg, message, retriever=_Retriever())

        job = self._job(job_id)
        self.assertEqual(job["status"], "completed")
        self.assertEqual(job["output"], "cache-output")
        self.assertEqual(job["claimed_by"], "worker-B")
        self.assertEqual(job["sentinel"], "keep")
        self.assertEqual(job["cache_hit"], "exact")
        self.assertNotEqual(job["output"], "stale-output")
        self.assertEqual([event["stage"] for event in _json_events(text)], ["running", "completed"])
        event_rows = self._stream_entries(f"job:{job_id}:events")
        self.assertEqual([fields["status"] for _, fields in event_rows], ["running", "completed"])
        self.assertEqual(event_rows[0][1]["claimed_by"], "worker-B")
        self.assertEqual(self._pending_ids(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_in_progress_statuses_pass_the_terminal_guard(self) -> None:
        statuses = (
            "queued",
            "running",
            "understanding",
            "retrieving",
            "reddit_searching",
            "generating",
            "agent_started",
            "handoff",
            "",
        )
        for index, status in enumerate(statuses):
            with self.subTest(status=status):
                cfg = self._open_cfg(
                    f"p{index}",
                    max_retries=2,
                    consumer_name="worker-B",
                    mock_stage_sleep_ms=0,
                    job_lease_ttl_ms=8000,
                )
                job_id = self._new_job()
                self._hset_job(
                    job_id,
                    {"status": status, "sentinel": "keep", "title": "t", "text": "body"},
                )
                message = self._enqueue_on(cfg, job_id)
                self._run(cfg, message, retriever=None)
                job = self._job(job_id)
                self.assertEqual(job["status"], "retrying")
                self.assertEqual(job["sentinel"], "keep")
                self.assertIn("embedder", job["last_error"])
                self.assertEqual(job["claimed_by"], "worker-B")
                self.assertEqual(self._pending_on(cfg), [])
                self.assertEqual(len(self._stream_entries(cfg.stream_key)), 2)
                self.assertEqual(self._stream_entries(cfg.stream_key)[1][1]["retry_count"], "1")
                self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_terminal_status_whitespace_is_acked_unchanged(self) -> None:
        # Surrounding whitespace does not make a finished status runnable.
        # The hash stays byte-for-byte as stored, and the entry is XACKed.
        for index, status in enumerate(("completed ", "failed\n", "dead_lettered\t")):
            with self.subTest(status=repr(status)):
                cfg = self._open_cfg(f"w{index}", max_retries=2, mock_stage_sleep_ms=0, job_lease_ttl_ms=8000)
                job_id = self._new_job()
                original = {"status": status, "sentinel": "keep", "output": "frozen"}
                self._hset_job(job_id, dict(original))
                message = self._enqueue_on(cfg, job_id)
                self._run(cfg, message, retriever=None)
                job = self._job(job_id)
                self.assertEqual(job, original)
                self.assertNotIn("last_error", job)
                self.assertEqual(self._pending_on(cfg), [])
                self.assertEqual(len(self._stream_entries(cfg.stream_key)), 1)
                self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)

    def test_BUG_last_writer_wins_and_both_ack_current_behavior(self) -> None:
        # BUG: after the lease key disappears, worker B also passes the status
        # guard (the hash is already "running") and both callers XACK the same
        # stream id. set_status (events.py ~83) HSETs a partial map, so the
        # slower writer replaces status/output/claimed_by and leaves the faster
        # writer's private fields in the hash. Correct behaviour: the writer
        # that no longer holds the lease must not change the hash, and the
        # first completed snapshot must survive.
        job_id = self._new_job()
        self._hset_job(
            job_id,
            {"status": "queued", "title": "t", "text": "body", "sentinel": "keep"},
        )
        message = self._enqueue(job_id, consumer="worker-A")
        self.set_idle(message.message_id, "worker-A", 5000)
        cfg_a = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=30_000, reclaim_min_idle_ms=1000)
        cfg_b = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=30_000, reclaim_min_idle_ms=1000)
        reclaimed = reclaim_pending(self.redis, cfg_b)
        self.assertEqual([item.message_id for item in reclaimed], [message.message_id])
        self.assertEqual(int(self.pending_detail()[0][3]), 2)

        dropped = threading.Event()
        b_done = threading.Event()
        acks: list[str] = []
        errors: list[BaseException] = []
        real_xack = runner.xack

        def counting_xack(redis, cfg, message_id):
            acks.append(cfg.consumer_name)
            return real_xack(redis, cfg, message_id)

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            who = locked_cfg.consumer_name
            if who == "worker-A":
                set_status(
                    redis,
                    job_id,
                    "running",
                    {"claimed_by": "worker-A", "output": "partial"},
                )
                redis.command("DEL", job_lease_key(job_id))
                dropped.set()
                if not b_done.wait(2):
                    raise TimeoutError("worker B did not finish")
                set_status(
                    redis,
                    job_id,
                    "completed",
                    {"claimed_by": "worker-A", "output": "from-A", "only_a": "1"},
                )
                runner.xack(redis, cfg_a, locked_message.message_id)
            else:
                seen = hgetall(redis, f"job:{job_id}")
                if seen.get("status") != "running":
                    raise AssertionError(f"second worker saw status {seen.get('status')!r}")
                set_status(
                    redis,
                    job_id,
                    "completed",
                    {"claimed_by": "worker-B", "output": "from-B", "only_b": "1"},
                )
                runner.xack(redis, cfg_b, locked_message.message_id)
                b_done.set()

        def run_a() -> None:
            try:
                with redirect_stdout(io.StringIO()):
                    runner.process_job(self.redis, cfg_a, None, "memory", message)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                b_done.set()

        with (
            patch.object(runner, "_process_job_locked", side_effect=locked),
            patch.object(runner, "xack", side_effect=counting_xack),
        ):
            thread = threading.Thread(target=run_a, daemon=True)
            thread.start()
            try:
                self.assertTrue(dropped.wait(2))
                with redirect_stdout(io.StringIO()):
                    runner.process_job(self.redis, cfg_b, None, "memory", reclaimed[0])
            finally:
                b_done.set()
                self._join(thread, 3)

        self.assertEqual(errors, [])
        job = self._job(job_id)
        self.assertEqual(job["status"], "completed")
        self.assertEqual(job["output"], "from-A")
        self.assertEqual(job["claimed_by"], "worker-A")
        self.assertEqual(job["only_a"], "1")
        self.assertEqual(job["only_b"], "1")
        self.assertEqual(job["sentinel"], "keep")
        self.assertEqual(acks, ["worker-B", "worker-A"])
        self.assertEqual(self._pending_ids(), [])
        claimed = [fields["claimed_by"] for _, fields in self._stream_entries(f"job:{job_id}:events")]
        self.assertEqual(claimed, ["worker-A", "worker-B", "worker-A"])
        statuses = [fields["status"] for _, fields in self._stream_entries(f"job:{job_id}:events")]
        self.assertEqual(statuses, ["running", "completed", "completed"])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_BUG_set_status_argument_wins_over_extra(self) -> None:
        """extra must not replace the status argument or the event identity.

        BUG: worker/observability/events.py set_status builds the hash and the
        event, then dict.update(extra). extra['status'] becomes the stored
        status, and extra can also replace the event's job_id, source, and
        timestamp. Correct behaviour: the status argument is what the hash and
        the event record, the event job_id stays the argument, and source stays
        "worker".
        """
        job_id = self._new_job()
        with redirect_stdout(io.StringIO()):
            set_status(
                self.redis,
                job_id,
                "completed",
                {"status": "hacked", "output": "kept", "job_id": "other", "source": "intruder"},
            )
        job = self._job(job_id)
        self.assertEqual(job["status"], "completed")
        self.assertEqual(job["output"], "kept")
        event = self._stream_entries(f"job:{job_id}:events")[0][1]
        self.assertEqual(event["status"], "completed")
        self.assertEqual(event["job_id"], job_id)
        self.assertEqual(event["source"], "worker")

    # ---- retry and dead letter while the lease is held -------------------

    def test_failure_path_order_is_retry_then_ack_then_release(self) -> None:
        job_id = self._new_job()
        message = self._enqueue(job_id, source="reclaimed")
        cfg = self.cfg_with(max_retries=2, consumer_name="worker-A", job_lease_ttl_ms=8000)
        order: list[str] = []
        real_schedule = runner.schedule_retry
        real_xack = runner.xack
        real_release = runner.release_job_lease
        key = job_lease_key(job_id)

        def schedule(*args, **kwargs):
            self.assertIsNotNone(self.redis.command("GET", key))
            self.assertEqual(self._xlen(cfg.stream_key), 1)
            order.append("schedule_retry")
            real_schedule(*args, **kwargs)
            self.assertEqual(self._xlen(cfg.stream_key), 2)
            self.assertIn(message.message_id, self._pending_ids())
            self.assertIsNotNone(self.redis.command("GET", key))

        def ack(redis, ack_cfg, message_id):
            self.assertEqual(message_id, message.message_id)
            self.assertEqual(self._xlen(cfg.stream_key), 2)
            self.assertIsNotNone(self.redis.command("GET", key))
            order.append("xack")
            return real_xack(redis, ack_cfg, message_id)

        def release(redis, released_job_id, token):
            self.assertEqual(released_job_id, job_id)
            self.assertNotIn(message.message_id, self._pending_ids())
            self.assertIsNotNone(self.redis.command("GET", key))
            self.assertTrue(str(token).startswith(f"worker-A:{message.message_id}:"))
            order.append("release")
            return real_release(redis, released_job_id, token)

        with (
            patch.object(runner, "schedule_retry", side_effect=schedule),
            patch.object(runner, "xack", side_effect=ack),
            patch.object(runner, "release_job_lease", side_effect=release),
        ):
            self._run(cfg, message, retriever=None)

        self.assertEqual(order, ["schedule_retry", "xack", "release"])
        self.assertIsNone(self.redis.command("GET", key))
        self.assertEqual(self._pending_ids(), [])
        retry = self._stream_entries(cfg.stream_key)[1][1]
        self.assertEqual(retry["job_id"], job_id)
        self.assertEqual(retry["retry_count"], "1")
        self.assertEqual(set(retry), {"job_id", "retry_count"})

    def test_BUG_retry_published_under_live_lease_stays_unacked_current_behavior(self) -> None:
        # BUG: schedule_retry XADDs the next attempt before process_job's
        # finally releases the lease (runner.py ~927, release at ~243). A
        # second worker can XREADGROUP that new id, lose the NX acquire, and
        # return without XACK. The retry then sits in the PEL until
        # reclaim_min_idle_ms even though the failed attempt is about to drop
        # the lease. read_one will not see it again. Correct behaviour: the
        # lease is released before the retry is visible, so the second worker
        # acquires it and the new id does not sit pending.
        job_id = self._new_job()
        message = self._enqueue(job_id, consumer="worker-A")
        cfg_a = self.cfg_with(consumer_name="worker-A", max_retries=2, job_lease_ttl_ms=30_000)
        cfg_b = self.cfg_with(consumer_name="worker-B", max_retries=2, job_lease_ttl_ms=30_000, block_ms=50)
        key = job_lease_key(job_id)
        published = threading.Event()
        release_a = threading.Event()
        errors: list[BaseException] = []
        seen: dict[str, object] = {}
        real_schedule = runner.schedule_retry

        def schedule(*args, **kwargs):
            real_schedule(*args, **kwargs)
            seen["lease"] = self.redis.command("GET", key)
            seen["entries"] = self._stream_entries(cfg_a.stream_key)
            seen["pending_before_b"] = self._pending_ids()
            published.set()
            if not release_a.wait(2):
                raise TimeoutError("worker B did not finish the race window")

        def run_a() -> None:
            try:
                with redirect_stdout(io.StringIO()):
                    runner.process_job(self.redis, cfg_a, None, "memory", message)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                release_a.set()

        with patch.object(runner, "schedule_retry", side_effect=schedule):
            thread = threading.Thread(target=run_a, daemon=True)
            thread.start()
            try:
                self.assertTrue(published.wait(2))
                self.assertIsNotNone(seen["lease"])
                self.assertTrue(str(seen["lease"]).startswith(f"worker-A:{message.message_id}:"))
                self.assertEqual(seen["pending_before_b"], [message.message_id])
                entries = seen["entries"]
                self.assertEqual(len(entries), 2)
                retry_id, retry_fields = entries[1]
                self.assertEqual(retry_fields["retry_count"], "1")
                delivered = self.deliver("worker-B", count=1)
                self.assertEqual(str(delivered[0][0]), retry_id)
                retry_message = StreamMessage(
                    message_id=retry_id,
                    fields=retry_fields,
                    source="new",
                )
                text = self._run(cfg_b, retry_message)
                event = _json_events(text)
                self.assertEqual(len(event), 1)
                self.assertEqual(event[0]["event"], "job_lease_busy")
                self.assertEqual(event[0]["message_id"], retry_id)
                self.assertEqual(event[0]["consumer"], "worker-B")
                self.assertEqual(event[0]["job_id"], job_id)
                self.assertEqual(sorted(self._pending_ids()), sorted([message.message_id, retry_id]))
                self.assertEqual(self.redis.command("GET", key), seen["lease"])
                self.assertEqual(self._job(job_id)["retry_count"], "1")
                self.assertEqual(self._job(job_id)["status"], "retrying")
            finally:
                release_a.set()
                self._join(thread, 3)

        self.assertEqual(errors, [])
        self.assertIsNone(self.redis.command("GET", key))
        self.assertEqual(self._pending_ids(), [retry_id])
        self.assertNotIn(message.message_id, self._pending_ids())
        self.assertIsNone(read_one(self.redis, cfg_b))
        self.assertEqual(self._pending_ids(), [retry_id])
        self.assertEqual(self._job(job_id)["last_error"], "job hash not found")
        self.assertEqual(self._job(job_id)["claimed_by"], "worker-A")
        self.assertEqual(self._xlen(cfg_a.dead_letter_stream), 0)
        again = reclaim_pending(
            self.redis,
            self.cfg_with(consumer_name="worker-C", reclaim_min_idle_ms=0, reclaim_batch_size=10),
        )
        self.assertEqual([item.message_id for item in again], [retry_id])
        self.assertEqual(again[0].fields["retry_count"], "1")

    def test_dead_letter_path_order_is_write_then_ack_then_release(self) -> None:
        job_id = self._new_job()
        message = self._enqueue(job_id)
        cfg = self.cfg_with(max_retries=0, consumer_name="worker-A", job_lease_ttl_ms=8000)
        order: list[str] = []
        key = job_lease_key(job_id)
        real_move = runner.move_to_dead_letter
        real_xack = runner.xack
        real_release = runner.release_job_lease

        def move(*args, **kwargs):
            self.assertIsNotNone(self.redis.command("GET", key))
            self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
            order.append("move_to_dead_letter")
            real_move(*args, **kwargs)
            self.assertEqual(self._job(job_id)["status"], "dead_lettered")
            self.assertEqual(self._xlen(cfg.dead_letter_stream), 1)
            self.assertIn(message.message_id, self._pending_ids())
            self.assertEqual(self._xlen(cfg.stream_key), 1)
            self.assertIsNotNone(self.redis.command("GET", key))

        def ack(redis, ack_cfg, message_id):
            self.assertEqual(self._job(job_id)["status"], "dead_lettered")
            self.assertIsNotNone(self.redis.command("GET", key))
            order.append("xack")
            return real_xack(redis, ack_cfg, message_id)

        def release(redis, released_job_id, token):
            self.assertNotIn(message.message_id, self._pending_ids())
            self.assertIsNotNone(self.redis.command("GET", key))
            order.append("release")
            return real_release(redis, released_job_id, token)

        with (
            patch.object(runner, "move_to_dead_letter", side_effect=move),
            patch.object(runner, "xack", side_effect=ack),
            patch.object(runner, "release_job_lease", side_effect=release),
        ):
            self._run(cfg, message, retriever=None)

        self.assertEqual(order, ["move_to_dead_letter", "xack", "release"])
        self.assertIsNone(self.redis.command("GET", key))
        self.assertEqual(self._pending_ids(), [])
        dead = self._stream_entries(cfg.dead_letter_stream)
        self.assertEqual(len(dead), 1)
        self.assertEqual(dead[0][1]["error"], "job hash not found")
        self.assertEqual(dead[0][1]["original_message_id"], message.message_id)
        self.assertEqual(self._xlen(cfg.stream_key), 1)

    def test_duplicate_stays_busy_while_dead_letter_holds_the_lease(self) -> None:
        job_id = self._new_job()
        self._hset_job(job_id, {"status": "queued", "sentinel": "keep", "title": "t", "text": "body"})
        first = self._enqueue(job_id, consumer="worker-A")
        cfg_a = self.cfg_with(max_retries=0, consumer_name="worker-A", job_lease_ttl_ms=30_000)
        cfg_b = self.cfg_with(max_retries=0, consumer_name="worker-B", job_lease_ttl_ms=30_000)
        key = job_lease_key(job_id)
        opened = threading.Event()
        release_a = threading.Event()
        errors: list[BaseException] = []
        real_move = runner.move_to_dead_letter

        def move(*args, **kwargs):
            real_move(*args, **kwargs)
            opened.set()
            if not release_a.wait(2):
                raise TimeoutError("duplicate worker did not finish")

        def run_a() -> None:
            try:
                with redirect_stdout(io.StringIO()):
                    runner.process_job(self.redis, cfg_a, None, "memory", first)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                release_a.set()

        with (
            patch.object(runner, "move_to_dead_letter", side_effect=move),
            patch.object(runner, "hgetall", side_effect=RuntimeError("job hash not found")),
        ):
            thread = threading.Thread(target=run_a, daemon=True)
            thread.start()
            try:
                self.assertTrue(opened.wait(2))
                self.assertEqual(self._job(job_id)["status"], "dead_lettered")
                self.assertTrue(str(self.redis.command("GET", key)).startswith("worker-A:"))
                second = self._enqueue(job_id, consumer="worker-B", source="reclaimed")
                text = self._run(cfg_b, second)
                event = _json_events(text)[-1]
                self.assertEqual(event["event"], "job_lease_busy")
                self.assertEqual(event["message_id"], second.message_id)
                self.assertIn(second.message_id, self._pending_ids())
                self.assertIn(first.message_id, self._pending_ids())
                self.assertEqual(self._xlen(cfg_a.dead_letter_stream), 1)
                self.assertEqual(self._job(job_id)["sentinel"], "keep")
            finally:
                release_a.set()
                self._join(thread, 3)

        self.assertEqual(errors, [])
        self.assertIsNone(self.redis.command("GET", key))
        self.assertNotIn(first.message_id, self._pending_ids())
        self.assertIn(second.message_id, self._pending_ids())
        self._run(cfg_b, second, retriever=None)
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg_a.dead_letter_stream), 1)
        self.assertEqual(self._xlen(cfg_a.stream_key), 2)
        self.assertEqual(self._job(job_id)["status"], "dead_lettered")
        self.assertEqual(self._job(job_id)["sentinel"], "keep")
        self.assertIsNone(self.redis.command("GET", key))

    def test_dead_letter_xack_failure_is_cleared_by_the_terminal_guard(self) -> None:
        job_id = self._new_job()
        message = self._enqueue(job_id)
        cfg = self.cfg_with(max_retries=0, consumer_name="worker-A", job_lease_ttl_ms=8000)
        calls = {"n": 0}
        real_xack = runner.xack

        def flaky(redis, ack_cfg, message_id):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("xack failed")
            return real_xack(redis, ack_cfg, message_id)

        with patch.object(runner, "xack", side_effect=flaky):
            with self.assertRaisesRegex(RuntimeError, "xack failed"):
                self._run(cfg, message, retriever=None)

        self.assertEqual(calls["n"], 1)
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertEqual(self._job(job_id)["status"], "dead_lettered")
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 1)
        self.assertEqual(self._xlen(cfg.stream_key), 1)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

        self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 1)
        self.assertEqual(self._xlen(cfg.stream_key), 1)
        self.assertEqual(self._job(job_id)["status"], "dead_lettered")
        self.assertEqual(self._job(job_id)["error"], "job hash not found")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_xack_failure_after_retry_does_not_publish_a_second_retry(self) -> None:
        # If XACK raises after schedule_retry, the original id stays pending and
        # the hash is "retrying". The next delivery of that same id must ack it
        # without publishing another retry. One failed attempt, one retry.
        job_id = self._new_job()
        message = self._enqueue(job_id)
        cfg = self.cfg_with(max_retries=2, consumer_name="worker-A", job_lease_ttl_ms=8000)
        calls = {"n": 0}
        real_xack = runner.xack

        def flaky(redis, ack_cfg, message_id):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("xack failed")
            return real_xack(redis, ack_cfg, message_id)

        with patch.object(runner, "xack", side_effect=flaky):
            with self.assertRaisesRegex(RuntimeError, "xack failed"):
                self._run(cfg, message, retriever=None)

        self.assertEqual(self._xlen(cfg.stream_key), 2)
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertEqual(self._job(job_id)["status"], "retrying")
        self.assertEqual(self._job(job_id)["retry_count"], "1")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

        self._run(cfg, message, retriever=None)

        entries = self._stream_entries(cfg.stream_key)
        self.assertEqual(len(entries), 2)
        self.assertEqual(entries[0][0], message.message_id)
        self.assertNotIn("retry_count", entries[0][1])
        self.assertEqual(entries[1][1]["retry_count"], "1")
        self.assertEqual(entries[1][1]["job_id"], job_id)
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
        self.assertEqual(self._job(job_id)["status"], "retrying")
        self.assertEqual(self._job(job_id)["retry_count"], "1")
        self.assertEqual(self._job(job_id)["last_error"], "job hash not found")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    # ---- same consumer restart --------------------------------------------

    def test_restarted_consumer_takes_over_its_own_lease(self) -> None:
        # build_job_lease_token is consumer:message_id:time_ns. A restarted
        # process keeps WORKER_CONSUMER but cannot reproduce time_ns. After it
        # reclaims its own pending message it swaps that dead token and enters
        # the job without waiting out the TTL.
        self.assertGreater(Config.job_lease_ttl_ms, Config.reclaim_min_idle_ms)
        job_id = self._new_job()
        self._hset_job(job_id, {"status": "running", "sentinel": "keep", "title": "t", "text": "body"})
        cfg = self.cfg_with(
            consumer_name="worker-1",
            job_lease_ttl_ms=60_000,
            reclaim_min_idle_ms=1000,
            reclaim_batch_size=10,
        )
        message = self._enqueue(job_id, consumer="worker-1")
        first = runner.build_job_lease_token(cfg, message)
        second = runner.build_job_lease_token(cfg, message)
        self.assertNotEqual(first, second)
        prefix = f"worker-1:{message.message_id}:"
        self.assertTrue(first.startswith(prefix))
        self.assertTrue(second.startswith(prefix))
        self.assertNotEqual(first.rsplit(":", 1)[1], second.rsplit(":", 1)[1])
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, first))
        self.assertFalse(release_job_lease(self.redis, job_id, second))
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), first)

        self.set_idle(message.message_id, "worker-1", 5000)
        reclaimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([item.message_id for item in reclaimed], [message.message_id])
        self.assertEqual(reclaimed[0].source, "reclaimed")
        self.assertEqual(int(self.pending_detail()[0][3]), 2)
        self.assertEqual(self.pending_detail()[0][1], "worker-1")

        entered: list[str] = []

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            entered.append(locked_message.message_id)
            current = redis.command("GET", job_lease_key(job_id))
            self.assertTrue(str(current).startswith(prefix))
            self.assertNotEqual(current, first)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            text = self._run(cfg, reclaimed[0])

        self.assertEqual(entered, [message.message_id])
        self.assertNotIn("job_lease_busy", text)
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(self._job(job_id)["sentinel"], "keep")
        self.assertEqual(self._job(job_id)["status"], "running")

    def test_same_consumer_resumes_after_previous_lease_expires(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(consumer_name="worker-1", job_lease_ttl_ms=60_000, reclaim_min_idle_ms=1000)
        message = self._enqueue(job_id, consumer="worker-1")
        token = "worker-1-dead:token"
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, token))
        self.set_idle(message.message_id, "worker-1", 5000)
        reclaimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(len(reclaimed), 1)
        entered: list[str] = []

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            entered.append(locked_message.message_id)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            text = self._run(cfg, reclaimed[0])
            self.assertEqual(_json_events(text)[0]["event"], "job_lease_busy")
            self.assertEqual(entered, [])
            self.redis.command("PEXPIRE", job_lease_key(job_id), "200")
            self._wait_until(lambda: self.redis.command("GET", job_lease_key(job_id)) is None)
            self._run(cfg, reclaimed[0])

        self.assertEqual(entered, [message.message_id])
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_release_token_is_captured_once_at_acquire(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=8000)
        message = StreamMessage(message_id="71-0", fields={"job_id": job_id}, source="new")
        seen: dict[str, str] = {}
        ticks = {"n": 0}

        def clock() -> int:
            ticks["n"] += 1
            return 5_000_000_000 + ticks["n"]

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            seen["token"] = str(redis.command("GET", job_lease_key(job_id)))

        with (
            patch.object(runner.time, "time_ns", side_effect=clock),
            patch.object(runner, "_process_job_locked", side_effect=locked),
        ):
            self._run(cfg, message)

        self.assertEqual(ticks["n"], 1)
        self.assertEqual(seen["token"], "worker-A:71-0:5000000001")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_terminal_ack_runs_while_the_lease_is_still_held(self) -> None:
        job_id = self._new_job()
        original = {"status": "completed", "sentinel": "keep", "output": "done"}
        self._hset_job(job_id, dict(original))
        message = self._enqueue(job_id)
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=8000)
        key = job_lease_key(job_id)
        order: list[str] = []
        real_xack = runner.xack
        real_release = runner.release_job_lease

        def ack(redis, ack_cfg, message_id):
            order.append("xack")
            self.assertIsNotNone(self.redis.command("GET", key))
            self.assertEqual(self._job(job_id), original)
            return real_xack(redis, ack_cfg, message_id)

        def release(redis, released_job_id, token):
            order.append("release")
            self.assertNotIn(message.message_id, self._pending_ids())
            self.assertEqual(self._job(job_id), original)
            return real_release(redis, released_job_id, token)

        with (
            patch.object(runner, "xack", side_effect=ack),
            patch.object(runner, "release_job_lease", side_effect=release),
        ):
            text = self._run(cfg, message, retriever=None)

        self.assertEqual(text.strip(), "")
        self.assertEqual(order, ["xack", "release"])
        self.assertEqual(self._job(job_id), original)
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(f"job:{job_id}:events"), 0)
        self.assertIsNone(self.redis.command("GET", key))

    # ---- key shape, Lua, and aliasing -------------------------------------

    def test_lua_release_roundtrip_for_unusual_job_ids(self) -> None:
        samples = [
            f"test-{self.run_id}-a:b:c",
            f"test-{self.run_id}-hello world",
            f"test-{self.run_id}-新闻-α-🔒",
            f"test-{self.run_id}-quote'\"\\",
            f"test-{self.run_id}-line\nbreak",
            f"test-{self.run_id}-crlf\r\n",
            f"test-{self.run_id}-\x00nul",
            f"test-{self.run_id}-" + ("k" * 4096),
        ]
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        for job_id in samples:
            with self.subTest(job_id=job_id[:40]):
                self._track(job_id)
                token = f"holder:{job_id[:12]}"
                self.assertEqual(job_lease_key(job_id), f"lease:job:{job_id}")
                self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, token))
                self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), token)
                self.assertFalse(release_job_lease(self.redis, job_id, token + "x"))
                self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), token)
                self.assertTrue(release_job_lease(self.redis, job_id, token))
                self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
                self.assertEqual(int(self.redis.command("EXISTS", job_lease_key(job_id))), 0)

    def test_lua_release_is_not_injectable(self) -> None:
        job_id = self._track(f"test-{self.run_id}-'); return redis.call('FLUSHALL');--")
        token = "'); return redis.call('DEL', KEYS[1]);--"
        sentinel = f"test:{self.run_id}:sentinel"
        self._extra_keys.append(sentinel)
        self.redis.command("SET", sentinel, "safe", "PX", "60000")
        other = self._new_job()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, token))
        self.assertTrue(acquire_job_lease(self.redis, cfg, other, "other-token"))
        self.assertFalse(release_job_lease(self.redis, job_id, token + "injected"))
        self.assertEqual(self.redis.command("GET", sentinel), "safe")
        self.assertEqual(self.redis.command("GET", job_lease_key(other)), "other-token")
        self.assertTrue(release_job_lease(self.redis, job_id, token))
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(self.redis.command("GET", sentinel), "safe")
        self.assertEqual(self.redis.command("GET", job_lease_key(other)), "other-token")

    def test_empty_string_job_id_lease_primitive_roundtrip(self) -> None:
        job_id = ""
        self._extra_keys.extend(["job:", job_lease_key(""), "job::events"])
        self.assertEqual(job_lease_key(job_id), "lease:job:")
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, "empty-holder"))
        self.assertEqual(self.redis.command("GET", job_lease_key("")), "empty-holder")
        self.assertEqual(self.redis.command("TYPE", job_lease_key("")), "string")
        self.assertFalse(release_job_lease(self.redis, job_id, "other"))
        self.assertTrue(release_job_lease(self.redis, job_id, "empty-holder"))
        self.assertIsNone(self.redis.command("GET", job_lease_key("")))
        self.assertEqual(int(self.redis.command("EXISTS", "job:")), 0)

    def test_BUG_empty_job_id_does_not_allocate_bare_job_keys(self) -> None:
        """A blank job_id must be poison, not the key prefix "job:".

        BUG: process_job treats "" as a real id (runner.py ~223). The lease
        key is lease:job:, the hash is job:, and the event stream is
        job::events. A missing hash is then retried, which materializes those
        keys. Correct behaviour: do not SET or HSET any of those keys, do not
        XADD a retry, XACK the stream entry, and return without raising.
        """
        self._extra_keys.extend(["job:", job_lease_key(""), "job::events"])
        message = self._enqueue("")
        self._run(self.cfg_with(max_retries=2, job_lease_ttl_ms=8000), message, retriever=None)
        self.assertEqual(int(self.redis.command("EXISTS", "job:")), 0)
        self.assertEqual(int(self.redis.command("EXISTS", "job::events")), 0)
        self.assertEqual(int(self.redis.command("EXISTS", job_lease_key(""))), 0)
        self.assertEqual(self._xlen(self.cfg.stream_key), 1)
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(self.cfg.dead_letter_stream), 0)

    def test_whitespace_job_id_lease_is_distinct_from_empty(self) -> None:
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        ids = ["", " ", "   ", "\t"]
        self._extra_keys.extend(["job:", "job::events"])
        for job_id in ids:
            self._extra_keys.append(job_lease_key(job_id))
        for job_id in ids:
            self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, f"tok-{job_id!r}"))
        keys = [job_lease_key(job_id) for job_id in ids]
        self.assertEqual(len(set(keys)), len(keys))
        for job_id in ids:
            self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), f"tok-{job_id!r}")
        self.assertTrue(release_job_lease(self.redis, "", "tok-''"))
        self.assertIsNone(self.redis.command("GET", job_lease_key("")))
        self.assertEqual(self.redis.command("GET", job_lease_key(" ")), "tok-' '")

    def test_child_job_id_does_not_alias_parent_keys(self) -> None:
        parent = self._track(f"v{self.run_id}{uuid.uuid4().hex[:6]}")
        child = self._track(f"{parent}:child")
        self.assertNotEqual(f"job:{child}", job_lease_key(parent))
        self.assertNotEqual(job_lease_key(child), f"job:{parent}")
        self.assertNotEqual(f"job:{child}:events", f"job:{parent}:events")
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertTrue(acquire_job_lease(self.redis, cfg, parent, "parent"))
        self.assertTrue(acquire_job_lease(self.redis, cfg, child, "child"))
        self.assertTrue(release_job_lease(self.redis, parent, "parent"))
        self.assertEqual(self.redis.command("GET", job_lease_key(child)), "child")
        self.assertIsNone(self.redis.command("GET", job_lease_key(parent)))

    def test_BUG_lease_suffix_aliases_parent_lease_key(self) -> None:
        """job_id "{victim}:lease" must not address victim's lease key.

        The lease lives under lease:job:, so the hash of id "X:lease"
        (job:X:lease) is not the lease string of id "X". The event stream
        alias job:{id}:events is a separate gateway contract and stays covered
        by test_BUG_events_suffix_aliases_parent_event_stream_current_behavior.
        """
        victim = f"v{self.run_id}{uuid.uuid4().hex[:6]}"
        attacker = f"{victim}:lease"
        self.assertNotEqual(f"job:{attacker}", job_lease_key(victim))
        self.assertFalse(job_lease_key(victim).startswith("job:"))
        self.assertNotEqual(job_lease_key(attacker), job_lease_key(victim))

    def test_hash_at_job_suffix_does_not_block_victim_lease(self) -> None:
        # A hash stored at job:{victim}:lease (the job hash of id "{victim}:lease")
        # is a different key from the victim lease. The victim acquires, enters
        # the pipeline, and the attacker hash is left unchanged.
        victim = self._track(f"v{self.run_id}{uuid.uuid4().hex[:6]}")
        attacker = f"{victim}:lease"
        self._track(attacker)
        self.assertNotEqual(f"job:{attacker}", job_lease_key(victim))
        self._hset_job(attacker, {"status": "queued", "title": "t", "text": "body"})
        self.assertEqual(self.redis.command("TYPE", f"job:{attacker}"), "hash")
        self.assertEqual(self.redis.command("TYPE", job_lease_key(victim)), "none")
        message = self._enqueue(victim, consumer="worker-A")
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=8000)
        entered = {"ok": False}

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            entered["ok"] = True
            self.assertEqual(redis.command("TYPE", job_lease_key(victim)), "string")
            self.assertGreater(int(redis.command("PTTL", job_lease_key(victim))), 0)
            self.assertEqual(redis.command("TYPE", f"job:{attacker}"), "hash")
            runner.xack(redis, locked_cfg, locked_message.message_id)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            text = self._run(cfg, message)

        self.assertTrue(entered["ok"])
        self.assertEqual(_json_events(text), [])
        self.assertEqual(self._pending_ids(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(victim)))
        self.assertEqual(self.redis.command("HGET", f"job:{attacker}", "status"), "queued")
        self.assertEqual(self.redis.command("HGET", f"job:{attacker}", "title"), "t")
        self.assertEqual(self.redis.command("TYPE", f"job:{attacker}"), "hash")
        self.assertEqual(self._xlen(self.cfg.stream_key), 1)

    def test_parent_lease_string_does_not_wrongtype_attacker_hash(self) -> None:
        # The parent's lease string is lease:job:{victim}, not the attacker's
        # hash job:{victim}:lease. A missing attacker hash takes the normal
        # retry path (no WRONGTYPE). The parent lease string is left unchanged
        # and the attacker lease is released.
        victim = self._track(f"v{self.run_id}{uuid.uuid4().hex[:6]}")
        attacker = f"{victim}:lease"
        self._track(attacker)
        cfg = self.cfg_with(consumer_name="worker-A", max_retries=2, job_lease_ttl_ms=8000)
        self.assertTrue(acquire_job_lease(self.redis, cfg, victim, "victim-token"))
        self.assertNotEqual(job_lease_key(victim), f"job:{attacker}")
        message = self._enqueue(attacker, consumer="worker-A")

        text = self._run(cfg, message, retriever=None)

        self.assertNotIn("WRONGTYPE", text)
        self.assertEqual(self.redis.command("GET", job_lease_key(victim)), "victim-token")
        self.assertEqual(self.redis.command("TYPE", job_lease_key(victim)), "string")
        self.assertIsNone(self.redis.command("GET", job_lease_key(attacker)))
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg.stream_key), 2)
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
        self.assertEqual(self.redis.command("TYPE", f"job:{attacker}"), "hash")
        self.assertEqual(self._job(attacker)["last_error"], "job hash not found")
        self.assertEqual(self._job(attacker)["status"], "retrying")

    def test_BUG_events_suffix_aliases_parent_event_stream_current_behavior(self) -> None:
        # job:{victim}:events is a stream. job_id "{victim}:events" uses that
        # same key as its hash, so HGETALL / HSET raise WRONGTYPE and the
        # attacker's message stays pending. The parent's event stream is not
        # rewritten.
        victim = self._track(f"v{self.run_id}{uuid.uuid4().hex[:6]}")
        attacker = f"{victim}:events"
        self._track(attacker)
        self.assertEqual(f"job:{attacker}", f"job:{victim}:events")
        parent_events = f"job:{victim}:events"
        self.redis.command("XADD", parent_events, "*", "job_id", victim, "status", "queued", "source", "worker")
        cfg = self.cfg_with(consumer_name="worker-A", max_retries=2, job_lease_ttl_ms=8000)
        message = self._enqueue(attacker)

        with self.assertRaises(RuntimeError) as caught:
            self._run(cfg, message, retriever=None)

        self.assertIn("WRONGTYPE", str(caught.exception))
        self.assertEqual(self.redis.command("TYPE", parent_events), "stream")
        self.assertEqual(self._xlen(parent_events), 1)
        self.assertEqual(self._stream_entries(parent_events)[0][1]["status"], "queued")
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertIsNone(self.redis.command("GET", job_lease_key(attacker)))
        self.assertEqual(self._xlen(cfg.stream_key), 1)

    def test_release_wrongtype_is_swallowed_and_the_hash_survives(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=8000)
        message = StreamMessage(message_id="72-0", fields={"job_id": job_id}, source="new")
        key = job_lease_key(job_id)

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            redis.command("DEL", key)
            redis.command("HSET", key, "status", "queued", "sentinel", "keep")

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            text = self._run(cfg, message)

        event = _json_events(text)
        self.assertEqual(len(event), 1)
        self.assertEqual(event[0]["event"], "job_lease_release_failed")
        self.assertEqual(event[0]["job_id"], job_id)
        self.assertEqual(event[0]["consumer"], "worker-A")
        self.assertIn("WRONGTYPE", event[0]["error"])
        self.assertEqual(self.redis.command("TYPE", key), "hash")
        self.assertEqual(self.redis.command("HGET", key, "status"), "queued")
        self.assertEqual(self.redis.command("HGET", key, "sentinel"), "keep")

    def test_set_connection_error_propagates_without_release(self) -> None:
        job_id = self._new_job()
        original = {"status": "queued", "sentinel": "keep"}
        self._hset_job(job_id, dict(original))
        message = self._enqueue(job_id)
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=8000)
        real_command = RedisClient.command

        def command(self_client, *args):
            if args and args[0] == "SET":
                raise RedisConnectionError("redis_unavailable: set failed")
            return real_command(self_client, *args)

        with (
            patch.object(RedisClient, "command", command),
            patch.object(runner, "_process_job_locked", side_effect=AssertionError("pipeline ran")),
            patch.object(runner, "release_job_lease", wraps=runner.release_job_lease) as release,
        ):
            with self.assertRaises(RedisConnectionError) as caught:
                self._run(cfg, message)

        self.assertIn("set failed", str(caught.exception))
        self.assertFalse(release.called)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertEqual(self._job(job_id), original)
        self.assertEqual(self._xlen(f"job:{job_id}:events"), 0)

    def test_eval_connection_error_is_swallowed_and_lease_expires(self) -> None:
        job_id = self._new_job()
        ttl_ms = 500
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=ttl_ms)
        message = StreamMessage(message_id="73-1", fields={"job_id": job_id}, source="new")
        key = job_lease_key(job_id)
        real_command = RedisClient.command

        def command(self_client, *args):
            if args and args[0] == "EVAL":
                raise RedisConnectionError("redis_unavailable: eval failed")
            return real_command(self_client, *args)

        with (
            patch.object(RedisClient, "command", command),
            patch.object(runner, "_process_job_locked", return_value=None),
        ):
            text = self._run(cfg, message)

        event = _json_events(text)
        self.assertEqual(len(event), 1)
        self.assertEqual(event[0]["event"], "job_lease_release_failed")
        self.assertEqual(event[0]["job_id"], job_id)
        self.assertEqual(event[0]["consumer"], "worker-A")
        self.assertIn("eval failed", event[0]["error"])
        token = self.redis.command("GET", key)
        self.assertTrue(str(token).startswith("worker-A:73-1:"))
        self.assertGreater(int(self.redis.command("PTTL", key)), 0)
        self.assertLessEqual(int(self.redis.command("PTTL", key)), ttl_ms)
        self._wait_until(lambda: self.redis.command("GET", key) is None, timeout=1.4)
        self.assertIsNone(self.redis.command("GET", key))
        self.assertTrue(acquire_job_lease(self.redis, self.cfg_with(job_lease_ttl_ms=8000), job_id, "after-expiry"))
        self.assertEqual(self.redis.command("GET", key), "after-expiry")

    def test_job_id_bytes_survive_the_retry_xadd(self) -> None:
        samples = [
            f"test-{self.run_id}-hello world",
            f"test-{self.run_id}-新闻",
            f"test-{self.run_id}-a:b",
            f"test-{self.run_id}-line\nbreak",
        ]
        for index, job_id in enumerate(samples):
            with self.subTest(job_id=job_id):
                self._track(job_id)
                cfg = self._open_cfg(
                    f"b{index}",
                    max_retries=2,
                    consumer_name="worker-A",
                    job_lease_ttl_ms=8000,
                )
                message = self._enqueue_on(cfg, job_id)
                self._run(cfg, message, retriever=None)
                retry = self._stream_entries(cfg.stream_key)[1][1]
                self.assertEqual(retry["job_id"], job_id)
                self.assertEqual(retry["retry_count"], "1")
                self.assertEqual(self._job(job_id)["status"], "retrying")
                self.assertEqual(self._job(job_id)["last_error"], "job hash not found")
                self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
                self.assertEqual(self._pending_on(cfg), [])

    def test_nfc_and_nfd_job_ids_do_not_share_a_lease(self) -> None:
        nfc = self._track(f"test-{self.run_id}-é")
        nfd = self._track(f"test-{self.run_id}-e\u0301")
        self.assertNotEqual(nfc, nfd)
        self.assertNotEqual(job_lease_key(nfc), job_lease_key(nfd))
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertTrue(acquire_job_lease(self.redis, cfg, nfc, "nfc"))
        self.assertTrue(acquire_job_lease(self.redis, cfg, nfd, "nfd"))
        self.assertFalse(release_job_lease(self.redis, nfc, "nfd"))
        self.assertEqual(self.redis.command("GET", job_lease_key(nfc)), "nfc")
        self.assertEqual(self.redis.command("GET", job_lease_key(nfd)), "nfd")
        self.assertTrue(release_job_lease(self.redis, nfd, "nfd"))
        self.assertEqual(self.redis.command("GET", job_lease_key(nfc)), "nfc")


if __name__ == "__main__":
    unittest.main()
