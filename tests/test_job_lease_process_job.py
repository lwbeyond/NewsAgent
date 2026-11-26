"""Integration tests for process_job lease handling and idempotency.

Uses a real Redis (see tests/redis_test_support.py). The heavy agent pipeline is
patched out except where the test is specifically about _process_job_locked.
"""
from __future__ import annotations

import io
import json
import threading
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from tests.redis_test_support import RedisTestCase
from worker.config import Config
from worker.models import StreamMessage
from worker.pipeline import runner
from worker.queue.redis_stream import (
    acquire_job_lease,
    hgetall,
    hset,
    job_lease_key,
    reclaim_pending,
    xack,
)
from worker.retrieval.local_rag import HashEmbeddingProvider, InMemoryRetriever


def _json_events(text: str) -> list[dict]:
    events: list[dict] = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped:
            events.append(json.loads(stripped))
    return events


def _pairs(flat: list) -> dict[str, str]:
    return {str(flat[index]): str(flat[index + 1]) for index in range(0, len(flat), 2)}


class JobLeaseProcessJobTests(RedisTestCase):
    def _new_job(self) -> str:
        job_id = self.new_job_id()
        self._extra_keys.extend([f"job:{job_id}", f"job:{job_id}:events"])
        return job_id

    def _track_job(self, job_id: str) -> None:
        self._extra_keys.extend(
            [f"job:{job_id}", f"job:{job_id}:events", job_lease_key(job_id)]
        )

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

    def _delivery_count(self, message_id: str) -> int:
        for row in self.pending_detail():
            if str(row[0]) == message_id:
                return int(row[3])
        self.fail(f"{message_id} is not pending")

    def _xlen(self, key: str) -> int:
        return int(self.redis.command("XLEN", key) or 0)

    def _stream_entries(self, key: str) -> list[tuple[str, dict[str, str]]]:
        raw = self.redis.command("XRANGE", key, "-", "+") or []
        return [(str(item[0]), _pairs(item[1])) for item in raw]

    def _hold_lease(
        self,
        job_id: str,
        token: str = "worker-crashed:9-9:1",
        ttl_ms: int = 30000,
        consumer: str = "worker-crashed",
    ) -> str:
        holder = self.cfg_with(job_lease_ttl_ms=ttl_ms, consumer_name=consumer)
        self.assertTrue(acquire_job_lease(self.redis, holder, job_id, token))
        return token

    def _wait_until(self, predicate, timeout: float = 1.2, interval: float = 0.02) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(interval)
        self.fail(f"condition not met within {timeout}s")

    def _run(self, cfg: Config, message: StreamMessage, retriever=None) -> str:
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            runner.process_job(self.redis, cfg, retriever, "memory", message)
        return buffer.getvalue()

    def _assert_terminal_noop(self, status: str) -> None:
        job_id = self._new_job()
        original = {"status": status, "sentinel": "keep", "output": "frozen"}
        self._hset_job(job_id, original)
        message = self._enqueue(job_id, source="reclaimed")
        self.assertEqual(self._pending_ids(), [message.message_id])

        text = self._run(self.cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._job(job_id), original)
        self.assertEqual(self._xlen(f"job:{job_id}:events"), 0)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(text.strip(), "")
        self.assertEqual(self._xlen(self.cfg.dead_letter_stream), 0)
        self.assertEqual(self._xlen(self.cfg.stream_key), 1)

    def test_lease_held_during_call_and_released_after_success(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(job_lease_ttl_ms=5000, consumer_name="worker-A")
        message = StreamMessage(message_id="7-1", fields={"job_id": job_id}, source="new")
        seen: dict[str, object] = {}

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            self.assertIsNone(retriever)
            self.assertEqual(retrieval_backend, "memory")
            self.assertEqual(locked_message.message_id, "7-1")
            token = redis.command("GET", job_lease_key(job_id))
            self.assertIsInstance(token, str)
            self.assertTrue(token.startswith(f"{locked_cfg.consumer_name}:"))
            self.assertIn(":7-1:", token)
            seen["token"] = token
            seen["pttl"] = int(redis.command("PTTL", job_lease_key(job_id)))

        with (
            patch.object(runner, "_process_job_locked", side_effect=locked),
            patch.object(runner, "release_job_lease", wraps=runner.release_job_lease) as release,
        ):
            text = self._run(cfg, message)

        self.assertNotIn("job_lease_release_failed", text)
        self.assertGreater(int(seen["pttl"]), 3000)
        self.assertLessEqual(int(seen["pttl"]), 5000)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(release.call_count, 1)
        self.assertEqual(release.call_args.args[1], job_id)
        self.assertEqual(release.call_args.args[2], seen["token"])

    def test_pipeline_exception_propagates_and_releases_lease(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(job_lease_ttl_ms=5000)
        message = StreamMessage(message_id="8-1", fields={"job_id": job_id}, source="new")

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            token = redis.command("GET", job_lease_key(job_id))
            self.assertTrue(str(token).startswith(f"{locked_cfg.consumer_name}:"))
            raise RuntimeError("pipeline exploded")

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            with self.assertRaisesRegex(RuntimeError, "pipeline exploded"):
                self._run(cfg, message)

        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_release_failure_is_logged_and_swallowed(self) -> None:
        job_id = f"test-{self.run_id}-新闻"
        self._track_job(job_id)
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=5000)
        message = StreamMessage(message_id="3-1", fields={"job_id": job_id}, source="new")

        with (
            patch.object(runner, "_process_job_locked", return_value=None),
            patch.object(runner, "release_job_lease", side_effect=RuntimeError('socket "reset"')),
        ):
            text = self._run(cfg, message)

        self.assertEqual(
            _json_events(text),
            [
                {
                    "event": "job_lease_release_failed",
                    "job_id": job_id,
                    "consumer": "worker-A",
                    "error": 'socket "reset"',
                }
            ],
        )
        self.assertIn("新闻", text)
        token = self.redis.command("GET", job_lease_key(job_id))
        self.assertRegex(str(token), r"^worker-A:3-1:\d+$")

    def test_release_failure_does_not_mask_pipeline_exception(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=5000)
        message = StreamMessage(message_id="3-2", fields={"job_id": job_id}, source="new")
        buffer = io.StringIO()

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            raise RuntimeError("pipeline exploded")

        with (
            patch.object(runner, "_process_job_locked", side_effect=locked),
            patch.object(runner, "release_job_lease", side_effect=RuntimeError("release broke")),
            redirect_stdout(buffer),
        ):
            with self.assertRaisesRegex(RuntimeError, "pipeline exploded"):
                runner.process_job(self.redis, cfg, None, "memory", message)

        events = _json_events(buffer.getvalue())
        self.assertEqual(events[0]["event"], "job_lease_release_failed")
        self.assertEqual(events[0]["job_id"], job_id)
        self.assertEqual(events[0]["consumer"], "worker-A")
        self.assertEqual(events[0]["error"], "release broke")
        self.assertIsNotNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_same_consumer_reacquires_after_release(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(job_lease_ttl_ms=5000)
        message = StreamMessage(message_id="4-1", fields={"job_id": job_id}, source="new")
        seen: list[str] = []

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            seen.append(str(redis.command("GET", job_lease_key(job_id))))

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            self._run(cfg, message)
            self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
            self._run(cfg, message)

        self.assertEqual(len(seen), 2)
        self.assertNotEqual(seen[0], seen[1])
        self.assertTrue(all(token.startswith("worker-A:4-1:") for token in seen))
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_lease_is_scoped_per_job_id(self) -> None:
        blocked = self._new_job()
        other = self._new_job()
        token = self._hold_lease(blocked, token="worker-crashed:other:1")
        message = StreamMessage(message_id="5-1", fields={"job_id": other}, source="new")
        entered: list[str] = []

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            entered.append(locked_message.fields["job_id"])

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            self._run(self.cfg, message)

        self.assertEqual(entered, [other])
        self.assertEqual(self.redis.command("GET", job_lease_key(blocked)), token)
        self.assertIsNone(self.redis.command("GET", job_lease_key(other)))

    def test_lease_busy_skips_pipeline_xack_and_hash_mutation(self) -> None:
        job_id = self._new_job()
        token = self._hold_lease(job_id, token="worker-crashed:busy:1")
        original = {"status": "queued", "sentinel": "keep", "title": "untouched"}
        self._hset_job(job_id, original)
        message = self._enqueue(job_id, source="reclaimed", consumer="worker-A")
        cfg = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=30000)

        with patch.object(runner, "_process_job_locked", side_effect=AssertionError("pipeline ran")):
            text = self._run(cfg, message)

        event = json.loads(text.strip())
        self.assertEqual(
            event,
            {
                "event": "job_lease_busy",
                "job_id": job_id,
                "consumer": "worker-B",
                "message_id": message.message_id,
                "source": "reclaimed",
            },
        )
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertEqual(self._delivery_count(message.message_id), 1)
        self.assertEqual(self._job(job_id), original)
        self.assertEqual(self._xlen(f"job:{job_id}:events"), 0)
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), token)

    def test_lease_busy_does_not_release_holder_token(self) -> None:
        job_id = self._new_job()
        token = self._hold_lease(job_id, token="worker-crashed:keep:7")
        message = self._enqueue(job_id)

        with (
            patch.object(runner, "release_job_lease", wraps=runner.release_job_lease) as release,
            patch.object(runner, "_process_job_locked", side_effect=AssertionError("pipeline ran")),
        ):
            self._run(self.cfg_with(consumer_name="worker-B"), message)

        self.assertFalse(release.called)
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), token)
        self.assertEqual(self._pending_ids(), [message.message_id])

    def test_expired_lease_then_allows_the_same_message_to_run(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(job_lease_ttl_ms=300, consumer_name="worker-B")
        self._hold_lease(job_id, token="worker-crashed:stale:1", ttl_ms=300, consumer="worker-crashed")
        message = self._enqueue(job_id)
        ran: list[str] = []

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            ran.append(locked_message.message_id)
            xack(redis, locked_cfg, locked_message.message_id)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            text = self._run(cfg, message)
            self.assertEqual(json.loads(text.strip())["event"], "job_lease_busy")
            self.assertEqual(ran, [])
            self.assertEqual(self._pending_ids(), [message.message_id])
            self._wait_until(lambda: self.redis.command("GET", job_lease_key(job_id)) is None)
            self._run(cfg, message)

        self.assertEqual(ran, [message.message_id])
        self.assertEqual(self._pending_ids(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_BUG_lease_busy_reclaim_loop_grows_delivery_count_current_behavior(self) -> None:
        # BUG: a live or crashed lease is not consulted by reclaim_pending.
        # Defaults are job_lease_ttl_ms=900000 and reclaim_min_idle_ms=15000, and
        # lease_busy does not XACK. The same pending id is therefore XAUTOCLAIMed
        # about every 15s and dropped, for up to 15 minutes (60 extra deliveries),
        # while the holder is still inside the lease. Correct behaviour: do not
        # reclaim a message whose job lease is still held, or back off until the
        # lease TTL, so the delivery counter stays at the original delivery.
        self.assertEqual(Config.job_lease_ttl_ms, 900_000)
        self.assertEqual(Config.reclaim_min_idle_ms, 15_000)
        self.assertEqual(Config.job_lease_ttl_ms // Config.reclaim_min_idle_ms, 60)

        job_id = self._new_job()
        token = self._hold_lease(job_id, token="worker-crashed:held:1", ttl_ms=60_000)
        original = {"status": "running", "sentinel": "keep"}
        self._hset_job(job_id, original)
        message = self._enqueue(job_id, consumer="worker-A")
        self.assertEqual(self._delivery_count(message.message_id), 1)
        reclaim_cfg = self.cfg_with(
            consumer_name="worker-B",
            reclaim_min_idle_ms=15_000,
            reclaim_batch_size=10,
            job_lease_ttl_ms=60_000,
        )

        for step in range(1, 4):
            self.set_idle(message.message_id, "worker-A", 16_000)
            reclaimed = reclaim_pending(self.redis, reclaim_cfg)
            self.assertEqual([item.message_id for item in reclaimed], [message.message_id])
            self.assertEqual(reclaimed[0].source, "reclaimed")
            self.assertEqual(reclaimed[0].fields["job_id"], job_id)
            buffer = io.StringIO()
            with (
                patch.object(runner, "_process_job_locked", side_effect=AssertionError("pipeline ran")),
                redirect_stdout(buffer),
            ):
                runner.process_job(self.redis, reclaim_cfg, None, "memory", reclaimed[0])
            event = json.loads(buffer.getvalue().strip())
            self.assertEqual(event["event"], "job_lease_busy")
            self.assertEqual(event["source"], "reclaimed")
            self.assertEqual(event["consumer"], "worker-B")
            self.assertEqual(self._delivery_count(message.message_id), 1 + step)

        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), token)
        self.assertGreater(int(self.redis.command("PTTL", job_lease_key(job_id))), 10_000)
        self.assertEqual(self._job(job_id), original)
        self.assertEqual(self._xlen(self.cfg.dead_letter_stream), 0)

    def test_release_does_not_delete_lease_replaced_during_processing(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=5000)
        message = StreamMessage(message_id="11-1", fields={"job_id": job_id}, source="new")
        foreign = "worker-B:11-2:999"

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            current = redis.command("GET", job_lease_key(job_id))
            self.assertTrue(str(current).startswith("worker-A:11-1:"))
            redis.command("SET", job_lease_key(job_id), foreign, "PX", "8000")

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            text = self._run(cfg, message)

        self.assertEqual(text.strip(), "")
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), foreign)

    def test_BUG_long_running_job_is_not_double_processed_when_lease_expires(self) -> None:
        """Nothing renews job:{id}:lease while _process_job_locked is running.

        Correct behaviour: a second consumer must not enter the pipeline for the
        same job_id while the first call is still inside _process_job_locked, even
        when wall time passes job_lease_ttl_ms. The lease must be renewed for the
        duration of the call, or the second process_job must observe that the
        first worker is still running. Compare-and-delete release is covered by
        test_release_does_not_delete_lease_replaced_during_processing: the first
        worker's finally-release must not delete a lease it no longer owns.
        """
        job_id = self._new_job()
        cfg_a = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=250)
        cfg_b = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=250)
        message = StreamMessage(message_id="50-0", fields={"job_id": job_id}, source="new")
        entered: list[str] = []
        lock = threading.Lock()
        started = threading.Event()
        errors: list[BaseException] = []

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            with lock:
                entered.append(locked_cfg.consumer_name)
            if locked_cfg.consumer_name == "worker-A":
                started.set()
                # Outlast worker B's 1.2s poll. A shorter sleep released the
                # renewed lease before B called process_job, so B entered
                # after a correct release and the assertion could not pass.
                time.sleep(1.45)
            else:
                time.sleep(0.05)

        def run(cfg: Config) -> None:
            try:
                with redirect_stdout(io.StringIO()):
                    runner.process_job(self.redis, cfg, None, "memory", message)
            except BaseException as exc:  # noqa: BLE001 - surfaced to the main thread
                errors.append(exc)

        def run_b() -> None:
            if not started.wait(2):
                errors.append(TimeoutError("worker A did not start"))
                return
            key = job_lease_key(job_id)
            deadline = time.monotonic() + 1.2
            while time.monotonic() < deadline:
                if self.redis.command("GET", key) is None:
                    break
                time.sleep(0.02)
            run(cfg_b)

        thread_a = threading.Thread(target=lambda: run(cfg_a))
        thread_b = threading.Thread(target=run_b)
        with patch.object(runner, "_process_job_locked", side_effect=locked):
            thread_a.start()
            thread_b.start()
            thread_a.join(3)
            thread_b.join(3)

        self.assertFalse(thread_a.is_alive())
        self.assertFalse(thread_b.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(entered, ["worker-A"])

    def test_concurrent_acquire_lets_only_one_consumer_enter(self) -> None:
        job_id = self._new_job()
        first = self._enqueue(job_id)
        second = self._enqueue(job_id)
        cfg_a = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=5000)
        cfg_b = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=5000)
        entered: list[str] = []
        errors: list[BaseException] = []
        lock = threading.Lock()
        barrier = threading.Barrier(2)

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            with lock:
                entered.append(locked_cfg.consumer_name)
            time.sleep(0.2)

        def run(cfg: Config, message: StreamMessage) -> None:
            try:
                barrier.wait(3)
                with redirect_stdout(io.StringIO()):
                    runner.process_job(self.redis, cfg, None, "memory", message)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            threads = [
                threading.Thread(target=run, args=(cfg_a, first)),
                threading.Thread(target=run, args=(cfg_b, second)),
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(3)

        self.assertEqual(errors, [])
        self.assertEqual(len(entered), 1)
        self.assertEqual(sorted(self._pending_ids()), sorted([first.message_id, second.message_id]))
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_duplicate_submission_is_busy_while_the_first_message_runs(self) -> None:
        job_id = self._new_job()
        original = {"status": "queued", "sentinel": "keep"}
        self._hset_job(job_id, original)
        first = self._enqueue(job_id)
        second = self._enqueue(job_id)
        cfg_a = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=30000)
        cfg_b = self.cfg_with(consumer_name="worker-B", job_lease_ttl_ms=30000)
        entered: list[str] = []
        errors: list[BaseException] = []
        release = threading.Event()

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            entered.append(locked_message.message_id)
            token = redis.command("GET", job_lease_key(job_id))
            self.assertTrue(str(token).startswith("worker-A:"))
            if not release.wait(2):
                raise TimeoutError("holder was not released")

        def run_first() -> None:
            try:
                with redirect_stdout(io.StringIO()):
                    runner.process_job(self.redis, cfg_a, None, "memory", first)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)
            finally:
                release.set()

        thread = threading.Thread(target=run_first)
        with patch.object(runner, "_process_job_locked", side_effect=locked):
            thread.start()
            try:
                self._wait_until(lambda: bool(entered))
                buffer = io.StringIO()
                with redirect_stdout(buffer):
                    runner.process_job(self.redis, cfg_b, None, "memory", second)
                event = json.loads(buffer.getvalue().strip())
            finally:
                release.set()
                thread.join(3)

        self.assertFalse(thread.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(entered, [first.message_id])
        self.assertEqual(event["event"], "job_lease_busy")
        self.assertEqual(event["job_id"], job_id)
        self.assertEqual(event["consumer"], "worker-B")
        self.assertEqual(event["message_id"], second.message_id)
        self.assertEqual(event["source"], "new")
        self.assertIn(second.message_id, self._pending_ids())
        self.assertIn(first.message_id, self._pending_ids())
        self.assertEqual(self._job(job_id), original)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_lease_does_not_dedupe_duplicate_job_after_release(self) -> None:
        job_id = self._new_job()
        first = self._enqueue(job_id)
        second = self._enqueue(job_id)
        seen: list[str] = []

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            seen.append(locked_message.message_id)

        with patch.object(runner, "_process_job_locked", side_effect=locked):
            self._run(self.cfg, first)
            self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
            self._run(self.cfg, second)

        self.assertEqual(seen, [first.message_id, second.message_id])
        self.assertEqual(sorted(self._pending_ids()), sorted([first.message_id, second.message_id]))

    def test_completed_status_acks_without_rerun(self) -> None:
        self._assert_terminal_noop("completed")

    def test_failed_status_acks_without_rerun(self) -> None:
        self._assert_terminal_noop("failed")

    def test_dead_lettered_status_acks_without_rerun(self) -> None:
        self._assert_terminal_noop("dead_lettered")

    def test_terminal_ack_succeeds_for_non_owner_consumer(self) -> None:
        job_id = self._new_job()
        original = {"status": "completed", "sentinel": "keep"}
        self._hset_job(job_id, original)
        message = self._enqueue(job_id, consumer="worker-A")
        cfg = self.cfg_with(consumer_name="worker-B")

        self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._job(job_id), original)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_completed_job_stays_pending_while_a_foreign_lease_is_held(self) -> None:
        job_id = self._new_job()
        original = {"status": "completed", "sentinel": "keep", "output": "done"}
        self._hset_job(job_id, original)
        token = self._hold_lease(job_id, token="worker-crashed:still:1")
        message = self._enqueue(job_id, source="reclaimed")

        with patch.object(runner, "_process_job_locked", side_effect=AssertionError("pipeline ran")):
            text = self._run(self.cfg_with(consumer_name="worker-B"), message)

        self.assertEqual(json.loads(text.strip())["event"], "job_lease_busy")
        self.assertEqual(self._pending_ids(), [message.message_id])
        self.assertEqual(self._job(job_id), original)
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), token)

    def test_BUG_missing_job_hash_retry_creates_runnable_stub_current_behavior(self) -> None:
        # BUG: "job hash not found" is retried via schedule_retry, and set_status
        # HSETs a new job:{id} that has no title/text and status=retrying. The next
        # delivery no longer hits the missing-hash path and will run the pipeline
        # on that stub. Correct behaviour: do not materialize a runnable job from a
        # stream id whose hash was absent (leave it missing, or dead-letter without
        # a retryable status).
        job_id = self._new_job()
        cfg = self.cfg_with(max_retries=2, consumer_name="worker-A")
        message = self._enqueue(job_id, source="reclaimed")
        self.assertEqual(self._job(job_id), {})

        self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
        entries = self._stream_entries(cfg.stream_key)
        self.assertEqual(len(entries), 2)
        self.assertEqual(entries[1][1]["job_id"], job_id)
        self.assertEqual(entries[1][1]["retry_count"], "1")
        job = self._job(job_id)
        self.assertEqual(job["status"], "retrying")
        self.assertEqual(job["retry_count"], "1")
        self.assertEqual(job["last_error"], "job hash not found")
        self.assertEqual(job["requeue_source"], "reclaimed")
        self.assertEqual(job["claimed_by"], "worker-A")
        self.assertNotIn("title", job)
        self.assertNotIn("text", job)
        self.assertGreater(self._xlen(f"job:{job_id}:events"), 0)

    def test_missing_job_hash_dead_letters_when_retries_exhausted(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(max_retries=0, consumer_name="worker-A")
        message = self._enqueue(job_id, source="new")

        self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg.stream_key), 1)
        dead = self._stream_entries(cfg.dead_letter_stream)
        self.assertEqual(len(dead), 1)
        fields = dead[0][1]
        self.assertEqual(fields["job_id"], job_id)
        self.assertEqual(fields["retry_count"], "1")
        self.assertEqual(fields["error"], "job hash not found")
        self.assertEqual(fields["original_message_id"], message.message_id)
        self.assertEqual(fields["source"], "new")
        self.assertTrue(fields.get("timestamp"))
        job = self._job(job_id)
        self.assertEqual(job["status"], "dead_lettered")
        self.assertEqual(job["retry_count"], "1")
        self.assertEqual(job["error"], "job hash not found")
        self.assertEqual(job["dead_letter_stream"], cfg.dead_letter_stream)
        self.assertEqual(job["dead_letter_source"], "new")
        self.assertEqual(job["claimed_by"], "worker-A")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_retry_count_at_max_retries_moves_to_dead_letter(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(max_retries=2)
        message = self._enqueue(job_id, retry_count="2")

        self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg.stream_key), 1)
        dead = self._stream_entries(cfg.dead_letter_stream)
        self.assertEqual(dead[0][1]["retry_count"], "3")
        self.assertEqual(dead[0][1]["error"], "job hash not found")
        self.assertEqual(dead[0][1]["original_message_id"], message.message_id)
        self.assertEqual(self._job(job_id)["status"], "dead_lettered")
        self.assertEqual(self._job(job_id)["retry_count"], "3")

    def test_retry_count_below_max_requeues_incremented_count(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(max_retries=2, consumer_name="worker-A")
        message = self._enqueue(job_id, source="reclaimed", retry_count="1")

        self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
        retry = self._stream_entries(cfg.stream_key)[1][1]
        self.assertEqual(retry["job_id"], job_id)
        self.assertEqual(retry["retry_count"], "2")
        job = self._job(job_id)
        self.assertEqual(job["status"], "retrying")
        self.assertEqual(job["retry_count"], "2")
        self.assertEqual(job["last_error"], "job hash not found")
        self.assertEqual(job["requeue_source"], "reclaimed")
        self.assertNotIn(self._stream_entries(cfg.stream_key)[1][0], self._pending_ids())

    def test_non_numeric_retry_count_defaults_to_zero_and_requeues(self) -> None:
        job_id = self._new_job()
        cfg = self.cfg_with(max_retries=2)
        self._enqueue(job_id, retry_count="nope")

        self._run(cfg, self._stream_message_from_pending(job_id), retriever=None)

        job = self._job(job_id)
        self.assertEqual(job["status"], "retrying")
        self.assertEqual(job["retry_count"], "1")
        self.assertEqual(job["last_error"], "job hash not found")
        self.assertEqual(self._stream_entries(cfg.stream_key)[1][1]["retry_count"], "1")
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)

    def _stream_message_from_pending(self, job_id: str) -> StreamMessage:
        rows = self.pending_detail()
        self.assertEqual(len(rows), 1)
        message_id = str(rows[0][0])
        for entry_id, fields in self._stream_entries(self.cfg.stream_key):
            if entry_id == message_id:
                return StreamMessage(message_id=message_id, fields=fields, source="new")
        self.fail(f"stream entry {message_id} missing")

    def test_retrying_status_is_not_terminal(self) -> None:
        job_id = self._new_job()
        self._hset_job(
            job_id,
            {"status": "retrying", "sentinel": "keep", "title": "t", "text": "body"},
        )
        message = self._enqueue(job_id, retry_count="0")
        cfg = self.cfg_with(max_retries=3, enable_article_fetch=False, reddit_search_enabled=False)

        self._run(cfg, message, retriever=None)

        job = self._job(job_id)
        self.assertEqual(job["status"], "retrying")
        self.assertEqual(job["sentinel"], "keep")
        self.assertEqual(job["retry_count"], "1")
        self.assertIn("embedder", job["last_error"])
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(len(self._stream_entries(cfg.stream_key)), 2)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_terminal_status_match_ignores_case(self) -> None:
        # Terminal statuses are matched case-insensitively. A finished job is
        # acked and left unchanged.
        job_id = self._new_job()
        original = {"status": "Completed", "sentinel": "keep", "output": "done"}
        self._hset_job(job_id, dict(original))
        message = self._enqueue(job_id)
        cfg = self.cfg_with(max_retries=2, enable_article_fetch=False, reddit_search_enabled=False)

        self._run(cfg, message, retriever=None)

        job = self._job(job_id)
        self.assertEqual(job, original)
        self.assertNotIn("last_error", job)
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(len(self._stream_entries(cfg.stream_key)), 1)
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)

    def test_hgetall_error_is_retried_and_original_message_acked(self) -> None:
        job_id = self._new_job()
        message = self._enqueue(job_id)
        cfg = self.cfg_with(max_retries=2, consumer_name="worker-A")

        with patch.object(runner, "hgetall", side_effect=RuntimeError("redis read failed")):
            self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        job = self._job(job_id)
        self.assertEqual(job["status"], "retrying")
        self.assertEqual(job["retry_count"], "1")
        self.assertEqual(job["last_error"], "redis read failed")
        self.assertEqual(job["requeue_source"], "new")
        self.assertEqual(job["claimed_by"], "worker-A")
        self.assertEqual(self._stream_entries(cfg.stream_key)[1][1]["retry_count"], "1")
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_missing_job_id_is_acked_without_a_lease(self) -> None:
        # A field-less message is poison: XACK it, do not raise, and do not
        # create a lease or a job hash. The old path raised KeyError and left
        # the PEL entry for the next reclaim to crash on.
        self._ensure_group()
        message_id = self.add(kind="poison")
        self.deliver(self.cfg.consumer_name)
        message = StreamMessage(message_id=message_id, fields={"kind": "poison"}, source="new")

        text = self._run(self.cfg, message)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(self.cfg.dead_letter_stream), 0)
        self.assertEqual(self._xlen(self.cfg.stream_key), 1)
        event = _json_events(text)[0]
        self.assertEqual(event["event"], "job_poison_message")
        self.assertEqual(event["reason"], "missing_job_id")
        self.assertEqual(event["message_id"], message_id)

    def test_llm_client_init_error_is_retried_and_acked(self) -> None:
        # A non-terminal job records a client-construction failure on the retry
        # path and XACKs the original id. The exception must not escape, and
        # the lease is released.
        job_id = self._new_job()
        # The old bug raised before the hash was read. A queued hash is what
        # makes client construction the failure under test.
        self._hset_job(job_id, {"status": "queued", "title": "hello", "text": "body"})
        message = self._enqueue(job_id)
        cfg = self.cfg_with(job_lease_ttl_ms=5000, max_retries=2)

        with patch.object(runner, "build_llm_client", side_effect=RuntimeError("llm init failed")):
            self._run(cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        job = self._job(job_id)
        self.assertEqual(job["status"], "retrying")
        self.assertEqual(job["last_error"], "llm init failed")
        self.assertEqual(job["retry_count"], "1")
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
        self.assertEqual(self._stream_entries(cfg.stream_key)[1][1]["retry_count"], "1")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_BUG_terminal_job_is_acked_when_llm_client_construction_fails(self) -> None:
        """build_llm_client() runs before the terminal-status check and outside the try.

        Correct behaviour: a completed job is XACKed and left byte-for-byte
        unchanged even when the LLM client cannot be constructed. process_job
        must not raise, and the PEL entry must be gone.
        """
        job_id = self._new_job()
        original = {"status": "completed", "sentinel": "keep", "output": "done"}
        self._hset_job(job_id, original)
        message = self._enqueue(job_id)

        with patch.object(runner, "build_llm_client", side_effect=RuntimeError("llm init failed")):
            self._run(self.cfg, message, retriever=None)

        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._job(job_id), original)
        self.assertEqual(self._xlen(self.cfg.stream_key), 1)
        self.assertEqual(self._xlen(self.cfg.dead_letter_stream), 0)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_BUG_xack_error_on_terminal_job_does_not_demote_or_requeue(self) -> None:
        """XACK sits inside the same try as the terminal short-circuit.

        Correct behaviour: an already completed job stays completed when XACK
        raises. The generic except must not schedule_retry, must not HSET
        status=retrying, and must not XADD another stream entry. The same
        demotion exists on the success-path XACK (runner.py around the
        completed set_status) because that call shares the except.
        """
        job_id = self._new_job()
        original = {"status": "completed", "sentinel": "keep", "output": "done"}
        self._hset_job(job_id, original)
        message = self._enqueue(job_id)
        calls = {"n": 0}
        real_xack = runner.xack

        def flaky(redis, cfg, message_id):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("xack failed")
            return real_xack(redis, cfg, message_id)

        with patch.object(runner, "xack", side_effect=flaky):
            self._run(self.cfg, message, retriever=None)

        job = self._job(job_id)
        self.assertEqual(job.get("status"), "completed")
        self.assertEqual(job.get("sentinel"), "keep")
        self.assertEqual(job.get("output"), "done")
        self.assertNotIn("last_error", job)
        self.assertEqual(len(self._stream_entries(self.cfg.stream_key)), 1)
        self.assertEqual(self._xlen(self.cfg.dead_letter_stream), 0)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_e2e_mock_pipeline_second_run_is_acked_noop(self) -> None:
        job_id = self._new_job()
        self._hset_job(
            job_id,
            {
                "job_id": job_id,
                "title": "Lease idempotency headline",
                "text": "A short article body that stays on the local mock path.",
                "style": "sarcastic",
                "agent_mode": "mock",
                "enable_rag": "false",
                "enable_reddit": "false",
                "enable_exact_cache": "false",
                "enable_semantic_cache": "false",
                "generate_images": "false",
                "url": "",
            },
        )
        message = self._enqueue(job_id)
        cfg = self.cfg_with(
            llm_backend="mock",
            enable_article_fetch=False,
            reddit_search_enabled=False,
            mock_stage_sleep_ms=0,
            image_backend="prompt_only",
            image_real_call_budget=0,
            llm_real_call_budget=0,
            max_retries=2,
        )
        retriever = InMemoryRetriever([], HashEmbeddingProvider(cfg.embedding_dimensions))

        first_out = self._run(cfg, message, retriever)
        job = self._job(job_id)
        self.assertEqual(
            job.get("status"),
            "completed",
            msg=f"last_error={job.get('last_error')} error={job.get('error')} out={first_out[-1500:]}",
        )
        self.assertTrue(job.get("output"))
        self.assertEqual(job.get("claimed_by"), cfg.consumer_name)
        self.assertEqual(self._pending_ids(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(self._xlen(cfg.stream_key), 1)
        events_after_first = self._xlen(f"job:{job_id}:events")
        self.assertGreater(events_after_first, 0)

        second_out = self._run(cfg, message, retriever)

        self.assertEqual(second_out.strip(), "")
        self.assertEqual(self._job(job_id), job)
        self.assertEqual(self._xlen(f"job:{job_id}:events"), events_after_first)
        self.assertEqual(self._xlen(cfg.stream_key), 1)
        self.assertEqual(self._pending_ids(), [])
        self.assertEqual(self._xlen(cfg.dead_letter_stream), 0)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
