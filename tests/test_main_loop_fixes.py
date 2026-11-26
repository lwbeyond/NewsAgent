"""Loop isolation and Redis error recovery in worker.main.

Fakes and a patched time.sleep only. No Redis and no real delay.
"""
from __future__ import annotations

import io
import json
import unittest
from contextlib import ExitStack, redirect_stdout
from unittest.mock import patch

import worker.main as worker_main
from worker.config import Config
from worker.models import StreamMessage
from worker.queue.redis_stream import RedisConnectionError


class _Halt(BaseException):
    """Stops main() or run_message_loop without being caught as a message failure."""


class _RecordingRedis:
    def __init__(self) -> None:
        self.commands: list[tuple] = []

    def command(self, *args):
        self.commands.append(tuple(args))
        return []


def _events(text: str) -> list[dict]:
    events = []
    for line in text.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        events.append(json.loads(stripped))
    return events


class ClassifyRedisFailureTests(unittest.TestCase):
    def test_classify_redis_failure(self) -> None:
        connection = RedisConnectionError("redis_unavailable: 127.0.0.1:1: refused")
        self.assertEqual(worker_main.classify_redis_failure(connection), "connection")
        self.assertEqual(
            worker_main.classify_redis_failure(RedisConnectionError("NOGROUP sneaky")),
            "connection",
        )
        self.assertEqual(
            worker_main.classify_redis_failure(RuntimeError("NOGROUP No such key")),
            "nogroup",
        )
        self.assertEqual(worker_main.classify_redis_failure(RuntimeError("NOGROUP")), "nogroup")
        for message in (
            "WRONGTYPE Operation against a key holding the wrong kind of value",
            "LOADING Redis is loading the dataset in memory",
            "OOM command not allowed when used memory > 'maxmemory'",
            "BUSY Redis is busy running a script",
            "READONLY You can't write against a read only replica",
            "MISCONF Redis is configured to save RDB snapshots",
            "ERR unknown command",
            "  WRONGTYPE leading space",
        ):
            self.assertEqual(
                worker_main.classify_redis_failure(RuntimeError(message)),
                "redis",
                message,
            )
        self.assertEqual(worker_main.classify_redis_failure(TypeError("bad")), "fatal")
        self.assertEqual(worker_main.classify_redis_failure(KeyError("job_id")), "fatal")
        self.assertEqual(worker_main.classify_redis_failure(RuntimeError("boom lowercase")), "fatal")
        self.assertEqual(worker_main.classify_redis_failure(RuntimeError("")), "fatal")
        self.assertEqual(
            worker_main.classify_redis_failure(RuntimeError("WRONGTYPE BUSYGROUP happened to appear")),
            "redis",
        )


class _LoopHarness:
    def __init__(self) -> None:
        self.redis = _RecordingRedis()
        self.cfg = Config()
        self.sleeps: list[float] = []
        self.reads = 0

    def run(self, reclaim, process, read=None) -> str:
        buffer = io.StringIO()

        def track_read(redis, cfg):
            self.reads += 1
            if read is not None:
                return read(redis, cfg)
            raise _Halt()

        with ExitStack() as stack:
            stack.enter_context(redirect_stdout(buffer))
            stack.enter_context(patch.object(worker_main, "apply_runtime_overrides", lambda redis, base: base))
            stack.enter_context(patch.object(worker_main, "update_worker_runtime", lambda *args, **kwargs: None))
            stack.enter_context(patch.object(worker_main, "reclaim_pending", reclaim))
            stack.enter_context(patch.object(worker_main, "process_job", process))
            stack.enter_context(patch.object(worker_main, "read_one", track_read))
            stack.enter_context(patch.object(worker_main.time, "sleep", self.sleeps.append))
            try:
                worker_main.run_message_loop(self.redis, self.cfg, object(), "memory")
            except _Halt:
                pass
        return buffer.getvalue()


class ReclaimedBatchIsolationTests(unittest.TestCase):
    def test_reclaimed_batch_isolates_poison_message(self) -> None:
        messages = [
            StreamMessage(message_id="1-0", fields={"job_id": "a"}, source="reclaimed"),
            StreamMessage(message_id="2-0", fields={}, source="reclaimed"),
            StreamMessage(message_id="3-0", fields={"job_id": "c"}, source="reclaimed"),
        ]
        processed: list[str] = []
        claims = {"n": 0}

        def reclaim(redis, cfg):
            claims["n"] += 1
            if claims["n"] == 1:
                return list(messages)
            return []

        def process(**kwargs):
            message_id = kwargs["message"].message_id
            processed.append(message_id)
            if message_id == "2-0":
                raise RuntimeError("poison payload")

        harness = _LoopHarness()
        text = harness.run(reclaim, process)
        self.assertEqual(processed, ["1-0", "2-0", "3-0"])
        self.assertEqual(harness.reads, 1)
        self.assertEqual(harness.sleeps, [])
        self.assertEqual(harness.redis.commands, [])
        failed = [event for event in _events(text) if event["event"] == "worker_message_failed"]
        self.assertEqual(len(failed), 1)
        self.assertEqual(failed[0]["message_id"], "2-0")
        self.assertIn("poison payload", failed[0]["error"])

    def test_repeated_message_failures_back_off_without_acking(self) -> None:
        messages = [
            StreamMessage(message_id="4-0", fields={}, source="reclaimed"),
            StreamMessage(message_id="5-0", fields={}, source="reclaimed"),
            StreamMessage(message_id="6-0", fields={"job_id": "ok"}, source="reclaimed"),
        ]
        processed: list[str] = []

        def reclaim(redis, cfg):
            return list(messages)

        def process(**kwargs):
            message_id = kwargs["message"].message_id
            processed.append(message_id)
            if message_id != "6-0":
                raise KeyError(message_id)

        harness = _LoopHarness()
        text = harness.run(reclaim, process)
        self.assertEqual(processed, ["4-0", "5-0", "6-0"])
        self.assertEqual(
            harness.sleeps,
            [worker_main._MESSAGE_FAILURE_BACKOFF_SECONDS * 2],
        )
        self.assertLessEqual(max(harness.sleeps), 0.3)
        self.assertEqual(harness.redis.commands, [])
        failed_ids = [event["message_id"] for event in _events(text) if event["event"] == "worker_message_failed"]
        self.assertEqual(failed_ids, ["4-0", "5-0"])

        capped: list[float] = []
        with patch.object(worker_main.time, "sleep", capped.append):
            worker_main._backoff_after_message_failure(1)
            worker_main._backoff_after_message_failure(1000)
        self.assertEqual(capped, [worker_main._MESSAGE_FAILURE_BACKOFF_MAX_SECONDS])

    def test_keyboard_interrupt_and_system_exit_propagate(self) -> None:
        messages = [
            StreamMessage(message_id="1-0", fields={}, source="reclaimed"),
            StreamMessage(message_id="2-0", fields={}, source="reclaimed"),
            StreamMessage(message_id="3-0", fields={}, source="reclaimed"),
        ]
        for exc_type in (KeyboardInterrupt, SystemExit):
            processed: list[str] = []

            def reclaim(redis, cfg, _messages=messages):
                return list(_messages)

            def process(**kwargs):
                processed.append(kwargs["message"].message_id)
                if kwargs["message"].message_id == "2-0":
                    raise exc_type()

            def read(redis, cfg):
                raise AssertionError("read_one should not run")

            harness = _LoopHarness()
            with self.assertRaises(exc_type):
                harness.run(reclaim, process, read)
            self.assertEqual(processed, ["1-0", "2-0"])
            self.assertEqual(harness.reads, 0)


class MainRedisRecoveryTests(unittest.TestCase):
    def _run_main(self, ensure, loop) -> tuple[str, list[float]]:
        sleeps: list[float] = []
        buffer = io.StringIO()

        def client(addr, timeout=10.0):
            return _RecordingRedis()

        with ExitStack() as stack:
            stack.enter_context(redirect_stdout(buffer))
            stack.enter_context(patch.object(worker_main, "load_config", lambda: Config(redis_addr="127.0.0.1:1")))
            stack.enter_context(patch.object(worker_main, "build_retriever", lambda cfg: (object(), "memory")))
            stack.enter_context(patch.object(worker_main, "ensure_group", ensure))
            stack.enter_context(patch.object(worker_main, "apply_runtime_overrides", lambda redis, base: base))
            stack.enter_context(patch.object(worker_main, "update_worker_runtime", lambda *args, **kwargs: None))
            stack.enter_context(patch.object(worker_main, "run_message_loop", loop))
            stack.enter_context(patch.object(worker_main, "RedisClient", client))
            stack.enter_context(patch.object(worker_main.time, "sleep", sleeps.append))
            try:
                worker_main.main()
            except _Halt:
                pass
        return buffer.getvalue(), sleeps

    def test_main_recovers_from_nogroup_and_backs_off_redis_errors(self) -> None:
        state = {"ensure": 0, "loop": 0}

        def ensure_group(redis, cfg):
            state["ensure"] += 1

        def nogroup_then_stop(redis, base_cfg, retriever, backend):
            state["loop"] += 1
            if state["loop"] == 1:
                raise RuntimeError("NOGROUP No such key 'jobs' or consumer group 'ai_workers'")
            raise _Halt()

        text, sleeps = self._run_main(ensure_group, nogroup_then_stop)
        self.assertEqual(state["loop"], 2)
        self.assertGreaterEqual(state["ensure"], 2)
        self.assertEqual(sleeps, [])
        self.assertFalse(any(event["event"] == "worker_redis_error" for event in _events(text)))
        self.assertEqual(sum(event["event"] == "worker_started" for event in _events(text)), 1)

        state = {"loop": 0}

        def ensure(redis, cfg):
            return None

        def loop(redis, base_cfg, retriever, backend):
            state["loop"] += 1
            if state["loop"] <= 5:
                raise RuntimeError("WRONGTYPE Operation against a key holding the wrong kind of value")
            if state["loop"] == 6:
                return None
            if state["loop"] == 7:
                raise RuntimeError("LOADING Redis is loading the dataset in memory")
            raise _Halt()

        text, sleeps = self._run_main(ensure, loop)
        self.assertEqual(sleeps, [5, 10, 20, 30, 30, 5])
        errors = [event for event in _events(text) if event["event"] == "worker_redis_error"]
        self.assertEqual(len(errors), 6)
        self.assertTrue(all(item["error"].split(" ", 1)[0] in {"WRONGTYPE", "LOADING"} for item in errors))
        self.assertEqual([item["retry_in_seconds"] for item in errors], [5, 10, 20, 30, 30, 5])

        def explode(redis, base_cfg, retriever, backend):
            raise TypeError("not a redis reply")

        with self.assertRaises(TypeError):
            self._run_main(ensure, explode)

        def plain(redis, base_cfg, retriever, backend):
            raise RuntimeError("boom lowercase")

        with self.assertRaisesRegex(RuntimeError, "boom lowercase"):
            self._run_main(ensure, plain)

        calls = {"n": 0}

        def connection_then_stop(redis, base_cfg, retriever, backend):
            calls["n"] += 1
            if calls["n"] == 1:
                raise RedisConnectionError("redis_unavailable: 127.0.0.1:1: refused")
            raise _Halt()

        text, sleeps = self._run_main(ensure, connection_then_stop)
        self.assertEqual(sleeps, [worker_main.REDIS_RECONNECT_DELAY_SECONDS])
        waiting = [event for event in _events(text) if event["event"] == "worker_waiting_for_redis"]
        self.assertEqual(len(waiting), 1)
        self.assertIn("redis_unavailable", waiting[0]["error"])
