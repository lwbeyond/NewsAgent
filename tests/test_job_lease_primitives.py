"""Boundary tests for the Redis job lease primitives.

Covers acquire_job_lease, release_job_lease, job_lease_key, and
build_job_lease_token. Real Redis cases use RedisTestCase. Command shape and
reply parsing use FakeRedis and never open a socket.
"""

from __future__ import annotations

import inspect
import threading
import time
import unittest
from unittest.mock import patch

from tests.redis_test_support import REDIS_ADDR, RedisTestCase
from worker.config import Config, load_config
from worker.models import StreamMessage
from worker.pipeline import runner
from worker.queue import redis_stream
from worker.queue.redis_stream import (
    RedisClient,
    RedisConnectionError,
    acquire_job_lease,
    job_lease_key,
    release_job_lease,
)

# Correct renewal is compare-and-PEXPIRE. SET XX PX is intentionally not this:
# XX ignores the token and overwrites the value.
_RENEW_IF_HOLDER = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then "
    "return redis.call('PEXPIRE', KEYS[1], ARGV[2]) else return 0 end"
)
_RELEASE_SCRIPT = (
    "if redis.call('GET', KEYS[1]) == ARGV[1] then "
    "return redis.call('DEL', KEYS[1]) else return 0 end"
)


class FakeRedis:
    """Records RESP commands and returns a scripted reply. No socket."""

    def __init__(self, result: object = "OK") -> None:
        self.commands: list[tuple[str, ...]] = []
        self.result = result

    def command(self, *args: str) -> object:
        self.commands.append(tuple(args))
        return self.result


def _defined_names(module: object) -> list[str]:
    return sorted(
        name
        for name, obj in inspect.getmembers(module, inspect.isfunction)
        if getattr(obj, "__module__", None) == getattr(module, "__name__", None)
    )


class JobLeaseFakeRedisTests(unittest.TestCase):
    def test_job_lease_key_is_job_id_lease_string(self) -> None:
        self.assertEqual(job_lease_key("job-1"), "lease:job:job-1")
        self.assertEqual(job_lease_key(""), "lease:job:")
        self.assertEqual(job_lease_key("a:b c/中"), "lease:job:a:b c/中")
        self.assertNotEqual(job_lease_key("a"), job_lease_key("b"))

    def test_acquire_command_is_set_nx_px_with_ttl_string(self) -> None:
        redis = FakeRedis(result="OK")
        cfg = Config(job_lease_ttl_ms=900000)
        self.assertIs(acquire_job_lease(redis, cfg, "job-1", "worker-1:1-0"), True)
        self.assertEqual(
            redis.commands,
            [("SET", "lease:job:job-1", "worker-1:1-0", "NX", "PX", "900000")],
        )
        for part in redis.commands[0]:
            self.assertIsInstance(part, str)
        self.assertNotIn("XX", redis.commands[0])
        self.assertNotIn("EX", redis.commands[0])

        huge = FakeRedis(result="OK")
        acquire_job_lease(huge, Config(job_lease_ttl_ms=2**31), "job-1", "t")
        self.assertEqual(huge.commands[0][5], str(2**31))
        self.assertIsInstance(huge.commands[0][5], str)

        below_floor = FakeRedis(result="OK")
        acquire_job_lease(below_floor, Config(job_lease_ttl_ms=250), "job/1 中", "t")
        self.assertEqual(
            below_floor.commands[0],
            ("SET", "lease:job:job/1 中", "t", "NX", "PX", "250"),
        )

    def test_acquire_is_true_only_for_exact_ok_reply(self) -> None:
        cfg = Config(job_lease_ttl_ms=1000)
        cases = [("OK", True), (None, False), ("ok", False), (1, False), ("", False), (0, False)]
        for reply, expected in cases:
            with self.subTest(reply=reply):
                redis = FakeRedis(result=reply)
                self.assertIs(acquire_job_lease(redis, cfg, "job-1", "t"), expected)

    def test_release_command_is_eval_with_numkeys_one(self) -> None:
        token = '"); return 1; --'
        redis = FakeRedis(result=1)
        self.assertIs(release_job_lease(redis, "job-1", token), True)
        self.assertEqual(len(redis.commands), 1)
        command = redis.commands[0]
        self.assertEqual(
            command,
            ("EVAL", _RELEASE_SCRIPT, "1", "lease:job:job-1", token),
        )
        for part in command:
            self.assertIsInstance(part, str)
        self.assertEqual(command[2], "1")
        self.assertNotIn(token, command[1])
        self.assertIn("redis.call('GET', KEYS[1]) == ARGV[1]", command[1])
        self.assertIn("redis.call('DEL', KEYS[1])", command[1])

    def test_release_parses_none_zero_one_and_string_one(self) -> None:
        # int(result or 0) == 1. None and 0 are misses; 1 and the bulk string "1" are hits.
        cases = [(None, False), (0, False), (1, True), ("1", True), ("0", False), (2, False)]
        for reply, expected in cases:
            with self.subTest(reply=reply):
                redis = FakeRedis(result=reply)
                self.assertIs(release_job_lease(redis, "job-1", "tok"), expected)
                self.assertEqual(redis.commands[0][0], "EVAL")

    def test_redis_stream_exposes_no_renew_or_extend_function(self) -> None:
        names = _defined_names(redis_stream)
        lease_names = [name for name in names if "lease" in name]
        self.assertEqual(
            lease_names,
            ["acquire_job_lease", "job_lease_key", "release_job_lease", "renew_job_lease"],
        )
        for name in names:
            if name == "renew_job_lease":
                continue
            lowered = name.lower()
            self.assertNotIn("renew", lowered)
            self.assertNotIn("extend", lowered)
            self.assertNotIn("refresh", lowered)
            self.assertNotIn("heartbeat", lowered)
        acquire_source = inspect.getsource(acquire_job_lease)
        release_source = inspect.getsource(release_job_lease)
        renew_source = inspect.getsource(redis_stream.renew_job_lease)
        self.assertIn('"NX"', acquire_source)
        self.assertNotIn("XX", acquire_source)
        self.assertNotIn("PEXPIRE", acquire_source)
        self.assertNotIn("PEXPIRE", release_source)
        self.assertIn("PEXPIRE", renew_source)
        self.assertNotIn("XX", renew_source)
        self.assertEqual(
            list(inspect.signature(redis_stream.renew_job_lease).parameters),
            ["redis", "cfg", "job_id", "token"],
        )
        self.assertEqual(
            list(inspect.signature(acquire_job_lease).parameters),
            ["redis", "cfg", "job_id", "token"],
        )
        # Release cannot extend a TTL: it never receives one.
        self.assertEqual(
            list(inspect.signature(release_job_lease).parameters),
            ["redis", "job_id", "token"],
        )

    def test_process_job_renews_the_lease_until_release(self) -> None:
        source = inspect.getsource(runner.process_job)
        heartbeat = inspect.getsource(runner._renew_lease_until_stopped)
        self.assertIn("acquire_job_lease", source)
        self.assertIn("release_job_lease", source)
        self.assertIn("_renew_lease_until_stopped", source)
        self.assertIn("renew_job_lease", heartbeat)
        self.assertNotIn("PEXPIRE", source)
        self.assertNotIn("XX", heartbeat)
        runner_names = _defined_names(runner)
        for name in runner_names:
            if "renew" in name.lower():
                continue
            lowered = name.lower()
            self.assertNotIn("extend", lowered)

    def test_token_format_is_consumer_message_id_time_ns(self) -> None:
        source = inspect.getsource(runner.build_job_lease_token)
        self.assertIn("time.time_ns()", source)
        cfg = Config(consumer_name="worker-2")
        message = StreamMessage(message_id="1711111111111-0", fields={"job_id": "j"}, source="new")
        with patch("worker.pipeline.runner.time") as frozen:
            frozen.time_ns.return_value = 42
            token = runner.build_job_lease_token(cfg, message)
        self.assertEqual(token, "worker-2:1711111111111-0:42")
        self.assertNotIn("j", token.split(":"))

        with patch("worker.pipeline.runner.time") as frozen:
            frozen.time_ns.return_value = 42
            colon_consumer = runner.build_job_lease_token(
                Config(consumer_name="worker:2"),
                message,
            )
            empty = runner.build_job_lease_token(
                Config(consumer_name=""),
                StreamMessage(message_id="", fields={}, source="new"),
            )
        # Raw join, no escaping. A colon in the consumer makes split(":") ambiguous.
        self.assertEqual(colon_consumer, "worker:2:1711111111111-0:42")
        self.assertEqual(len(colon_consumer.split(":")), 4)
        self.assertEqual(empty, "::42")

    def test_frozen_clock_repeats_token_for_same_consumer_and_message(self) -> None:
        # Low severity: uniqueness is only time_ns. A repeated nanosecond makes
        # the same consumer+message produce one token, so compare-and-delete
        # cannot tell the two holders apart.
        cfg = Config(consumer_name="worker-1")
        message = StreamMessage(message_id="10-0", fields={"job_id": "job-9"}, source="reclaimed")
        with patch("worker.pipeline.runner.time") as frozen:
            frozen.time_ns.return_value = 123456789
            first = runner.build_job_lease_token(cfg, message)
            second = runner.build_job_lease_token(cfg, message)
        self.assertEqual(first, second)
        self.assertEqual(first, "worker-1:10-0:123456789")

    def test_frozen_clock_changes_token_when_consumer_or_message_changes(self) -> None:
        message_a = StreamMessage(message_id="10-0", fields={}, source="new")
        message_b = StreamMessage(message_id="10-1", fields={}, source="new")
        with patch("worker.pipeline.runner.time") as frozen:
            frozen.time_ns.return_value = 7
            holder = runner.build_job_lease_token(Config(consumer_name="worker-1"), message_a)
            other_consumer = runner.build_job_lease_token(Config(consumer_name="worker-2"), message_a)
            other_message = runner.build_job_lease_token(Config(consumer_name="worker-1"), message_b)
        self.assertNotEqual(holder, other_consumer)
        self.assertNotEqual(holder, other_message)
        self.assertEqual(other_consumer, "worker-2:10-0:7")
        self.assertEqual(other_message, "worker-1:10-1:7")

    def test_token_follows_clock_backwards(self) -> None:
        cfg = Config(consumer_name="worker-1")
        message = StreamMessage(message_id="10-0", fields={}, source="new")
        with patch("worker.pipeline.runner.time") as frozen:
            frozen.time_ns.side_effect = [5_000, 4_000, -1]
            later = runner.build_job_lease_token(cfg, message)
            earlier = runner.build_job_lease_token(cfg, message)
            negative = runner.build_job_lease_token(cfg, message)
        self.assertEqual(later, "worker-1:10-0:5000")
        self.assertEqual(earlier, "worker-1:10-0:4000")
        self.assertEqual(negative, "worker-1:10-0:-1")
        self.assertGreater(int(later.rsplit(":", 1)[1]), int(earlier.rsplit(":", 1)[1]))

    def test_load_config_clamps_lease_ttl_direct_config_does_not(self) -> None:
        for raw in ("0", "-50", "250", "999"):
            with self.subTest(raw=raw):
                with patch.dict("os.environ", {"JOB_LEASE_TTL_MS": raw}, clear=True):
                    self.assertEqual(load_config().job_lease_ttl_ms, 1000)
        with patch.dict("os.environ", {"JOB_LEASE_TTL_MS": "1000"}, clear=True):
            self.assertEqual(load_config().job_lease_ttl_ms, 1000)
        with patch.dict("os.environ", {"JOB_LEASE_TTL_MS": "1001"}, clear=True):
            self.assertEqual(load_config().job_lease_ttl_ms, 1001)
        self.assertEqual(Config(job_lease_ttl_ms=250).job_lease_ttl_ms, 250)
        self.assertEqual(Config(job_lease_ttl_ms=0).job_lease_ttl_ms, 0)
        self.assertEqual(Config(job_lease_ttl_ms=-5).job_lease_ttl_ms, -5)

    def test_BUG_lease_ttl_floor_can_be_shorter_than_one_llm_call_current_behavior(self) -> None:
        # BUG: a legal JOB_LEASE_TTL_MS of 1000ms is far below LLM_TIMEOUT_MS.
        # The lease is not renewed while process_job runs, so the configured
        # floor does not cover a single model call. Expected: the floor is at
        # least the worst-case critical section, or the holder refreshes the TTL.
        with patch.dict(
            "os.environ",
            {"JOB_LEASE_TTL_MS": "1000", "LLM_TIMEOUT_MS": "60000"},
            clear=True,
        ):
            cfg = load_config()
        self.assertEqual(cfg.job_lease_ttl_ms, 1000)
        self.assertEqual(cfg.llm_timeout_ms, 60000)
        self.assertLess(cfg.job_lease_ttl_ms, cfg.llm_timeout_ms)


class JobLeasePrimitiveTests(RedisTestCase):
    def _get(self, job_id: str) -> object:
        return self.redis.command("GET", job_lease_key(job_id))

    def _pttl(self, job_id: str) -> int:
        value = self.redis.command("PTTL", job_lease_key(job_id))
        self.assertIsInstance(value, int)
        return int(value)

    def _wait_until_absent(self, job_id: str, timeout: float = 1.2) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._get(job_id) is None:
                return
            time.sleep(0.02)
        self.fail(f"lease for {job_id} still present after {timeout:.1f}s")

    def _assert_runtime_error(self, ttl_ms: int, snippet: str) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=ttl_ms)
        with self.assertRaises(RuntimeError) as caught:
            acquire_job_lease(self.redis, cfg, job_id, "x")
        self.assertNotIsInstance(caught.exception, RedisConnectionError)
        self.assertIn(snippet, str(caught.exception).lower())
        self.assertIsNone(self._get(job_id))

    def _roundtrip(self, token: str) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, token), True)
        self.assertEqual(self._get(job_id), token)
        self.assertIsInstance(self._get(job_id), str)
        self.assertIs(release_job_lease(self.redis, job_id, token + "x"), False)
        self.assertEqual(self._get(job_id), token)
        self.assertIs(release_job_lease(self.redis, job_id, token), True)
        self.assertIsNone(self._get(job_id))
        self.assertIs(release_job_lease(self.redis, job_id, token), False)

    def test_first_acquire_wins_second_token_loses(self) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "holder"), True)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "other"), False)
        self.assertEqual(self._get(job_id), "holder")
        raw = self.redis.command("SET", job_lease_key(job_id), "other", "NX", "PX", "8000")
        self.assertIsNone(raw)
        self.assertEqual(self._get(job_id), "holder")

    def test_same_token_is_not_reentrant_and_does_not_refresh_ttl(self) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        token = "same-token"
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, token), True)
        self.redis.command("PEXPIRE", job_lease_key(job_id), "900")
        before = self._pttl(job_id)
        self.assertLessEqual(before, 900)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, token), False)
        after = self._pttl(job_id)
        self.assertGreater(after, 0)
        self.assertLessEqual(after, before)
        self.assertLess(after, 8000)
        self.assertEqual(self._get(job_id), token)

    def test_stored_value_matches_token_and_pttl_is_within_ttl(self) -> None:
        job_id = self.new_job_id()
        ttl = 8000
        token = "worker-A:42-0:7"
        cfg = self.cfg_with(job_lease_ttl_ms=ttl)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, token), True)
        self.assertEqual(job_lease_key(job_id), f"lease:job:{job_id}")
        self.assertEqual(self._get(job_id), token)
        pttl = self._pttl(job_id)
        self.assertGreater(pttl, 0)
        self.assertLessEqual(pttl, ttl)
        self.assertGreater(pttl, ttl - 3000)

    def test_direct_config_below_load_config_floor_still_sets_px(self) -> None:
        job_id = self.new_job_id()
        ttl = 800
        cfg = self.cfg_with(job_lease_ttl_ms=ttl)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "short"), True)
        pttl = self._pttl(job_id)
        self.assertGreater(pttl, 0)
        self.assertLessEqual(pttl, ttl)

    def test_different_jobs_are_independent(self) -> None:
        first = self.new_job_id()
        second = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, first, "a"), True)
        self.assertIs(acquire_job_lease(self.redis, cfg, second, "b"), True)
        self.assertIs(release_job_lease(self.redis, first, "a"), True)
        self.assertIsNone(self._get(first))
        self.assertEqual(self._get(second), "b")
        self.assertIs(acquire_job_lease(self.redis, cfg, first, "a2"), True)
        self.assertEqual(self._get(second), "b")
        self.assertIs(release_job_lease(self.redis, second, "a2"), False)
        self.assertEqual(self._get(second), "b")

    def test_release_matching_token_deletes_and_second_release_is_false(self) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "holder"), True)
        self.assertIs(release_job_lease(self.redis, job_id, "holder"), True)
        self.assertIsNone(self._get(job_id))
        self.assertEqual(self._pttl(job_id), -2)
        self.assertIs(release_job_lease(self.redis, job_id, "holder"), False)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "holder"), True)

    def test_release_wrong_token_leaves_value_and_ttl(self) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "holder"), True)
        self.redis.command("PEXPIRE", job_lease_key(job_id), "2000")
        before = self._pttl(job_id)
        self.assertIs(release_job_lease(self.redis, job_id, "intruder"), False)
        self.assertIs(release_job_lease(self.redis, job_id, "holde"), False)
        self.assertIs(release_job_lease(self.redis, job_id, "holder "), False)
        after = self._pttl(job_id)
        self.assertGreater(after, 0)
        self.assertLessEqual(after, before)
        self.assertEqual(self._get(job_id), "holder")

    def test_release_absent_key_is_false(self) -> None:
        job_id = self.new_job_id()
        self.assertIsNone(self._get(job_id))
        self.assertIs(release_job_lease(self.redis, job_id, "nobody"), False)
        self.assertIs(release_job_lease(self.redis, job_id, ""), False)
        self.assertIsNone(self._get(job_id))

    def test_empty_string_token_roundtrip_and_mismatch(self) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, ""), True)
        self.assertEqual(self._get(job_id), "")
        self.assertIsNotNone(self._get(job_id))
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, ""), False)
        self.assertIs(release_job_lease(self.redis, job_id, " "), False)
        self.assertEqual(self._get(job_id), "")
        self.assertIs(release_job_lease(self.redis, job_id, ""), True)
        self.assertIsNone(self._get(job_id))

    def test_token_with_quotes_backslashes_and_newlines_roundtrip(self) -> None:
        self._roundtrip('say "hello" it\'s \\ a \n line \t tab')
        self._roundtrip('"')
        self._roundtrip("'")
        self._roundtrip("   ")

    def test_unicode_token_roundtrip_and_not_normalized(self) -> None:
        self._roundtrip("工人-α-🔒")
        nfc = "é"
        nfd = "e\u0301"
        self.assertNotEqual(nfc, nfd)
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, nfc), True)
        self.assertEqual(self._get(job_id), nfc)
        self.assertIs(release_job_lease(self.redis, job_id, nfd), False)
        self.assertEqual(self._get(job_id), nfc)
        self.assertIs(release_job_lease(self.redis, job_id, nfc), True)

    def test_nul_token_roundtrip(self) -> None:
        self._roundtrip("a\x00b\x00")

    def test_crlf_token_roundtrip(self) -> None:
        self._roundtrip("a\r\nb\r\n")

    def test_ten_kilobyte_token_roundtrip(self) -> None:
        self._roundtrip("K" * 10_000)

    def test_lua_falsy_and_numeric_lookalike_tokens_are_not_coerced(self) -> None:
        for token in ("0", "1", "false", "nil", "0123"):
            with self.subTest(token=token):
                self._roundtrip(token)
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "0123"), True)
        self.assertIs(release_job_lease(self.redis, job_id, "123"), False)
        self.assertIs(release_job_lease(self.redis, job_id, "00"), False)
        self.assertEqual(self._get(job_id), "0123")
        self.assertIs(release_job_lease(self.redis, job_id, "0123"), True)

    def test_lease_key_does_not_clobber_job_hash(self) -> None:
        job_id = self.new_job_id()
        hash_key = f"job:{job_id}"
        self._extra_keys.append(hash_key)
        self.redis.command("HSET", hash_key, "status", "running")
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "holder"), True)
        self.assertEqual(self.redis.command("HGET", hash_key, "status"), "running")
        self.assertEqual(self.redis.command("TYPE", job_lease_key(job_id)), "string")
        self.assertEqual(self.redis.command("TYPE", hash_key), "hash")
        self.assertIs(release_job_lease(self.redis, job_id, "holder"), True)
        self.assertEqual(self.redis.command("HGET", hash_key, "status"), "running")
        self.assertIsNone(self._get(job_id))

    def test_long_and_decorated_job_id_is_preserved_in_the_key(self) -> None:
        job_id = f"test-{self.run_id}-" + ("j" * 512) + " /中"
        self._extra_keys.append(job_lease_key(job_id))
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "holder"), True)
        self.assertEqual(self._get(job_id), "holder")
        self.assertEqual(self.redis.command("EXISTS", job_lease_key(job_id)), 1)
        self.assertIs(release_job_lease(self.redis, job_id, "holder"), True)

    def test_short_ttl_renewal_keeps_the_holder_until_release(self) -> None:
        # A token-checked renewal keeps the holder's key alive until release,
        # and a second acquire stays False. The old PX-only lease let the
        # second worker in as soon as the TTL elapsed.
        job_id = self.new_job_id()
        ttl_ms = 250
        holder_cfg = self.cfg_with(job_lease_ttl_ms=ttl_ms)
        holder = "worker-A:token"
        self.assertIs(acquire_job_lease(self.redis, holder_cfg, job_id, holder), True)
        self.assertGreater(self._pttl(job_id), 0)
        self.assertLessEqual(self._pttl(job_id), ttl_ms)
        deadline = time.monotonic() + 0.8
        while time.monotonic() < deadline:
            self.assertIs(redis_stream.renew_job_lease(self.redis, holder_cfg, job_id, holder), True)
            self.assertIs(redis_stream.renew_job_lease(self.redis, holder_cfg, job_id, "stale"), False)
            self.assertEqual(self._get(job_id), holder)
            time.sleep(ttl_ms / 3000.0)
        intruder = "worker-B:token"
        intruder_cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, intruder_cfg, job_id, intruder), False)
        self.assertEqual(self._get(job_id), holder)
        self.assertIs(release_job_lease(self.redis, job_id, intruder), False)
        self.assertIs(release_job_lease(self.redis, job_id, holder), True)
        self.assertIsNone(self._get(job_id))

    def test_simulated_compare_and_pexpire_rejects_stale_token(self) -> None:
        """A correct renewal: PEXPIRE only when the stored token matches."""
        job_id = self.new_job_id()
        key = job_lease_key(job_id)
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        token = "holder"
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, token), True)
        self.redis.command("PEXPIRE", key, "700")

        renewed = self.redis.command("EVAL", _RENEW_IF_HOLDER, "1", key, token, "8000")
        self.assertEqual(int(renewed), 1)
        self.assertGreater(self._pttl(job_id), 3000)
        self.assertLessEqual(self._pttl(job_id), 8000)
        self.assertEqual(self._get(job_id), token)

        before = self._pttl(job_id)
        stale = self.redis.command("EVAL", _RENEW_IF_HOLDER, "1", key, "stale", "8000")
        self.assertEqual(int(stale), 0)
        after = self._pttl(job_id)
        self.assertLessEqual(after, before)
        self.assertGreater(after, 0)
        self.assertEqual(self._get(job_id), token)

        missing_id = self.new_job_id()
        missed = self.redis.command(
            "EVAL",
            _RENEW_IF_HOLDER,
            "1",
            job_lease_key(missing_id),
            token,
            "8000",
        )
        self.assertEqual(int(missed), 0)
        self.assertIsNone(self._get(missing_id))

    def test_simulated_set_xx_px_renews_without_token_check(self) -> None:
        """SET XX PX refreshes any live key and replaces the value.

        A stale token can steal the lease this way. Renewal must not use XX.
        """
        job_id = self.new_job_id()
        key = job_lease_key(job_id)
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "holder"), True)
        self.redis.command("PEXPIRE", key, "500")
        stolen = self.redis.command("SET", key, "stale", "XX", "PX", "8000")
        self.assertEqual(stolen, "OK")
        self.assertEqual(self._get(job_id), "stale")
        self.assertGreater(self._pttl(job_id), 3000)

        missing = job_lease_key(self.new_job_id())
        self.assertIsNone(self.redis.command("SET", missing, "stale", "XX", "PX", "8000"))
        self.assertIsNone(self.redis.command("GET", missing))

    def test_ttl_of_one_millisecond_is_accepted(self) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=1)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "blink"), True)
        pttl = self._pttl(job_id)
        self.assertIn(pttl, (-2, 0, 1))
        self._wait_until_absent(job_id, timeout=1.0)
        self.assertIs(
            acquire_job_lease(self.redis, self.cfg_with(job_lease_ttl_ms=5000), job_id, "after"),
            True,
        )
        self.assertEqual(self._get(job_id), "after")

    def test_ttl_zero_and_negative_raise_invalid_expire_time(self) -> None:
        for ttl in (0, -1, -1000, -(2**63)):
            with self.subTest(ttl=ttl):
                self._assert_runtime_error(ttl, "invalid expire time")

    def test_ttl_2_pow_31_and_2_pow_53_are_honored(self) -> None:
        for ttl in (2**31, 2**53):
            with self.subTest(ttl=ttl):
                job_id = self.new_job_id()
                cfg = self.cfg_with(job_lease_ttl_ms=ttl)
                self.assertIs(acquire_job_lease(self.redis, cfg, job_id, "long"), True)
                pttl = self._pttl(job_id)
                self.assertGreater(pttl, ttl - 60_000)
                self.assertLessEqual(pttl, ttl)
                self.assertEqual(self._get(job_id), "long")

    def test_ttl_above_signed_64_bit_overflows(self) -> None:
        for ttl in (2**63, 2**63 + 5, 2**64, -(2**63) - 1):
            with self.subTest(ttl=ttl):
                self._assert_runtime_error(ttl, "out of range")

    def test_sixteen_threads_one_acquire_losers_cannot_release(self) -> None:
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=20_000)
        tokens = [f"racer-{index}" for index in range(16)]
        results: list[bool | None] = [None] * 16
        errors: list[BaseException] = []
        error_lock = threading.Lock()
        barrier = threading.Barrier(16)

        def attempt(index: int) -> None:
            client = RedisClient(REDIS_ADDR, timeout=5.0)
            try:
                barrier.wait(timeout=5)
                results[index] = acquire_job_lease(client, cfg, job_id, tokens[index])
            except Exception as exc:
                with error_lock:
                    errors.append(exc)

        threads = [threading.Thread(target=attempt, args=(index,)) for index in range(16)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertEqual(sum(1 for ok in results if ok is True), 1)
        self.assertEqual(sum(1 for ok in results if ok is False), 15)
        winner = tokens[results.index(True)]
        self.assertEqual(self._get(job_id), winner)
        pttl = self._pttl(job_id)
        self.assertGreater(pttl, 0)
        self.assertLessEqual(pttl, 20_000)
        for token in tokens:
            if token == winner:
                continue
            self.assertIs(release_job_lease(self.redis, job_id, token), False)
        self.assertEqual(self._get(job_id), winner)
        self.assertIs(release_job_lease(self.redis, job_id, winner), True)
        self.assertIsNone(self._get(job_id))

    def test_concurrent_release_of_same_token_deletes_once(self) -> None:
        job_id = self.new_job_id()
        token = "shared-holder"
        cfg = self.cfg_with(job_lease_ttl_ms=20_000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, token), True)
        width = 8
        results: list[bool | None] = [None] * width
        errors: list[BaseException] = []
        error_lock = threading.Lock()
        barrier = threading.Barrier(width)

        def attempt(index: int) -> None:
            client = RedisClient(REDIS_ADDR, timeout=5.0)
            try:
                barrier.wait(timeout=5)
                results[index] = release_job_lease(client, job_id, token)
            except Exception as exc:
                with error_lock:
                    errors.append(exc)

        threads = [threading.Thread(target=attempt, args=(index,)) for index in range(width)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertEqual(sum(1 for ok in results if ok is True), 1)
        self.assertEqual(sum(1 for ok in results if ok is False), width - 1)
        self.assertIsNone(self._get(job_id))
        self.assertEqual(self._pttl(job_id), -2)

    def test_race_release_expiry_and_reacquire_keeps_new_holder(self) -> None:
        job_id = self.new_job_id()
        holder = "holder-token"
        newbie = "newbie-token"
        short = self.cfg_with(job_lease_ttl_ms=300)
        long = self.cfg_with(job_lease_ttl_ms=20_000)
        self.assertIs(acquire_job_lease(self.redis, short, job_id, holder), True)

        ready = threading.Barrier(2)
        state: dict[str, object] = {"release": None, "acquired": False, "seen": None}
        errors: list[BaseException] = []
        error_lock = threading.Lock()

        def record(exc: BaseException) -> None:
            with error_lock:
                errors.append(exc)

        def release_near_expiry() -> None:
            client = RedisClient(REDIS_ADDR, timeout=5.0)
            try:
                ready.wait(timeout=3)
                time.sleep(0.2)
                state["release"] = release_job_lease(client, job_id, holder)
            except Exception as exc:
                record(exc)

        def reacquire() -> None:
            client = RedisClient(REDIS_ADDR, timeout=5.0)
            try:
                ready.wait(timeout=3)
                deadline = time.monotonic() + 1.0
                while time.monotonic() < deadline:
                    if acquire_job_lease(client, long, job_id, newbie):
                        state["acquired"] = True
                        state["seen"] = client.command("GET", job_lease_key(job_id))
                        return
                    time.sleep(0.02)
            except Exception as exc:
                record(exc)

        threads = [
            threading.Thread(target=release_near_expiry),
            threading.Thread(target=reacquire),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
        self.assertTrue(all(not thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertIsInstance(state["release"], bool)
        self.assertTrue(state["acquired"])
        self.assertEqual(state["seen"], newbie)
        self.assertEqual(self._get(job_id), newbie)
        self.assertIs(release_job_lease(self.redis, job_id, holder), False)
        self.assertEqual(self._get(job_id), newbie)

    def test_BUG_duplicate_time_ns_token_releases_later_holder_current_behavior(self) -> None:
        # BUG: build_job_lease_token is consumer:message_id:time_ns with no nonce.
        # A repeated clock value makes the first holder's late release delete the
        # lease a later acquire stored under the same token. Expected: tokens are
        # unique per acquire so compare-and-delete cannot fence-break a later holder.
        cfg_token = Config(consumer_name="worker-1")
        message = StreamMessage(message_id="10-0", fields={"job_id": "j"}, source="new")
        with patch("worker.pipeline.runner.time") as frozen:
            frozen.time_ns.return_value = 123456789
            first = runner.build_job_lease_token(cfg_token, message)
            second = runner.build_job_lease_token(cfg_token, message)
        self.assertEqual(first, second)
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, first), True)
        self.assertIs(release_job_lease(self.redis, job_id, first), True)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, second), True)
        self.assertIs(release_job_lease(self.redis, job_id, first), True)
        self.assertIsNone(self._get(job_id))

    def test_BUG_lease_has_no_renewal(self) -> None:
        """Holder can refresh PX; a stale token cannot.

        Intended API: redis_stream.renew_job_lease(redis, cfg, job_id, token) -> bool.
        It sets PX to cfg.job_lease_ttl_ms only when the stored token matches,
        returns True on refresh, and returns False for a stale token or a missing
        key without changing the value or pushing the TTL back up.

        BUG: worker/queue/redis_stream.py only has acquire (SET key token NX PX)
        and compare-and-delete release. worker/pipeline/runner.py process_job
        holds that lease across _process_job_locked and never extends it. A job
        that outlives job_lease_ttl_ms loses exclusivity. There is no heartbeat.
        """
        self.assertTrue(
            hasattr(redis_stream, "renew_job_lease"),
            "redis_stream.renew_job_lease(redis, cfg, job_id, token) is missing",
        )
        renew = redis_stream.renew_job_lease
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=8000)
        token = "holder-token"
        key = job_lease_key(job_id)
        self.assertIs(acquire_job_lease(self.redis, cfg, job_id, token), True)
        self.redis.command("PEXPIRE", key, "600")
        self.assertIs(renew(self.redis, cfg, job_id, token), True)
        renewed = self._pttl(job_id)
        self.assertGreater(renewed, 2000)
        self.assertLessEqual(renewed, 8000)
        self.assertEqual(self._get(job_id), token)

        before = self._pttl(job_id)
        self.assertIs(renew(self.redis, cfg, job_id, "stale-token"), False)
        after = self._pttl(job_id)
        self.assertLessEqual(after, before)
        self.assertEqual(self._get(job_id), token)
        self.assertIs(renew(self.redis, cfg, self.new_job_id(), token), False)


if __name__ == "__main__":
    unittest.main()
