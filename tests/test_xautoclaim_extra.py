"""Second-pass XAUTOCLAIM cases: trim, COUNT versus deletions, groups, cursors.

Real Redis 7.4 (see tests/redis_test_support.py). These tests do not repeat the
cases in test_xautoclaim_reclaim.py or test_xautoclaim_pel_semantics.py.

On this server, deleted stream ids count toward XAUTOCLAIM COUNT even when they
are younger than min-idle, and the returned cursor is the first pending id the
call did not visit (the next call's start is inclusive). 0-0 means the scan
finished. One call also examines at most COUNT*10 PEL entries, then stops with
a non-zero cursor even when later entries are idle. Production reclaim_pending
issues one XAUTOCLAIM from 0-0 and drops both the cursor and the deleted-id list.
"""
from __future__ import annotations

import io
import os
import threading
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

import worker.main as worker_main
from tests.redis_test_support import REDIS_ADDR, RedisTestCase
from worker.config import RUNTIME_CONFIG_KEY, Config, apply_runtime_overrides, load_config
from worker.models import StreamMessage
from worker.pipeline.runner import process_job
from worker.queue.redis_stream import (
    RedisClient,
    RedisConnectionError,
    hgetall,
    job_lease_key,
    parse_stream_entries,
    reclaim_pending,
    xack,
)

# Redis stream ids are two unsigned 64-bit integers. This is the last legal id.
_MAX_STREAM_ID = "18446744073709551615-18446744073709551615"


class _StopLoop(BaseException):
    """Aborts run_message_loop. BaseException so per-message Exception handlers do not swallow it."""
    pass


class _HashRedis:
    """Serves one HGETALL payload. No socket, no shared keys."""

    def __init__(self, payload: list[str] | Exception) -> None:
        self.payload = payload
        self.calls: list[tuple[str, ...]] = []

    def command(self, *args: str):
        self.calls.append(tuple(args))
        if isinstance(self.payload, Exception):
            raise self.payload
        return self.payload


def _pairs(flat: list) -> dict[str, str]:
    return {str(flat[index]): str(flat[index + 1]) for index in range(0, len(flat), 2)}


class ReclaimConfigAndParseTests(unittest.TestCase):
    """load_config, runtime overrides, and reply shapes that need no server."""

    def test_load_config_reclaim_defaults_when_unset(self) -> None:
        # clear=True keeps this from observing the process environment or a
        # dotenv file. load_config itself only calls os.getenv.
        with patch.dict(os.environ, {}, clear=True):
            loaded = load_config()
        self.assertEqual(loaded.reclaim_min_idle_ms, 15000)
        self.assertEqual(loaded.reclaim_batch_size, 10)
        self.assertEqual(loaded.job_lease_ttl_ms, 900000)
        self.assertEqual(loaded.redis_addr, "localhost:6379")
        self.assertEqual(loaded.stream_key, "news_comment_jobs")
        self.assertEqual(loaded.group_name, "ai_workers")
        self.assertEqual(loaded.consumer_name, "worker-1")

    def test_load_config_reclaim_floor_accepts_boundary_whitespace_and_underscores(self) -> None:
        with patch.dict(
            os.environ,
            {"RECLAIM_MIN_IDLE_MS": " 1000 ", "RECLAIM_BATCH_SIZE": " 1 ", "JOB_LEASE_TTL_MS": "1000"},
            clear=True,
        ):
            exact = load_config()
        self.assertEqual(exact.reclaim_min_idle_ms, 1000)
        self.assertEqual(exact.reclaim_batch_size, 1)
        self.assertEqual(exact.job_lease_ttl_ms, 1000)

        with patch.dict(
            os.environ,
            {"RECLAIM_MIN_IDLE_MS": "\t1001\n", "RECLAIM_BATCH_SIZE": "1_000", "JOB_LEASE_TTL_MS": "+1000"},
            clear=True,
        ):
            parsed = load_config()
        self.assertEqual(parsed.reclaim_min_idle_ms, 1001)
        self.assertEqual(parsed.reclaim_batch_size, 1000)
        self.assertEqual(parsed.job_lease_ttl_ms, 1000)

        with patch.dict(
            os.environ,
            {"RECLAIM_MIN_IDLE_MS": "+999", "RECLAIM_BATCH_SIZE": "00", "JOB_LEASE_TTL_MS": " 500 "},
            clear=True,
        ):
            clamped = load_config()
        self.assertEqual(clamped.reclaim_min_idle_ms, 1000)
        self.assertEqual(clamped.reclaim_batch_size, 1)
        self.assertEqual(clamped.job_lease_ttl_ms, 1000)

    def test_load_config_reclaim_values_have_no_upper_bound(self) -> None:
        with patch.dict(
            os.environ,
            {
                "RECLAIM_MIN_IDLE_MS": "86400000000",
                "RECLAIM_BATCH_SIZE": "1000000",
                "JOB_LEASE_TTL_MS": "900000",
            },
            clear=True,
        ):
            loaded = load_config()
        self.assertEqual(loaded.reclaim_min_idle_ms, 86_400_000_000)
        self.assertEqual(loaded.reclaim_batch_size, 1_000_000)

    def test_load_config_reclaim_non_integer_raises(self) -> None:
        samples = {
            "RECLAIM_MIN_IDLE_MS": ["", " ", "15s", "1000.0", "1e3"],
            "RECLAIM_BATCH_SIZE": ["", "two", "1.5"],
        }
        for name, values in samples.items():
            for value in values:
                with self.subTest(name=name, value=value):
                    with patch.dict(os.environ, {name: value}, clear=True):
                        with self.assertRaises(ValueError):
                            load_config()

    def test_runtime_overrides_apply_documented_fields_and_drop_reclaim(self) -> None:
        # docs/contracts/redis_keys.md lists the ops:runtime_config fields.
        # reclaim_*, queue identity, max_retries, and llm_api_key are not among them.
        base = Config(
            reclaim_min_idle_ms=15000,
            reclaim_batch_size=10,
            job_lease_ttl_ms=900000,
            consumer_name="worker-1",
            stream_key="news_comment_jobs",
            group_name="ai_workers",
            block_ms=5000,
            max_retries=2,
            dead_letter_stream="news_comment_jobs_dead_letter",
            llm_backend="mock",
            llm_model="base-model",
            llm_api_key="",
            llm_base_url="https://api.openai.com/v1/chat/completions",
            llm_timeout_ms=60000,
            llm_max_tokens=256,
            llm_temperature=0.7,
            llm_real_call_budget=0,
            image_backend="prompt_only",
            image_real_call_budget=3,
            rag_min_score=0.08,
            semantic_cache_threshold=0.88,
            reddit_search_enabled=True,
        )
        payload = [
            "llm_backend", "openai_compatible",
            "llm_model", "override-model",
            "llm_real_call_budget", "4",
            "llm_timeout_ms", "500",
            "llm_max_tokens", "16",
            "image_real_call_budget", "-3",
            "llm_temperature", "-0.2",
            "rag_min_score", "0.2",
            "semantic_cache_threshold", "nope",
            "reddit_search_enabled", "off",
            "image_backend", "mock",
            "llm_api_key", "do-not-apply",
            "reclaim_min_idle_ms", "1",
            "reclaim_batch_size", "99",
            "job_lease_ttl_ms", "5",
            "consumer_name", "evil",
            "stream_key", "evil-stream",
            "group_name", "evil-group",
            "block_ms", "1",
            "max_retries", "0",
            "dead_letter_stream", "evil-dead",
            "llm_backend_unknown", "claude",
        ]
        client = _HashRedis(payload)
        updated = apply_runtime_overrides(client, base)
        self.assertEqual(client.calls, [("HGETALL", RUNTIME_CONFIG_KEY)])
        self.assertEqual(updated.llm_backend, "openai_compatible")
        self.assertEqual(updated.llm_model, "override-model")
        self.assertEqual(updated.llm_real_call_budget, 4)
        self.assertEqual(updated.llm_timeout_ms, 1000)
        self.assertEqual(updated.llm_max_tokens, 32)
        self.assertEqual(updated.image_real_call_budget, 0)
        self.assertEqual(updated.llm_temperature, 0.0)
        self.assertEqual(updated.rag_min_score, 0.2)
        self.assertEqual(updated.semantic_cache_threshold, base.semantic_cache_threshold)
        self.assertFalse(updated.reddit_search_enabled)
        self.assertEqual(updated.image_backend, "mock")
        self.assertEqual(updated.llm_base_url, base.llm_base_url)
        self.assertEqual(updated.llm_api_key, "")
        self.assertEqual(updated.reclaim_min_idle_ms, 15000)
        self.assertEqual(updated.reclaim_batch_size, 10)
        self.assertEqual(updated.job_lease_ttl_ms, 900000)
        self.assertEqual(updated.consumer_name, "worker-1")
        self.assertEqual(updated.stream_key, "news_comment_jobs")
        self.assertEqual(updated.group_name, "ai_workers")
        self.assertEqual(updated.block_ms, 5000)
        self.assertEqual(updated.max_retries, 2)
        self.assertEqual(updated.dead_letter_stream, base.dead_letter_stream)
        self.assertIsNot(updated, base)

        untouched = apply_runtime_overrides(_HashRedis([]), base)
        self.assertIs(untouched, base)

        rejected = apply_runtime_overrides(_HashRedis(["llm_backend", "claude"]), base)
        self.assertEqual(rejected.llm_backend, "mock")
        self.assertIs(rejected, base)

    def test_runtime_override_read_error_or_odd_hash_keeps_base_config(self) -> None:
        base = Config(llm_model="keep-me", reclaim_min_idle_ms=15000)
        with redirect_stdout(io.StringIO()) as buffer:
            failed = apply_runtime_overrides(_HashRedis(RuntimeError("runtime down")), base)
        self.assertIs(failed, base)
        self.assertIn("runtime_config_read_failed", buffer.getvalue())
        self.assertNotIn("keep-me", buffer.getvalue())

        # An odd-length HGETALL aborts the whole parse, so the valid pair is dropped too.
        with redirect_stdout(io.StringIO()):
            malformed = apply_runtime_overrides(
                _HashRedis(["llm_model", "changed", "dangling"]),
                base,
            )
        self.assertIs(malformed, base)
        self.assertEqual(malformed.llm_model, "keep-me")

    def test_empty_field_list_parses_as_a_reclaimed_message(self) -> None:
        parsed = parse_stream_entries([["4-1", []]], "reclaimed")
        self.assertEqual(parsed, [StreamMessage(message_id="4-1", fields={}, source="reclaimed")])
        client = _HashRedis(["0-0", [["4-1", []]], []])
        claimed = reclaim_pending(
            client,
            Config(stream_key="s", group_name="g", consumer_name="c", reclaim_min_idle_ms=1000, reclaim_batch_size=10),
        )
        self.assertEqual(claimed, parsed)
        self.assertEqual(client.calls[0][0], "XAUTOCLAIM")
        self.assertNotIn("JUSTID", client.calls[0])

    def test_empty_fields_are_acked_without_a_lease(self) -> None:
        # An empty field list is poison. process_job must not raise, must not
        # create a lease, and must XACK the entry.
        calls: list[tuple[str, ...]] = []

        class Recording:
            def command(self, *args: str):
                calls.append(tuple(str(arg) for arg in args))
                if args and args[0] == "XACK":
                    return 1
                raise AssertionError(f"redis should not be touched, got {args!r}")

        message = StreamMessage(message_id="4-1", fields={}, source="reclaimed")
        with redirect_stdout(io.StringIO()):
            process_job(Recording(), Config(), None, "memory", message)
        self.assertEqual(calls, [("XACK", "news_comment_jobs", "ai_workers", "4-1")])

    def test_justid_id_list_does_not_parse_as_stream_messages(self) -> None:
        # JUSTID's second element is [id, id, ...], not [id, fields] pairs.
        # parse_stream_entries drops every item. reclaim_pending must not switch
        # to JUSTID or it would transfer ownership and then return nothing.
        self.assertEqual(parse_stream_entries(["9-1", "9-2"], "reclaimed"), [])
        self.assertEqual(parse_stream_entries([["9-1"], ["9-2", "not-a-list"]], "reclaimed"), [])


class XAutoClaimExtraTests(RedisTestCase):
    def _xadd_at(self, message_id: str, **fields: str) -> str:
        args = ["XADD", self.cfg.stream_key, message_id]
        for key, value in fields.items():
            args.extend([key, value])
        return str(self.redis.command(*args))

    def _pel(self, group: str | None = None, count: int = 100) -> list:
        return self.redis.command(
            "XPENDING",
            self.cfg.stream_key,
            group or self.cfg.group_name,
            "-",
            "+",
            str(count),
        ) or []

    def _walk(self, group: str, consumer: str, min_idle_ms: int, count: int) -> tuple[list[str], list[str]]:
        """Reference scan: feed each XAUTOCLAIM cursor back in until it is 0-0."""
        cursor = "0-0"
        live: list[str] = []
        deleted: list[str] = []
        for _ in range(30):
            reply = self.redis.command(
                "XAUTOCLAIM",
                self.cfg.stream_key,
                group,
                consumer,
                str(min_idle_ms),
                cursor,
                "COUNT",
                str(count),
            )
            self.assertEqual(len(reply), 3, reply)
            cursor = str(reply[0])
            live.extend(str(entry[0]) for entry in reply[1])
            deleted.extend(str(item) for item in reply[2])
            if cursor == "0-0":
                return live, deleted
        self.fail("XAUTOCLAIM cursor never returned to 0-0")

    def _track_job(self, job_id: str) -> None:
        self._extra_keys.extend([f"job:{job_id}", f"job:{job_id}:events", job_lease_key(job_id)])

    def test_xtrim_maxlen_leaves_pel_until_autoclaim_lists_deleted_ids(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(6)]
        self.deliver("worker-A", count=6)
        removed = self.redis.command("XTRIM", self.cfg.stream_key, "MAXLEN", "2")
        self.assertEqual(removed, 4)
        self.assertEqual(
            [row[0] for row in self.redis.command("XRANGE", self.cfg.stream_key, "-", "+")],
            ids[-2:],
        )
        # Trim does not edit the PEL. The rows still name the deleted ids.
        self.assertEqual(self.pending_summary()[0], 6)
        reply = self.raw_autoclaim("worker-B", 0, count=10)
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual([str(entry[0]) for entry in reply[1]], ids[-2:])
        self.assertEqual([str(item) for item in reply[2]], ids[:-2])
        self.assertEqual([str(row[0]) for row in self.pending_detail()], ids[-2:])
        self.assertTrue(all(row[1] == "worker-B" for row in self.pending_detail()))

    def test_xtrim_maxlen_reclaim_pending_returns_only_surviving_fields(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(5)]
        self.deliver("worker-A", count=5)
        for message_id in ids[-2:]:
            self.set_idle(message_id, "worker-A", 30000)
        self.assertEqual(self.redis.command("XTRIM", self.cfg.stream_key, "MAXLEN", "2"), 3)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], ids[-2:])
        self.assertTrue(all(message.source == "reclaimed" for message in claimed))
        self.assertEqual([message.fields["n"] for message in claimed], ["3", "4"])
        self.assertEqual([str(row[0]) for row in self.pending_detail()], ids[-2:])
        self.assertNotIn(ids[0], [message.message_id for message in claimed])

    def test_xtrim_minid_keeps_the_threshold_and_purges_older_ids(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(4)]
        self.deliver("worker-A", count=4)
        removed = self.redis.command("XTRIM", self.cfg.stream_key, "MINID", ids[2])
        self.assertEqual(removed, 2)
        self.assertEqual(
            [row[0] for row in self.redis.command("XRANGE", self.cfg.stream_key, "-", "+")],
            ids[2:],
        )
        reply = self.raw_autoclaim("worker-B", 0, count=10)
        self.assertEqual([str(entry[0]) for entry in reply[1]], ids[2:])
        self.assertEqual([str(item) for item in reply[2]], ids[:2])
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual([message.fields["n"] for message in parse_stream_entries(reply[1], "reclaimed")], ["2", "3"])

    def test_xtrim_maxlen_zero_purges_every_pending_id(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(4)]
        self.deliver("worker-A", count=4)
        self.assertEqual(self.redis.command("XTRIM", self.cfg.stream_key, "MAXLEN", "0"), 4)
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 0)
        self.assertEqual(self.pending_summary()[0], 4)
        reply = self.raw_autoclaim("worker-B", 0, count=10)
        self.assertEqual(reply[1], [])
        self.assertEqual([str(item) for item in reply[2]], ids)
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual(self.pending_detail(), [])
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=10)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])

    def test_deleted_ids_consume_count_and_cursor_is_the_next_id(self) -> None:
        # Fresh deleted rows (idle far under min-idle) still consume COUNT.
        # The cursor is the first id not visited; the following call includes it.
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(6)]
        self.deliver("worker-A", count=6)
        self.set_idle(ids[-1], "worker-A", 90000)
        self.redis.command("XDEL", self.cfg.stream_key, *ids[:4])
        reply = self.raw_autoclaim("worker-B", 1000, count=2)
        self.assertEqual(reply[1], [])
        self.assertEqual([str(item) for item in reply[2]], ids[:2])
        self.assertEqual(str(reply[0]), ids[2])
        self.assertIn(ids[2], [str(row[0]) for row in self.pending_detail()])
        self.assertEqual(self.pending_detail()[-1][1], "worker-A")
        resumed = self.redis.command(
            "XAUTOCLAIM",
            self.cfg.stream_key,
            self.cfg.group_name,
            "worker-B",
            "1000",
            str(reply[0]),
            "COUNT",
            "2",
        )
        self.assertEqual([str(item) for item in resumed[2]], ids[2:4])
        self.assertEqual(resumed[1], [])
        self.assertEqual(str(resumed[0]), ids[4])
        # The idle tail was not claimed by either partial page.
        owners = {str(row[0]): row[1] for row in self.pending_detail()}
        self.assertEqual(owners[ids[-1]], "worker-A")
        self.assertNotIn(ids[0], owners)

    def test_cursor_walk_lists_each_live_and_deleted_id_once(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(7)]
        self.deliver("worker-A", count=7)
        deleted_ids = [ids[1], ids[2], ids[5]]
        self.redis.command("XDEL", self.cfg.stream_key, *deleted_ids)
        live, deleted = self._walk(self.cfg.group_name, "worker-B", 0, 2)
        self.assertEqual(live, [ids[0], ids[3], ids[4], ids[6]])
        self.assertEqual(deleted, deleted_ids)
        self.assertEqual(len(live), len(set(live)))
        self.assertEqual(len(deleted), len(set(deleted)))
        self.assertTrue(set(live).isdisjoint(deleted))
        self.assertEqual(self.pending_detail() and [str(row[0]) for row in self.pending_detail()], live)

    def test_reclaim_pending_advances_with_the_cursor_walk(self) -> None:
        # Successive reclaim_pending calls with min-idle 0 follow the XAUTOCLAIM
        # cursor, so each batch matches a cursor walk instead of repeating the head.
        self.setup_group()
        reference = f"{self.cfg.group_name}-ref"
        self.redis.command("XGROUP", "CREATE", self.cfg.stream_key, reference, "0")
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(5)]
        self.deliver("worker-A", count=5)
        self.redis.command(
            "XREADGROUP", "GROUP", reference, "worker-A",
            "COUNT", "5", "STREAMS", self.cfg.stream_key, ">",
        )
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=0, reclaim_batch_size=2)
        first = [message.message_id for message in reclaim_pending(self.redis, cfg)]
        second = [message.message_id for message in reclaim_pending(self.redis, cfg)]
        walked, deleted = self._walk(reference, "worker-C", 0, 2)
        self.assertEqual(walked, ids)
        self.assertEqual(deleted, [])
        self.assertEqual(first, ids[:2])
        self.assertEqual(second, ids[2:4])
        self.assertEqual(second, walked[2:4])

    def test_reclaim_pending_returns_live_entries_behind_a_deleted_prefix(self) -> None:
        """One reclaim_pending call must return idle live entries behind a trimmed prefix.

        BUG: reclaim_pending issues a single XAUTOCLAIM from 0-0 and returns only
        reply element [1] (worker/queue/redis_stream.py). Redis counts deleted
        ids toward COUNT, including ids younger than min-idle. When a trim or
        XDEL removes at least reclaim_batch_size oldest pending entries, that
        call's message array is empty and the idle survivor stays with the
        crashed consumer. Correct behaviour: follow the cursor until the batch
        contains the idle live entries or the cursor is 0-0, and return them.
        """
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(6)]
        self.deliver("worker-A", count=6)
        self.set_idle(ids[-1], "worker-A", 90000)
        self.assertEqual(self.redis.command("XTRIM", self.cfg.stream_key, "MAXLEN", "1"), 5)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=2)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [ids[-1]])
        self.assertEqual(claimed[0].fields["n"], "5")
        self.assertEqual(claimed[0].source, "reclaimed")

    def test_later_reclaim_pending_calls_reach_the_live_tail_after_a_deleted_prefix(self) -> None:
        # The first call walks the deleted prefix and claims the survivor.
        # A later call leaves that row alone while its idle time is below min-idle.
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(6)]
        self.deliver("worker-A", count=6)
        self.set_idle(ids[-1], "worker-A", 90000)
        self.assertEqual(self.redis.command("XTRIM", self.cfg.stream_key, "MAXLEN", "1"), 5)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=2)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [ids[-1]])
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.assertEqual([str(row[0]) for row in self.pending_detail()], [ids[-1]])
        self.assertEqual(self.pending_detail()[0][1], "worker-B")
        self.assertEqual(int(self.pending_detail()[0][3]), 2)

    def test_message_loop_reclaims_live_entry_before_blocking_read(self) -> None:
        """The loop must not block in read_one while an idle entry is still pending.

        BUG: a deleted PEL prefix wider than reclaim_batch_size makes
        reclaim_pending return [] (worker/queue/redis_stream.py). run_message_loop
        treats that as "nothing to reclaim" and blocks in read_one
        (worker/main.py). Correct behaviour: process_job sees the idle survivor
        before any blocking read.
        """
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(6)]
        self.deliver("worker-A", count=6)
        self.set_idle(ids[-1], "worker-A", 90000)
        self.assertEqual(self.redis.command("XTRIM", self.cfg.stream_key, "MAXLEN", "1"), 5)
        cfg = self.cfg_with(
            consumer_name="worker-B",
            reclaim_min_idle_ms=1000,
            reclaim_batch_size=2,
            block_ms=5000,
        )
        seen: list[str] = []
        reads: list[object] = []

        def track_process(**kwargs):
            seen.append(kwargs["message"].message_id)
            raise _StopLoop()

        def track_read(*args, **kwargs):
            reads.append(args)
            raise _StopLoop()

        with redirect_stdout(io.StringIO()):
            with (
                patch.object(worker_main, "apply_runtime_overrides", lambda redis, base: base),
                patch.object(worker_main, "update_worker_runtime", lambda *args, **kwargs: None),
                patch.object(worker_main, "process_job", track_process),
                patch.object(worker_main, "read_one", track_read),
            ):
                try:
                    worker_main.run_message_loop(self.redis, cfg, object(), "memory")
                except _StopLoop:
                    pass
        self.assertEqual(seen, [ids[-1]])
        self.assertEqual(reads, [])

    def test_justid_reply_is_bare_ids_while_reclaim_pending_returns_fields(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(3)]
        self.deliver("worker-A", count=3)
        self.redis.command("XDEL", self.cfg.stream_key, ids[1])
        just = self.redis.command(
            "XAUTOCLAIM",
            self.cfg.stream_key,
            self.cfg.group_name,
            "worker-B",
            "0",
            "0-0",
            "COUNT",
            "10",
            "JUSTID",
        )
        self.assertEqual(just[1], [ids[0], ids[2]])
        self.assertTrue(all(isinstance(item, str) for item in just[1]))
        self.assertEqual(just[2], [ids[1]])
        self.assertEqual(parse_stream_entries(just[1], "reclaimed"), [])
        # Ownership already moved. A parser that drops JUSTID ids cannot ack them.
        self.assertEqual([row[1] for row in self.pending_detail()], ["worker-B", "worker-B"])
        self.set_idle(ids[0], "worker-B", 20000)
        self.set_idle(ids[2], "worker-B", 20000)
        cfg = self.cfg_with(consumer_name="worker-C", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [ids[0], ids[2]])
        self.assertEqual([message.fields["n"] for message in claimed], ["0", "2"])
        self.assertTrue(all(message.source == "reclaimed" for message in claimed))

    def test_interleaved_owners_reclaim_only_the_idle_entries(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(8)]
        owners = []
        for index, message_id in enumerate(ids):
            owner = ("worker-A", "worker-B", "worker-C")[index % 3]
            delivered = self.deliver(owner, count=1)
            self.assertEqual(delivered[0][0], message_id)
            owners.append(owner)
        idle_at = {1, 4, 6}
        for index, message_id in enumerate(ids):
            if index in idle_at:
                self.set_idle(message_id, owners[index], 50000)
        cfg = self.cfg_with(consumer_name="worker-D", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [ids[index] for index in sorted(idle_at)])
        rows = {str(row[0]): row for row in self.pending_detail()}
        for index, message_id in enumerate(ids):
            if index in idle_at:
                self.assertEqual(rows[message_id][1], "worker-D")
                self.assertEqual(int(rows[message_id][3]), 2)
                self.assertLess(int(rows[message_id][2]), 5000)
            else:
                self.assertEqual(rows[message_id][1], owners[index])
                self.assertEqual(int(rows[message_id][3]), 1)

    def test_consumer_groups_keep_separate_pels_across_ack_and_reclaim(self) -> None:
        self.setup_group()
        other = f"{self.cfg.group_name}-b"
        self.redis.command("XGROUP", "CREATE", self.cfg.stream_key, other, "0")
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(3)]
        self.deliver("worker-A", count=3)
        other_deliver = self.redis.command(
            "XREADGROUP", "GROUP", other, "worker-A",
            "COUNT", "3", "STREAMS", self.cfg.stream_key, ">",
        )
        self.assertEqual([row[0] for row in other_deliver[0][1]], ids)
        for message_id in ids:
            self.set_idle(message_id, "worker-A", 40000)
            self.redis.command(
                "XCLAIM", self.cfg.stream_key, other, "worker-A",
                "0", message_id, "IDLE", "40000", "JUSTID",
            )
        before_b = {str(row[0]): (row[1], int(row[3])) for row in self._pel(other)}
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], ids)
        after_b = {str(row[0]): (row[1], int(row[3]), int(row[2])) for row in self._pel(other)}
        for message_id in ids:
            self.assertEqual(after_b[message_id][0], before_b[message_id][0])
            self.assertEqual(after_b[message_id][1], before_b[message_id][1])
            self.assertGreaterEqual(after_b[message_id][2], 20000)
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, other, ids[0]), 1)
        self.assertEqual([str(row[0]) for row in self.pending_detail()], ids)
        self.assertEqual([str(row[0]) for row in self._pel(other)], ids[1:])
        # Same consumer string in the other group does not steal A's freshly claimed rows.
        self.redis.command(
            "XAUTOCLAIM", self.cfg.stream_key, other, "worker-B", "0", "0-0", "COUNT", "10",
        )
        group_a_owners = {str(row[0]): row[1] for row in self.pending_detail()}
        self.assertEqual(set(group_a_owners.values()), {"worker-B"})
        self.assertEqual(int(self.pending_detail()[0][3]), 2)

    def test_delconsumer_drops_pending_jobs_until_setid_replays_the_stream(self) -> None:
        # XGROUP DELCONSUMER is not called by the worker. It deletes that
        # consumer's PEL rows from the group. XREADGROUP '>' and XAUTOCLAIM
        # then both miss those jobs even though the stream entries remain.
        # SETID 0 is what makes them readable again, as brand-new deliveries.
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(3)]
        self.deliver("worker-A", count=3)
        removed = self.redis.command("XGROUP", "DELCONSUMER", self.cfg.stream_key, self.cfg.group_name, "worker-A")
        self.assertEqual(removed, 3)
        self.assertEqual(self.pending_summary()[0], 0)
        reply = self.raw_autoclaim("worker-B", 0, count=10)
        self.assertEqual(reply[1], [])
        self.assertEqual(reply[2], [])
        self.assertIsNone(
            self.redis.command(
                "XREADGROUP", "GROUP", self.cfg.group_name, "worker-B",
                "COUNT", "10", "STREAMS", self.cfg.stream_key, ">",
            )
        )
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 3)
        self.assertEqual(
            [row[0] for row in self.redis.command("XRANGE", self.cfg.stream_key, "-", "+")],
            ids,
        )
        self.assertEqual(self.redis.command("XGROUP", "SETID", self.cfg.stream_key, self.cfg.group_name, "0"), "OK")
        replayed = self.redis.command(
            "XREADGROUP", "GROUP", self.cfg.group_name, "worker-C",
            "COUNT", "10", "STREAMS", self.cfg.stream_key, ">",
        )
        self.assertEqual([row[0] for row in replayed[0][1]], ids)
        self.assertTrue(all(row[1] == "worker-C" and int(row[3]) == 1 for row in self.pending_detail()))

    def test_setid_zero_replays_acked_and_pending_entries_and_resets_delivery_count(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(3)]
        self.deliver("worker-A", count=3)
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, self.cfg.group_name, ids[1]), 1)
        self.assertEqual(self.redis.command("XGROUP", "SETID", self.cfg.stream_key, self.cfg.group_name, "0"), "OK")
        # SETID alone does not evict the rows that were still pending.
        self.assertEqual([str(row[0]) for row in self.pending_detail()], [ids[0], ids[2]])
        self.assertTrue(all(row[1] == "worker-A" and int(row[3]) == 1 for row in self.pending_detail()))
        replayed = self.redis.command(
            "XREADGROUP", "GROUP", self.cfg.group_name, "worker-B",
            "COUNT", "10", "STREAMS", self.cfg.stream_key, ">",
        )
        self.assertEqual([row[0] for row in replayed[0][1]], ids)
        rows = {str(row[0]): row for row in self.pending_detail()}
        self.assertEqual(set(rows), set(ids))
        for message_id in ids:
            self.assertEqual(rows[message_id][1], "worker-B")
            self.assertEqual(int(rows[message_id][3]), 1)

    def test_setid_to_the_last_id_keeps_the_pel_and_autoclaim_still_sees_it(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(3)]
        self.deliver("worker-A", count=3)
        for message_id in ids:
            self.set_idle(message_id, "worker-A", 30000)
        self.assertEqual(
            self.redis.command("XGROUP", "SETID", self.cfg.stream_key, self.cfg.group_name, ids[-1]),
            "OK",
        )
        self.assertEqual([str(row[0]) for row in self.pending_detail()], ids)
        self.assertTrue(all(row[1] == "worker-A" for row in self.pending_detail()))
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        self.assertEqual(
            [message.message_id for message in reclaim_pending(self.redis, cfg)],
            ids,
        )

    def test_boundary_ids_from_zero_through_uint64_max_page_once(self) -> None:
        self.setup_group()
        with self.assertRaises(RuntimeError) as caught:
            self._xadd_at("0-0", job_id="nope")
        self.assertIn("greater than 0-0", str(caught.exception))
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 0)
        ids = [
            self._xadd_at("0-1", job_id="near-zero", n="0"),
            self._xadd_at("1-0", job_id="one-zero", n="1"),
            self._xadd_at("1-1", job_id="one-one", n="2"),
            self._xadd_at(_MAX_STREAM_ID, job_id="max", n="3"),
        ]
        self.assertEqual(ids[-1], _MAX_STREAM_ID)
        self.assertEqual(int(_MAX_STREAM_ID.split("-")[0]), 2**64 - 1)
        self.deliver("worker-A", count=4)
        first = self.raw_autoclaim("worker-B", 0, count=2)
        self.assertEqual([str(entry[0]) for entry in first[1]], ids[:2])
        self.assertEqual(str(first[0]), ids[2])
        second = self.redis.command(
            "XAUTOCLAIM",
            self.cfg.stream_key,
            self.cfg.group_name,
            "worker-B",
            "0",
            str(first[0]),
            "COUNT",
            "2",
        )
        self.assertEqual([str(entry[0]) for entry in second[1]], ids[2:])
        self.assertEqual(str(second[0]), "0-0")
        self.assertEqual(second[1][-1][0], _MAX_STREAM_ID)
        self.assertEqual(_pairs(second[1][-1][1])["job_id"], "max")
        seen = [str(entry[0]) for entry in first[1]] + [str(entry[0]) for entry in second[1]]
        self.assertEqual(seen, ids)
        with self.assertRaises(RuntimeError) as exhausted:
            self.add(job_id=self.new_job_id())
        self.assertIn("exhausted", str(exhausted.exception))

    def test_reclaim_pending_round_trips_the_uint64_max_id(self) -> None:
        self.setup_group()
        job_id = self.new_job_id()
        message_id = self._xadd_at(_MAX_STREAM_ID, job_id=job_id, n="max")
        self.assertEqual(message_id, _MAX_STREAM_ID)
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 20000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(len(claimed), 1)
        self.assertIsInstance(claimed[0].message_id, str)
        self.assertEqual(claimed[0].message_id, _MAX_STREAM_ID)
        self.assertEqual(claimed[0].fields, {"job_id": job_id, "n": "max"})
        self.assertEqual(claimed[0].source, "reclaimed")
        self.assertEqual(int(self.pending_detail()[0][3]), 2)
        xack(self.redis, cfg, claimed[0].message_id)
        self.assertEqual(self.pending_detail(), [])
        ranged = self.redis.command("XRANGE", self.cfg.stream_key, _MAX_STREAM_ID, _MAX_STREAM_ID)
        self.assertEqual(ranged[0][0], _MAX_STREAM_ID)

    def test_retry_xadd_on_exhausted_stream_does_not_strand_the_pending_entry(self) -> None:
        """A failed requeue must not escape process_job and leave the PEL row unacked.

        BUG: the retry path calls schedule_retry and then xack inside one except
        block (worker/pipeline/runner.py). schedule_retry writes the job hash and
        then XADDs the same stream (worker/stores/job_store.py). If that XADD
        fails, the exception leaves process_job, xack never runs, and main()
        only catches RedisConnectionError, so the worker dies and the next
        process reclaims the same id. Correct behaviour: process_job returns,
        the original id is no longer pending, the job is on the dead-letter
        stream (this stream cannot take another id), and the lease is gone.
        """
        self.setup_group()
        job_id = self.new_job_id()
        self._track_job(job_id)
        message_id = self.add(job_id=job_id, retry_count="0")
        self._xadd_at(_MAX_STREAM_ID, job_id="cap", n="cap")
        self.deliver("worker-A", count=2)
        cfg = self.cfg_with(consumer_name="worker-B", max_retries=2, job_lease_ttl_ms=5000)
        message = StreamMessage(
            message_id=message_id,
            fields={"job_id": job_id, "retry_count": "0"},
            source="reclaimed",
        )
        with redirect_stdout(io.StringIO()):
            process_job(self.redis, cfg, None, "memory", message)
        self.assertNotIn(message_id, [str(row[0]) for row in self.pending_detail()])
        self.assertGreaterEqual(int(self.redis.command("XLEN", cfg.dead_letter_stream) or 0), 1)
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_pel_delivery_count_grows_without_a_dead_letter(self) -> None:
        # Nothing in reclaim_pending reads the PEL delivery counter, and the
        # worker does not dead-letter from it. max_retries does not apply until
        # process_job runs, and process_job is not called here.
        self.setup_group()
        job_id = self.new_job_id()
        message_id = self.add(job_id=job_id, retry_count="0", note="stay")
        self.deliver("worker-A")
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=10, max_retries=2)
        for _ in range(10):
            self.set_idle(message_id, "worker-A", 30000)
            claimed = reclaim_pending(self.redis, cfg)
            self.assertEqual([message.message_id for message in claimed], [message_id])
            self.assertEqual(claimed[0].fields.get("retry_count"), "0")
        self.assertEqual(int(self.pending_detail()[0][3]), 11)
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 1)
        self.assertEqual(_pairs(self.redis.command("XRANGE", self.cfg.stream_key, "-", "+")[0][1])["note"], "stay")
        self.assertEqual(int(self.redis.command("EXISTS", cfg.dead_letter_stream)), 0)

    def test_process_job_retry_uses_the_field_not_the_pel_delivery_count(self) -> None:
        self.setup_group()
        job_id = self.new_job_id()
        self._track_job(job_id)
        message_id = self.add(job_id=job_id, retry_count="0")
        self.deliver("worker-A")
        cfg = self.cfg_with(
            consumer_name="worker-B",
            reclaim_min_idle_ms=1000,
            reclaim_batch_size=5,
            max_retries=4,
            job_lease_ttl_ms=5000,
        )
        reclaimed = None
        for _ in range(6):
            self.set_idle(message_id, "worker-A", 30000)
            reclaimed = reclaim_pending(self.redis, cfg)
            self.assertEqual([message.message_id for message in reclaimed], [message_id])
        self.assertIsNotNone(reclaimed)
        self.assertEqual(int(self.pending_detail()[0][3]), 7)
        self.assertEqual(reclaimed[0].fields["retry_count"], "0")
        self.assertEqual(reclaimed[0].source, "reclaimed")
        with redirect_stdout(io.StringIO()):
            process_job(self.redis, cfg, None, "memory", reclaimed[0])
        self.assertEqual(self.pending_detail(), [])
        self.assertEqual(int(self.redis.command("XLEN", cfg.dead_letter_stream)), 0)
        entries = self.redis.command("XRANGE", self.cfg.stream_key, "-", "+")
        self.assertEqual(len(entries), 2)
        self.assertEqual(_pairs(entries[1][1]), {"job_id": job_id, "retry_count": "1"})
        self.assertNotEqual(entries[1][0], message_id)
        job = hgetall(self.redis, f"job:{job_id}")
        self.assertEqual(job["status"], "retrying")
        self.assertEqual(job["retry_count"], "1")
        self.assertEqual(job["requeue_source"], "reclaimed")
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_process_job_dead_letters_from_the_field_when_pel_count_is_low(self) -> None:
        self.setup_group()
        job_id = self.new_job_id()
        self._track_job(job_id)
        message_id = self.add(job_id=job_id, retry_count="5")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 20000)
        cfg = self.cfg_with(
            consumer_name="worker-B",
            reclaim_min_idle_ms=1000,
            max_retries=2,
            job_lease_ttl_ms=5000,
        )
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(int(self.pending_detail()[0][3]), 2)
        self.assertLessEqual(int(self.pending_detail()[0][3]), cfg.max_retries)
        with redirect_stdout(io.StringIO()):
            process_job(self.redis, cfg, None, "memory", claimed[0])
        self.assertEqual(self.pending_detail(), [])
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 1)
        dead = self.redis.command("XRANGE", cfg.dead_letter_stream, "-", "+")
        self.assertEqual(len(dead), 1)
        fields = _pairs(dead[0][1])
        self.assertEqual(fields["job_id"], job_id)
        self.assertEqual(fields["retry_count"], "6")
        self.assertEqual(fields["source"], "reclaimed")
        self.assertEqual(fields["original_message_id"], message_id)
        self.assertEqual(hgetall(self.redis, f"job:{job_id}")["status"], "dead_lettered")

    def test_long_job_id_round_trips_through_reclaim_and_the_lease_key(self) -> None:
        self.setup_group()
        job_id = "N" * 16384 + "\n" + "尾"
        self._extra_keys.append(job_lease_key(job_id))
        message_id = self.add(job_id=job_id, n="long")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 20000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, job_lease_ttl_ms=5000)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(len(claimed), 1)
        self.assertEqual(claimed[0].fields["job_id"], job_id)
        self.assertEqual(len(claimed[0].fields["job_id"]), 16384 + 1 + 1)
        token = f"worker-B:{claimed[0].message_id}:1"
        self.assertTrue(
            self.redis.command("SET", job_lease_key(job_id), token, "NX", "PX", "5000") == "OK"
        )
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), token)
        self.assertTrue(job_lease_key(job_id).startswith("lease:job:"))
        self.assertIn(job_id, job_lease_key(job_id))
        self.assertNotEqual(job_lease_key(job_id), f"job:{job_id}")

    def test_reclaimed_message_without_job_id_is_acked(self) -> None:
        # A reclaimed entry with no job_id is acked and is not returned again.
        self.setup_group()
        message_id = self.add(kind="no-job", note="poison")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 30000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(claimed[0].message_id, message_id)
        self.assertEqual(claimed[0].source, "reclaimed")
        self.assertNotIn("job_id", claimed[0].fields)
        with redirect_stdout(io.StringIO()):
            process_job(self.redis, cfg, None, "memory", claimed[0])
        self.assertEqual(self.pending_detail(), [])
        self.assertEqual(int(self.redis.command("EXISTS", cfg.dead_letter_stream)), 0)
        again = reclaim_pending(self.redis, cfg)
        self.assertEqual(again, [])

    def test_message_loop_xautoclaim_ignores_runtime_reclaim_hash(self) -> None:
        # apply_runtime_overrides drops reclaim_* . run_message_loop also passes
        # the original base_cfg object into reclaim_pending, not the overridden
        # cfg it just built for process_job. The hash is never written here.
        self.setup_group()
        job_id = self.new_job_id()
        message_id = self.add(job_id=job_id, n="1")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 30000)
        base = self.cfg_with(
            consumer_name="worker-B",
            reclaim_min_idle_ms=1000,
            reclaim_batch_size=10,
            job_lease_ttl_ms=900000,
            max_retries=2,
            block_ms=5000,
            llm_backend="mock",
            llm_model="base-model",
        )
        payload = [
            "reclaim_min_idle_ms", "1",
            "reclaim_batch_size", "1",
            "job_lease_ttl_ms", "1000",
            "max_retries", "0",
            "consumer_name", "evil",
            "block_ms", "1",
            "llm_backend", "openai_compatible",
            "llm_model", "override-model",
        ]

        class Spy:
            def __init__(self, inner: RedisClient) -> None:
                self.inner = inner
                self.calls: list[tuple[str, ...]] = []

            def command(self, *args: str):
                self.calls.append(tuple(args))
                if args[:2] == ("HGETALL", RUNTIME_CONFIG_KEY):
                    return list(payload)
                return self.inner.command(*args)

        spy = Spy(self.redis)
        seen: dict[str, object] = {}

        def track_reclaim(redis, cfg):
            seen["reclaim_cfg"] = cfg
            return reclaim_pending(redis, cfg)

        def track_process(**kwargs):
            seen["process_cfg"] = kwargs["cfg"]
            seen["message"] = kwargs["message"]
            raise _StopLoop()

        def track_read(*args, **kwargs):
            seen["read"] = True
            raise _StopLoop()

        with redirect_stdout(io.StringIO()):
            with (
                patch.object(worker_main, "update_worker_runtime", lambda *args, **kwargs: None),
                patch.object(worker_main, "reclaim_pending", track_reclaim),
                patch.object(worker_main, "process_job", track_process),
                patch.object(worker_main, "read_one", track_read),
            ):
                try:
                    worker_main.run_message_loop(spy, base, object(), "memory")
                except _StopLoop:
                    pass
        self.assertIs(seen["reclaim_cfg"], base)
        process_cfg = seen["process_cfg"]
        self.assertIsInstance(process_cfg, Config)
        self.assertIsNot(process_cfg, base)
        self.assertEqual(process_cfg.llm_model, "override-model")
        self.assertEqual(process_cfg.llm_backend, "openai_compatible")
        self.assertEqual(process_cfg.reclaim_min_idle_ms, 1000)
        self.assertEqual(process_cfg.reclaim_batch_size, 10)
        self.assertEqual(process_cfg.job_lease_ttl_ms, 900000)
        self.assertEqual(process_cfg.consumer_name, "worker-B")
        self.assertEqual(process_cfg.max_retries, 2)
        self.assertNotIn("read", seen)
        self.assertEqual(seen["message"].message_id, message_id)
        autoclaims = [call for call in spy.calls if call[0] == "XAUTOCLAIM"]
        self.assertEqual(len(autoclaims), 1)
        self.assertEqual(autoclaims[0][3], "worker-B")
        self.assertEqual(autoclaims[0][4], "1000")
        self.assertEqual(autoclaims[0][5], "0-0")
        self.assertEqual(autoclaims[0][7], "10")
        self.assertNotIn("JUSTID", autoclaims[0])
        self.assertTrue(any(call[:2] == ("HGETALL", RUNTIME_CONFIG_KEY) for call in spy.calls))
        self.assertFalse(any(call[0] == "HSET" and call[1] == RUNTIME_CONFIG_KEY for call in spy.calls))
        self.assertFalse(any(len(call) > 1 and call[1] == "worker:runtime" for call in spy.calls))

    def test_raw_autoclaim_scan_stops_after_ten_times_count_and_cursor_resumes(self) -> None:
        # Redis 7.4.8 visits at most COUNT*10 PEL entries per XAUTOCLAIM. The
        # call then returns no messages and a cursor equal to the next pending
        # id, even though that id is idle. Feeding the cursor back continues
        # there (inclusive) and does not repeat the ids already claimed.
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(25)]
        self.deliver("worker-A", count=len(ids))
        for message_id in ids:
            self.set_idle(message_id, "worker-A", 500000)
        claimed: list[str] = []
        stopped = ""
        for _ in range(20):
            reply = self.raw_autoclaim("worker-B", 1000, "0-0", count=2)
            self.assertEqual(len(reply), 3, reply)
            page = [str(entry[0]) for entry in reply[1]]
            self.assertEqual(list(reply[2]), [])
            if not page:
                stopped = str(reply[0])
                break
            self.assertEqual(page, ids[len(claimed):len(claimed) + 2])
            claimed.extend(page)
        else:
            self.fail("XAUTOCLAIM from 0-0 never returned an empty page")
        self.assertEqual(claimed, ids[:20])
        self.assertEqual(stopped, ids[20])
        resumed = self.raw_autoclaim("worker-B", 1000, stopped, count=2)
        self.assertEqual([str(entry[0]) for entry in resumed[1]], ids[20:22])
        self.assertEqual(list(resumed[2]), [])
        rows = {str(row[0]): row for row in self._pel(count=30)}
        self.assertEqual(set(rows), set(ids))
        for message_id in ids[:22]:
            self.assertEqual(rows[message_id][1], "worker-B")
            self.assertEqual(int(rows[message_id][3]), 2)
        for message_id in ids[22:]:
            self.assertEqual(rows[message_id][1], "worker-A")
            self.assertEqual(int(rows[message_id][3]), 1)

    def test_reclaim_pending_follows_cursor_past_the_scan_window(self) -> None:
        """reclaim_pending must return idle entries past Redis's COUNT*10 scan.

        BUG: Redis 7.4 stops one XAUTOCLAIM after COUNT*10 PEL visits and
        returns the next id as the cursor (see
        test_raw_autoclaim_scan_stops_after_ten_times_count_and_cursor_resumes).
        reclaim_pending always restarts at 0-0 and discards that cursor
        (worker/queue/redis_stream.py:179-194). After the first COUNT*10 idle
        entries are claimed, every later call spends its scan on that fresh
        prefix and returns []. run_message_loop then blocks in read_one
        (worker/main.py:44-57), so the tail stays with the original consumer
        for as long as the prefix keeps being reclaimed. Correct behaviour:
        an empty reply whose cursor is not 0-0 is continued, and the next call
        returns the next idle id.
        """
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(12)]
        self.deliver("worker-seed", count=len(ids))
        for message_id in ids:
            self.set_idle(message_id, "worker-seed", 600000)
        cfg = self.cfg_with(consumer_name="worker-tail", reclaim_min_idle_ms=1000, reclaim_batch_size=1)
        for index in range(10):
            claimed = reclaim_pending(self.redis, cfg)
            self.assertEqual([message.message_id for message in claimed], [ids[index]])
        tail = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in tail], [ids[10]])
        self.assertEqual(tail[0].fields["n"], "10")
        self.assertEqual(tail[0].source, "reclaimed")

    def test_hundred_concurrent_reclaimers_take_each_entry_once(self) -> None:
        # Eight entries stay inside Redis's COUNT*10 scan (batch size 1 visits
        # at most 10 PEL rows). A larger PEL is the starvation case above, not
        # a race failure. One hundred consumers still compete; Redis runs each
        # XAUTOCLAIM to completion, so each id is claimed by one consumer.
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(8)]
        self.deliver("worker-seed", count=len(ids))
        for message_id in ids:
            self.set_idle(message_id, "worker-seed", 600000)
        barrier = threading.Barrier(100)
        # RedisClient opens a socket per command. A 100-wide connect to one
        # port trips Windows WSAEADDRINUSE (10048) once ephemeral ports sit in
        # TIME_WAIT. Four calls in flight still race inside Redis.
        slots = threading.Semaphore(4)
        results: list[tuple[str, list[str]]] = []
        errors: list[BaseException] = []
        lock = threading.Lock()

        def race(index: int) -> None:
            consumer = f"racer-{index:03d}"
            cfg = self.cfg_with(consumer_name=consumer, reclaim_min_idle_ms=120000, reclaim_batch_size=1)
            client = RedisClient(REDIS_ADDR, timeout=5.0)
            try:
                barrier.wait(10)
            except threading.BrokenBarrierError as exc:
                with lock:
                    errors.append(exc)
                return
            messages = None
            for _attempt in range(6):
                try:
                    with slots:
                        messages = reclaim_pending(client, cfg)
                    break
                except RedisConnectionError as exc:
                    # 10048 fails in connect(), before the command is sent.
                    if "10048" not in str(exc):
                        with lock:
                            errors.append(exc)
                        return
                    time.sleep(0.05)
            if messages is None:
                with lock:
                    errors.append(RuntimeError(f"{consumer} could not connect"))
                return
            with lock:
                results.append((consumer, [message.message_id for message in messages]))

        threads = [threading.Thread(target=race, args=(index,), daemon=True) for index in range(100)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(20)
        self.assertFalse(any(thread.is_alive() for thread in threads))
        self.assertEqual(errors, [])
        self.assertEqual(len(results), 100)
        claimed_by: dict[str, str] = {}
        for consumer, batch in results:
            self.assertLessEqual(len(batch), 1)
            for message_id in batch:
                self.assertNotIn(message_id, claimed_by)
                claimed_by[message_id] = consumer
        self.assertEqual(sorted(claimed_by), sorted(ids))
        rows = self.pending_detail(count=20)
        self.assertEqual(len(rows), len(ids))
        for row in rows:
            message_id = str(row[0])
            self.assertEqual(row[1], claimed_by[message_id])
            self.assertTrue(str(row[1]).startswith("racer-"))
            self.assertEqual(int(row[3]), 2)
            self.assertLess(int(row[2]), 60000)
        self.assertEqual(len(set(claimed_by.values())), len(ids))
