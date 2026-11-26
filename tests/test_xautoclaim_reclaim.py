"""Boundary tests for reclaim_pending and raw XAUTOCLAIM.

Redis-backed cases use RedisTestCase against a real Redis 7 server.
Command shape and reply parsing use FakeRedis and never open a socket.
Production code is not modified. expectedFailure tests assert the behaviour
that should replace a bug, so a fix shows up as an unexpected success.
"""
from __future__ import annotations

import os
import unittest
from unittest.mock import patch

from tests.redis_test_support import RedisTestCase
from worker.config import Config, load_config
from worker.models import StreamMessage
from worker.queue.redis_stream import read_one, reclaim_pending, xack

# Park entries far from the threshold so a few milliseconds of clock drift
# cannot flip "below" into "eligible". Equality is claimed because Redis
# treats idle >= min-idle as eligible and idle only moves forward.
_THRESHOLD_MS = 20_000
_GAP_MS = 5_000
_STALE_IDLE_MS = 60_000


class FakeRedis:
    """Records RESP commands and returns one scripted reply. No socket."""

    def __init__(self, reply: object = None) -> None:
        self.commands: list[tuple[str, ...]] = []
        self.reply = reply

    def command(self, *args: str) -> object:
        self.commands.append(tuple(args))
        return self.reply


def _cfg(**overrides: object) -> Config:
    base = dict(
        stream_key="news_comment_jobs",
        group_name="ai_workers",
        consumer_name="worker-1",
        reclaim_min_idle_ms=15000,
        reclaim_batch_size=10,
    )
    base.update(overrides)
    return Config(**base)  # type: ignore[arg-type]


class ReclaimPendingFakeRedisTests(unittest.TestCase):
    """reclaim_pending command shape and reply parsing. No Redis server."""

    def test_command_shape_is_xautoclaim_from_zero_with_count(self) -> None:
        redis = FakeRedis(["0-0", [], []])
        cfg = Config()
        self.assertEqual(reclaim_pending(redis, cfg), [])
        self.assertEqual(
            redis.commands,
            [(
                "XAUTOCLAIM",
                "news_comment_jobs",
                "ai_workers",
                "worker-1",
                "15000",
                "0-0",
                "COUNT",
                "10",
            )],
        )
        for part in redis.commands[0]:
            self.assertIsInstance(part, str)

    def test_command_shape_interpolates_cfg_but_start_stays_zero(self) -> None:
        redis = FakeRedis(["88-1", [["1-0", ["job_id", "j"]]], ["9-9"]])
        cfg = _cfg(
            stream_key="s",
            group_name="g",
            consumer_name="worker-2",
            reclaim_min_idle_ms=0,
            reclaim_batch_size=3,
        )
        messages = reclaim_pending(redis, cfg)
        self.assertEqual(
            redis.commands[0],
            ("XAUTOCLAIM", "s", "g", "worker-2", "0", "0-0", "COUNT", "3"),
        )
        self.assertEqual(
            redis.commands[1:],
            [("XACK", "s", "g", "9-9"), ("XDEL", "s", "9-9")],
        )
        self.assertEqual(messages[0].message_id, "1-0")
        self.assertEqual(messages[0].source, "reclaimed")

    def test_none_reply_returns_empty(self) -> None:
        redis = FakeRedis(None)
        self.assertEqual(reclaim_pending(redis, _cfg()), [])
        self.assertEqual(len(redis.commands), 1)

    def test_empty_list_reply_returns_empty(self) -> None:
        redis = FakeRedis([])
        self.assertEqual(reclaim_pending(redis, _cfg()), [])
        self.assertEqual(len(redis.commands), 1)

    def test_short_reply_returns_empty(self) -> None:
        cfg = _cfg()
        for reply in (["0-0"], [None], ["0-0",]):
            with self.subTest(reply=reply):
                redis = FakeRedis(reply)
                self.assertEqual(reclaim_pending(redis, cfg), [])
                self.assertEqual(len(redis.commands), 1)

    def test_non_list_reply_returns_empty(self) -> None:
        cfg = _cfg()
        for reply in ("OK", "", 0, 1, {"cursor": "0-0"}, ("0-0", []), b"OK"):
            with self.subTest(reply=reply):
                redis = FakeRedis(reply)
                self.assertEqual(reclaim_pending(redis, cfg), [])
                self.assertEqual(len(redis.commands), 1)

    def test_nil_or_empty_message_array_returns_empty(self) -> None:
        cfg = _cfg()
        for reply in (["0-0", None], ["0-0", []], ["0-0", None, ["deleted"]]):
            with self.subTest(reply=reply):
                self.assertEqual(reclaim_pending(FakeRedis(reply), cfg), [])

    def test_parses_entries_marks_source_reclaimed_and_stringifies(self) -> None:
        reply = [
            "0-0",
            [
                ["10-0", ["job_id", "j1", "retry_count", "2"]],
                ["11-0", []],
                ["12-0", ["n", 7]],
            ],
            [],
        ]
        messages = reclaim_pending(FakeRedis(reply), _cfg())
        self.assertEqual(
            messages[0],
            StreamMessage(
                message_id="10-0",
                fields={"job_id": "j1", "retry_count": "2"},
                source="reclaimed",
            ),
        )
        self.assertEqual(messages[1].fields, {})
        self.assertEqual(messages[1].source, "reclaimed")
        self.assertEqual(messages[2].fields, {"n": "7"})

    def test_skips_malformed_entries_and_ignores_deleted_ids(self) -> None:
        reply = [
            "50-0",
            [
                "not-a-list",
                ["only-one"],
                ["6-0", "not-a-field-list"],
                ["7-0", None],
                None,
                [],
                ["8-0", ["job_id", "kept", "job_id", "later"]],
            ],
            ["deleted-1", "deleted-2"],
        ]
        messages = reclaim_pending(FakeRedis(reply), _cfg())
        self.assertEqual([message.message_id for message in messages], ["8-0"])
        self.assertEqual(messages[0].fields, {"job_id": "later"})
        self.assertEqual(messages[0].source, "reclaimed")

    def test_two_element_reply_without_deleted_list_still_parses(self) -> None:
        reply = ["0-0", [["4-0", ["job_id", "only"]]]]
        messages = reclaim_pending(FakeRedis(reply), _cfg())
        self.assertEqual(messages[0].message_id, "4-0")
        self.assertEqual(messages[0].fields["job_id"], "only")

    def test_string_message_array_is_not_parsed_as_entries(self) -> None:
        # A bulk string in element [1] is iterated as characters, none of which
        # are [id, fields] pairs, so the call returns [] instead of raising.
        self.assertEqual(reclaim_pending(FakeRedis(["0-0", "abcd", []]), _cfg()), [])

    def test_non_iterable_message_array_returns_no_messages(self) -> None:
        # A non-iterable messages element is not a batch of entries.
        self.assertEqual(reclaim_pending(FakeRedis(["0-0", 5, []]), _cfg()), [])

    def test_odd_field_list_still_returns_valid_siblings(self) -> None:
        """Odd-length field arrays must not abort the whole reclaim batch.

        BUG: parse_stream_entries indexes field pairs with index+1 and does not
        guard an odd tail (worker/queue/redis_stream.py). IndexError escapes
        reclaim_pending. run_message_loop does not catch it, so one malformed
        entry kills the worker and drops every sibling in the batch.
        Correct behaviour: skip or truncate that entry and still return the
        well-formed messages around it.
        """
        reply = [
            "0-0",
            [
                ["1-0", ["job_id", "ok"]],
                ["2-0", ["job_id", "bad", "trailing"]],
                ["3-0", ["job_id", "also-ok"]],
            ],
            [],
        ]
        messages = reclaim_pending(FakeRedis(reply), _cfg())
        self.assertEqual([message.message_id for message in messages], ["1-0", "3-0"])

    def test_direct_config_is_unclamped_and_load_config_clamps_floors(self) -> None:
        direct = Config(reclaim_batch_size=0, reclaim_min_idle_ms=0, job_lease_ttl_ms=0)
        self.assertEqual(direct.reclaim_batch_size, 0)
        self.assertEqual(direct.reclaim_min_idle_ms, 0)
        self.assertEqual(direct.job_lease_ttl_ms, 0)

        with patch.dict(
            os.environ,
            {
                "RECLAIM_BATCH_SIZE": "0",
                "RECLAIM_MIN_IDLE_MS": "0",
                "JOB_LEASE_TTL_MS": "999",
            },
            clear=True,
        ):
            loaded = load_config()
        self.assertEqual(loaded.reclaim_batch_size, 1)
        self.assertEqual(loaded.reclaim_min_idle_ms, 1000)
        self.assertEqual(loaded.job_lease_ttl_ms, 1000)

        with patch.dict(
            os.environ,
            {
                "RECLAIM_BATCH_SIZE": "-3",
                "RECLAIM_MIN_IDLE_MS": "999",
                "JOB_LEASE_TTL_MS": "1000",
            },
            clear=True,
        ):
            loaded = load_config()
        self.assertEqual(loaded.reclaim_batch_size, 1)
        self.assertEqual(loaded.reclaim_min_idle_ms, 1000)
        self.assertEqual(loaded.job_lease_ttl_ms, 1000)

        with patch.dict(
            os.environ,
            {
                "RECLAIM_BATCH_SIZE": "4",
                "RECLAIM_MIN_IDLE_MS": "1001",
                "JOB_LEASE_TTL_MS": "5000",
            },
            clear=True,
        ):
            loaded = load_config()
        self.assertEqual(loaded.reclaim_batch_size, 4)
        self.assertEqual(loaded.reclaim_min_idle_ms, 1001)
        self.assertEqual(loaded.job_lease_ttl_ms, 5000)


class XAutoClaimReclaimTests(RedisTestCase):
    """reclaim_pending against a real Redis 7 server. Keys are per-test."""

    def _seed_pending(
        self,
        count: int,
        *,
        consumer: str = "other-worker",
        idle_ms: int | None = None,
    ) -> list[str]:
        self.setup_group()
        message_ids: list[str] = []
        for index in range(count):
            message_ids.append(self.add(job_id=self.new_job_id(), seq=str(index)))
        delivered = self.deliver(consumer, count=count)
        self.assertEqual(len(delivered), count)
        if idle_ms is not None:
            for message_id in message_ids:
                self.set_idle(message_id, consumer, idle_ms)
        return message_ids

    def _reclaim_ids(self, cfg: Config) -> list[str]:
        return [message.message_id for message in reclaim_pending(self.redis, cfg)]

    def _pel_ids(self) -> list[str]:
        return [str(row[0]) for row in self.pending_detail()]

    def _page(self, *, min_idle_ms: int, count: int, consumer: str = "worker-A") -> list[str]:
        """Follow the raw XAUTOCLAIM cursor until it returns 0-0."""
        seen: list[str] = []
        cursor = "0-0"
        for _ in range(30):
            reply = self.raw_autoclaim(consumer, min_idle_ms, start=cursor, count=count)
            self.assertEqual(len(reply), 3, reply)
            cursor = str(reply[0])
            self.assertIsInstance(reply[1], list)
            self.assertIsInstance(reply[2], list)
            seen.extend(str(entry[0]) for entry in reply[1])
            if cursor == "0-0":
                return seen
        self.fail("XAUTOCLAIM cursor never returned to 0-0")

    # ---- min-idle thresholds ----------------------------------------------

    def test_idle_just_below_min_idle_is_not_claimed(self) -> None:
        message_ids = self._seed_pending(1, idle_ms=_THRESHOLD_MS - _GAP_MS)
        before = self.pending_detail()[0]
        cfg = self.cfg_with(reclaim_min_idle_ms=_THRESHOLD_MS, reclaim_batch_size=10)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        after = self.pending_detail()[0]
        self.assertEqual(str(after[0]), message_ids[0])
        self.assertEqual(after[1], before[1])
        self.assertEqual(int(after[3]), int(before[3]))

    def test_idle_equal_to_min_idle_is_claimed(self) -> None:
        message_ids = self._seed_pending(1, idle_ms=_THRESHOLD_MS)
        before_deliveries = int(self.pending_detail()[0][3])
        cfg = self.cfg_with(reclaim_min_idle_ms=_THRESHOLD_MS, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], message_ids)
        self.assertEqual(claimed[0].source, "reclaimed")
        row = self.pending_detail()[0]
        self.assertEqual(row[1], cfg.consumer_name)
        self.assertEqual(int(row[3]), before_deliveries + 1)
        self.assertLess(int(row[2]), _GAP_MS)

    def test_idle_just_above_min_idle_is_claimed(self) -> None:
        message_ids = self._seed_pending(1, idle_ms=_THRESHOLD_MS + 1)
        cfg = self.cfg_with(reclaim_min_idle_ms=_THRESHOLD_MS, reclaim_batch_size=10)
        self.assertEqual(self._reclaim_ids(cfg), message_ids)
        self.assertEqual(self.pending_detail()[0][1], cfg.consumer_name)

    def test_min_idle_zero_claims_freshly_delivered_entries(self) -> None:
        message_ids = self._seed_pending(3)
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], message_ids)
        self.assertTrue(all(message.source == "reclaimed" for message in claimed))

    def test_negative_min_idle_claims_fresh_entries(self) -> None:
        # Redis clamps a negative min-idle to 0, so every pending entry is eligible.
        message_ids = self._seed_pending(2)
        cfg = self.cfg_with(reclaim_min_idle_ms=-1, reclaim_batch_size=10)
        self.assertEqual(self._reclaim_ids(cfg), message_ids)

    def test_huge_min_idle_claims_nothing_and_leaves_the_pel(self) -> None:
        message_ids = self._seed_pending(3, idle_ms=_STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=10**15, reclaim_batch_size=10)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.assertEqual(self._pel_ids(), message_ids)
        self.assertTrue(all(row[1] == "other-worker" for row in self.pending_detail()))
        reply = self.raw_autoclaim(cfg.consumer_name, 10**15, count=10)
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual(reply[1], [])
        self.assertEqual(reply[2], [])

    def test_mixed_idle_claims_only_entries_at_or_above_threshold(self) -> None:
        self.setup_group()
        specs = (
            ("below", _THRESHOLD_MS - _GAP_MS),
            ("equal", _THRESHOLD_MS),
            ("above", _THRESHOLD_MS + _GAP_MS),
            ("fresh", None),
        )
        ids: dict[str, str] = {}
        for name, _idle in specs:
            ids[name] = self.add(job_id=self.new_job_id(), bucket=name)
        self.assertEqual(len(self.deliver("other-worker", count=len(specs))), len(specs))
        for name, idle in specs:
            if idle is not None:
                self.set_idle(ids[name], "other-worker", idle)
        cfg = self.cfg_with(reclaim_min_idle_ms=_THRESHOLD_MS, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(
            [message.message_id for message in claimed],
            [ids["equal"], ids["above"]],
        )
        self.assertTrue(all(message.source == "reclaimed" for message in claimed))
        owners = {str(row[0]): row[1] for row in self.pending_detail()}
        self.assertEqual(owners[ids["equal"]], cfg.consumer_name)
        self.assertEqual(owners[ids["above"]], cfg.consumer_name)
        self.assertEqual(owners[ids["below"]], "other-worker")
        self.assertEqual(owners[ids["fresh"]], "other-worker")

    def test_never_delivered_entries_are_not_reclaimed(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id(), seq="new")
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=10, block_ms=1)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.assertEqual(self.pending_summary()[0], 0)
        message = read_one(self.redis, cfg)
        self.assertIsNotNone(message)
        assert message is not None
        self.assertEqual(message.message_id, message_id)
        self.assertEqual(message.source, "new")

    def test_reclaim_moves_ownership_resets_idle_and_does_not_ack(self) -> None:
        message_ids = self._seed_pending(1, idle_ms=_STALE_IDLE_MS)
        before = int(self.pending_detail()[0][3])
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], message_ids)
        self.assertEqual(self.pending_summary()[0], 1)
        row = self.pending_detail()[0]
        self.assertEqual(str(row[0]), message_ids[0])
        self.assertEqual(row[1], cfg.consumer_name)
        self.assertLess(int(row[2]), _GAP_MS)
        self.assertEqual(int(row[3]), before + 1)
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 1)

    def test_reclaim_preserves_fields_including_unicode_and_resp_bytes(self) -> None:
        self.setup_group()
        fields = {
            "job_id": self.new_job_id(),
            "title": "新闻标题",
            "note": "a\r\nb\x00c",
            "empty": "",
        }
        message_id = self.add(**fields)
        self.deliver("other-worker")
        self.set_idle(message_id, "other-worker", _STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(len(claimed), 1)
        self.assertEqual(claimed[0].message_id, message_id)
        self.assertEqual(claimed[0].source, "reclaimed")
        self.assertEqual(claimed[0].fields, fields)

    def test_empty_pel_returns_empty_and_raw_cursor_is_zero(self) -> None:
        self.setup_group()
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=10)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        reply = self.raw_autoclaim(cfg.consumer_name, 0, count=10)
        self.assertEqual(len(reply), 3)
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual(reply[1], [])
        self.assertEqual(reply[2], [])

    def test_consumer_reclaims_its_own_stale_pending(self) -> None:
        message_ids = self._seed_pending(2, consumer=self.cfg.consumer_name, idle_ms=_STALE_IDLE_MS)
        before = int(self.pending_detail()[0][3])
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        self.assertEqual(self._reclaim_ids(cfg), message_ids)
        rows = self.pending_detail()
        self.assertTrue(all(row[1] == cfg.consumer_name for row in rows))
        self.assertEqual(int(rows[0][3]), before + 1)

    def test_reclaim_collects_pending_owned_by_different_consumers(self) -> None:
        self.setup_group()
        first = self.add(job_id=self.new_job_id(), seq="0")
        second = self.add(job_id=self.new_job_id(), seq="1")
        self.assertEqual(len(self.deliver("worker-A", count=1)), 1)
        self.assertEqual(len(self.deliver("worker-B", count=1)), 1)
        self.set_idle(first, "worker-A", _STALE_IDLE_MS)
        self.set_idle(second, "worker-B", _STALE_IDLE_MS)
        cfg = self.cfg_with(consumer_name="worker-C", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        self.assertEqual(self._reclaim_ids(cfg), [first, second])
        owners = {str(row[0]): row[1] for row in self.pending_detail()}
        self.assertEqual(owners, {first: "worker-C", second: "worker-C"})

    def test_not_idle_prefix_does_not_hide_later_idle_entries(self) -> None:
        self.setup_group()
        early = [self.add(job_id=self.new_job_id(), seq=str(index)) for index in range(12)]
        late = [self.add(job_id=self.new_job_id(), seq=str(100 + index)) for index in range(3)]
        self.deliver("other-worker", count=len(early) + len(late))
        for message_id in late:
            self.set_idle(message_id, "other-worker", _STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=10_000, reclaim_batch_size=2)
        self.assertEqual(self._reclaim_ids(cfg), late[:2])
        self.assertEqual(self._reclaim_ids(cfg), late[2:])
        early_rows = [row for row in self.pending_detail() if str(row[0]) in set(early)]
        self.assertEqual(len(early_rows), len(early))
        self.assertTrue(all(row[1] == "other-worker" for row in early_rows))

    # ---- cursor ------------------------------------------------------------

    def test_raw_autoclaim_pages_with_count_until_cursor_zero(self) -> None:
        message_ids = self._seed_pending(5, idle_ms=_STALE_IDLE_MS)
        seen = self._page(min_idle_ms=1000, count=2)
        self.assertEqual(seen, message_ids)

    def test_raw_autoclaim_exact_count_completes_with_zero_cursor(self) -> None:
        message_ids = self._seed_pending(3, idle_ms=_STALE_IDLE_MS)
        reply = self.raw_autoclaim(self.cfg.consumer_name, 1000, start="0-0", count=3)
        self.assertEqual(len(reply), 3)
        self.assertEqual([str(entry[0]) for entry in reply[1]], message_ids)
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual(reply[2], [])

    def test_raw_ineligible_pel_scan_completes_with_zero_cursor(self) -> None:
        self._seed_pending(4, idle_ms=100)
        reply = self.raw_autoclaim(self.cfg.consumer_name, _STALE_IDLE_MS, start="0-0", count=2)
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual(reply[1], [])
        self.assertEqual(reply[2], [])
        self.assertEqual(len(self.pending_detail()), 4)

    def test_raw_restart_from_zero_skips_freshly_claimed_when_min_idle_positive(self) -> None:
        message_ids = self._seed_pending(4, idle_ms=_STALE_IDLE_MS)
        first = self.raw_autoclaim("worker-A", 1000, start="0-0", count=2)
        self.assertEqual([str(entry[0]) for entry in first[1]], message_ids[:2])
        self.assertNotEqual(str(first[0]), "0-0")
        # Same start id reclaim_pending hard-codes. Idle was reset, so the
        # head is skipped and the remainder is claimed.
        restarted = self.raw_autoclaim("worker-A", 1000, start="0-0", count=10)
        self.assertEqual([str(entry[0]) for entry in restarted[1]], message_ids[2:])
        self.assertEqual(str(restarted[0]), "0-0")

    def test_raw_restart_from_zero_with_min_idle_zero_repeats_the_first_batch(self) -> None:
        message_ids = self._seed_pending(4)
        first = self.raw_autoclaim("worker-A", 0, start="0-0", count=2)
        self.assertEqual([str(entry[0]) for entry in first[1]], message_ids[:2])
        self.assertNotEqual(str(first[0]), "0-0")
        second = self.raw_autoclaim("worker-A", 0, start="0-0", count=2)
        self.assertEqual([str(entry[0]) for entry in second[1]], message_ids[:2])

    def test_raw_cursor_reaches_entries_beyond_the_first_batch_at_min_idle_zero(self) -> None:
        message_ids = self._seed_pending(5)
        seen = self._page(min_idle_ms=0, count=2)
        self.assertEqual(seen, message_ids)

    def test_reclaim_pending_drains_backlog_larger_than_batch(self) -> None:
        message_ids = self._seed_pending(25, idle_ms=_STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        seen: list[str] = []
        sizes: list[int] = []
        for _ in range(6):
            batch = self._reclaim_ids(cfg)
            if not batch:
                break
            sizes.append(len(batch))
            seen.extend(batch)
        self.assertEqual(seen, message_ids)
        self.assertEqual(sizes, [10, 10, 5])
        self.assertEqual(self._reclaim_ids(cfg), [])

    def test_min_idle_zero_successive_calls_cover_entries_beyond_batch(self) -> None:
        """Successive reclaim_pending calls must surface entries past the batch.

        BUG: reclaim_pending (worker/queue/redis_stream.py) always passes start
        id 0-0 and discards the XAUTOCLAIM cursor. With reclaim_min_idle_ms == 0
        every pending entry is eligible, including ones just claimed, so each
        call returns the same first reclaim_batch_size ids. Entries past that
        batch are never returned. load_config clamps min-idle to >= 1000, but
        Config(...) does not. Correct behaviour: advance a cursor (and
        occasionally restart at 0-0) so repeated calls cover the whole PEL.
        """
        message_ids = self._seed_pending(5)
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=2)
        seen: list[str] = []
        for _ in range(6):
            for message_id in self._reclaim_ids(cfg):
                if message_id not in seen:
                    seen.append(message_id)
        self.assertEqual(seen, message_ids)

    # ---- COUNT -------------------------------------------------------------

    def test_batch_size_one_walks_pending_in_id_order(self) -> None:
        message_ids = self._seed_pending(3, idle_ms=_STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=1)
        self.assertEqual(self._reclaim_ids(cfg), [message_ids[0]])
        self.assertEqual(self._reclaim_ids(cfg), [message_ids[1]])
        self.assertEqual(self._reclaim_ids(cfg), [message_ids[2]])
        self.assertEqual(self._reclaim_ids(cfg), [])

    def test_batch_equal_to_pending_returns_all_then_nothing(self) -> None:
        message_ids = self._seed_pending(4, idle_ms=_STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=4)
        self.assertEqual(self._reclaim_ids(cfg), message_ids)
        self.assertEqual(self._reclaim_ids(cfg), [])
        reply = self.raw_autoclaim(cfg.consumer_name, 1000, count=10)
        self.assertEqual(str(reply[0]), "0-0")
        self.assertEqual(reply[1], [])

    def test_one_more_than_batch_is_split_across_two_calls(self) -> None:
        message_ids = self._seed_pending(5, idle_ms=_STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=4)
        self.assertEqual(self._reclaim_ids(cfg), message_ids[:4])
        self.assertEqual(self._reclaim_ids(cfg), message_ids[4:])
        self.assertEqual(self._reclaim_ids(cfg), [])

    def test_backlog_of_55_drains_in_batches_of_10(self) -> None:
        message_ids = self._seed_pending(55, idle_ms=_STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        seen: list[str] = []
        sizes: list[int] = []
        for _ in range(12):
            batch = self._reclaim_ids(cfg)
            if not batch:
                break
            sizes.append(len(batch))
            seen.extend(batch)
        self.assertEqual(seen, message_ids)
        self.assertEqual(sizes, [10, 10, 10, 10, 10, 5])

    def test_non_positive_batch_size_raises_count_error_and_leaves_pel(self) -> None:
        message_ids = self._seed_pending(2, idle_ms=_STALE_IDLE_MS)
        owners = [row[1] for row in self.pending_detail()]
        for batch_size in (0, -1):
            with self.subTest(batch_size=batch_size):
                cfg = self.cfg_with(reclaim_batch_size=batch_size, reclaim_min_idle_ms=0)
                with self.assertRaises(RuntimeError) as caught:
                    reclaim_pending(self.redis, cfg)
                self.assertIn("COUNT must be > 0", str(caught.exception))
        self.assertEqual(self._pel_ids(), message_ids)
        self.assertEqual([row[1] for row in self.pending_detail()], owners)

    def test_huge_count_claims_every_eligible_entry_and_skips_the_rest(self) -> None:
        self.setup_group()
        fresh = [self.add(job_id=self.new_job_id(), seq=f"f{index}") for index in range(2)]
        stale = [self.add(job_id=self.new_job_id(), seq=f"s{index}") for index in range(3)]
        self.deliver("other-worker", count=5)
        for message_id in stale:
            self.set_idle(message_id, "other-worker", _STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=100_000)
        self.assertEqual(self._reclaim_ids(cfg), stale)
        self.assertEqual(self._reclaim_ids(cfg), [])
        self.assertEqual(self._pel_ids(), fresh + stale)
        fresh_rows = [row for row in self.pending_detail() if str(row[0]) in set(fresh)]
        self.assertTrue(all(row[1] == "other-worker" for row in fresh_rows))

    def test_missing_group_raises_nogroup(self) -> None:
        with self.assertRaises(RuntimeError) as caught:
            reclaim_pending(self.redis, self.cfg)
        self.assertIn("NOGROUP", str(caught.exception))

    # ---- deleted stream entries -------------------------------------------

    def test_deleted_entry_below_min_idle_is_purged_live_sibling_stays(self) -> None:
        # Redis 7 removes a PEL row whose stream entry is already gone even when
        # that row has not reached min-idle. A live sibling under the same
        # threshold is left pending and is not returned. reclaim_pending must
        # not crash on the 3-element reply.
        self.setup_group()
        live_id = self.add(job_id=self.new_job_id(), seq="live")
        deleted_id = self.add(job_id=self.new_job_id(), seq="gone")
        self.deliver("other-worker", count=2)
        self.assertEqual(self.redis.command("XDEL", self.cfg.stream_key, deleted_id), 1)
        cfg = self.cfg_with(reclaim_min_idle_ms=_STALE_IDLE_MS, reclaim_batch_size=10)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.assertEqual(self._pel_ids(), [live_id])
        self.assertEqual(self.pending_detail()[0][1], "other-worker")

    def test_deleted_entries_are_purged_and_absent_from_the_result(self) -> None:
        self.setup_group()
        message_ids = [self.add(job_id=self.new_job_id(), seq=str(index)) for index in range(3)]
        self.deliver("other-worker", count=3)
        self.assertEqual(self.redis.command("XDEL", self.cfg.stream_key, *message_ids), 3)
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=10)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.assertEqual(self.pending_summary()[0], 0)
        self.assertEqual(self.pending_detail(), [])
        # A second call is a no-op: the ids are gone from the PEL, not requeued.
        self.assertEqual(reclaim_pending(self.redis, cfg), [])

    def test_stale_deleted_entry_is_purged_by_positive_min_idle(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id(), seq="gone")
        self.deliver("other-worker")
        self.set_idle(message_id, "other-worker", _STALE_IDLE_MS)
        self.assertEqual(self.redis.command("XDEL", self.cfg.stream_key, message_id), 1)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.assertEqual(self.pending_detail(), [])

    def test_live_entries_in_a_batch_with_deleted_siblings_are_returned(self) -> None:
        self.setup_group()
        message_ids = [self.add(job_id=self.new_job_id(), seq=str(index)) for index in range(4)]
        self.deliver("other-worker", count=4)
        deleted = (message_ids[1], message_ids[2])
        self.assertEqual(self.redis.command("XDEL", self.cfg.stream_key, *deleted), 2)
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(
            [message.message_id for message in claimed],
            [message_ids[0], message_ids[3]],
        )
        self.assertTrue(all(message.source == "reclaimed" for message in claimed))
        self.assertEqual(claimed[0].fields["seq"], "0")
        self.assertEqual(claimed[1].fields["seq"], "3")
        self.assertEqual(self._pel_ids(), [message_ids[0], message_ids[3]])
        for message_id in deleted:
            self.assertNotIn(message_id, self._pel_ids())

    def test_raw_autoclaim_lists_deleted_ids_in_the_third_element(self) -> None:
        self.setup_group()
        message_ids = [self.add(job_id=self.new_job_id(), seq=str(index)) for index in range(3)]
        self.deliver("other-worker", count=3)
        self.redis.command("XDEL", self.cfg.stream_key, message_ids[0], message_ids[2])
        reply = self.raw_autoclaim(self.cfg.consumer_name, 0, start="0-0", count=10)
        self.assertEqual(len(reply), 3)
        self.assertEqual([str(entry[0]) for entry in reply[1]], [message_ids[1]])
        self.assertEqual([str(item) for item in reply[2]], [message_ids[0], message_ids[2]])
        self.assertEqual(self._pel_ids(), [message_ids[1]])
        # The 3-element reply is what reclaim_pending must tolerate. Element [2]
        # is not turned into StreamMessages and the deleted ids are not acked
        # by us; Redis already removed them from the PEL.
        cfg = self.cfg_with(reclaim_min_idle_ms=0, reclaim_batch_size=10)
        again = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in again], [message_ids[1]])
        self.assertNotIn(message_ids[0], [message.message_id for message in again])

    def test_xack_drops_only_the_acked_reclaimed_entry(self) -> None:
        message_ids = self._seed_pending(2, idle_ms=_STALE_IDLE_MS)
        cfg = self.cfg_with(reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], message_ids)
        self.assertEqual(self.pending_summary()[0], 2)
        xack(self.redis, cfg, claimed[0].message_id)
        self.assertEqual(self._pel_ids(), [claimed[1].message_id])
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 2)
