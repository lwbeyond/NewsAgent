"""XAUTOCLAIM pending-entry semantics, client parsing, and the worker reclaim loop.

Real Redis (see tests/redis_test_support.py). Production code is not modified.
Tests named test_BUG_* lock in current broken behaviour. expectedFailure tests
assert the behaviour that should replace it, so a fix shows up as an unexpected
success.
"""
from __future__ import annotations

import io
import socket
import time
import unittest
from contextlib import ExitStack, redirect_stdout
from unittest.mock import patch

from tests.redis_test_support import REDIS_ADDR, RedisTestCase
from worker.queue.redis_stream import (
    RedisClient,
    RedisConnectionError,
    ensure_group,
    parse_stream_entries,
    read_one,
    reclaim_pending,
    xack,
    acquire_job_lease,
    release_job_lease,
)
import worker.main as worker_main


class _StopLoop(BaseException):
    """Aborts run_message_loop. BaseException so per-message Exception handlers do not swallow it."""
    pass


class _ScriptedRedis:
    def __init__(self, reply):
        self.reply = reply
        self.calls: list[tuple] = []

    def command(self, *args):
        self.calls.append(args)
        if isinstance(self.reply, BaseException):
            raise self.reply
        return self.reply


class RedisClientProtocolTests(unittest.TestCase):
    """RESP reader behaviour. No server required."""

    def _client(self) -> RedisClient:
        return RedisClient("127.0.0.1:1", timeout=0.2)

    def test_read_decodes_nil_bulk_inside_arrays(self) -> None:
        client = self._client()
        # XAUTOCLAIM-shaped: cursor, one entry with a nil value, deleted-id array.
        payload = (
            b"*3\r\n"
            b"$3\r\n0-0\r\n"
            b"*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nk\r\n$-1\r\n"
            b"*1\r\n$3\r\n2-0\r\n"
        )
        parsed = client._read(io.BytesIO(payload))
        self.assertEqual(parsed[0], "0-0")
        self.assertEqual(parsed[1], [["1-0", ["k", None]]])
        self.assertEqual(parsed[2], ["2-0"])
        self.assertIsNone(client._read(io.BytesIO(b"$-1\r\n")))
        self.assertIsNone(client._read(io.BytesIO(b"*-1\r\n")))
        self.assertEqual(client._read(io.BytesIO(b"*0\r\n")), [])
        self.assertEqual(client._read(io.BytesIO(b"$0\r\n\r\n")), "")
        self.assertEqual(client._read(io.BytesIO(b"+OK\r\n")), "OK")
        self.assertEqual(client._read(io.BytesIO(b":0\r\n")), 0)
        self.assertEqual(client._read(io.BytesIO(b":-2\r\n")), -2)
        with self.assertRaises(RuntimeError) as ctx:
            client._read(io.BytesIO(b"-NOGROUP No such key\r\n"))
        self.assertIn("NOGROUP", str(ctx.exception))

    def test_read_rejects_unexpected_prefix(self) -> None:
        client = self._client()
        with self.assertRaises(RuntimeError) as ctx:
            client._read(io.BytesIO(b"?nope\r\n"))
        self.assertIn("unexpected redis response prefix", str(ctx.exception))

    def test_read_connection_closed_raises(self) -> None:
        client = self._client()
        with self.assertRaises(RedisConnectionError):
            client._read(io.BytesIO(b""))


class XautoclaimPelSemanticsTests(RedisTestCase):
    def _consumer_names(self) -> set[str]:
        raw = self.redis.command("XINFO", "CONSUMERS", self.cfg.stream_key, self.cfg.group_name) or []
        names: set[str] = set()
        for entry in raw:
            if not isinstance(entry, list):
                raise AssertionError(f"unexpected XINFO CONSUMERS entry: {raw!r}")
            for index in range(0, len(entry) - 1, 2):
                if str(entry[index]) == "name":
                    names.add(str(entry[index + 1]))
        return names

    def _xadd_binary(self, fields: dict[bytes, bytes]) -> None:
        parts: list[bytes] = [b"XADD", self.cfg.stream_key.encode(), b"*"]
        for key, value in fields.items():
            parts.extend([key, value])
        payload = f"*{len(parts)}\r\n".encode()
        for part in parts:
            payload += b"$" + str(len(part)).encode() + b"\r\n" + part + b"\r\n"
        host, port_s = REDIS_ADDR.split(":", 1)
        with socket.create_connection((host, int(port_s)), timeout=2.0) as sock:
            sock.settimeout(2.0)
            sock.sendall(payload)
            reply = b""
            while b"\r\n" not in reply:
                chunk = sock.recv(256)
                if not chunk:
                    break
                reply += chunk
        if reply.startswith(b"-"):
            raise AssertionError(reply.decode("utf-8", "replace"))

    def _run_loop(self, cfg, process, read, reclaim=None) -> None:
        with ExitStack() as stack:
            stack.enter_context(redirect_stdout(io.StringIO()))
            stack.enter_context(patch.object(worker_main, "apply_runtime_overrides", lambda redis, base: base))
            stack.enter_context(patch.object(worker_main, "update_worker_runtime", lambda *args, **kwargs: None))
            stack.enter_context(patch.object(worker_main, "process_job", process))
            stack.enter_context(patch.object(worker_main, "read_one", read))
            if reclaim is not None:
                stack.enter_context(patch.object(worker_main, "reclaim_pending", reclaim))
            worker_main.run_message_loop(self.redis, cfg, object(), "memory")

    # ---- parse / protocol -------------------------------------------------

    def test_parse_skips_malformed_items_and_nil_entries(self) -> None:
        # A Redis 6.2 XAUTOCLAIM deleted entry is [id, None]. Skipping it without
        # an ack leaves that id in the PEL forever on 6.2. Redis 7 reports those
        # ids in XAUTOCLAIM element [2] instead, which reclaim_pending also ignores.
        raw = [
            "not-a-list",
            ["only-one"],
            ["1-0", "not-a-list"],
            ["2-0", None],
            ["3-0", ["job_id", "keep", "n", 7]],
            ["4-0", []],
            None,
            ["5-0", ["a", "1", "a", "2"]],
        ]
        messages = parse_stream_entries(raw, "reclaimed")
        by_id = {message.message_id: message for message in messages}
        self.assertEqual(set(by_id), {"3-0", "4-0", "5-0"})
        self.assertEqual(by_id["3-0"].fields, {"job_id": "keep", "n": "7"})
        self.assertEqual(by_id["3-0"].source, "reclaimed")
        self.assertEqual(by_id["4-0"].fields, {})
        self.assertEqual(by_id["5-0"].fields["a"], "2")
        self.assertEqual(parse_stream_entries(None, "new"), [])
        self.assertEqual(parse_stream_entries([], "new"), [])

    def test_nil_field_value_is_empty_not_the_string_none(self) -> None:
        # A nil bulk string is a missing value, not the literal text "None".
        messages = parse_stream_entries([["1-0", ["job_id", None]]], "reclaimed")
        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0].fields["job_id"], "")
        self.assertNotEqual(messages[0].fields["job_id"], "None")

    def test_odd_length_field_list_does_not_drop_the_batch(self) -> None:
        """Odd-length field arrays must not abort parsing of the whole batch.

        BUG: parse_stream_entries (redis_stream.py, the fields dict comprehension)
        indexes index+1 with no bounds check and raises IndexError. Other malformed
        shapes are skipped. reclaim_pending and read_one do not catch IndexError,
        and run_message_loop only survives RedisConnectionError, so one odd entry
        kills the worker and discards every valid sibling in the same batch.
        Correct behaviour: skip the odd entry (or ignore the trailing key) and
        still return the valid messages around it.
        """
        messages = parse_stream_entries(
            [
                ["1-0", ["job_id", "ok"]],
                ["2-0", ["job_id", "bad", "trailing"]],
                ["3-0", ["job_id", "also-ok"]],
            ],
            "reclaimed",
        )
        self.assertEqual([message.message_id for message in messages], ["1-0", "3-0"])

    def test_reclaim_pending_always_starts_at_zero_and_drops_extra_reply_elements(self) -> None:
        scripted = _ScriptedRedis(
            ["99-9", [["5-1", ["job_id", "j", "k", "v"]]], ["7-1"]],
        )
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1500, reclaim_batch_size=4)
        messages = reclaim_pending(scripted, cfg)
        self.assertEqual(
            scripted.calls[0],
            (
                "XAUTOCLAIM",
                cfg.stream_key,
                cfg.group_name,
                "worker-B",
                "1500",
                "0-0",
                "COUNT",
                "4",
            ),
        )
        self.assertEqual(
            scripted.calls[1:],
            [
                ("XACK", cfg.stream_key, cfg.group_name, "7-1"),
                ("XDEL", cfg.stream_key, "7-1"),
            ],
        )
        self.assertEqual(len(messages), 1)
        self.assertEqual(messages[0].message_id, "5-1")
        self.assertEqual(messages[0].fields, {"job_id": "j", "k": "v"})
        self.assertEqual(messages[0].source, "reclaimed")
        for reply in (None, [], ["0-0"], "OK", 1):
            client = _ScriptedRedis(reply)
            self.assertEqual(reclaim_pending(client, cfg), [])
            self.assertEqual(len(client.calls), 1)
        deleted_only = _ScriptedRedis(["0-0", None, ["9-9"]])
        self.assertEqual(reclaim_pending(deleted_only, cfg), [])
        self.assertEqual(deleted_only.calls[0][0], "XAUTOCLAIM")
        self.assertEqual(deleted_only.calls[1], ("XACK", cfg.stream_key, cfg.group_name, "9-9"))
        self.assertEqual(deleted_only.calls[2], ("XDEL", cfg.stream_key, "9-9"))

    def test_read_one_nil_entry_acks_and_returns_none(self) -> None:
        # A Redis 6.2 deleted entry arrives as [id, None]. Ack that id and
        # return None so the PEL row does not stay pending forever.
        scripted = _ScriptedRedis([[self.cfg.stream_key, [["8-0", None]]]])
        self.assertIsNone(read_one(scripted, self.cfg))
        self.assertEqual(scripted.calls[0][0], "XREADGROUP")
        self.assertEqual(scripted.calls[1][0], "XACK")
        self.assertEqual(scripted.calls[1][-1], "8-0")

    # ---- claiming ---------------------------------------------------------

    def test_reclaim_transfers_ownership_and_increments_delivery_count(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id(), kind="owned")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 8000)
        before = int(self.pending_detail()[0][3])
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [message_id])
        self.assertEqual(claimed[0].source, "reclaimed")
        self.assertEqual(claimed[0].fields["kind"], "owned")
        row = self.pending_detail()[0]
        self.assertEqual(row[0], message_id)
        self.assertEqual(row[1], "worker-B")
        self.assertEqual(int(row[3]), before + 1)
        self.assertLess(int(row[2]), 3000)
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 1)

    def test_reclaim_creates_consumer_implicitly(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 5000)
        self.assertIn("worker-A", self._consumer_names())
        self.assertNotIn("worker-C", self._consumer_names())
        cfg = self.cfg_with(consumer_name="worker-C", reclaim_min_idle_ms=1000)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [message_id])
        self.assertIn("worker-C", self._consumer_names())
        self.assertEqual(self.pending_detail()[0][1], "worker-C")

    def test_xack_after_claim_is_by_id_not_by_owner(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 5000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000)
        self.assertEqual([message.message_id for message in reclaim_pending(self.redis, cfg)], [message_id])
        self.assertEqual(self.pending_detail()[0][1], "worker-B")
        original = RedisClient(REDIS_ADDR, timeout=5.0)
        claimer = RedisClient(REDIS_ADDR, timeout=5.0)
        # XACK carries no consumer. The original consumer's ack still deletes the
        # PEL row the claimer now owns, and the claimer's later ack is a no-op.
        self.assertEqual(original.command("XACK", self.cfg.stream_key, self.cfg.group_name, message_id), 1)
        self.assertEqual(claimer.command("XACK", self.cfg.stream_key, self.cfg.group_name, message_id), 0)
        self.assertEqual(self.pending_detail(), [])

    def test_same_consumer_can_reclaim_its_own_entries(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 5000)
        before = int(self.pending_detail()[0][3])
        cfg = self.cfg_with(consumer_name="worker-A", reclaim_min_idle_ms=1000)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [message_id])
        row = self.pending_detail()[0]
        self.assertEqual(row[1], "worker-A")
        self.assertEqual(int(row[3]), before + 1)

    def test_empty_pel_reclaim_returns_no_messages(self) -> None:
        self.setup_group()
        cfg = self.cfg_with(reclaim_min_idle_ms=0)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        raw = self.raw_autoclaim("worker-A", 0)
        self.assertEqual(raw[0], "0-0")
        self.assertEqual(raw[1], [])
        self.assertEqual(raw[2], [])
        self.assertEqual(self.pending_detail(), [])

    def test_reclaim_and_read_missing_group_raise_nogroup(self) -> None:
        self.add(job_id="present")
        with self.assertRaises(RuntimeError) as ctx:
            reclaim_pending(self.redis, self.cfg)
        self.assertIn("NOGROUP", str(ctx.exception))
        with self.assertRaises(RuntimeError) as ctx:
            read_one(self.redis, self.cfg_with(block_ms=50))
        self.assertIn("NOGROUP", str(ctx.exception))

    def test_reclaim_and_read_missing_stream_raise_nogroup(self) -> None:
        with self.assertRaises(RuntimeError) as ctx:
            reclaim_pending(self.redis, self.cfg)
        self.assertIn("NOGROUP", str(ctx.exception))
        with self.assertRaises(RuntimeError) as ctx:
            read_one(self.redis, self.cfg_with(block_ms=50))
        self.assertIn("NOGROUP", str(ctx.exception))

    def test_wrongtype_raises_for_group_create_reclaim_and_read(self) -> None:
        self.redis.command("SET", self.cfg.stream_key, "not-a-stream")
        for call in (
            lambda: ensure_group(self.redis, self.cfg),
            lambda: reclaim_pending(self.redis, self.cfg),
            lambda: read_one(self.redis, self.cfg_with(block_ms=50)),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                call()
            self.assertIn("WRONGTYPE", str(ctx.exception))

    def test_reclaim_skips_entries_below_min_idle(self) -> None:
        self.setup_group()
        fresh_id = self.add(job_id=self.new_job_id(), bucket="fresh")
        stale_id = self.add(job_id=self.new_job_id(), bucket="stale")
        self.deliver("worker-A", count=2)
        self.set_idle(stale_id, "worker-A", 30000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=10000)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [stale_id])
        owners = {row[0]: row[1] for row in self.pending_detail()}
        self.assertEqual(owners[fresh_id], "worker-A")
        self.assertEqual(owners[stale_id], "worker-B")

    def test_reclaim_resets_idle_so_immediate_second_claim_is_empty(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 20000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000)
        first = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in first], [message_id])
        second = reclaim_pending(self.redis, cfg)
        self.assertEqual(second, [])
        self.assertLess(int(self.pending_detail()[0][2]), 1000)

    def test_reclaim_batch_restarts_at_zero_but_still_reaches_the_rest(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(9)]
        self.deliver("worker-A", count=9)
        for message_id in ids:
            self.set_idle(message_id, "worker-A", 20000)
        raw = self.raw_autoclaim("worker-B", 1000, count=4)
        self.assertEqual(len(raw[1]), 4)
        self.assertNotEqual(str(raw[0]), "0-0")
        raw_ids = {row[0] for row in raw[1]}
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, reclaim_batch_size=10)
        rest = reclaim_pending(self.redis, cfg)
        rest_ids = {message.message_id for message in rest}
        self.assertEqual(rest_ids, set(ids) - raw_ids)
        self.assertTrue(rest_ids.isdisjoint(raw_ids))

    def test_reclaim_reaches_idle_entry_behind_fresh_pel_prefix(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(25)]
        self.deliver("worker-A", count=25)
        self.set_idle(ids[-1], "worker-A", 60000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=5000, reclaim_batch_size=10)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in claimed], [ids[-1]])

    def test_zero_min_idle_second_call_reaches_the_next_entry(self) -> None:
        # min-idle 0 leaves every pending entry eligible, including one just
        # claimed. reclaim_pending remembers the XAUTOCLAIM cursor so the next
        # call returns the following id instead of the same head.
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(3)]
        self.deliver("worker-A", count=3)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=0, reclaim_batch_size=1)
        first = reclaim_pending(self.redis, cfg)
        second = reclaim_pending(self.redis, cfg)
        self.assertEqual(first[0].message_id, ids[0])
        self.assertEqual(second[0].message_id, ids[1])
        self.assertEqual(second[0].fields["n"], "1")

    # ---- round trip -------------------------------------------------------

    def test_unicode_nul_crlf_emoji_and_empty_values_round_trip(self) -> None:
        fields = {
            "job_id": self.new_job_id(),
            "text": "你好\x00world\r\nline2\rline3",
            "emoji": "新闻😀🎉",
            "empty": "",
            "spaced": "  ",
        }
        self.setup_group()
        message_id = self.add(**fields)
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 5000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(len(claimed), 1)
        self.assertEqual(claimed[0].message_id, message_id)
        self.assertEqual(claimed[0].fields, fields)

    def test_large_value_and_many_fields_round_trip(self) -> None:
        blob = "B" * (1 << 20)
        many = {f"f{index}": f"v{index}-α" for index in range(40)}
        many["job_id"] = self.new_job_id()
        many["blob"] = blob
        self.setup_group()
        message_id = self.add(**many)
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 5000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000)
        claimed = reclaim_pending(self.redis, cfg)
        self.assertEqual(claimed[0].message_id, message_id)
        self.assertEqual(claimed[0].fields, many)
        self.assertEqual(len(claimed[0].fields["blob"]), 1 << 20)

    def test_non_utf8_bulk_string_is_readable(self) -> None:
        """Binary field values must not escape as a bare UnicodeDecodeError.

        BUG: RedisClient._read decodes every bulk string with strict utf-8
        (redis_stream.py). command() only turns OSError into RedisConnectionError.
        run_message_loop does not catch UnicodeDecodeError, so one binary payload
        kills the worker. Correct behaviour: decode losslessly, or raise
        RedisConnectionError.
        """
        self._xadd_binary({b"job_id": b"bin", b"blob": b"\xff\xfe"})
        entries = self.redis.command("XRANGE", self.cfg.stream_key, "-", "+")
        self.assertIsInstance(entries, list)
        self.assertTrue(entries)

    def test_mget_nil_bulk_inside_real_array(self) -> None:
        missing_a = f"test:{self.run_id}:missing-a"
        missing_b = f"test:{self.run_id}:missing-b"
        present = f"test:{self.run_id}:present"
        self._extra_keys.extend([missing_a, missing_b, present])
        self.redis.command("SET", present, "ok")
        self.assertEqual(self.redis.command("MGET", missing_a, present, missing_b), [None, "ok", None])

    # ---- xack -------------------------------------------------------------

    def test_xack_twice_second_returns_zero(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.deliver("worker-A")
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, self.cfg.group_name, message_id), 1)
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, self.cfg.group_name, message_id), 0)
        self.assertEqual(self.pending_detail(), [])
        ranged = self.redis.command("XRANGE", self.cfg.stream_key, message_id, message_id)
        self.assertEqual(ranged[0][0], message_id)

    def test_xack_wrapper_returns_ack_count_and_clears_the_pel(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.deliver("worker-A")
        self.assertEqual(xack(self.redis, self.cfg, message_id), 1)
        self.assertEqual(xack(self.redis, self.cfg, message_id), 0)
        self.assertEqual(self.pending_detail(), [])

    def test_xack_id_not_in_pel_returns_zero(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, self.cfg.group_name, message_id), 0)
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, self.cfg.group_name, "0-1"), 0)
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 1)
        self.assertEqual(self.pending_detail(), [])

    def test_reclaim_after_ack_returns_nothing_and_stream_entry_remains(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id(), kind="stay")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 5000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000)
        self.assertEqual(len(reclaim_pending(self.redis, cfg)), 1)
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, self.cfg.group_name, message_id), 1)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        ranged = self.redis.command("XRANGE", self.cfg.stream_key, message_id, message_id)
        self.assertEqual(ranged[0][0], message_id)
        self.assertIn("stay", ranged[0][1])

    def test_xdel_then_xack_removes_the_pel_row(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id())
        self.deliver("worker-A")
        self.assertEqual(self.redis.command("XDEL", self.cfg.stream_key, message_id), 1)
        self.assertEqual(len(self.pending_detail()), 1)
        self.assertEqual(self.redis.command("XACK", self.cfg.stream_key, self.cfg.group_name, message_id), 1)
        self.assertEqual(self.pending_detail(), [])
        self.assertEqual(reclaim_pending(self.redis, self.cfg_with(reclaim_min_idle_ms=0)), [])
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 0)

    def test_xdel_then_reclaim_drops_deleted_id_from_pel_on_redis7(self) -> None:
        # Redis 7 XAUTOCLAIM deletes missing stream ids from the PEL and lists them
        # in reply element [2]. reclaim_pending ignores that element. On 6.2 those
        # ids are [id, None] inside element [1], parse_stream_entries skips them,
        # and nothing acks them, so they would stay pending forever.
        self.setup_group()
        raw_id = self.add(job_id=self.new_job_id(), bucket="raw")
        prod_id = self.add(job_id=self.new_job_id(), bucket="prod")
        self.deliver("worker-A", count=2)
        self.set_idle(raw_id, "worker-A", 20000)
        self.set_idle(prod_id, "worker-A", 20000)
        self.redis.command("XDEL", self.cfg.stream_key, raw_id)
        raw = self.raw_autoclaim("worker-B", 1000)
        self.assertIn(raw_id, raw[2])
        self.assertNotIn(raw_id, [row[0] for row in raw[1]])
        self.redis.command("XDEL", self.cfg.stream_key, prod_id)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000)
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.assertEqual(self.pending_detail(), [])

    # ---- ensure_group / read_one ------------------------------------------

    def test_ensure_group_mkstream_and_busygroup_is_idempotent(self) -> None:
        self.assertEqual(self.redis.command("EXISTS", self.cfg.stream_key), 0)
        ensure_group(self.redis, self.cfg)
        self.assertEqual(self.redis.command("TYPE", self.cfg.stream_key), "stream")
        ensure_group(self.redis, self.cfg)
        groups = self.redis.command("XINFO", "GROUPS", self.cfg.stream_key)
        self.assertEqual(len(groups), 1)

    def test_ensure_group_create_uses_zero_id_and_mkstream(self) -> None:
        scripted = _ScriptedRedis("OK")
        ensure_group(scripted, self.cfg)
        self.assertEqual(
            scripted.calls,
            [("XGROUP", "CREATE", self.cfg.stream_key, self.cfg.group_name, "0", "MKSTREAM")],
        )
        busy = _ScriptedRedis(RuntimeError("BUSYGROUP Consumer Group name already exists"))
        ensure_group(busy, self.cfg)

    def test_ensure_group_at_id_zero_delivers_preexisting_entries(self) -> None:
        before = self.add(job_id=self.new_job_id(), when="before")
        self.setup_group()
        after = self.add(job_id=self.new_job_id(), when="after")
        got = self.deliver("worker-A", count=10)
        self.assertEqual([row[0] for row in got], [before, after])

    def test_ensure_group_does_not_swallow_unrelated_busygroup_substring(self) -> None:
        """Only the real BUSYGROUP error may be ignored.

        BUG: ensure_group treats any RuntimeError whose text contains the
        substring BUSYGROUP as success (redis_stream.py). Correct behaviour:
        ignore only Redis's BUSYGROUP error and re-raise everything else.
        """

        class Raiser:
            def command(self, *args):
                raise RuntimeError("WRONGTYPE BUSYGROUP happened to appear")

        with self.assertRaises(RuntimeError):
            ensure_group(Raiser(), self.cfg)

    def test_read_one_returns_none_when_the_group_is_idle(self) -> None:
        self.setup_group()
        cfg = self.cfg_with(block_ms=300)
        started = time.monotonic()
        self.assertIsNone(read_one(self.redis, cfg))
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 0.15)
        self.assertLess(elapsed, 1.5)

    def test_read_one_returns_exactly_one_new_message(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(4)]
        cfg = self.cfg_with(block_ms=200)
        first = read_one(self.redis, cfg)
        self.assertIsNotNone(first)
        self.assertEqual(first.message_id, ids[0])
        self.assertEqual(first.source, "new")
        self.assertEqual(first.fields["n"], "0")
        self.assertEqual(len(self.pending_detail()), 1)
        second = read_one(self.redis, cfg)
        self.assertIsNotNone(second)
        self.assertEqual(second.message_id, ids[1])
        self.assertEqual(len(self.pending_detail()), 2)
        self.assertEqual(self.redis.command("XLEN", self.cfg.stream_key), 4)

    def test_read_one_then_other_consumer_reclaims_only_the_pending_entry(self) -> None:
        self.setup_group()
        ids = [self.add(job_id=self.new_job_id(), n=str(index)) for index in range(3)]
        cfg_a = self.cfg_with(consumer_name="worker-A", block_ms=200)
        first = read_one(self.redis, cfg_a)
        self.assertIsNotNone(first)
        self.assertEqual(first.message_id, ids[0])
        cfg_b = self.cfg_with(consumer_name="worker-B", block_ms=200, reclaim_min_idle_ms=1000)
        second = read_one(self.redis, cfg_b)
        self.assertIsNotNone(second)
        self.assertEqual(second.message_id, ids[1])
        self.assertEqual(second.source, "new")
        self.set_idle(ids[0], "worker-A", 8000)
        reclaimed = reclaim_pending(self.redis, cfg_b)
        self.assertEqual([message.message_id for message in reclaimed], [ids[0]])
        self.assertEqual(reclaimed[0].source, "reclaimed")
        owners = {row[0]: row[1] for row in self.pending_detail()}
        self.assertEqual(owners[ids[0]], "worker-B")
        self.assertEqual(owners[ids[1]], "worker-B")
        self.assertNotIn(ids[2], owners)
        third = read_one(self.redis, cfg_b)
        self.assertIsNotNone(third)
        self.assertEqual(third.message_id, ids[2])

    def test_block_longer_than_client_timeout_returns_none(self) -> None:
        # read_one keeps the socket open for block_ms plus a margin, so a
        # blocking read of an empty stream returns None instead of
        # RedisConnectionError when the client timeout is shorter than BLOCK.
        self.setup_group()
        client = RedisClient(REDIS_ADDR, timeout=0.3)
        cfg = self.cfg_with(block_ms=1000)
        started = time.monotonic()
        self.assertIsNone(read_one(client, cfg))
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 0.8)
        self.assertLess(elapsed, 2.5)

    # ---- message loop -----------------------------------------------------

    def test_loop_processes_reclaimed_before_new_and_skips_the_blocking_read(self) -> None:
        self.setup_group()
        old_ids = [self.add(job_id=self.new_job_id(), kind="old", n=str(index)) for index in range(2)]
        self.deliver("worker-A", count=2)
        for message_id in old_ids:
            self.set_idle(message_id, "worker-A", 20000)
        new_id = self.add(job_id=self.new_job_id(), kind="new")
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, block_ms=200)
        seen: list[tuple[str, str, int]] = []
        reads = {"n": 0}
        real_read = worker_main.read_one

        def track_read(redis, read_cfg):
            reads["n"] += 1
            if reads["n"] > 3:
                raise _StopLoop()
            return real_read(redis, read_cfg)

        def track_process(**kwargs):
            message = kwargs["message"]
            seen.append((message.message_id, message.source, reads["n"]))
            if len(seen) >= 3:
                raise _StopLoop()

        with self.assertRaises(_StopLoop):
            self._run_loop(cfg, track_process, track_read)
        self.assertEqual([row[0] for row in seen], [old_ids[0], old_ids[1], new_id])
        self.assertEqual([row[1] for row in seen], ["reclaimed", "reclaimed", "new"])
        self.assertEqual(seen[0][2], 0)
        self.assertEqual(seen[1][2], 0)
        self.assertEqual(seen[2][2], 1)

    def test_loop_uses_read_one_when_nothing_is_pending(self) -> None:
        self.setup_group()
        message_id = self.add(job_id=self.new_job_id(), kind="fresh")
        cfg = self.cfg_with(consumer_name="worker-A", reclaim_min_idle_ms=1000, block_ms=200)
        seen: list[tuple[str, str]] = []
        reads = {"n": 0}
        reclaims = {"n": 0}
        real_read = worker_main.read_one
        real_reclaim = worker_main.reclaim_pending

        def track_reclaim(redis, reclaim_cfg):
            reclaims["n"] += 1
            if reclaims["n"] > 4:
                raise _StopLoop()
            return real_reclaim(redis, reclaim_cfg)

        def track_read(redis, read_cfg):
            reads["n"] += 1
            if reads["n"] > 3:
                raise _StopLoop()
            return real_read(redis, read_cfg)

        def track_process(**kwargs):
            message = kwargs["message"]
            seen.append((message.message_id, message.source))
            raise _StopLoop()

        with self.assertRaises(_StopLoop):
            self._run_loop(cfg, track_process, track_read, track_reclaim)
        self.assertEqual(seen, [(message_id, "new")])
        self.assertGreaterEqual(reclaims["n"], 1)
        self.assertEqual(reads["n"], 1)

    def test_lease_busy_reclaim_stays_pending_and_is_reclaimed_again_after_idle(self) -> None:
        self.setup_group()
        job_id = self.new_job_id()
        message_id = self.add(job_id=job_id, kind="busy")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 20000)
        cfg = self.cfg_with(
            consumer_name="worker-B",
            reclaim_min_idle_ms=1000,
            reclaim_batch_size=10,
            block_ms=200,
            job_lease_ttl_ms=60000,
        )
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, "holder"))
        calls: list[str] = []
        real_process = worker_main.process_job

        def track_process(**kwargs):
            real_process(**kwargs)
            calls.append(kwargs["message"].message_id)

        def track_read(redis, read_cfg):
            raise _StopLoop()

        with self.assertRaises(_StopLoop):
            self._run_loop(cfg, track_process, track_read)
        self.assertEqual(calls, [message_id])
        row = self.pending_detail()[0]
        self.assertEqual(row[0], message_id)
        self.assertEqual(row[1], "worker-B")
        # Idle was reset by the claim inside the loop, so a production-sized
        # min-idle does not immediately grab the same id again.
        self.assertEqual(reclaim_pending(self.redis, cfg), [])
        self.set_idle(message_id, "worker-B", 20000)
        again = reclaim_pending(self.redis, cfg)
        self.assertEqual([message.message_id for message in again], [message_id])
        self.assertEqual(again[0].source, "reclaimed")
        self.assertEqual(self.pending_detail()[0][0], message_id)

    def test_lease_busy_reclaim_does_not_spin_ahead_of_the_blocking_read(self) -> None:
        """A lease miss must not busy-loop XAUTOCLAIM ahead of read_one.

        BUG: run_message_loop continues straight into another reclaim_pending
        when the previous batch was non-empty (worker/main.py). process_job
        returns without acking when the lease is held (worker/pipeline/runner.py).
        reclaim_pending always passes min-idle through and restarts at 0-0.
        Config.reclaim_min_idle_ms is not clamped (only load_config clamps to
        >=1000). At 0 the message just claimed is still eligible, so process_job
        runs again and read_one never runs. There is no lease renewal anywhere,
        so a live holder is also re-claimed on every min-idle window.
        Correct behaviour: after one attempt, block in read_one (or back off)
        instead of reclaiming that same unacked id again.
        """
        self.setup_group()
        job_id = self.new_job_id()
        message_id = self.add(job_id=job_id)
        self.deliver("worker-A")
        cfg = self.cfg_with(
            consumer_name="worker-B",
            reclaim_min_idle_ms=0,
            block_ms=500,
            job_lease_ttl_ms=60000,
        )
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, "holder"))
        calls: list[str] = []
        reads = {"n": 0}
        real_process = worker_main.process_job

        def track_process(**kwargs):
            real_process(**kwargs)
            calls.append(kwargs["message"].message_id)
            if len(calls) > 1:
                self.fail(f"tight reclaim loop on {message_id}: {calls}")

        def track_read(redis, read_cfg):
            reads["n"] += 1
            raise _StopLoop()

        with self.assertRaises(_StopLoop):
            self._run_loop(cfg, track_process, track_read)
        self.assertEqual(calls, [message_id])
        self.assertEqual(reads["n"], 1)

    def test_process_job_missing_job_id_does_not_kill_the_loop(self) -> None:
        """A stream entry without job_id must not kill the worker.

        BUG: process_job reads message.fields["job_id"] outside its try/finally
        (worker/pipeline/runner.py). run_message_loop does not catch KeyError.
        The entry stays pending and the process dies; a supervisor restart
        reclaims the same entry and crashes again. Correct behaviour: skip or
        dead-letter that entry and keep looping.
        """
        self.setup_group()
        message_id = self.add(kind="no-job")
        self.deliver("worker-A")
        self.set_idle(message_id, "worker-A", 20000)
        cfg = self.cfg_with(consumer_name="worker-B", reclaim_min_idle_ms=1000, block_ms=200)
        real_process = worker_main.process_job

        def track_process(**kwargs):
            real_process(**kwargs)

        def track_read(redis, read_cfg):
            raise _StopLoop()

        with self.assertRaises(_StopLoop):
            self._run_loop(cfg, track_process, track_read)

    def test_lease_release_is_compare_and_delete_and_expires_without_renewal(self) -> None:
        # No renewal helper exists. After PX the key is gone, the old token's
        # release is a no-op, and a second token can acquire. A wrong token
        # cannot delete a live lease.
        job_id = self.new_job_id()
        cfg = self.cfg_with(job_lease_ttl_ms=400)
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, "tok-a"))
        self.assertFalse(release_job_lease(self.redis, job_id, "tok-b"))
        self.assertFalse(acquire_job_lease(self.redis, cfg, job_id, "tok-b"))
        time.sleep(0.7)
        self.assertFalse(release_job_lease(self.redis, job_id, "tok-a"))
        self.assertTrue(acquire_job_lease(self.redis, cfg, job_id, "tok-b"))
        self.assertTrue(release_job_lease(self.redis, job_id, "tok-b"))
        self.assertFalse(release_job_lease(self.redis, job_id, "tok-b"))
