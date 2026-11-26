"""Shared helpers for tests that need a real Redis (>= 7) server.

Connection address comes from NEWSAGENT_TEST_REDIS_ADDR (default 127.0.0.1:16379,
e.g. `docker run -d --name newsagent-tests-redis -p 127.0.0.1:16379:6379 redis:7-alpine`).
Tests are skipped when Redis is not reachable. Every test uses uniquely named
keys/streams and removes them in tearDown; FLUSHALL/FLUSHDB are never issued.
"""
from __future__ import annotations

import dataclasses
import os
import socket
import unittest
import uuid

from worker.config import Config
from worker.queue.redis_stream import RedisClient, RedisConnectionError, ensure_group, job_lease_key

REDIS_ADDR = os.getenv("NEWSAGENT_TEST_REDIS_ADDR", "127.0.0.1:16379")


def redis_reachable(addr: str = REDIS_ADDR) -> bool:
    host, port = addr.split(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=1.0):
            return True
    except OSError:
        return False


def redis_major_version(client: RedisClient) -> int:
    info = client.command("INFO", "server")
    for line in str(info).splitlines():
        if line.startswith("redis_version:"):
            return int(line.split(":", 1)[1].split(".", 1)[0])
    return 0


class RedisTestCase(unittest.TestCase):
    """Base class: unique stream/group/consumer names per test, cleanup in tearDown."""

    require_redis_major = 7

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        if not redis_reachable():
            raise unittest.SkipTest(f"redis not reachable at {REDIS_ADDR}")
        cls._probe = RedisClient(REDIS_ADDR, timeout=5.0)
        major = redis_major_version(cls._probe)
        if major < cls.require_redis_major:
            raise unittest.SkipTest(f"redis >= {cls.require_redis_major} required, got {major}")

    def setUp(self) -> None:
        super().setUp()
        self.run_id = uuid.uuid4().hex[:12]
        self.redis = RedisClient(REDIS_ADDR, timeout=5.0)
        self.cfg = Config(
            redis_addr=REDIS_ADDR,
            stream_key=f"test:{self.run_id}:stream",
            dead_letter_stream=f"test:{self.run_id}:dead",
            group_name=f"test-group-{self.run_id}",
            consumer_name="worker-A",
            block_ms=50,
            reclaim_min_idle_ms=1000,
            reclaim_batch_size=10,
            job_lease_ttl_ms=1000,
        )
        self._extra_keys: list[str] = []
        self.addCleanup(self._cleanup)

    def _cleanup(self) -> None:
        cursor = "0"
        keys: list[str] = []
        while True:
            reply = self.redis.command("SCAN", cursor, "MATCH", f"test:{self.run_id}:*", "COUNT", "200")
            cursor = str(reply[0])
            keys.extend(reply[1])
            if cursor == "0":
                break
        keys.extend(self._extra_keys)
        if keys:
            self.redis.command("DEL", *keys)

    # ---- helpers -------------------------------------------------------
    def cfg_with(self, **overrides) -> Config:
        return dataclasses.replace(self.cfg, **overrides)

    def new_job_id(self) -> str:
        """Unique job id; its lease key is removed in cleanup."""
        job_id = f"test-{self.run_id}-{uuid.uuid4().hex[:6]}"
        self._extra_keys.append(job_lease_key(job_id))
        return job_id

    def setup_group(self) -> None:
        ensure_group(self.redis, self.cfg)

    def add(self, **fields: str) -> str:
        args = ["XADD", self.cfg.stream_key, "*"]
        for key, value in (fields or {"job_id": "x"}).items():
            args.extend([key, value])
        return str(self.redis.command(*args))

    def deliver(self, consumer: str, count: int = 1) -> list:
        """XREADGROUP '>' as `consumer` (puts entries into the PEL, no ack)."""
        reply = self.redis.command(
            "XREADGROUP", "GROUP", self.cfg.group_name, consumer,
            "COUNT", str(count), "STREAMS", self.cfg.stream_key, ">",
        )
        return reply[0][1] if reply else []

    def set_idle(self, message_id: str, consumer: str, idle_ms: int) -> None:
        """Force the idle time of a pending entry without sleeping (XCLAIM ... IDLE ... JUSTID).

        NOTE: this also moves ownership to `consumer` but does not bump the delivery counter.
        """
        self.redis.command(
            "XCLAIM", self.cfg.stream_key, self.cfg.group_name, consumer,
            "0", message_id, "IDLE", str(idle_ms), "JUSTID",
        )

    def pending_summary(self) -> list:
        return self.redis.command("XPENDING", self.cfg.stream_key, self.cfg.group_name)

    def pending_detail(self, count: int = 100) -> list:
        """Rows of [id, consumer, idle_ms, delivery_count]."""
        return self.redis.command("XPENDING", self.cfg.stream_key, self.cfg.group_name, "-", "+", str(count)) or []

    def raw_autoclaim(self, consumer: str, min_idle_ms: int, start: str = "0-0", count: int | None = None) -> list:
        args = ["XAUTOCLAIM", self.cfg.stream_key, self.cfg.group_name, consumer, str(min_idle_ms), start]
        if count is not None:
            args += ["COUNT", str(count)]
        return self.redis.command(*args)