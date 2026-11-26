"""Redis client timeout versus XREADGROUP BLOCK.

A short client timeout must not turn a blocking read of an empty stream into
RedisConnectionError, and a refused connection must still raise.
"""

from __future__ import annotations

import time

from tests.redis_test_support import REDIS_ADDR, RedisTestCase
from worker.queue.redis_stream import RedisClient, RedisConnectionError, read_one


class RedisStreamTimeoutTests(RedisTestCase):
    def test_blocking_read_longer_than_client_timeout_returns_none(self) -> None:
        self.setup_group()
        client = RedisClient(REDIS_ADDR, timeout=0.2)
        cfg = self.cfg_with(block_ms=600)
        started = time.monotonic()
        self.assertIsNone(read_one(client, cfg))
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 0.5)
        self.assertLess(elapsed, 2.0)

    def test_connection_failure_still_raises_redis_connection_error(self) -> None:
        client = RedisClient("127.0.0.1:59991", timeout=0.2)
        with self.assertRaises(RedisConnectionError) as caught:
            client.command("PING")
        self.assertIn("redis_unavailable", str(caught.exception))

        cfg = self.cfg_with(block_ms=600)
        with self.assertRaises(RedisConnectionError):
            read_one(client, cfg)
