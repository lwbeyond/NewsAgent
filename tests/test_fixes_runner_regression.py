"""Regression checks for the runner lease heartbeat and write fence."""

from __future__ import annotations

import io
import threading
import time
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch

from tests.redis_test_support import RedisTestCase
from worker.models import CacheHit, StreamMessage
from worker.pipeline import runner
from worker.queue.redis_stream import hgetall, hset, job_lease_key


def _live_heartbeats() -> list[threading.Thread]:
    return [
        thread
        for thread in threading.enumerate()
        if thread.name.startswith("lease-heartbeat") and thread.is_alive()
    ]


class _Embedder:
    def embed(self, text: str) -> list[float]:
        return [0.0]


class _Retriever:
    def __init__(self) -> None:
        self.embedder = _Embedder()


class RunnerLeaseRegressionTests(RedisTestCase):
    def _track(self, job_id: str) -> None:
        self._extra_keys.extend([f"job:{job_id}", f"job:{job_id}:events", job_lease_key(job_id)])

    def test_heartbeat_is_alive_during_the_job_and_gone_after(self) -> None:
        job_id = self.new_job_id()
        self._track(job_id)
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=800)
        message = StreamMessage(message_id="90-1", fields={"job_id": job_id}, source="new")
        seen: dict[str, object] = {}

        def locked(redis, locked_cfg, retriever, retrieval_backend, locked_message):
            alive = _live_heartbeats()
            seen["count"] = len(alive)
            seen["daemon"] = alive[0].daemon if alive else None
            seen["name"] = alive[0].name if alive else ""
            time.sleep(0.05)

        self.assertEqual(_live_heartbeats(), [])
        with patch.object(runner, "_process_job_locked", side_effect=locked):
            with redirect_stdout(io.StringIO()):
                runner.process_job(self.redis, cfg, None, "memory", message)

        self.assertEqual(seen["count"], 1)
        self.assertIs(seen["daemon"], True)
        self.assertEqual(seen["name"], "lease-heartbeat-worker-A")
        self.assertEqual(_live_heartbeats(), [])
        time.sleep(0.05)
        self.assertEqual(_live_heartbeats(), [])
        self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))

    def test_stale_worker_does_not_overwrite_the_new_owner_hash(self) -> None:
        job_id = self.new_job_id()
        self._track(job_id)
        hset(
            self.redis,
            f"job:{job_id}",
            {"status": "queued", "title": "t", "text": "body", "sentinel": "keep", "style": "sarcastic"},
        )
        cfg = self.cfg_with(consumer_name="worker-A", job_lease_ttl_ms=8000)
        self.setup_group()
        message_id = self.add(job_id=job_id)
        self.deliver(cfg.consumer_name)
        message = StreamMessage(message_id=message_id, fields={"job_id": job_id}, source="new")

        def steal(redis, job, llm_backend, enabled):
            redis.command("SET", job_lease_key(job_id), "worker-B:owner", "PX", "8000")
            hset(
                redis,
                f"job:{job_id}",
                {
                    "status": "completed",
                    "output": "owner-b",
                    "claimed_by": "worker-B",
                    "sentinel": "keep",
                },
            )
            return CacheHit(
                cache_type="exact",
                output="stale-cache",
                retrieval="[]",
                retrieval_backend="memory",
                llm_provider="mock",
                llm_mode="mock",
            )

        with patch.object(runner, "lookup_exact_cache", side_effect=steal):
            text = ""
            with redirect_stdout(io.StringIO()) as buffer:
                runner.process_job(self.redis, cfg, _Retriever(), "memory", message)
            text = buffer.getvalue()

        job = hgetall(self.redis, f"job:{job_id}")
        self.assertEqual(job["status"], "completed")
        self.assertEqual(job["output"], "owner-b")
        self.assertEqual(job["claimed_by"], "worker-B")
        self.assertEqual(job["sentinel"], "keep")
        self.assertNotIn("stale-cache", job.get("output", ""))
        self.assertNotEqual(job.get("cache_hit"), "exact")
        self.assertEqual(self.redis.command("GET", job_lease_key(job_id)), "worker-B:owner")
        self.assertIn(message_id, [str(row[0]) for row in self.pending_detail()])
        self.assertIn("job_lease_lost", text)

    def test_whitespace_job_id_is_poison_and_creates_no_job_keys(self) -> None:
        self._extra_keys.extend(["job:", "job: :lease", "job:\t:lease", "job::events", "job: :events"])
        self.setup_group()
        for job_id in (" ", "\t"):
            message_id = self.add(job_id=job_id, kind="blank")
            self.deliver(self.cfg.consumer_name)
            message = StreamMessage(message_id=message_id, fields={"job_id": job_id, "kind": "blank"}, source="new")
            with redirect_stdout(io.StringIO()):
                runner.process_job(self.redis, self.cfg_with(job_lease_ttl_ms=8000), None, "memory", message)
            self.assertIsNone(self.redis.command("GET", job_lease_key(job_id)))
        self.assertEqual(int(self.redis.command("EXISTS", "job:") or 0), 0)
        self.assertEqual(self.pending_detail(), [])


if __name__ == "__main__":
    unittest.main()
