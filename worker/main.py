from __future__ import annotations

import json
import sys
import time
from pathlib import Path

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:
    from worker.config import Config, apply_runtime_overrides, load_config
    from worker.observability.events import update_worker_runtime
    from worker.pipeline.runner import process_job
    from worker.queue.redis_stream import (
        RedisClient,
        RedisConnectionError,
        ensure_group,
        read_one,
        reclaim_pending,
    )
    from worker.retrieval.local_rag import build_retriever
except ModuleNotFoundError:
    from config import Config, apply_runtime_overrides, load_config
    from observability.events import update_worker_runtime
    from pipeline.runner import process_job
    from queue.redis_stream import (
        RedisClient,
        RedisConnectionError,
        ensure_group,
        read_one,
        reclaim_pending,
    )
    from retrieval.local_rag import build_retriever


REDIS_RECONNECT_DELAY_SECONDS = 5


def run_message_loop(redis: RedisClient, base_cfg: Config, retriever: object, retrieval_backend: str) -> None:
    while True:
        cfg = apply_runtime_overrides(redis, base_cfg)
        update_worker_runtime(redis, cfg, retrieval_backend)
        reclaimed = reclaim_pending(redis, base_cfg)
        if reclaimed:
            for message in reclaimed:
                cfg = apply_runtime_overrides(redis, base_cfg)
                process_job(
                    redis=redis,
                    cfg=cfg,
                    retriever=retriever,
                    retrieval_backend=retrieval_backend,
                    message=message,
                )
            continue

        message = read_one(redis, base_cfg)
        if message is None:
            continue
        cfg = apply_runtime_overrides(redis, base_cfg)
        process_job(
            redis=redis,
            cfg=cfg,
            retriever=retriever,
            retrieval_backend=retrieval_backend,
            message=message,
        )


def main() -> None:
    base_cfg = load_config()
    retriever, retrieval_backend = build_retriever(base_cfg)
    startup_logged = False

    while True:
        redis = RedisClient(base_cfg.redis_addr)
        try:
            ensure_group(redis, base_cfg)
            cfg = apply_runtime_overrides(redis, base_cfg)
            update_worker_runtime(redis, cfg, retrieval_backend)

            if not startup_logged:
                print(
                    json.dumps(
                        {
                            "event": "worker_started",
                            "consumer": cfg.consumer_name,
                            "vector_backend": retrieval_backend,
                            "comments_path": str(cfg.comments_path),
                            "rag_top_k": cfg.rag_top_k,
                            "semantic_cache_threshold": cfg.semantic_cache_threshold,
                            "llm_backend": cfg.llm_backend,
                            "llm_real_call_budget": cfg.llm_real_call_budget,
                            "max_retries": cfg.max_retries,
                            "dead_letter_stream": cfg.dead_letter_stream,
                            "reclaim_min_idle_ms": cfg.reclaim_min_idle_ms,
                        }
                    )
                )
                startup_logged = True

            run_message_loop(redis, base_cfg, retriever, retrieval_backend)
        except RedisConnectionError as exc:
            print(
                json.dumps(
                    {
                        "event": "worker_waiting_for_redis",
                        "redis_addr": base_cfg.redis_addr,
                        "retry_in_seconds": REDIS_RECONNECT_DELAY_SECONDS,
                        "error": str(exc),
                    }
                )
            )
            time.sleep(REDIS_RECONNECT_DELAY_SECONDS)


if __name__ == "__main__":
    main()
