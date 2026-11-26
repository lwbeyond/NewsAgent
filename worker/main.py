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
REDIS_RECONNECT_BACKOFF_MAX_SECONDS = 30
# An empty XAUTOCLAIM page can still delete missing PEL ids. Retry a few times
# so a live entry behind a trimmed prefix is processed before the blocking read.
# The cap keeps an idle group from skipping read_one.
_EMPTY_RECLAIM_LIMIT = 4
# Back off only after repeated process_job failures so one poison message cannot
# tight-loop and a single failure does not delay its siblings.
_MESSAGE_FAILURE_BACKOFF_SECONDS = 0.05
_MESSAGE_FAILURE_BACKOFF_MAX_SECONDS = 1.0


def classify_redis_failure(exc: BaseException) -> str:
    """Classify a worker-loop exception.

    Returns "connection", "nogroup", "redis", or "fatal".
    A Redis error reply is a RuntimeError whose first token is an uppercase
    code such as NOGROUP, WRONGTYPE, LOADING, OOM, BUSY, READONLY, MISCONF, or ERR.
    """
    if isinstance(exc, RedisConnectionError):
        return "connection"
    if isinstance(exc, RuntimeError):
        code = _redis_error_code(str(exc))
        if code == "NOGROUP":
            return "nogroup"
        if code:
            return "redis"
    return "fatal"


def _redis_error_code(message: str) -> str:
    stripped = message.lstrip()
    if not stripped:
        return ""
    token = stripped.split(" ", 1)[0]
    if len(token) >= 2 and token.isascii() and token.isalpha() and token.isupper():
        return token
    return ""


def _log_message_failed(message_id: str, exc: BaseException) -> None:
    print(
        json.dumps(
            {
                "event": "worker_message_failed",
                "message_id": message_id,
                "error": str(exc),
            }
        )
    )


def _backoff_after_message_failure(consecutive_failures: int) -> None:
    if consecutive_failures < 2:
        return
    delay = min(
        _MESSAGE_FAILURE_BACKOFF_SECONDS * consecutive_failures,
        _MESSAGE_FAILURE_BACKOFF_MAX_SECONDS,
    )
    time.sleep(delay)


def _process_one(
    redis: RedisClient,
    cfg: Config,
    retriever: object,
    retrieval_backend: str,
    message: object,
    consecutive_failures: int,
) -> int:
    try:
        process_job(
            redis=redis,
            cfg=cfg,
            retriever=retriever,
            retrieval_backend=retrieval_backend,
            message=message,
        )
    except Exception as exc:
        _log_message_failed(getattr(message, "message_id", ""), exc)
        consecutive_failures += 1
        _backoff_after_message_failure(consecutive_failures)
        return consecutive_failures
    return 0


def run_message_loop(redis: RedisClient, base_cfg: Config, retriever: object, retrieval_backend: str) -> None:
    # Ids already handled in this reclaim cycle. A lease miss leaves the entry
    # pending; claiming it again must not run ahead of the blocking read.
    attempted: set[str] = set()
    empty_reclaims = 0
    consecutive_failures = 0
    while True:
        cfg = apply_runtime_overrides(redis, base_cfg)
        update_worker_runtime(redis, cfg, retrieval_backend)
        reclaimed = reclaim_pending(redis, base_cfg)
        fresh = [message for message in reclaimed if message.message_id not in attempted]
        if fresh:
            empty_reclaims = 0
            for message in fresh:
                attempted.add(message.message_id)
                cfg = apply_runtime_overrides(redis, base_cfg)
                consecutive_failures = _process_one(
                    redis,
                    cfg,
                    retriever,
                    retrieval_backend,
                    message,
                    consecutive_failures,
                )
            continue

        if not reclaimed:
            empty_reclaims += 1
            if empty_reclaims < _EMPTY_RECLAIM_LIMIT:
                continue

        attempted.clear()
        empty_reclaims = 0
        message = read_one(redis, base_cfg)
        if message is None:
            continue
        cfg = apply_runtime_overrides(redis, base_cfg)
        consecutive_failures = _process_one(
            redis,
            cfg,
            retriever,
            retrieval_backend,
            message,
            consecutive_failures,
        )


def _log_redis_error(exc: BaseException, delay: float) -> None:
    print(
        json.dumps(
            {
                "event": "worker_redis_error",
                "error": str(exc),
                "retry_in_seconds": delay,
            }
        )
    )


def _sleep_redis_backoff(delay: float) -> float:
    time.sleep(delay)
    return min(delay * 2, REDIS_RECONNECT_BACKOFF_MAX_SECONDS)


def _log_waiting_for_redis(base_cfg: Config, exc: BaseException) -> None:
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


def main() -> None:
    base_cfg = load_config()
    retriever, retrieval_backend = build_retriever(base_cfg)
    startup_logged = False
    redis_backoff = REDIS_RECONNECT_DELAY_SECONDS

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
            redis_backoff = REDIS_RECONNECT_DELAY_SECONDS
        except Exception as exc:
            action = classify_redis_failure(exc)
            if action == "connection":
                _log_waiting_for_redis(base_cfg, exc)
                time.sleep(REDIS_RECONNECT_DELAY_SECONDS)
                continue
            if action == "nogroup":
                try:
                    ensure_group(redis, base_cfg)
                except Exception as ensure_exc:
                    ensure_action = classify_redis_failure(ensure_exc)
                    if ensure_action == "fatal":
                        raise ensure_exc
                    if ensure_action == "connection":
                        _log_waiting_for_redis(base_cfg, ensure_exc)
                        time.sleep(REDIS_RECONNECT_DELAY_SECONDS)
                    else:
                        _log_redis_error(ensure_exc, redis_backoff)
                        redis_backoff = _sleep_redis_backoff(redis_backoff)
                else:
                    redis_backoff = REDIS_RECONNECT_DELAY_SECONDS
                continue
            if action == "redis":
                _log_redis_error(exc, redis_backoff)
                redis_backoff = _sleep_redis_backoff(redis_backoff)
                continue
            raise


if __name__ == "__main__":
    main()
