from __future__ import annotations

import json
from datetime import datetime, timezone
from typing import Any

try:
    from worker.config import Config
except ModuleNotFoundError:
    from config import Config

STATUS_QUEUED = "queued"
STATUS_RUNNING = "running"
STATUS_UNDERSTANDING = "understanding"
STATUS_RETRIEVING = "retrieving"
STATUS_REDDIT_SEARCHING = "reddit_searching"
STATUS_GENERATING = "generating"
STATUS_RETRYING = "retrying"
STATUS_COMPLETED = "completed"
STATUS_FAILED = "failed"
STATUS_DEAD_LETTERED = "dead_lettered"
STATUS_AGENT_STARTED = "agent_started"
STATUS_AGENT_COMPLETED = "agent_completed"
STATUS_AGENT_FAILED = "agent_failed"
STATUS_TOOL_CALLED = "tool_called"
STATUS_HANDOFF = "handoff"

# Event names intentionally mirror job statuses across Gateway and Worker.
JOB_EVENT_NAMES = (
    STATUS_QUEUED,
    STATUS_RUNNING,
    STATUS_UNDERSTANDING,
    STATUS_RETRIEVING,
    STATUS_REDDIT_SEARCHING,
    STATUS_GENERATING,
    STATUS_RETRYING,
    STATUS_COMPLETED,
    STATUS_FAILED,
    STATUS_DEAD_LETTERED,
)

AGENT_EVENT_NAMES = (
    STATUS_AGENT_STARTED,
    STATUS_AGENT_COMPLETED,
    STATUS_AGENT_FAILED,
    STATUS_TOOL_CALLED,
    STATUS_HANDOFF,
)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _hset(redis: Any, key: str, fields: dict[str, str]) -> None:
    args = ["HSET", key]
    for field, value in fields.items():
        args.extend([field, value])
    redis.command(*args)


def _xadd(redis: Any, key: str, fields: dict[str, str]) -> str:
    args = ["XADD", key, "*"]
    for field, value in fields.items():
        args.extend([field, value])
    return str(redis.command(*args))


def _expire(redis: Any, key: str, ttl_seconds: int) -> None:
    redis.command("EXPIRE", key, str(ttl_seconds))


def _event_value(value: Any) -> str:
    if isinstance(value, str):
        return value
    if value is None:
        return ""
    if isinstance(value, (dict, list, tuple, bool, int, float)):
        return json.dumps(value, ensure_ascii=False)
    return str(value)


def set_status(redis: Any, job_id: str, status: str, extra: dict[str, str] | None = None) -> None:
    timestamp = utc_now()
    fields = {
        "status": status,
        "updated_at": timestamp,
    }
    if extra:
        fields.update(extra)
    # The status argument is the stored status. extra must not replace it.
    fields["status"] = status
    _hset(redis, f"job:{job_id}", fields)

    event_fields = {
        "job_id": job_id,
        "status": status,
        "source": "worker",
        "timestamp": timestamp,
    }
    if extra:
        event_fields.update(extra)
    event_fields["job_id"] = job_id
    event_fields["status"] = status
    event_fields["source"] = "worker"
    event_fields["timestamp"] = timestamp
    _xadd(redis, f"job:{job_id}:events", event_fields)

    print(json.dumps({"job_id": job_id, "stage": status}, ensure_ascii=False))


def emit_agent_event(
    redis: Any,
    job_id: str,
    stage: str,
    agent: str,
    fields: dict[str, Any] | None = None,
) -> None:
    timestamp = utc_now()
    event_fields = {
        "job_id": job_id,
        "status": stage,
        "source": "worker",
        "timestamp": timestamp,
        "agent": agent,
    }
    if fields:
        event_fields.update({key: _event_value(value) for key, value in fields.items()})
    _xadd(redis, f"job:{job_id}:events", event_fields)
    print(json.dumps({"job_id": job_id, "stage": stage, "agent": agent}, ensure_ascii=False))


def update_worker_runtime(redis: Any, cfg: Config, retrieval_backend: str) -> None:
    runtime_key = f"worker:runtime:{cfg.consumer_name}"
    _hset(
        redis,
        runtime_key,
        {
            "updated_at": utc_now(),
            "consumer": cfg.consumer_name,
            "vector_backend": retrieval_backend,
            "comments_path": str(cfg.comments_path),
            "rag_top_k": str(cfg.rag_top_k),
            "rag_min_score": str(cfg.rag_min_score),
            "semantic_cache_threshold": str(cfg.semantic_cache_threshold),
            "llm_backend": cfg.llm_backend,
            "llm_model": cfg.llm_model,
            "llm_base_url": cfg.llm_base_url,
            "llm_real_call_budget": str(cfg.llm_real_call_budget),
            "llm_timeout_ms": str(cfg.llm_timeout_ms),
            "llm_max_tokens": str(cfg.llm_max_tokens),
            "llm_budget_scope": "per_job",
            "has_llm_api_key": "true" if cfg.llm_api_key else "false",
            "reddit_search_enabled": "true" if cfg.reddit_search_enabled else "false",
            "image_backend": cfg.image_backend,
            "image_real_call_budget": str(cfg.image_real_call_budget),
            "mock_stage_sleep_ms": str(cfg.mock_stage_sleep_ms),
        },
    )
    _expire(redis, runtime_key, 300)
