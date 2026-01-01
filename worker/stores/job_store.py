from __future__ import annotations

from typing import Any

try:
    from worker.config import Config
    from worker.observability.events import (
        STATUS_DEAD_LETTERED,
        STATUS_RETRYING,
        set_status,
        utc_now,
    )
    from worker.queue.redis_stream import hset, xadd
except ModuleNotFoundError:
    from config import Config
    from observability.events import (
        STATUS_DEAD_LETTERED,
        STATUS_RETRYING,
        set_status,
        utc_now,
    )
    from queue.redis_stream import hset, xadd


def build_query(job: dict[str, str]) -> str:
    title = job.get("title", "").strip()
    url = job.get("url", "").strip()
    text = job.get("text", "").strip()
    if title and text:
        return f"{title} {text[:800]}"
    if text:
        return text[:800]
    if title and url:
        return f"{title} {url}"
    if title:
        return title
    if url:
        return url
    return "general news"


def schedule_retry(
    redis: Any,
    cfg: Config,
    job_id: str,
    job: dict[str, str],
    retry_count: int,
    error_message: str,
    source: str,
) -> None:
    set_status(
        redis,
        job_id,
        STATUS_RETRYING,
        {
            "retry_count": str(retry_count),
            "last_error": error_message,
            "requeue_source": source,
            "claimed_by": cfg.consumer_name,
        },
    )
    xadd(
        redis,
        cfg.stream_key,
        {
            "job_id": job_id,
            "retry_count": str(retry_count),
        },
    )
    hset(
        redis,
        f"job:{job_id}",
        {
            "retry_count": str(retry_count),
            "last_error": error_message,
            "requeue_source": source,
            "claimed_by": cfg.consumer_name,
        },
    )


def move_to_dead_letter(
    redis: Any,
    cfg: Config,
    job_id: str,
    retry_count: int,
    error_message: str,
    message_id: str,
    source: str,
) -> None:
    dead_letter_fields = {
        "job_id": job_id,
        "retry_count": str(retry_count),
        "error": error_message,
        "original_message_id": message_id,
        "source": source,
        "timestamp": utc_now(),
    }
    xadd(redis, cfg.dead_letter_stream, dead_letter_fields)
    set_status(
        redis,
        job_id,
        STATUS_DEAD_LETTERED,
        {
            "retry_count": str(retry_count),
            "error": error_message,
            "dead_letter_stream": cfg.dead_letter_stream,
            "dead_letter_source": source,
            "claimed_by": cfg.consumer_name,
        },
    )
