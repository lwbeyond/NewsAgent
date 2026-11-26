from __future__ import annotations

import json
import threading
import time
from typing import Any

try:
    from worker.agents.article_acquisition import acquire_article, article_packet
    from worker.agents.contract import build_agent_input, build_agent_output, trace_entry_from_io
    from worker.agents.commentary import (
        COMMENTARY_AGENT_SCHEMA_HINT,
        COMMENTARY_AGENT_SYSTEM_PROMPT,
        COMMENTARY_STYLES,
        DEFAULT_BEST_PICK_REASON,
        build_candidate_comments,
        coerce_commentary_payload,
        maybe_complete_json,
        normalize_agent_mode,
    )
    from worker.agents.image_prompt import run_image_prompt_agent
    from worker.agents.reddit_research import (
        REDDIT_RESEARCH_AGENT_SCHEMA_HINT,
        REDDIT_RESEARCH_AGENT_SYSTEM_PROMPT,
        build_reddit_learning,
        build_reddit_query,
        coerce_reddit_learning,
        search_reddit_references,
    )
    from worker.agents.understanding import (
        UNDERSTANDING_AGENT_SCHEMA_HINT,
        UNDERSTANDING_AGENT_SYSTEM_PROMPT,
        summarize_article,
    )
    from worker.config import Config, build_llm_config
    from worker.llm import build_llm_client
    from worker.models import RetrievalMatch, StreamMessage
    from worker.observability.events import (
        STATUS_COMPLETED,
        STATUS_GENERATING,
        STATUS_REDDIT_SEARCHING,
        STATUS_RETRIEVING,
        STATUS_RUNNING,
        STATUS_UNDERSTANDING,
        emit_agent_event,
        set_status,
    )
    from worker.pipeline.context import truncate_text
    from worker.queue.redis_stream import (
        RedisClient,
        RedisConnectionError,
        acquire_job_lease,
        hgetall,
        job_lease_key,
        release_job_lease,
        renew_job_lease,
        xack,
    )
    from worker.retrieval.local_rag import (
        ChromaRetriever,
        InMemoryRetriever,
        build_retrieval_payload,
        retrieval_examples_for_prompt,
        select_prompt_matches,
    )
    from worker.stores.cache_store import (
        build_topic_hint,
        lookup_exact_cache,
        lookup_semantic_cache,
        store_exact_cache,
        store_semantic_cache,
    )
    from worker.stores.job_store import build_query, move_to_dead_letter, schedule_retry
except ModuleNotFoundError:
    from agents.article_acquisition import acquire_article, article_packet
    from agents.contract import build_agent_input, build_agent_output, trace_entry_from_io
    from agents.commentary import (
        COMMENTARY_AGENT_SCHEMA_HINT,
        COMMENTARY_AGENT_SYSTEM_PROMPT,
        COMMENTARY_STYLES,
        DEFAULT_BEST_PICK_REASON,
        build_candidate_comments,
        coerce_commentary_payload,
        maybe_complete_json,
        normalize_agent_mode,
    )
    from agents.image_prompt import run_image_prompt_agent
    from agents.reddit_research import (
        REDDIT_RESEARCH_AGENT_SCHEMA_HINT,
        REDDIT_RESEARCH_AGENT_SYSTEM_PROMPT,
        build_reddit_learning,
        build_reddit_query,
        coerce_reddit_learning,
        search_reddit_references,
    )
    from agents.understanding import (
        UNDERSTANDING_AGENT_SCHEMA_HINT,
        UNDERSTANDING_AGENT_SYSTEM_PROMPT,
        summarize_article,
    )
    from config import Config, build_llm_config
    from llm import build_llm_client
    from models import RetrievalMatch, StreamMessage
    from observability.events import (
        STATUS_COMPLETED,
        STATUS_GENERATING,
        STATUS_REDDIT_SEARCHING,
        STATUS_RETRIEVING,
        STATUS_RUNNING,
        STATUS_UNDERSTANDING,
        emit_agent_event,
        set_status,
    )
    from pipeline.context import truncate_text
    from queue.redis_stream import (
        RedisClient,
        RedisConnectionError,
        acquire_job_lease,
        hgetall,
        job_lease_key,
        release_job_lease,
        renew_job_lease,
        xack,
    )
    from retrieval.local_rag import (
        ChromaRetriever,
        InMemoryRetriever,
        build_retrieval_payload,
        retrieval_examples_for_prompt,
        select_prompt_matches,
    )
    from stores.cache_store import (
        build_topic_hint,
        lookup_exact_cache,
        lookup_semantic_cache,
        store_exact_cache,
        store_semantic_cache,
    )
    from stores.job_store import build_query, move_to_dead_letter, schedule_retry


def parse_int(value: str, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def bool_from_string(value: str, default: bool = False) -> bool:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    return default


def maybe_sleep_for_demo(cfg: Config, agent_mode: str) -> None:
    if agent_mode != "mock" or cfg.mock_stage_sleep_ms <= 0:
        return
    time.sleep(cfg.mock_stage_sleep_ms / 1000.0)


def build_retrieval_query(article: Any, understanding: dict[str, Any], fallback_query: str) -> str:
    parts: list[str] = [
        article.title,
        understanding.get("summary", ""),
        " ".join(understanding.get("hook_points", [])[:3]),
        " ".join(understanding.get("controversy_points", [])[:2]),
        " ".join(understanding.get("joke_points", [])[:2]),
        article.text[:500],
        fallback_query,
    ]
    return " ".join(part.strip() for part in parts if isinstance(part, str) and part.strip())


def build_article_topic_hint(article: Any, understanding: dict[str, Any], fallback_query: str) -> str:
    parts: list[str] = [
        article.title,
        understanding.get("summary", ""),
        " ".join(understanding.get("hook_points", [])[:3]),
        " ".join(understanding.get("controversy_points", [])[:2]),
        fallback_query,
    ]
    return build_topic_hint(" ".join(part.strip() for part in parts if isinstance(part, str) and part.strip()))


def llm_usage_from_meta(meta: dict[str, Any], cfg: Config) -> dict[str, Any]:
    provider = str(meta.get("provider") or "mock")
    used_real_api = meta.get("mode") == "api"
    return {
        "backend": provider,
        "model": cfg.llm_model if provider not in {"", "mock"} else "",
        "tokens_in": 0,
        "tokens_out": 0,
        "cost_estimate": 0,
        "used_real_api": used_real_api,
    }


def append_agent_trace(
    redis: RedisClient,
    job_id: str,
    traces: list[dict[str, Any]],
    agent_input: dict[str, Any],
    agent_output: dict[str, Any],
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    trace = trace_entry_from_io(agent_input, agent_output, extra=extra)
    traces.append(trace)
    emit_agent_event(
        redis,
        job_id,
        "agent_completed",
        str(trace.get("agent", "agent")),
        {
            "agent_status": trace.get("status", ""),
            "latency_ms": trace.get("latency_ms", 0),
            "confidence": trace.get("confidence", 0.0),
            "mode": trace.get("mode", "mock"),
            "provider": trace.get("provider", "mock"),
            "fallback_reason": trace.get("fallback_reason", ""),
            "input_summary": trace.get("input_summary", ""),
            "output_summary": trace.get("output_summary", ""),
            "warnings": trace.get("warnings", []),
        },
    )
    return trace


def build_job_lease_token(cfg: Config, message: StreamMessage) -> str:
    return f"{cfg.consumer_name}:{message.message_id}:{time.time_ns()}"


_TERMINAL_STATUSES = {STATUS_COMPLETED, "failed", "dead_lettered"}
_lease_local = threading.local()


class _LeaseLost(Exception):
    """The caller no longer holds the job lease and must not write or ack."""


def _log_json(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, ensure_ascii=False, default=str))


def _is_terminal_status(status: object) -> bool:
    if not isinstance(status, str):
        return False
    return status.strip().lower() in _TERMINAL_STATUSES


def _plausible_job_id(message: StreamMessage) -> str | None:
    if "job_id" not in message.fields:
        return None
    job_id = message.fields.get("job_id")
    if job_id is None:
        return None
    text = str(job_id)
    if not text.strip():
        return None
    return text


def _lease_holder() -> dict[str, Any] | None:
    holder = getattr(_lease_local, "holder", None)
    if isinstance(holder, dict):
        return holder
    return None


def _mark_lease_lost(cfg: Config, job_id: str, message: StreamMessage, reason: str) -> None:
    holder = _lease_holder()
    if holder is not None:
        if holder.get("lost"):
            return
        holder["lost"] = True
    _log_json(
        {
            "event": "job_lease_lost",
            "job_id": job_id,
            "consumer": cfg.consumer_name,
            "message_id": message.message_id,
            "source": message.source,
            "reason": reason,
        }
    )


def _lease_token_matches(redis: RedisClient, job_id: str, token: str) -> bool:
    """True only when the lease key still holds this token. EVAL so fakes that
    answer EVAL keep working, and a hash at the key is not our lease."""
    script = "if redis.call('GET', KEYS[1]) == ARGV[1] then return 1 else return 0 end"
    try:
        result = redis.command("EVAL", script, "1", job_lease_key(job_id), token)
    except RedisConnectionError:
        raise
    except Exception as exc:
        if "WRONGTYPE" in str(exc):
            return False
        raise
    return int(result or 0) == 1


def _read_lease_token(redis: RedisClient, job_id: str) -> str | None:
    script = "return redis.call('GET', KEYS[1])"
    try:
        current = redis.command("EVAL", script, "1", job_lease_key(job_id))
    except RedisConnectionError:
        raise
    except Exception as exc:
        if "WRONGTYPE" in str(exc):
            return None
        raise
    if isinstance(current, str):
        return current
    return None


def _abort_if_lease_lost(redis: RedisClient, cfg: Config, job_id: str, message: StreamMessage) -> bool:
    holder = _lease_holder()
    if holder is None:
        return False
    if holder.get("lost"):
        return True
    token = str(holder.get("token") or "")
    if _lease_token_matches(redis, job_id, token):
        return False
    _mark_lease_lost(cfg, job_id, message, "token_mismatch")
    return True


def _steal_own_lease(redis: RedisClient, cfg: Config, job_id: str, observed: str, token: str) -> bool:
    """A restarted consumer reclaims its own message: swap the dead token for ours."""
    script = (
        "if redis.call('GET', KEYS[1]) == ARGV[1] then "
        "redis.call('SET', KEYS[1], ARGV[2], 'PX', ARGV[3]) "
        "return 1 else return 0 end"
    )
    result = redis.command(
        "EVAL",
        script,
        "1",
        job_lease_key(job_id),
        observed,
        token,
        str(cfg.job_lease_ttl_ms),
    )
    return int(result or 0) == 1


def _is_requeue_xadd_error(exc: BaseException) -> bool:
    text = str(exc).lower()
    return (
        "id specified in xadd" in text
        or "target stream top item" in text
        or "exhausted" in text
    )


def _stream_entry_already_acked(redis: RedisClient, cfg: Config, message_id: str) -> bool:
    """True when this id is still in the stream and already gone from the PEL.

    A second worker can still hold the object from an earlier reclaim. Running
    the pipeline again records a second terminal pass for an entry that was
    already acknowledged. Unknown or synthetic ids are not treated as acked.
    """
    try:
        pending = redis.command(
            "XPENDING",
            cfg.stream_key,
            cfg.group_name,
            message_id,
            message_id,
            "1",
        )
        if pending:
            return False
        spanned = redis.command("XRANGE", cfg.stream_key, message_id, message_id)
    except RedisConnectionError:
        raise
    except Exception:
        return False
    return bool(spanned)


def _reject_missing_job_id(redis: RedisClient, cfg: Config, message: StreamMessage) -> None:
    """Ack a poison entry. Do not take a lease or create any job:* key."""
    _log_json(
        {
            "event": "job_poison_message",
            "reason": "missing_job_id",
            "message_id": message.message_id,
            "fields": message.fields,
            "consumer": cfg.consumer_name,
            "source": message.source,
        }
    )
    try:
        xack(redis, cfg, message.message_id)
    except RedisConnectionError:
        raise
    except Exception as exc:
        _log_json(
            {
                "event": "job_poison_ack_failed",
                "reason": "missing_job_id",
                "message_id": message.message_id,
                "consumer": cfg.consumer_name,
                "error": str(exc),
            }
        )


def _renew_lease_until_stopped(
    cfg: Config,
    job_id: str,
    token: str,
    stop: threading.Event,
    holder: dict[str, Any],
    message: StreamMessage,
) -> None:
    """Daemon heartbeat. One Redis connection, stopped before process_job returns."""
    interval = cfg.job_lease_ttl_ms / 3000.0
    if interval <= 0:
        interval = 0.05
    client = RedisClient(cfg.redis_addr, timeout=2.0)
    while not stop.is_set():
        if stop.wait(interval):
            return
        if stop.is_set() or holder.get("lost"):
            return
        try:
            renewed = renew_job_lease(client, cfg, job_id, token)
        except Exception as exc:
            if stop.is_set() or holder.get("lost"):
                return
            holder["lost"] = True
            _log_json(
                {
                    "event": "job_lease_lost",
                    "job_id": job_id,
                    "consumer": cfg.consumer_name,
                    "message_id": message.message_id,
                    "source": message.source,
                    "reason": f"renew_failed: {exc}",
                }
            )
            return
        if renewed:
            continue
        if stop.is_set() or holder.get("lost"):
            return
        holder["lost"] = True
        _log_json(
            {
                "event": "job_lease_lost",
                "job_id": job_id,
                "consumer": cfg.consumer_name,
                "message_id": message.message_id,
                "source": message.source,
                "reason": "renew_rejected",
            }
        )
        return


def process_job(
    redis: RedisClient,
    cfg: Config,
    retriever: InMemoryRetriever | ChromaRetriever,
    retrieval_backend: str,
    message: StreamMessage,
) -> None:
    job_id = _plausible_job_id(message)
    if job_id is None:
        _reject_missing_job_id(redis, cfg, message)
        return

    lease_token = build_job_lease_token(cfg, message)
    if not acquire_job_lease(redis, cfg, job_id, lease_token):
        # SET NX on a hash returns nil. Reading that hash is WRONGTYPE; that is
        # not our token, so the caller stays busy and does not ack.
        current = _read_lease_token(redis, job_id)
        prefix = f"{cfg.consumer_name}:{message.message_id}:"
        stole = False
        if isinstance(current, str) and current.startswith(prefix) and current != lease_token:
            stole = _steal_own_lease(redis, cfg, job_id, current, lease_token)
        if not stole:
            _log_json(
                {
                    "event": "job_lease_busy",
                    "job_id": job_id,
                    "consumer": cfg.consumer_name,
                    "message_id": message.message_id,
                    "source": message.source,
                }
            )
            return

    holder: dict[str, Any] = {"token": lease_token, "lost": False}
    _lease_local.holder = holder
    stop = threading.Event()
    beater = threading.Thread(
        target=_renew_lease_until_stopped,
        args=(cfg, job_id, lease_token, stop, holder, message),
        name=f"lease-heartbeat-{cfg.consumer_name}",
        daemon=True,
    )
    beater.start()
    try:
        if _stream_entry_already_acked(redis, cfg, message.message_id):
            return
        _process_job_locked(redis, cfg, retriever, retrieval_backend, message)
    finally:
        stop.set()
        beater.join(timeout=3.0)
        try:
            release_job_lease(redis, job_id, lease_token)
        except Exception as exc:
            _log_json(
                {
                    "event": "job_lease_release_failed",
                    "job_id": job_id,
                    "consumer": cfg.consumer_name,
                    "error": str(exc),
                }
            )
        _lease_local.holder = None


def _process_job_locked(
    redis: RedisClient,
    cfg: Config,
    retriever: InMemoryRetriever | ChromaRetriever,
    retrieval_backend: str,
    message: StreamMessage,
) -> None:
    job_id = message.fields["job_id"]
    # The nested set_status shadows the name. Read the module global so a
    # patch of runner.set_status is the writer, after the lease fence.
    write_status = globals()["set_status"]

    def set_status(redis: RedisClient, job_id: str, status: str, extra: dict[str, str] | None = None) -> None:
        if _abort_if_lease_lost(redis, cfg, job_id, message):
            raise _LeaseLost()
        write_status(redis, job_id, status, extra)

    def ack_finished() -> None:
        """XACK a finished job without letting the failure fall into schedule_retry."""
        try:
            if _abort_if_lease_lost(redis, cfg, job_id, message):
                raise _LeaseLost()
            xack(redis, cfg, message.message_id)
        except _LeaseLost:
            raise
        except RedisConnectionError:
            raise
        except Exception as exc:
            _log_json(
                {
                    "event": "job_xack_failed",
                    "job_id": job_id,
                    "consumer": cfg.consumer_name,
                    "message_id": message.message_id,
                    "error": str(exc),
                }
            )

    started = time.perf_counter()
    retry_count = parse_int(message.fields.get("retry_count", "0"), default=0)

    try:
        job = hgetall(redis, f"job:{job_id}")
        if not job:
            raise RuntimeError("job hash not found")
        # status=running with a live lease never reaches here: acquire skips it.
        # A running hash whose lease is gone is a crashed owner, so take over and rerun.
        if _is_terminal_status(job.get("status")):
            ack_finished()
            return
        stored_retry = parse_int(job.get("retry_count", "0"), default=0)
        if str(job.get("status", "")).strip().lower() == "retrying" and stored_retry > retry_count:
            ack_finished()
            return
        llm_client: Any = build_llm_client(build_llm_config(cfg))
        set_status(
            redis,
            job_id,
            STATUS_RUNNING,
            {
                "retry_count": str(retry_count),
                "delivery_source": message.source,
                "claimed_by": cfg.consumer_name,
            },
        )

        style = job.get("style", "sarcastic")
        agent_mode = normalize_agent_mode(job)
        maybe_sleep_for_demo(cfg, agent_mode)
        effective_llm_backend = cfg.llm_backend if agent_mode != "mock" else "mock"
        query = build_query(job)
        semantic_topic_hint = build_topic_hint(query)
        query_vector = retriever.embedder.embed(f"{style} {query}")

        exact_cache_hit = lookup_exact_cache(
            redis,
            job,
            effective_llm_backend,
            enabled=bool_from_string(job.get("enable_exact_cache", "false")),
        )
        if exact_cache_hit is not None:
            latency_ms = int((time.perf_counter() - started) * 1000)
            set_status(
                redis,
                job_id,
                STATUS_COMPLETED,
                {
                    "output": exact_cache_hit.output,
                    "retrieval": exact_cache_hit.retrieval,
                    "latency_ms": str(latency_ms),
                    "retry_count": str(retry_count),
                    "llm_requested_backend": effective_llm_backend,
                    "llm_provider": exact_cache_hit.llm_provider,
                    "llm_mode": exact_cache_hit.llm_mode,
                    "retrieval_backend": exact_cache_hit.retrieval_backend,
                    "cache_hit": "exact",
                    "claimed_by": cfg.consumer_name,
                },
            )
            ack_finished()
            return

        semantic_cache_hit, semantic_cache_decision = lookup_semantic_cache(
            redis,
            cfg,
            job,
            effective_llm_backend,
            query=query,
            topic_hint=semantic_topic_hint,
            query_vector=query_vector,
            enabled=bool_from_string(job.get("enable_semantic_cache", "false")),
        )
        if semantic_cache_hit is not None:
            latency_ms = int((time.perf_counter() - started) * 1000)
            set_status(
                redis,
                job_id,
                STATUS_COMPLETED,
                {
                    "output": semantic_cache_hit.output,
                    "retrieval": semantic_cache_hit.retrieval,
                    "latency_ms": str(latency_ms),
                    "retry_count": str(retry_count),
                    "llm_requested_backend": effective_llm_backend,
                    "llm_provider": semantic_cache_hit.llm_provider,
                    "llm_mode": semantic_cache_hit.llm_mode,
                    "retrieval_backend": semantic_cache_hit.retrieval_backend,
                    "cache_hit": "semantic",
                    "cache_similarity": f"{semantic_cache_hit.similarity or 0.0:.4f}",
                    "cache_reuse_mode": semantic_cache_hit.reuse_mode,
                    "cache_reuse_reason": semantic_cache_hit.reuse_reason,
                    "cache_topic_overlap": f"{semantic_cache_hit.topic_overlap or 0.0:.4f}",
                    "claimed_by": cfg.consumer_name,
                },
            )
            ack_finished()
            return

        set_status(
            redis,
            job_id,
            STATUS_UNDERSTANDING,
            {
                "agent": "article_acquisition_agent",
                "retry_count": str(retry_count),
                "cache_hit": "miss",
            },
        )
        maybe_sleep_for_demo(cfg, agent_mode)
        article, article_trace = acquire_article(cfg, job)
        article_info = article_packet(article)
        set_status(
            redis,
            job_id,
            STATUS_UNDERSTANDING,
            {
                "agent": "understanding_agent",
                "retry_count": str(retry_count),
                "cache_hit": "miss",
                "article_source": article.source,
                "article_confidence": f"{article.confidence:.2f}",
            },
        )
        fallback_understanding = summarize_article(article)
        warnings = list(article.warnings)
        agent_traces: list[dict[str, Any]] = []
        append_agent_trace(
            redis,
            job_id,
            agent_traces,
            build_agent_input(
                job_id=job_id,
                agent_name="article_acquisition_agent",
                task="Acquire article text, images, and source diagnostics.",
                context={
                    "job": {
                        "url": job.get("url", ""),
                        "title": job.get("title", ""),
                        "has_text": bool(job.get("text", "")),
                    }
                },
                tools={"can_fetch_url": bool(job.get("url", "")), "can_use_user_text": True},
                runtime={"agent_mode": agent_mode, "llm_backend": effective_llm_backend},
            ),
            build_agent_output(
                agent_name="article_acquisition_agent",
                status=str(article_trace.get("status") or "ok"),
                observations=[str(article_trace.get("summary") or f"source={article.source}")],
                artifacts={
                    "source": article.source,
                    "canonical_url": article.canonical_url,
                    "image_count": len(article.image_urls),
                },
                confidence=article.confidence,
                warnings=article.warnings,
                next_hints=["understanding_agent"],
                llm_usage=llm_usage_from_meta(article_trace, cfg),
                latency_ms=parse_int(str(article_trace.get("latency_ms", "0"))),
            ),
            extra={
                "mode": article_trace.get("mode", "mock"),
                "provider": article_trace.get("provider", "mock"),
                "source": article.source,
                "fallback_reason": article_trace.get("fallback_reason", ""),
            },
        )
        if semantic_cache_decision.get("reuse_mode") in {"light_rewrite", "reject_reuse"} and semantic_cache_decision.get("reuse_reason") not in {
            "semantic_cache_disabled",
            "no_semantic_candidate",
        }:
            warnings.append(
                "semantic_cache_"
                + semantic_cache_decision["reuse_mode"]
                + ": "
                + semantic_cache_decision["reuse_reason"]
            )

        understanding, understanding_meta = maybe_complete_json(
            llm_client=llm_client,
            enabled=agent_mode == "full_llm",
            fallback_payload=fallback_understanding,
            system_prompt=UNDERSTANDING_AGENT_SYSTEM_PROMPT,
            input_payload={
                "article": {
                    "source_url": article.source_url,
                    "canonical_url": article.canonical_url,
                    "title": article.title,
                    "text": article.text,
                    "image_urls": article.image_urls,
                    "source": article.source,
                    "confidence": article.confidence,
                }
            },
            schema_hint=UNDERSTANDING_AGENT_SCHEMA_HINT,
        )
        if understanding_meta.get("fallback_reason") and agent_mode == "full_llm":
            warnings.append("understanding_agent_fallback: " + understanding_meta["fallback_reason"])
        append_agent_trace(
            redis,
            job_id,
            agent_traces,
            build_agent_input(
                job_id=job_id,
                agent_name="understanding_agent",
                task="Extract summary, hooks, controversies, jokes, and image relevance from the article.",
                context={
                    "article": {
                        "title": article.title,
                        "source": article.source,
                        "confidence": article.confidence,
                        "text_preview": truncate_text(article.text, 320),
                    }
                },
                tools={"can_call_llm": agent_mode == "full_llm"},
                runtime={"agent_mode": agent_mode, "llm_backend": effective_llm_backend},
            ),
            build_agent_output(
                agent_name="understanding_agent",
                status="ok" if not understanding_meta.get("fallback_reason") else "fallback",
                observations=[str(understanding.get("summary", ""))],
                artifacts={
                    "summary": truncate_text(str(understanding.get("summary", "")), 180),
                    "hook_count": len(understanding.get("hook_points", []) or []),
                    "controversy_count": len(understanding.get("controversy_points", []) or []),
                    "joke_count": len(understanding.get("joke_points", []) or []),
                },
                confidence=0.8 if understanding.get("summary") else 0.35,
                warnings=[warnings[-1]] if understanding_meta.get("fallback_reason") and agent_mode == "full_llm" else [],
                next_hints=["local_rag_agent", "reddit_research_agent"],
                llm_usage=llm_usage_from_meta(understanding_meta, cfg),
            ),
            extra={
                "mode": understanding_meta.get("mode", "mock"),
                "provider": understanding_meta.get("provider", "mock"),
                "fallback_reason": understanding_meta.get("fallback_reason", ""),
            },
        )
        article_query = build_retrieval_query(article, understanding, query) or query
        article_topic_hint = build_article_topic_hint(article, understanding, query)

        matches: list[RetrievalMatch] = []
        retrieval_payload: dict[str, Any] = {"top_k": 0, "examples": []}

        if bool_from_string(job.get("enable_rag", "false")):
            set_status(
                redis,
                job_id,
                STATUS_RETRIEVING,
                {
                    "retrieval_backend": retrieval_backend,
                    "query_preview": article_query[:120],
                    "retry_count": str(retry_count),
                    "cache_hit": "miss",
                    "agent": "local_rag_agent",
                },
            )
            maybe_sleep_for_demo(cfg, agent_mode)
            matches = [
                match
                for match in retriever.retrieve(
                    query=article_query,
                    style=style,
                    limit=cfg.rag_top_k,
                    topic_hint=article_topic_hint,
                    language="zh-CN",
                )
                if match.score >= cfg.rag_min_score
            ]
            matches = select_prompt_matches(matches, cfg.rag_min_score, topic_hint=article_topic_hint)
            retrieval_payload = build_retrieval_payload(matches, backend=retrieval_backend, topic_hint=article_topic_hint)
            append_agent_trace(
                redis,
                job_id,
                agent_traces,
                build_agent_input(
                    job_id=job_id,
                    agent_name="local_rag_agent",
                    task="Retrieve local high-interaction examples related to the article.",
                    context={"query_preview": article_query[:320], "topic_hint": article_topic_hint, "style": style},
                    tools={"retrieval_backend": retrieval_backend, "top_k": cfg.rag_top_k},
                    runtime={"agent_mode": agent_mode, "rag_min_score": cfg.rag_min_score},
                ),
                build_agent_output(
                    agent_name="local_rag_agent",
                    status="ok",
                    observations=[f"retrieved {len(matches)} examples"],
                    artifacts={"retrieved_count": len(matches), "backend": retrieval_backend},
                    confidence=0.7 if matches else 0.4,
                    warnings=[],
                    next_hints=["reddit_research_agent", "commentary_agent"],
                    llm_usage=llm_usage_from_meta({"provider": "mock", "mode": "mock"}, cfg),
                ),
                extra={"mode": "mock", "provider": "local", "retrieval_backend": retrieval_backend},
            )

        reddit_references: list[dict[str, Any]] = []
        enable_reddit = cfg.reddit_search_enabled and bool_from_string(
            job.get("enable_reddit", "true"),
            default=True,
        )
        if enable_reddit:
            set_status(
                redis,
                job_id,
                STATUS_REDDIT_SEARCHING,
                {
                    "agent": "reddit_research_agent",
                    "retry_count": str(retry_count),
                    "query_preview": build_reddit_query(article, understanding)[:120],
                    "cache_hit": "miss",
                },
            )
            maybe_sleep_for_demo(cfg, agent_mode)
            try:
                reddit_references = search_reddit_references(cfg, article, understanding)
            except Exception as exc:
                warnings.append(f"reddit_search_failed: {exc}")

        fallback_learning = build_reddit_learning(reddit_references, article, understanding)
        learning, learning_meta = maybe_complete_json(
            llm_client=llm_client,
            enabled=agent_mode == "full_llm" and bool(reddit_references),
            fallback_payload=fallback_learning,
            system_prompt=REDDIT_RESEARCH_AGENT_SYSTEM_PROMPT,
            input_payload={
                "article_title": article.title,
                "article_summary": understanding.get("summary", ""),
                "reddit_references": reddit_references,
            },
            schema_hint=REDDIT_RESEARCH_AGENT_SCHEMA_HINT,
        )
        learning = coerce_reddit_learning(learning, fallback_learning)
        if learning_meta.get("fallback_reason") and agent_mode == "full_llm" and reddit_references:
            warnings.append("reddit_research_agent_fallback: " + learning_meta["fallback_reason"])
        warnings.extend(item for item in learning.get("warnings", []) if isinstance(item, str))
        reddit_warnings = [item for item in learning.get("warnings", []) if isinstance(item, str)]
        if learning_meta.get("fallback_reason") and agent_mode == "full_llm" and reddit_references:
            reddit_warnings.append("reddit_research_agent_fallback: " + learning_meta["fallback_reason"])
        append_agent_trace(
            redis,
            job_id,
            agent_traces,
            build_agent_input(
                job_id=job_id,
                agent_name="reddit_research_agent",
                task="Turn Reddit references into transferable interaction patterns.",
                context={
                    "query": learning.get("query") or build_reddit_query(article, understanding),
                    "reference_count": len(reddit_references),
                    "article_summary": truncate_text(str(understanding.get("summary", "")), 240),
                },
                tools={"reddit_search_enabled": enable_reddit, "can_call_llm": agent_mode == "full_llm"},
                runtime={"agent_mode": agent_mode, "llm_backend": effective_llm_backend},
            ),
            build_agent_output(
                agent_name="reddit_research_agent",
                status="ok" if not learning_meta.get("fallback_reason") else "fallback",
                observations=[f"{len(learning.get('patterns', []) or [])} patterns, {len(learning.get('anti_patterns', []) or [])} anti-patterns"],
                artifacts={
                    "reference_count": len(learning.get("references", []) or []),
                    "pattern_count": len(learning.get("patterns", []) or []),
                    "anti_pattern_count": len(learning.get("anti_patterns", []) or []),
                },
                confidence=float(learning.get("confidence") or 0.0),
                warnings=reddit_warnings,
                next_hints=["commentary_agent"],
                llm_usage=llm_usage_from_meta(learning_meta, cfg),
            ),
            extra={
                "mode": learning_meta.get("mode", "mock"),
                "provider": learning_meta.get("provider", "mock"),
                "fallback_reason": learning_meta.get("fallback_reason", ""),
            },
        )
        set_status(
            redis,
            job_id,
            STATUS_GENERATING,
            {
                "retrieved_count": str(len(matches)),
                "retrieval_backend": retrieval_backend,
                "retry_count": str(retry_count),
                "cache_hit": "miss",
                "llm_backend": effective_llm_backend,
                "agent": "commentary_agent",
                "reddit_count": str(len(reddit_references)),
                "agent_mode": agent_mode,
            },
        )
        maybe_sleep_for_demo(cfg, agent_mode)
        time.sleep(0.2)
        fallback_candidates = build_candidate_comments(article.title or job.get("title") or "这条新闻", understanding, learning)
        commentary_payload, commentary_meta = maybe_complete_json(
            llm_client=llm_client,
            enabled=agent_mode in {"single_llm", "full_llm"},
            fallback_payload={
                "candidate_comments": fallback_candidates,
                "best_pick": {
                    "style": fallback_candidates[0]["style"],
                    "comment": fallback_candidates[0]["comment"],
                    "reason": DEFAULT_BEST_PICK_REASON,
                },
            },
            system_prompt=COMMENTARY_AGENT_SYSTEM_PROMPT,
            input_payload={
                "article": {
                    "canonical_url": article.canonical_url,
                    "title": article.title,
                    "text": article.text,
                    "image_urls": article.image_urls,
                    "source": article.source,
                },
                "post_understanding": understanding,
                "reddit_learning": learning,
                "local_rag_examples": retrieval_examples_for_prompt(matches, backend=retrieval_backend, topic_hint=article_topic_hint),
                "style_hint": style,
            },
            schema_hint=COMMENTARY_AGENT_SCHEMA_HINT,
        )
        if commentary_meta.get("fallback_reason") and agent_mode in {"single_llm", "full_llm"}:
            warnings.append("commentary_agent_fallback: " + commentary_meta["fallback_reason"])
        normalized_commentary = coerce_commentary_payload(commentary_payload, fallback_candidates)
        llm_meta_for_mode: list[dict[str, Any]] = [*agent_traces, {"mode": commentary_meta.get("mode"), "provider": commentary_meta.get("provider", "mock")}]
        used_real_api = any(meta.get("mode") == "api" for meta in llm_meta_for_mode)
        provider = next((meta.get("provider", "mock") for meta in reversed(llm_meta_for_mode) if meta.get("mode") == "api"), "mock")
        llm_mode = "api" if used_real_api else "mock"
        output_suppressed = llm_mode != "api"
        candidates = [] if output_suppressed else normalized_commentary["candidate_comments"]
        best_pick = {} if output_suppressed else normalized_commentary["best_pick"]
        if output_suppressed:
            warnings.append("output_suppressed: no api result and no redis cache hit")
        commentary_warnings = []
        if commentary_meta.get("fallback_reason") and agent_mode in {"single_llm", "full_llm"}:
            commentary_warnings.append("commentary_agent_fallback: " + commentary_meta["fallback_reason"])
        if output_suppressed:
            commentary_warnings.append("output_suppressed: no api result and no redis cache hit")
        append_agent_trace(
            redis,
            job_id,
            agent_traces,
            build_agent_input(
                job_id=job_id,
                agent_name="commentary_agent",
                task="Generate candidate comments and select the best reply.",
                context={
                    "article_title": article.title,
                    "understanding_summary": truncate_text(str(understanding.get("summary", "")), 240),
                    "reddit_pattern_count": len(learning.get("patterns", []) or []),
                    "retrieved_count": len(matches),
                    "style_hint": style,
                },
                tools={"can_call_llm": agent_mode in {"single_llm", "full_llm"}, "can_generate_images": bool_from_string(job.get("generate_images", "false"))},
                runtime={"agent_mode": agent_mode, "llm_backend": effective_llm_backend, "llm_mode": llm_mode},
            ),
            build_agent_output(
                agent_name="commentary_agent",
                status="ok" if not commentary_meta.get("fallback_reason") else "fallback",
                observations=[f"{len(candidates)} visible candidates"],
                artifacts={
                    "candidate_count": len(candidates),
                    "best_pick_style": best_pick.get("style", ""),
                    "output_suppressed": output_suppressed,
                },
                confidence=0.75 if candidates else 0.25,
                warnings=commentary_warnings,
                next_hints=["final_output"],
                llm_usage=llm_usage_from_meta(commentary_meta, cfg),
            ),
            extra={
                "mode": commentary_meta.get("mode", "mock"),
                "provider": commentary_meta.get("provider", "mock"),
                "fallback_reason": commentary_meta.get("fallback_reason", ""),
            },
        )
        generate_images = bool_from_string(job.get("generate_images", "false"))
        source_candidates_for_images = normalized_commentary["candidate_comments"]
        meme_assets = [
            {
                "style": item.get("style", ""),
                "prompt": item.get("meme_prompt", ""),
                "status": "prompt_only" if not generate_images else "structured_prompt",
            }
            for item in source_candidates_for_images
        ]
        image_generation: dict[str, Any] = {
            "mode": "disabled",
            "backend": cfg.image_backend,
            "prompts": [],
            "images": [],
            "warnings": [],
        }
        if generate_images:
            image_generation, image_meta = run_image_prompt_agent(
                candidates=source_candidates_for_images,
                article={
                    "title": article.title,
                    "canonical_url": article.canonical_url,
                    "image_urls": article.image_urls,
                },
                understanding=understanding,
                generate_images=True,
                cfg=cfg,
            )
            warnings.extend(item for item in image_generation.get("warnings", []) if isinstance(item, str))
            prompt_lookup = {item.get("style", ""): item for item in image_generation.get("prompts", []) if isinstance(item, dict)}
            meme_assets = [
                {
                    "style": item.get("style", ""),
                    "prompt": str(prompt_lookup.get(item.get("style", ""), {}).get("prompt") or item.get("meme_prompt", "")),
                    "status": image_generation.get("mode", "prompt_only"),
                }
                for item in source_candidates_for_images
            ]
            append_agent_trace(
                redis,
                job_id,
                agent_traces,
                build_agent_input(
                    job_id=job_id,
                    agent_name="image_prompt_agent",
                    task="Generate structured meme prompts and optionally call the configured image backend.",
                    context={
                        "article_title": article.title,
                        "candidate_count": len(source_candidates_for_images),
                        "image_url_count": len(article.image_urls),
                    },
                    tools={
                        "can_generate_image": cfg.image_backend not in {"", "prompt_only"},
                        "image_backend": cfg.image_backend,
                    },
                    runtime={
                        "agent_mode": agent_mode,
                        "image_backend": cfg.image_backend,
                        "image_real_call_budget": cfg.image_real_call_budget,
                    },
                ),
                build_agent_output(
                    agent_name="image_prompt_agent",
                    status=str(image_meta.get("status", "ok")),
                    observations=[f"{image_meta.get('prompt_count', 0)} prompts, {image_meta.get('image_count', 0)} images"],
                    artifacts={
                        "mode": image_generation.get("mode", "prompt_only"),
                        "backend": image_generation.get("backend", cfg.image_backend),
                        "prompt_count": image_meta.get("prompt_count", 0),
                        "image_count": image_meta.get("image_count", 0),
                    },
                    confidence=0.75 if image_generation.get("prompts") else 0.35,
                    warnings=[item for item in image_generation.get("warnings", []) if isinstance(item, str)],
                    next_hints=["final_output"],
                    llm_usage=llm_usage_from_meta(
                        {
                            "provider": image_meta.get("provider", cfg.image_backend),
                            "mode": image_meta.get("mode", "mock"),
                        },
                        cfg,
                    ),
                    latency_ms=int(image_meta.get("latency_ms", 0)),
                ),
                extra={
                    "mode": image_meta.get("mode", "mock"),
                    "provider": image_meta.get("provider", cfg.image_backend),
                    "fallback_reason": ";".join(image_generation.get("warnings", [])),
                },
            )
        latency_ms = int((time.perf_counter() - started) * 1000)
        output_payload = {
            "article": {
                "source_url": article.source_url,
                "canonical_url": article.canonical_url,
                "title": article.title,
                "text_preview": truncate_text(article.text, 500),
                "image_urls": article.image_urls,
                "source": article.source,
                "confidence": article.confidence,
            },
            "article_packet": article_info,
            "post_understanding": understanding,
            "reddit_learning": learning,
            "reddit_references": reddit_references,
            "candidate_comments": candidates,
            "best_pick": best_pick,
            "meme_assets": meme_assets,
            "image_generation": image_generation,
            "agent_trace": agent_traces,
            "comments": [item["comment"] for item in candidates],
            "output_suppressed": output_suppressed,
            "suppression_reason": "no api result and no redis cache hit" if output_suppressed else "",
            "warnings": warnings,
        }
        output_json = json.dumps(output_payload, ensure_ascii=False)
        retrieval_json = json.dumps(retrieval_payload, ensure_ascii=False)

        if llm_mode == "api" and bool_from_string(job.get("enable_exact_cache", "false")):
            store_exact_cache(
                redis=redis,
                cfg=cfg,
                job=job,
                llm_backend=effective_llm_backend,
                output=output_json,
                retrieval=retrieval_json,
                retrieval_backend=retrieval_backend,
                llm_provider=provider,
                llm_mode=llm_mode,
            )
        if llm_mode == "api" and bool_from_string(job.get("enable_semantic_cache", "false")):
            store_semantic_cache(
                redis=redis,
                cfg=cfg,
                job=job,
                llm_backend=effective_llm_backend,
                query=query,
                topic_hint=article_topic_hint,
                query_vector=query_vector,
                output=output_json,
                retrieval=retrieval_json,
                retrieval_backend=retrieval_backend,
                llm_provider=provider,
                llm_mode=llm_mode,
            )

        completed_fields = {
            "output": output_json,
            "retrieval": retrieval_json,
            "reddit_references": json.dumps(reddit_references, ensure_ascii=False),
            "article_packet": json.dumps(article_info, ensure_ascii=False),
            "article_source": article.source,
            "article_confidence": f"{article.confidence:.2f}",
            "article_canonical_url": article.canonical_url,
            "article_title": article.title,
            "article_text_preview": truncate_text(article.text, 500),
            "article_image_urls": json.dumps(article.image_urls, ensure_ascii=False),
            "warnings": json.dumps(warnings, ensure_ascii=False),
            "latency_ms": str(latency_ms),
            "retry_count": str(retry_count),
            "llm_requested_backend": effective_llm_backend,
            "llm_provider": provider,
            "llm_real_call_budget": str(cfg.llm_real_call_budget),
            "llm_real_calls_used": str(getattr(llm_client, "calls_used", 0)),
            "retrieval_backend": retrieval_backend,
            "reddit_count": str(len(reddit_references)),
            "agent_mode": agent_mode,
            "agent_trace": json.dumps(agent_traces, ensure_ascii=False),
            "generate_images": job.get("generate_images", "false"),
            "image_backend": cfg.image_backend,
            "image_real_call_budget": str(cfg.image_real_call_budget),
            "agent_pipeline": "article_acquisition_agent -> understanding_agent -> reddit_research_agent -> commentary_agent -> image_prompt_agent",
            "cache_hit": "miss",
            "semantic_cache_reuse_mode": semantic_cache_decision.get("reuse_mode", "reject_reuse"),
            "semantic_cache_reuse_reason": semantic_cache_decision.get("reuse_reason", "no_semantic_candidate"),
            "semantic_cache_similarity": semantic_cache_decision.get("cache_similarity", "0.0000"),
            "semantic_cache_topic_overlap": semantic_cache_decision.get("cache_topic_overlap", "0.0000"),
            "claimed_by": cfg.consumer_name,
        }
        fallback_reasons = [meta.get("fallback_reason", "") for meta in agent_traces if meta.get("fallback_reason")]
        if fallback_reasons:
            completed_fields["llm_fallback_reason"] = ";".join(fallback_reasons)
        completed_fields["llm_mode"] = llm_mode

        set_status(redis, job_id, STATUS_COMPLETED, completed_fields)
        ack_finished()
    except _LeaseLost:
        return
    except RedisConnectionError:
        raise
    except Exception as exc:
        if _abort_if_lease_lost(redis, cfg, job_id, message):
            return
        error_message = str(exc)
        next_retry = retry_count + 1
        try:
            current = hgetall(redis, f"job:{job_id}")
        except RedisConnectionError:
            raise
        except Exception:
            current = {}
        if _is_terminal_status(current.get("status")):
            ack_finished()
            return
        try:
            if next_retry <= cfg.max_retries:
                schedule_retry(
                    redis=redis,
                    cfg=cfg,
                    job_id=job_id,
                    job=message.fields,
                    retry_count=next_retry,
                    error_message=error_message,
                    source=message.source,
                )
            else:
                move_to_dead_letter(
                    redis=redis,
                    cfg=cfg,
                    job_id=job_id,
                    retry_count=next_retry,
                    error_message=error_message,
                    message_id=message.message_id,
                    source=message.source,
                )
        except RedisConnectionError:
            raise
        except Exception as publish_exc:
            if not _is_requeue_xadd_error(publish_exc):
                raise
            move_to_dead_letter(
                redis=redis,
                cfg=cfg,
                job_id=job_id,
                retry_count=next_retry,
                error_message=f"{error_message}; requeue_failed: {publish_exc}",
                message_id=message.message_id,
                source=message.source,
            )
        if _abort_if_lease_lost(redis, cfg, job_id, message):
            return
        xack(redis, cfg, message.message_id)
