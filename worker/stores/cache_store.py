from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from typing import Any

try:
    from worker.config import Config
    from worker.models import CacheHit
    from worker.observability.events import utc_now
    from worker.queue.redis_stream import expire, hgetall, hset, sadd, smembers, srem
    from worker.retrieval.local_rag import cosine_similarity, keyword_overlap, normalize_text
except ModuleNotFoundError:
    from config import Config
    from models import CacheHit
    from observability.events import utc_now
    from queue.redis_stream import expire, hgetall, hset, sadd, smembers, srem
    from retrieval.local_rag import cosine_similarity, keyword_overlap, normalize_text


def normalized_query_signature(job: dict[str, str], llm_backend: str) -> str:
    title = normalize_text(job.get("title", ""))
    url = normalize_text(job.get("url", ""))
    text_digest = hashlib.sha256(normalize_text(job.get("text", "")).encode("utf-8")).hexdigest()[:16]
    image_digest = hashlib.sha256(normalize_text(job.get("image_urls", "")).encode("utf-8")).hexdigest()[:16]
    style = normalize_text(job.get("style", "sarcastic"))
    backend = normalize_text(llm_backend)
    rag = normalize_text(job.get("enable_rag", "false"))
    reddit = normalize_text(job.get("enable_reddit", "false"))
    agent_mode = normalize_text(job.get("agent_mode", "mock"))
    images = normalize_text(job.get("generate_images", "false"))
    return f"{title}|{url}|{text_digest}|{image_digest}|{style}|{backend}|agent={agent_mode}|rag={rag}|reddit={reddit}|images={images}"


def query_cache_key(job: dict[str, str], llm_backend: str) -> str:
    digest = hashlib.sha256(normalized_query_signature(job, llm_backend).encode("utf-8")).hexdigest()
    return f"cache:exact:{digest}"


def semantic_index_key() -> str:
    return "cache:semantic:index"


def semantic_item_key(job: dict[str, str], llm_backend: str) -> str:
    digest = hashlib.sha256(normalized_query_signature(job, llm_backend).encode("utf-8")).hexdigest()
    return f"cache:semantic:item:{digest}"


def build_topic_hint(text: str) -> str:
    normalized = normalize_text(text)
    if not normalized:
        return ""
    return normalized[:240]


def lookup_exact_cache(redis: Any, job: dict[str, str], llm_backend: str, enabled: bool) -> CacheHit | None:
    if not enabled:
        return None

    payload = hgetall(redis, query_cache_key(job, llm_backend))
    if not payload or not payload.get("output"):
        return None

    return CacheHit(
        cache_type="exact",
        output=payload["output"],
        retrieval=payload.get("retrieval", ""),
        retrieval_backend=payload.get("retrieval_backend", "cache"),
        llm_provider=payload.get("llm_provider", "mock"),
        llm_mode=payload.get("llm_mode", "mock"),
    )


def store_exact_cache(
    redis: Any,
    cfg: Config,
    job: dict[str, str],
    llm_backend: str,
    output: str,
    retrieval: str,
    retrieval_backend: str,
    llm_provider: str,
    llm_mode: str,
) -> None:
    key = query_cache_key(job, llm_backend)
    hset(
        redis,
        key,
        {
            "output": output,
            "retrieval": retrieval,
            "retrieval_backend": retrieval_backend,
            "llm_requested_backend": llm_backend,
            "llm_provider": llm_provider,
            "llm_mode": llm_mode,
            "style": job.get("style", "sarcastic"),
            "updated_at": utc_now(),
        },
    )
    expire(redis, key, cfg.exact_cache_ttl_seconds)


def lookup_semantic_cache(
    redis: Any,
    cfg: Config,
    job: dict[str, str],
    llm_backend: str,
    query: str,
    topic_hint: str,
    query_vector: list[float],
    enabled: bool,
) -> tuple[CacheHit | None, dict[str, str]]:
    if not enabled:
        return None, {"reuse_mode": "reject_reuse", "reuse_reason": "semantic_cache_disabled"}

    best_hit: CacheHit | None = None
    best_decision = {
        "reuse_mode": "reject_reuse",
        "reuse_reason": "no_semantic_candidate",
        "cache_similarity": "0.0000",
        "cache_topic_overlap": "0.0000",
    }
    stale_keys: list[str] = []
    style = job.get("style", "sarcastic")
    requested_topic = build_topic_hint(topic_hint or query)

    for key in smembers(redis, semantic_index_key())[: cfg.semantic_cache_scan_limit]:
        payload = hgetall(redis, key)
        if not payload:
            stale_keys.append(key)
            continue
        if payload.get("style") != style or payload.get("llm_requested_backend") != llm_backend or not payload.get("output"):
            continue

        try:
            candidate_vector = json.loads(payload.get("embedding", "[]"))
        except json.JSONDecodeError:
            continue
        if not isinstance(candidate_vector, list):
            continue

        similarity = cosine_similarity(query_vector, [float(value) for value in candidate_vector])
        candidate_topic = payload.get("topic_hint", "")
        topic_overlap = keyword_overlap(requested_topic, candidate_topic)
        reuse_mode, reuse_reason = classify_semantic_reuse(
            similarity=similarity,
            topic_overlap=topic_overlap,
            threshold=cfg.semantic_cache_threshold,
        )
        decision = {
            "reuse_mode": reuse_mode,
            "reuse_reason": reuse_reason,
            "cache_similarity": f"{similarity:.4f}",
            "cache_topic_overlap": f"{topic_overlap:.4f}",
        }
        if _decision_rank(decision) > _decision_rank(best_decision):
            best_decision = decision
        if reuse_mode != "direct_reuse":
            continue

        hit = CacheHit(
            cache_type="semantic",
            output=payload["output"],
            retrieval=payload.get("retrieval", ""),
            retrieval_backend=payload.get("retrieval_backend", "cache"),
            llm_provider=payload.get("llm_provider", "mock"),
            llm_mode=payload.get("llm_mode", "mock"),
            similarity=similarity,
            reuse_mode=reuse_mode,
            reuse_reason=reuse_reason,
            topic_overlap=topic_overlap,
        )
        if best_hit is None or (hit.similarity or 0.0) > (best_hit.similarity or 0.0):
            best_hit = hit

    if stale_keys:
        srem(redis, semantic_index_key(), *stale_keys)

    return best_hit, best_decision


def store_semantic_cache(
    redis: Any,
    cfg: Config,
    job: dict[str, str],
    llm_backend: str,
    query: str,
    topic_hint: str,
    query_vector: list[float],
    output: str,
    retrieval: str,
    retrieval_backend: str,
    llm_provider: str,
    llm_mode: str,
) -> None:
    key = semantic_item_key(job, llm_backend)
    cached_at = datetime.now(timezone.utc)
    expires_at = cached_at + timedelta(seconds=cfg.semantic_cache_ttl_seconds)
    hset(
        redis,
        key,
        {
            "style": job.get("style", "sarcastic"),
            "llm_requested_backend": llm_backend,
            "query": query,
            "topic_hint": build_topic_hint(topic_hint or query),
            "embedding": json.dumps(query_vector),
            "output": output,
            "retrieval": retrieval,
            "retrieval_backend": retrieval_backend,
            "llm_provider": llm_provider,
            "llm_mode": llm_mode,
            "cached_at": cached_at.isoformat(),
            "expires_at": expires_at.isoformat(),
            "updated_at": utc_now(),
        },
    )
    expire(redis, key, cfg.semantic_cache_ttl_seconds)
    sadd(redis, semantic_index_key(), key)


def classify_semantic_reuse(similarity: float, topic_overlap: float, threshold: float) -> tuple[str, str]:
    if similarity < threshold:
        return "reject_reuse", "similarity_below_threshold"
    if topic_overlap < 0.15:
        return "reject_reuse", "topic_mismatch"
    if similarity >= max(0.95, threshold + 0.05) and topic_overlap >= 0.30:
        return "direct_reuse", "high_similarity_and_topic_match"
    return "light_rewrite", "topic_match_but_needs_review"


def _decision_rank(decision: dict[str, str]) -> tuple[int, float, float]:
    order = {"direct_reuse": 3, "light_rewrite": 2, "reject_reuse": 1}
    return (
        order.get(decision.get("reuse_mode", "reject_reuse"), 0),
        float(decision.get("cache_similarity", "0")),
        float(decision.get("cache_topic_overlap", "0")),
    )
