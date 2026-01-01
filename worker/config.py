from __future__ import annotations

import json
import os
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

try:
    from worker.llm import LLMConfig
except ModuleNotFoundError:
    from llm import LLMConfig

SILICONFLOW_CHAT_URL = "https://api.siliconflow.cn/v1/chat/completions"
RUNTIME_CONFIG_KEY = "ops:runtime_config"


def repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class Config:
    redis_addr: str = "localhost:6379"
    stream_key: str = "news_comment_jobs"
    dead_letter_stream: str = "news_comment_jobs_dead_letter"
    group_name: str = "ai_workers"
    consumer_name: str = "worker-1"
    block_ms: int = 5000
    comments_path: Path = repo_root() / "data" / "comments.jsonl"
    chroma_path: Path = repo_root() / "data" / "chroma"
    chroma_collection: str = "news_comment_examples"
    vector_backend: str = "memory"
    embedding_backend: str = "hash"
    rag_top_k: int = 3
    rag_min_score: float = 0.08
    embedding_dimensions: int = 64
    exact_cache_ttl_seconds: int = 86400
    semantic_cache_ttl_seconds: int = 86400
    semantic_cache_threshold: float = 0.88
    semantic_cache_scan_limit: int = 50
    enable_article_fetch: bool = True
    reddit_search_enabled: bool = True
    reddit_search_limit: int = 3
    reddit_comment_limit: int = 4
    reddit_timeout_ms: int = 12000
    llm_backend: str = "mock"
    llm_api_key: str = ""
    llm_model: str = "Pro/zai-org/GLM-4.7"
    llm_base_url: str = "https://api.openai.com/v1/chat/completions"
    llm_timeout_ms: int = 60000
    llm_max_tokens: int = 256
    llm_temperature: float = 0.7
    llm_real_call_budget: int = 0
    image_backend: str = "prompt_only"
    image_real_call_budget: int = 0
    mock_stage_sleep_ms: int = 0
    max_retries: int = 2
    reclaim_min_idle_ms: int = 15000
    reclaim_batch_size: int = 10
    job_lease_ttl_ms: int = 900000


def _bool_from_string(value: str, default: bool = False) -> bool:
    normalized = value.strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    return default


def load_config() -> Config:
    llm_backend = os.getenv("LLM_BACKEND", Config.llm_backend).strip().lower() or "mock"
    llm_model = os.getenv("LLM_MODEL", "").strip()
    llm_timeout_ms = os.getenv("LLM_TIMEOUT_MS", "").strip()
    if llm_backend == "siliconflow":
        llm_model = llm_model or os.getenv("SILICONFLOW_MODEL", "").strip()
        llm_timeout_ms = llm_timeout_ms or os.getenv("SILICONFLOW_TIMEOUT_MS", "").strip()
        llm_base_url = SILICONFLOW_CHAT_URL
    else:
        llm_base_url = os.getenv("LLM_BASE_URL", Config.llm_base_url).strip() or Config.llm_base_url

    return Config(
        redis_addr=os.getenv("REDIS_ADDR", Config.redis_addr),
        stream_key=os.getenv("JOB_STREAM", Config.stream_key),
        dead_letter_stream=os.getenv("DEAD_LETTER_STREAM", Config.dead_letter_stream),
        group_name=os.getenv("JOB_GROUP", Config.group_name),
        consumer_name=os.getenv("WORKER_CONSUMER", "").strip()
        or os.getenv("WORKER_NAME", "").strip()
        or Config.consumer_name,
        comments_path=Path(os.getenv("COMMENTS_DATA_PATH", str(Config.comments_path))),
        chroma_path=Path(os.getenv("CHROMA_PATH", str(Config.chroma_path))),
        chroma_collection=os.getenv("CHROMA_COLLECTION", Config.chroma_collection),
        vector_backend=os.getenv("VECTOR_BACKEND", Config.vector_backend).strip().lower() or "memory",
        embedding_backend=os.getenv("EMBEDDING_BACKEND", Config.embedding_backend).strip().lower() or "hash",
        rag_top_k=max(1, int(os.getenv("RAG_TOP_K", str(Config.rag_top_k)))),
        rag_min_score=float(os.getenv("RAG_MIN_SCORE", str(Config.rag_min_score))),
        embedding_dimensions=max(8, int(os.getenv("EMBEDDING_DIMS", str(Config.embedding_dimensions)))),
        exact_cache_ttl_seconds=max(
            60, int(os.getenv("EXACT_CACHE_TTL_SECONDS", str(Config.exact_cache_ttl_seconds)))
        ),
        semantic_cache_ttl_seconds=max(
            60, int(os.getenv("SEMANTIC_CACHE_TTL_SECONDS", str(Config.semantic_cache_ttl_seconds)))
        ),
        semantic_cache_threshold=float(
            os.getenv("SEMANTIC_CACHE_THRESHOLD", str(Config.semantic_cache_threshold))
        ),
        semantic_cache_scan_limit=max(
            1, int(os.getenv("SEMANTIC_CACHE_SCAN_LIMIT", str(Config.semantic_cache_scan_limit)))
        ),
        enable_article_fetch=_bool_from_string(
            os.getenv("ENABLE_ARTICLE_FETCH", str(Config.enable_article_fetch)),
            default=Config.enable_article_fetch,
        ),
        reddit_search_enabled=_bool_from_string(
            os.getenv("REDDIT_SEARCH_ENABLED", str(Config.reddit_search_enabled)),
            default=Config.reddit_search_enabled,
        ),
        reddit_search_limit=max(1, int(os.getenv("REDDIT_SEARCH_LIMIT", str(Config.reddit_search_limit)))),
        reddit_comment_limit=max(1, int(os.getenv("REDDIT_COMMENT_LIMIT", str(Config.reddit_comment_limit)))),
        reddit_timeout_ms=max(1000, int(os.getenv("REDDIT_TIMEOUT_MS", str(Config.reddit_timeout_ms)))),
        llm_backend=llm_backend,
        llm_api_key=os.getenv("LLM_API_KEY", "").strip() or os.getenv("SILICONFLOW_API_KEY", "").strip(),
        llm_model=llm_model or Config.llm_model,
        llm_base_url=llm_base_url,
        llm_timeout_ms=max(1000, int(llm_timeout_ms or str(Config.llm_timeout_ms))),
        llm_max_tokens=max(32, int(os.getenv("LLM_MAX_TOKENS", str(Config.llm_max_tokens)))),
        llm_temperature=float(os.getenv("LLM_TEMPERATURE", str(Config.llm_temperature))),
        llm_real_call_budget=max(0, int(os.getenv("LLM_REAL_CALL_BUDGET", str(Config.llm_real_call_budget)))),
        image_backend=os.getenv("IMAGE_BACKEND", Config.image_backend).strip().lower() or "prompt_only",
        image_real_call_budget=max(0, int(os.getenv("IMAGE_REAL_CALL_BUDGET", str(Config.image_real_call_budget)))),
        mock_stage_sleep_ms=max(0, int(os.getenv("MOCK_STAGE_SLEEP_MS", str(Config.mock_stage_sleep_ms)))),
        max_retries=max(0, int(os.getenv("MAX_RETRIES", str(Config.max_retries)))),
        reclaim_min_idle_ms=max(
            1000, int(os.getenv("RECLAIM_MIN_IDLE_MS", str(Config.reclaim_min_idle_ms)))
        ),
        reclaim_batch_size=max(1, int(os.getenv("RECLAIM_BATCH_SIZE", str(Config.reclaim_batch_size)))),
        job_lease_ttl_ms=max(1000, int(os.getenv("JOB_LEASE_TTL_MS", str(Config.job_lease_ttl_ms)))),
    )


def build_llm_config(cfg: Config) -> LLMConfig:
    return LLMConfig(
        backend=cfg.llm_backend,
        api_key=cfg.llm_api_key,
        model=cfg.llm_model,
        base_url=cfg.llm_base_url,
        timeout_ms=cfg.llm_timeout_ms,
        max_tokens=cfg.llm_max_tokens,
        temperature=cfg.llm_temperature,
        real_call_budget=cfg.llm_real_call_budget,
    )


def _hgetall(redis: Any, key: str) -> dict[str, str]:
    values = redis.command("HGETALL", key)
    if not values:
        return {}
    return {str(values[index]): str(values[index + 1]) for index in range(0, len(values), 2)}


def apply_runtime_overrides(redis: Any, cfg: Config) -> Config:
    try:
        overrides = _hgetall(redis, RUNTIME_CONFIG_KEY)
    except Exception as exc:
        print(json.dumps({"event": "runtime_config_read_failed", "error": str(exc)}))
        return cfg
    if not overrides:
        return cfg

    updates: dict[str, Any] = {}
    backend = overrides.get("llm_backend", "").strip().lower()
    if backend in {"mock", "siliconflow", "openai_compatible"}:
        updates["llm_backend"] = backend
    if overrides.get("llm_model"):
        updates["llm_model"] = overrides["llm_model"].strip()
    for key in ["llm_real_call_budget", "llm_timeout_ms", "llm_max_tokens", "image_real_call_budget"]:
        if overrides.get(key):
            try:
                updates[key] = max(0, int(overrides[key]))
            except ValueError:
                pass
    if "llm_timeout_ms" in updates:
        updates["llm_timeout_ms"] = max(1000, updates["llm_timeout_ms"])
    if "llm_max_tokens" in updates:
        updates["llm_max_tokens"] = max(32, updates["llm_max_tokens"])
    for key in ["llm_temperature", "rag_min_score", "semantic_cache_threshold"]:
        if overrides.get(key):
            try:
                updates[key] = max(0.0, float(overrides[key]))
            except ValueError:
                pass
    if overrides.get("reddit_search_enabled"):
        updates["reddit_search_enabled"] = _bool_from_string(
            overrides["reddit_search_enabled"], cfg.reddit_search_enabled
        )
    image_backend = overrides.get("image_backend", "").strip().lower()
    if image_backend in {"prompt_only", "mock", "siliconflow", "openai_compatible"}:
        updates["image_backend"] = image_backend

    next_cfg = replace(cfg, **updates) if updates else cfg
    if next_cfg.llm_backend == "siliconflow":
        next_cfg = replace(next_cfg, llm_base_url=SILICONFLOW_CHAT_URL)
    return next_cfg
