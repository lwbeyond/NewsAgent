from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class CommentExample:
    comment_id: str
    text: str
    style: str
    source: str
    topic: str = ""
    language: str = "zh-CN"
    tone: str = ""
    tags: tuple[str, ...] = ()
    metadata: dict[str, object] | None = None


@dataclass(frozen=True)
class RetrievalMatch:
    example: CommentExample
    score: float


@dataclass(frozen=True)
class CacheHit:
    cache_type: str
    output: str
    retrieval: str
    retrieval_backend: str
    llm_provider: str
    llm_mode: str
    similarity: float | None = None
    reuse_mode: str = ""
    reuse_reason: str = ""
    topic_overlap: float | None = None


@dataclass(frozen=True)
class StreamMessage:
    message_id: str
    fields: dict[str, str]
    source: str


@dataclass(frozen=True)
class ArticleContext:
    source_url: str
    title: str
    text: str
    image_urls: list[str]
    warnings: list[str]
    canonical_url: str = ""
    summary_hint: str = ""
    source: str = "user_text"
    confidence: float = 0.0
    diagnostics: dict[str, object] | None = None
