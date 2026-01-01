from __future__ import annotations

import hashlib
import json
import math
import re
from pathlib import Path
from typing import Any, TYPE_CHECKING

try:
    from worker.config import Config
    from worker.models import CommentExample, RetrievalMatch
except ModuleNotFoundError:
    from config import Config
    from models import CommentExample, RetrievalMatch

PROMPT_RELEVANCE_FLOOR = 0.2
TOPIC_OVERLAP_FLOOR = 0.01

if TYPE_CHECKING:
    try:
        from worker.retrieval.chroma_store import ChromaRetriever
    except ModuleNotFoundError:
        from retrieval.chroma_store import ChromaRetriever
else:
    ChromaRetriever = Any


def normalize_text(text: str) -> str:
    return re.sub(r"\s+", " ", text.strip().lower())


def tokenize(text: str) -> list[str]:
    return re.findall(r"[\u4e00-\u9fff]+|[a-z0-9_]+", normalize_text(text))


def keyword_overlap(left: str, right: str) -> float:
    left_tokens = {token for token in tokenize(left) if len(token) >= 2}
    right_tokens = {token for token in tokenize(right) if len(token) >= 2}
    if not left_tokens or not right_tokens:
        return 0.0
    return len(left_tokens & right_tokens) / len(left_tokens | right_tokens)


def cosine_similarity(left: list[float], right: list[float]) -> float:
    numerator = sum(x * y for x, y in zip(left, right))
    left_norm = math.sqrt(sum(x * x for x in left))
    right_norm = math.sqrt(sum(y * y for y in right))
    if left_norm == 0 or right_norm == 0:
        return 0.0
    return numerator / (left_norm * right_norm)


class HashEmbeddingProvider:
    def __init__(self, dimensions: int) -> None:
        self.dimensions = dimensions

    def embed(self, text: str) -> list[float]:
        vector = [0.0] * self.dimensions
        tokens = tokenize(text)
        if not tokens:
            return vector

        for token in tokens:
            digest = hashlib.sha256(token.encode("utf-8")).digest()
            index = int.from_bytes(digest[:4], "big") % self.dimensions
            sign = 1.0 if digest[4] % 2 == 0 else -1.0
            weight = 1.0 + (digest[5] / 255.0)
            vector[index] += sign * weight

        scale = float(len(tokens))
        return [value / scale for value in vector]


class InMemoryRetriever:
    def __init__(self, examples: list[CommentExample], embedder: HashEmbeddingProvider) -> None:
        self.examples = examples
        self.embedder = embedder
        self.vectors = {
            example.comment_id: embedder.embed(_example_embedding_text(example))
            for example in examples
        }

    def retrieve(self, query: str, style: str, limit: int, topic_hint: str = "", language: str = "zh-CN") -> list[RetrievalMatch]:
        query_vector = self.embedder.embed(f"{style} {topic_hint} {query}")
        matches: list[RetrievalMatch] = []

        for example in self.examples:
            score = cosine_similarity(query_vector, self.vectors[example.comment_id])
            if example.style == style:
                score += 0.05
            if language and example.language == language:
                score += 0.03
            score += keyword_overlap(topic_hint, f"{example.topic} {' '.join(example.tags)}") * 0.12
            matches.append(RetrievalMatch(example=example, score=score))

        matches.sort(key=lambda item: item.score, reverse=True)
        return matches[:limit]


def load_comment_examples(path: Path) -> list[CommentExample]:
    if not path.exists():
        raise FileNotFoundError(f"comments dataset not found: {path}")

    examples: list[CommentExample] = []
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            stripped = line.strip()
            if not stripped:
                continue

            payload = json.loads(stripped)
            text = str(payload.get("text", "")).strip()
            if not text:
                raise ValueError(f"comments dataset line {line_number} has empty text")

            examples.append(
                CommentExample(
                    comment_id=str(payload.get("id", line_number)),
                    text=text,
                    style=str(payload.get("style", "sarcastic")).strip() or "sarcastic",
                    source=str(payload.get("source", "manual")).strip() or "manual",
                    topic=str(payload.get("topic", "")).strip(),
                    language=str(payload.get("language", "zh-CN")).strip() or "zh-CN",
                    tone=str(payload.get("tone", "")).strip(),
                    tags=tuple(_sanitize_tags(payload.get("tags"))),
                    metadata=_sample_metadata(payload),
                )
            )

    if not examples:
        raise ValueError("comments dataset is empty")
    return examples


def build_retriever(cfg: Config) -> tuple[InMemoryRetriever | ChromaRetriever, str]:
    examples = load_comment_examples(cfg.comments_path)
    embedder = HashEmbeddingProvider(dimensions=cfg.embedding_dimensions)

    if cfg.vector_backend == "chroma":
        try:
            try:
                from worker.retrieval.chroma_store import ChromaRetriever as RuntimeChromaRetriever
            except ModuleNotFoundError:
                from retrieval.chroma_store import ChromaRetriever as RuntimeChromaRetriever

            retriever = RuntimeChromaRetriever(
                cfg=cfg,
                examples=examples,
                embedder=embedder,
                keyword_overlap_fn=keyword_overlap,
            )
            return retriever, "chroma"
        except Exception as exc:
            print(
                json.dumps(
                    {
                        "event": "retriever_fallback",
                        "requested_backend": "chroma",
                        "fallback_backend": "memory",
                        "reason": str(exc),
                    }
                )
            )

    return InMemoryRetriever(examples=examples, embedder=embedder), "memory"


def match_relevance(match: RetrievalMatch, min_score: float = PROMPT_RELEVANCE_FLOOR, topic_hint: str = "") -> dict[str, Any]:
    threshold = max(min_score, PROMPT_RELEVANCE_FLOOR)
    if match.score < threshold:
        return {
            "usable": False,
            "topic_overlap": 0.0,
            "reason": f"score_below_threshold:{match.score:.4f}<{threshold:.4f}",
        }

    sample_text = " ".join(
        part
        for part in [
            match.example.topic,
            " ".join(match.example.tags),
            match.example.text,
        ]
        if part
    )
    if not topic_hint.strip():
        return {
            "usable": True,
            "topic_overlap": 0.0,
            "reason": "no_topic_hint_available; kept by score",
        }

    overlap = keyword_overlap(topic_hint, sample_text)
    if overlap < TOPIC_OVERLAP_FLOOR:
        return {
            "usable": False,
            "topic_overlap": round(overlap, 4),
            "reason": "no topical overlap with current article",
        }

    return {
        "usable": True,
        "topic_overlap": round(overlap, 4),
        "reason": f"topic_overlap:{overlap:.4f}",
    }


def build_retrieval_payload(matches: list[RetrievalMatch], backend: str = "memory", topic_hint: str = "") -> dict[str, Any]:
    return {
        "backend": backend,
        "top_k": len(matches),
        "examples": [
            {
                "id": match.example.comment_id,
                "text": match.example.text,
                "style": match.example.style,
                "source": match.example.source,
                "topic": match.example.topic,
                "language": match.example.language,
                "tone": match.example.tone,
                "tags": list(match.example.tags),
                **_retrieval_item_extra_fields(match.example),
                "score": round(match.score, 4),
                "backend": backend,
                "usable_for_current_article": match_relevance(match, topic_hint=topic_hint)["usable"],
                "topic_overlap": match_relevance(match, topic_hint=topic_hint)["topic_overlap"],
                "relevance_reason": match_relevance(match, topic_hint=topic_hint)["reason"],
            }
            for match in matches
        ],
    }


def select_prompt_matches(matches: list[RetrievalMatch], min_score: float, topic_hint: str = "") -> list[RetrievalMatch]:
    return [match for match in matches if match_relevance(match, min_score=min_score, topic_hint=topic_hint)["usable"]]


def retrieval_examples_for_prompt(matches: list[RetrievalMatch], backend: str = "memory", topic_hint: str = "") -> list[dict[str, Any]]:
    return [
        {
            "id": match.example.comment_id,
            "text": match.example.text,
            "style": match.example.style,
            "source": match.example.source,
            "topic": match.example.topic,
            "language": match.example.language,
            "tone": match.example.tone,
            "tags": list(match.example.tags),
            **_retrieval_item_extra_fields(match.example),
            "score": round(match.score, 4),
            "backend": backend,
            "usable_for_current_article": match_relevance(match, topic_hint=topic_hint)["usable"],
            "topic_overlap": match_relevance(match, topic_hint=topic_hint)["topic_overlap"],
            "relevance_reason": match_relevance(match, topic_hint=topic_hint)["reason"],
        }
        for match in matches
    ]


def _sanitize_tags(value: Any) -> list[str]:
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    if isinstance(value, str):
        return [item.strip() for item in value.split(",") if item.strip()]
    return []


def _sample_metadata(payload: dict[str, Any]) -> dict[str, object]:
    allowed = ["url", "subreddit", "pattern_name", "mechanism", "rewrite_hint", "risk"]
    metadata: dict[str, object] = {}
    for key in allowed:
        value = payload.get(key)
        if isinstance(value, str) and value.strip():
            metadata[key] = value.strip()
    score = payload.get("score")
    if isinstance(score, (int, float)):
        metadata["source_score"] = score
    return metadata


def _retrieval_item_extra_fields(example: CommentExample) -> dict[str, object]:
    if not example.metadata:
        return {}
    return {key: value for key, value in example.metadata.items() if value not in {"", None}}


def _example_embedding_text(example: CommentExample) -> str:
    return " ".join(
        part
        for part in [
            example.style,
            example.tone,
            example.language,
            example.topic,
            " ".join(example.tags),
            example.text,
        ]
        if part
    )
