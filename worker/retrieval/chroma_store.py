from __future__ import annotations

import importlib
import json
from typing import Any

try:
    from worker.config import Config
    from worker.models import CommentExample, RetrievalMatch
except ModuleNotFoundError:
    from config import Config
    from models import CommentExample, RetrievalMatch


def example_embedding_text(example: CommentExample) -> str:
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


def metadata_from_example(example: CommentExample) -> dict[str, str]:
    return {
        "style": example.style,
        "source": example.source,
        "topic": example.topic,
        "language": example.language,
        "tone": example.tone,
        "tags": json.dumps(list(example.tags), ensure_ascii=False),
    }


def metadata_tags(metadata: dict[str, Any]) -> list[str]:
    tags = metadata.get("tags", "[]")
    try:
        parsed = json.loads(tags) if isinstance(tags, str) else tags
    except json.JSONDecodeError:
        return []
    if not isinstance(parsed, list):
        return []
    return [str(item) for item in parsed if str(item)]


def seed_chroma_collection(
    cfg: Config,
    examples: list[CommentExample],
    embedder: Any,
) -> int:
    chromadb = importlib.import_module("chromadb")
    cfg.chroma_path.mkdir(parents=True, exist_ok=True)
    client = chromadb.PersistentClient(path=str(cfg.chroma_path))
    collection = client.get_or_create_collection(name=cfg.chroma_collection)
    existing = set(collection.get(include=[])["ids"])
    missing = [example for example in examples if example.comment_id not in existing]
    if not missing:
        return 0

    collection.upsert(
        ids=[example.comment_id for example in missing],
        documents=[example.text for example in missing],
        metadatas=[metadata_from_example(example) for example in missing],
        embeddings=[embedder.embed(example_embedding_text(example)) for example in missing],
    )
    return len(missing)


class ChromaRetriever:
    def __init__(
        self,
        cfg: Config,
        examples: list[CommentExample],
        embedder: Any,
        keyword_overlap_fn: Any,
    ) -> None:
        chromadb = importlib.import_module("chromadb")
        cfg.chroma_path.mkdir(parents=True, exist_ok=True)
        self.client = chromadb.PersistentClient(path=str(cfg.chroma_path))
        self.collection = self.client.get_or_create_collection(name=cfg.chroma_collection)
        self.embedder = embedder
        self.keyword_overlap = keyword_overlap_fn
        self.examples_by_id = {example.comment_id: example for example in examples}
        seed_chroma_collection(cfg, examples, embedder)

    def retrieve(self, query: str, style: str, limit: int, topic_hint: str = "", language: str = "zh-CN") -> list[RetrievalMatch]:
        response = self.collection.query(
            query_embeddings=[self.embedder.embed(f"{style} {topic_hint} {query}")],
            n_results=max(limit * 2, limit),
            include=["metadatas", "distances"],
        )

        ids = response.get("ids", [[]])[0]
        distances = response.get("distances", [[]])[0]
        metadatas = response.get("metadatas", [[]])[0]

        matches: list[RetrievalMatch] = []
        for comment_id, distance, metadata in zip(ids, distances, metadatas):
            example = self.examples_by_id.get(comment_id)
            if example is None:
                continue

            score = 1.0 - float(distance)
            if metadata and metadata.get("style") == style:
                score += 0.05
            if metadata and metadata.get("language") == language:
                score += 0.03
            if metadata:
                tag_list = metadata_tags(metadata)
                score += self.keyword_overlap(topic_hint, f"{metadata.get('topic', '')} {' '.join(tag_list)}") * 0.12
            matches.append(RetrievalMatch(example=example, score=score))

        matches.sort(key=lambda item: item.score, reverse=True)
        return matches[:limit]
