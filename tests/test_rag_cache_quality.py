from __future__ import annotations

import json
import shutil
import sys
import unittest
import uuid
from pathlib import Path
from unittest.mock import patch

from worker.config import Config
from worker.models import CommentExample, RetrievalMatch
from worker.retrieval.local_rag import build_retrieval_payload, build_retriever, load_comment_examples, select_prompt_matches
from worker.stores.cache_store import lookup_semantic_cache, store_semantic_cache


class FakeChromaCollection:
    def __init__(self) -> None:
        self.ids: list[str] = []
        self.documents: list[str] = []
        self.metadatas: list[dict[str, str]] = []
        self.embeddings: list[list[float]] = []

    def get(self, include=None):
        return {"ids": list(self.ids)}

    def upsert(self, ids, documents, metadatas, embeddings) -> None:
        self.ids.extend(ids)
        self.documents.extend(documents)
        self.metadatas.extend(metadatas)
        self.embeddings.extend(embeddings)

    def query(self, query_embeddings, n_results, include):
        count = min(n_results, len(self.ids))
        return {
            "ids": [self.ids[:count]],
            "distances": [[0.08 for _ in range(count)]],
            "metadatas": [self.metadatas[:count]],
        }


class FakeChromaClient:
    collection = FakeChromaCollection()

    def __init__(self, path: str) -> None:
        self.path = path

    def get_or_create_collection(self, name: str):
        return self.collection


class FakeChromaModule:
    PersistentClient = FakeChromaClient


class FakeRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.sets: dict[str, set[str]] = {}
        self.expiries: dict[str, int] = {}

    def command(self, *args: str):
        cmd = args[0].upper()
        if cmd == "HSET":
            key = args[1]
            bucket = self.hashes.setdefault(key, {})
            for index in range(2, len(args), 2):
                bucket[args[index]] = args[index + 1]
            return len(bucket)
        if cmd == "HGETALL":
            bucket = self.hashes.get(args[1], {})
            flat: list[str] = []
            for key, value in bucket.items():
                flat.extend([key, value])
            return flat
        if cmd == "EXPIRE":
            self.expiries[args[1]] = int(args[2])
            return 1
        if cmd == "SADD":
            bucket = self.sets.setdefault(args[1], set())
            bucket.update(args[2:])
            return len(bucket)
        if cmd == "SMEMBERS":
            return sorted(self.sets.get(args[1], set()))
        if cmd == "SREM":
            bucket = self.sets.setdefault(args[1], set())
            for value in args[2:]:
                bucket.discard(value)
            return 1
        raise AssertionError(f"unsupported command: {args}")


class RagCacheQualityTests(unittest.TestCase):
    def test_retrieval_payload_includes_example_metadata(self) -> None:
        dataset = Path("tests") / f"comments-{uuid.uuid4().hex}.jsonl"
        try:
            dataset.write_text(
                "\n".join(
                    [
                        json.dumps(
                            {
                                "id": "c1",
                                "text": "这条新闻真正刺激讨论的，是谁在把成本包装成愿景。",
                                "style": "一针见血",
                                "source": "manual",
                                "topic": "market sentiment",
                                "language": "zh-CN",
                                "tone": "sharp",
                                "tags": ["market", "valuation", "narrative"],
                            },
                            ensure_ascii=False,
                        )
                    ]
                ),
                encoding="utf-8",
            )

            examples = load_comment_examples(dataset)
            self.assertEqual(examples[0].topic, "market sentiment")
            self.assertEqual(examples[0].language, "zh-CN")
            self.assertEqual(examples[0].tone, "sharp")
            self.assertEqual(examples[0].tags, ("market", "valuation", "narrative"))

            payload = build_retrieval_payload([RetrievalMatch(example=examples[0], score=0.91)])
            self.assertEqual(payload["examples"][0]["topic"], "market sentiment")
            self.assertEqual(payload["examples"][0]["language"], "zh-CN")
            self.assertEqual(payload["examples"][0]["tone"], "sharp")
            self.assertEqual(payload["examples"][0]["tags"], ["market", "valuation", "narrative"])
        finally:
            dataset.unlink(missing_ok=True)

    def test_retrieval_payload_preserves_reddit_pattern_fields_without_raw_comment(self) -> None:
        dataset = Path("tests") / f"patterns-{uuid.uuid4().hex}.jsonl"
        try:
            dataset.write_text(
                json.dumps(
                    {
                        "id": "reddit:p1:c1",
                        "text": "表达模式：逼站队提问。机制：把复杂新闻压缩成一个必须表态的问题。 改写提示：围绕当前新闻追问谁受益、谁买单。 风险：问题过尖锐时可能显得预设立场。",
                        "style": "发问互动",
                        "source": "reddit_pattern",
                        "topic": "ai valuation r/technology",
                        "language": "zh-CN",
                        "tone": "questioning",
                        "tags": ["reddit", "pattern", "technology", "逼站队提问"],
                        "url": "https://www.reddit.com/r/technology/comments/p1/example/c1/",
                        "score": 42,
                        "subreddit": "technology",
                        "pattern_name": "逼站队提问",
                        "mechanism": "把复杂新闻压缩成一个必须表态的问题。",
                        "rewrite_hint": "围绕当前新闻追问谁受益、谁买单。",
                        "risk": "问题过尖锐时可能显得预设立场。",
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            examples = load_comment_examples(dataset)
            payload = build_retrieval_payload([RetrievalMatch(example=examples[0], score=0.91)], topic_hint="ai valuation")

            item = payload["examples"][0]
            self.assertEqual(item["source"], "reddit_pattern")
            self.assertEqual(item["pattern_name"], "逼站队提问")
            self.assertEqual(item["rewrite_hint"], "围绕当前新闻追问谁受益、谁买单。")
            self.assertEqual(item["url"], "https://www.reddit.com/r/technology/comments/p1/example/c1/")
            self.assertNotIn("raw_comment", item)
        finally:
            dataset.unlink(missing_ok=True)

    def test_prompt_matches_drop_weak_local_examples_even_when_runtime_threshold_is_low(self) -> None:
        example = CommentExample(
            comment_id="weak",
            text="每次都说技术改变世界，最后先改变的是财报口径。",
            style="一针见血",
            source="manual",
            topic="ai earnings",
            language="zh-CN",
            tone="sharp",
            tags=("ai", "earnings"),
        )

        selected = select_prompt_matches([RetrievalMatch(example=example, score=0.17)], min_score=0.08, topic_hint="ai earnings")

        self.assertEqual(selected, [])

    def test_prompt_matches_drop_high_score_topic_mismatch(self) -> None:
        example = CommentExample(
            comment_id="mismatch",
            text="每次都说技术改变世界，最后先改变的是财报口径。",
            style="一针见血",
            source="manual",
            topic="ai earnings",
            language="zh-CN",
            tone="sharp",
            tags=("ai", "earnings"),
        )

        selected = select_prompt_matches([RetrievalMatch(example=example, score=0.92)], min_score=0.08, topic_hint="stadium concert safety")

        self.assertEqual(selected, [])

    def test_retrieval_payload_marks_topic_mismatch_as_unusable(self) -> None:
        example = CommentExample(
            comment_id="mismatch",
            text="每次都说技术改变世界，最后先改变的是财报口径。",
            style="一针见血",
            source="manual",
            topic="ai earnings",
            language="zh-CN",
            tone="sharp",
            tags=("ai", "earnings"),
        )

        payload = build_retrieval_payload([RetrievalMatch(example=example, score=0.92)], backend="chroma", topic_hint="stadium concert safety")

        self.assertFalse(payload["examples"][0]["usable_for_current_article"])
        self.assertIn("no topical overlap", payload["examples"][0]["relevance_reason"])

    def test_memory_backend_does_not_import_chromadb(self) -> None:
        dataset = Path("tests") / f"comments-{uuid.uuid4().hex}.jsonl"
        try:
            dataset.write_text(
                json.dumps({"id": "c1", "text": "示例评论", "style": "一针见血"}, ensure_ascii=False),
                encoding="utf-8",
            )
            cfg = Config(vector_backend="memory", comments_path=dataset)

            with patch("importlib.import_module", side_effect=AssertionError("chromadb should stay optional")):
                retriever, backend = build_retriever(cfg)

            self.assertEqual(backend, "memory")
            self.assertEqual(retriever.__class__.__name__, "InMemoryRetriever")
        finally:
            dataset.unlink(missing_ok=True)

    def test_chroma_backend_retrieves_seeded_examples_with_backend_metadata(self) -> None:
        dataset = Path("tests") / f"comments-{uuid.uuid4().hex}.jsonl"
        chroma_path = Path("tests") / f"fake-chroma-{uuid.uuid4().hex}"
        previous = sys.modules.get("chromadb")
        FakeChromaClient.collection = FakeChromaCollection()
        sys.modules["chromadb"] = FakeChromaModule()
        try:
            dataset.write_text(
                json.dumps(
                    {
                        "id": "c1",
                        "text": "这条评论把新闻里的技术叙事翻译成普通人的账单。",
                        "style": "一针见血",
                        "source": "manual",
                        "topic": "ai earnings",
                        "language": "zh-CN",
                        "tone": "sharp",
                        "tags": ["ai", "earnings"],
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            cfg = Config(vector_backend="chroma", comments_path=dataset, chroma_path=chroma_path)

            retriever, backend = build_retriever(cfg)
            matches = retriever.retrieve("ai earnings", style="一针见血", limit=1, topic_hint="ai earnings")
            payload = build_retrieval_payload(matches, backend=backend, topic_hint="ai earnings")

            self.assertEqual(backend, "chroma")
            self.assertEqual(payload["backend"], "chroma")
            self.assertEqual(payload["examples"][0]["backend"], "chroma")
            self.assertEqual(payload["examples"][0]["source"], "manual")
            self.assertEqual(payload["examples"][0]["style"], "一针见血")
            self.assertGreater(payload["examples"][0]["score"], 0.8)
        finally:
            dataset.unlink(missing_ok=True)
            shutil.rmtree(chroma_path, ignore_errors=True)
            if previous is None:
                sys.modules.pop("chromadb", None)
            else:
                sys.modules["chromadb"] = previous

    def test_seed_chroma_script_reports_seeded_count(self) -> None:
        from scripts.seed_chroma import seed_from_config

        dataset = Path("tests") / f"comments-{uuid.uuid4().hex}.jsonl"
        chroma_path = Path("tests") / f"fake-chroma-{uuid.uuid4().hex}"
        previous = sys.modules.get("chromadb")
        FakeChromaClient.collection = FakeChromaCollection()
        sys.modules["chromadb"] = FakeChromaModule()
        try:
            dataset.write_text(
                json.dumps({"id": "c1", "text": "种子评论", "style": "抖机灵"}, ensure_ascii=False),
                encoding="utf-8",
            )
            cfg = Config(comments_path=dataset, chroma_path=chroma_path)

            result = seed_from_config(cfg)

            self.assertEqual(result["backend"], "chroma")
            self.assertEqual(result["examples"], 1)
            self.assertEqual(result["seeded"], 1)
            self.assertEqual(result["collection"], cfg.chroma_collection)
        finally:
            dataset.unlink(missing_ok=True)
            shutil.rmtree(chroma_path, ignore_errors=True)
            if previous is None:
                sys.modules.pop("chromadb", None)
            else:
                sys.modules["chromadb"] = previous

    def test_seed_chroma_script_loads_comments_path_from_dotenv(self) -> None:
        from scripts.seed_chroma import load_config_with_dotenv

        tmp = Path("tests") / f"dotenv-{uuid.uuid4().hex}"
        try:
            tmp.mkdir(parents=True)
            comments_path = tmp / "patterns.reddit.jsonl"
            dotenv_path = tmp / ".env"
            comments_path.write_text(
                json.dumps({"id": "c1", "text": "pattern sample", "style": "一针见血"}, ensure_ascii=False),
                encoding="utf-8",
            )
            dotenv_path.write_text(
                f'COMMENTS_DATA_PATH="{comments_path}"\nVECTOR_BACKEND=chroma\n',
                encoding="utf-8",
            )

            with patch.dict("os.environ", {}, clear=True):
                cfg = load_config_with_dotenv(dotenv_path)

            self.assertEqual(cfg.comments_path, comments_path)
            self.assertEqual(cfg.vector_backend, "chroma")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_seed_chroma_dotenv_does_not_override_explicit_environment(self) -> None:
        from scripts.seed_chroma import load_config_with_dotenv

        tmp = Path("tests") / f"dotenv-{uuid.uuid4().hex}"
        try:
            tmp.mkdir(parents=True)
            dotenv_path = tmp / ".env"
            dotenv_path.write_text("COMMENTS_DATA_PATH=data/from-dotenv.jsonl\n", encoding="utf-8")

            with patch.dict("os.environ", {"COMMENTS_DATA_PATH": "data/from-shell.jsonl"}, clear=True):
                cfg = load_config_with_dotenv(dotenv_path)

            self.assertEqual(cfg.comments_path, Path("data/from-shell.jsonl"))
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_semantic_cache_rejects_topic_mismatch_even_when_similarity_is_high(self) -> None:
        redis = FakeRedis()
        cfg = Config(semantic_cache_threshold=0.88, semantic_cache_ttl_seconds=3600)
        job = {"style": "skill_contract"}

        store_semantic_cache(
            redis=redis,
            cfg=cfg,
            job=job,
            llm_backend="mock",
            query="apple investment rally market cap",
            topic_hint="apple investment rally market cap",
            query_vector=[1.0, 0.0, 0.0],
            output='{"candidate_comments":[]}',
            retrieval='{"top_k":0,"examples":[]}',
            retrieval_backend="memory",
            llm_provider="openai_compatible",
            llm_mode="api",
        )

        hit, decision = lookup_semantic_cache(
            redis=redis,
            cfg=cfg,
            job=job,
            llm_backend="mock",
            query="city debt rollover housing bailout",
            topic_hint="city debt rollover housing bailout",
            query_vector=[1.0, 0.0, 0.0],
            enabled=True,
        )

        self.assertIsNone(hit)
        self.assertEqual(decision["reuse_mode"], "reject_reuse")
        self.assertIn("topic", decision["reuse_reason"])

    def test_semantic_cache_allows_direct_reuse_for_close_topic_match(self) -> None:
        redis = FakeRedis()
        cfg = Config(semantic_cache_threshold=0.88, semantic_cache_ttl_seconds=3600)
        job = {"style": "skill_contract"}

        store_semantic_cache(
            redis=redis,
            cfg=cfg,
            job=job,
            llm_backend="mock",
            query="apple investment rally market cap",
            topic_hint="apple investment rally market cap",
            query_vector=[1.0, 0.0, 0.0],
            output='{"candidate_comments":[]}',
            retrieval='{"top_k":0,"examples":[]}',
            retrieval_backend="memory",
            llm_provider="openai_compatible",
            llm_mode="api",
        )

        hit, decision = lookup_semantic_cache(
            redis=redis,
            cfg=cfg,
            job=job,
            llm_backend="mock",
            query="apple market rally investment thesis",
            topic_hint="apple market rally investment thesis",
            query_vector=[1.0, 0.0, 0.0],
            enabled=True,
        )

        self.assertIsNotNone(hit)
        self.assertEqual(decision["reuse_mode"], "direct_reuse")
        self.assertEqual(hit.cache_type, "semantic")
        self.assertGreater(hit.similarity or 0.0, 0.9)


if __name__ == "__main__":
    unittest.main()
