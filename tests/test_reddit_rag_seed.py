from __future__ import annotations

import contextlib
import io
import json
import shutil
import unittest
import uuid
from pathlib import Path

from scripts.seed_reddit_patterns import (
    comment_to_example,
    examples_from_fixture_payload,
    main,
    normalize_fetch_limit,
    normalize_max_total,
    write_jsonl_dedup,
)


class RedditRagSeedTests(unittest.TestCase):
    def test_fixture_mode_writes_reusable_pattern_examples_not_comment_content(self) -> None:
        payload = {
            "posts": [
                {
                    "id": "p1",
                    "title": "AI valuation is getting wild",
                    "subreddit": "technology",
                    "permalink": "/r/technology/comments/p1/ai_valuation/",
                    "comments": [
                        {
                            "id": "c1",
                            "author": "human_user",
                            "body": "Is this actually about productivity, or just another valuation story?",
                            "score": 42,
                            "permalink": "/r/technology/comments/p1/ai_valuation/c1/",
                        },
                        {
                            "id": "c2",
                            "author": "AutoModerator",
                            "body": "This comment was removed by a moderator.",
                            "score": 100,
                        },
                        {
                            "id": "c3",
                            "author": "human_user",
                            "body": "[deleted]",
                            "score": 100,
                        },
                        {
                            "id": "c4",
                            "author": "human_user",
                            "body": "too short",
                            "score": 100,
                        },
                    ],
                }
            ]
        }

        tmp = Path("tests") / f"reddit-seed-{uuid.uuid4().hex}"
        try:
            tmp.mkdir(parents=True)
            fixture = tmp / "reddit.json"
            output = tmp / "patterns.reddit.jsonl"
            fixture.write_text(json.dumps(payload), encoding="utf-8")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exit_code = main(["--fixture", str(fixture), "--output", str(output)])

            self.assertEqual(exit_code, 0)
            rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["id"], "reddit:p1:c1")
            self.assertEqual(rows[0]["source"], "reddit_pattern")
            self.assertEqual(rows[0]["style"], "发问互动")
            self.assertEqual(rows[0]["tone"], "questioning")
            self.assertEqual(rows[0]["language"], "zh-CN")
            self.assertIn("表达模式", rows[0]["text"])
            self.assertIn("改写提示", rows[0]["text"])
            self.assertNotIn("productivity", rows[0]["text"])
            self.assertNotIn("valuation story", rows[0]["text"])
            self.assertEqual(rows[0]["pattern_name"], "逼站队提问")
            self.assertIn("谁受益", rows[0]["rewrite_hint"])
            self.assertEqual(rows[0]["subreddit"], "technology")
            self.assertIn("technology", rows[0]["topic"])
            self.assertIn("reddit", rows[0]["tags"])
            self.assertIn("pattern", rows[0]["tags"])
            self.assertEqual(rows[0]["score"], 42)
            self.assertEqual(rows[0]["url"], "https://www.reddit.com/r/technology/comments/p1/ai_valuation/c1/")
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_fixture_mode_can_write_english_pattern_text_for_foreign_news(self) -> None:
        payload = {
            "posts": [
                {
                    "id": "p1",
                    "title": "AI valuation is getting wild",
                    "subreddit": "technology",
                    "permalink": "/r/technology/comments/p1/ai_valuation/",
                    "comments": [
                        {
                            "id": "c1",
                            "author": "human_user",
                            "body": "This is basically a subsidy with better branding.",
                            "score": 42,
                            "permalink": "/r/technology/comments/p1/ai_valuation/c1/",
                        }
                    ],
                }
            ]
        }

        tmp = Path("tests") / f"reddit-seed-{uuid.uuid4().hex}"
        try:
            tmp.mkdir(parents=True)
            fixture = tmp / "reddit.json"
            output = tmp / "patterns.reddit.jsonl"
            fixture.write_text(json.dumps(payload), encoding="utf-8")

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                exit_code = main(["--fixture", str(fixture), "--output", str(output), "--pattern-language", "en"])

            self.assertEqual(exit_code, 0)
            rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(rows[0]["style"], "一针见血")
            self.assertEqual(rows[0]["language"], "en")
            self.assertEqual(rows[0]["pattern_name"], "Incentive Translation")
            self.assertIn("Pattern:", rows[0]["text"])
            self.assertIn("Rewrite hint:", rows[0]["text"])
            self.assertIn("Risk:", rows[0]["text"])
            self.assertNotIn("subsidy with better branding", rows[0]["text"])
            self.assertIn("what is said on the surface", rows[0]["rewrite_hint"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_network_query_requires_explicit_allow_network_flag(self) -> None:
        tmp = Path("tests") / f"reddit-seed-{uuid.uuid4().hex}"
        try:
            tmp.mkdir(parents=True)
            output = tmp / "patterns.reddit.jsonl"

            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                exit_code = main(["--query", "ai valuation", "--output", str(output)])

            self.assertEqual(exit_code, 2)
            self.assertFalse(output.exists())
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_max_total_is_capped_at_100(self) -> None:
        self.assertEqual(normalize_max_total(100), 100)

        with self.assertRaises(ValueError):
            normalize_max_total(101)

    def test_fetch_limits_are_bounded_by_max_total(self) -> None:
        self.assertEqual(normalize_fetch_limit(0, max_total=100), 1)
        self.assertEqual(normalize_fetch_limit(200, max_total=100), 100)
        self.assertEqual(normalize_fetch_limit(7, max_total=100), 7)

    def test_comment_filtering_drops_removed_bots_low_score_and_url_only_text(self) -> None:
        post = {
            "id": "p1",
            "title": "Market rally",
            "subreddit": "stocks",
            "permalink": "/r/stocks/comments/p1/market_rally/",
        }

        self.assertIsNone(comment_to_example(post, {"id": "a", "body": "[removed]", "score": 99, "author": "person"}))
        self.assertIsNone(comment_to_example(post, {"id": "b", "body": "Actually this is about liquidity, not genius.", "score": 99, "author": "helperbot"}))
        self.assertIsNone(comment_to_example(post, {"id": "c", "body": "Actually this is about liquidity, not genius.", "score": 1, "author": "person"}))
        self.assertIsNone(comment_to_example(post, {"id": "d", "body": "https://example.com https://news.example.com", "score": 99, "author": "person"}))

    def test_style_heuristics_are_deterministic(self) -> None:
        post = {"id": "p1", "title": "AI policy", "subreddit": "technology"}

        question = comment_to_example(post, {"id": "q", "body": "Who benefits from this policy, and who pays for it?", "score": 10, "author": "person"})
        sharp = comment_to_example(post, {"id": "s", "body": "This is basically a subsidy with better branding.", "score": 10, "author": "person"})
        joke = comment_to_example(post, {"id": "j", "body": "lol this is just venture capital cosplay at this point", "score": 10, "author": "person"})

        self.assertEqual(question["style"], "发问互动")
        self.assertEqual(sharp["style"], "一针见血")
        self.assertEqual(joke["style"], "抖机灵")
        self.assertEqual(question["pattern_name"], "逼站队提问")
        self.assertEqual(sharp["pattern_name"], "利益翻译")
        self.assertEqual(joke["pattern_name"], "梗化压缩")
        self.assertNotIn("Who benefits", question["text"])
        self.assertNotIn("subsidy", sharp["text"])
        self.assertNotIn("venture capital", joke["text"])

    def test_write_jsonl_dedup_skips_existing_ids(self) -> None:
        examples = [
            {"id": "reddit:p1:c1", "text": "first pattern", "style": "抖机灵", "source": "reddit_pattern"},
            {"id": "reddit:p1:c2", "text": "second pattern", "style": "一针见血", "source": "reddit_pattern"},
        ]

        tmp = Path("tests") / f"reddit-seed-{uuid.uuid4().hex}"
        try:
            tmp.mkdir(parents=True)
            output = tmp / "patterns.reddit.jsonl"
            output.write_text(json.dumps(examples[0], ensure_ascii=False) + "\n", encoding="utf-8")

            result = write_jsonl_dedup(examples, output)

            self.assertEqual(result["written"], 1)
            self.assertEqual(result["skipped_duplicates"], 1)
            rows = [json.loads(line) for line in output.read_text(encoding="utf-8").splitlines()]
            self.assertEqual([row["id"] for row in rows], ["reddit:p1:c1", "reddit:p1:c2"])
        finally:
            shutil.rmtree(tmp, ignore_errors=True)

    def test_fixture_conversion_respects_max_total(self) -> None:
        payload = {
            "posts": [
                {
                    "id": "p1",
                    "title": "AI valuation",
                    "subreddit": "technology",
                    "comments": [
                        {"id": "c0", "body": "This is basically comment number zero with enough words.", "score": 10, "author": "person"},
                    ],
                },
                {
                    "id": "p2",
                    "title": "Market policy",
                    "subreddit": "stocks",
                    "comments": [
                        {"id": "c1", "body": "Who benefits from this policy, and who pays for it?", "score": 10, "author": "person"},
                    ],
                },
                {
                    "id": "p3",
                    "title": "Startup fundraising",
                    "subreddit": "technology",
                    "comments": [
                        {"id": "c2", "body": "lol this is just venture capital cosplay at this point", "score": 10, "author": "person"},
                    ],
                },
                {
                    "id": "p4",
                    "title": "Space IPO",
                    "subreddit": "wallstreetbets",
                    "comments": [
                        {"id": "c3", "body": "Retail traders are being asked to applaud while someone else exits.", "score": 10, "author": "person"},
                    ],
                }
            ]
        }

        examples = examples_from_fixture_payload(payload, max_total=3)

        self.assertEqual(len(examples), 3)
        self.assertEqual([item["id"] for item in examples], ["reddit:p1:c0", "reddit:p2:c1", "reddit:p3:c2"])

    def test_fixture_conversion_deduplicates_same_topic_pattern(self) -> None:
        payload = {
            "posts": [
                {
                    "id": "p1",
                    "title": "AI valuation",
                    "subreddit": "technology",
                    "comments": [
                        {"id": "c1", "body": "Who benefits from this policy, and who pays for it?", "score": 50, "author": "person"},
                        {"id": "c2", "body": "Is this about productivity, or is someone selling valuation again?", "score": 40, "author": "person"},
                    ],
                }
            ]
        }

        examples = examples_from_fixture_payload(payload, max_total=10)

        self.assertEqual(len(examples), 1)
        self.assertEqual(examples[0]["id"], "reddit:p1:c1")
        self.assertEqual(examples[0]["pattern_name"], "逼站队提问")


if __name__ == "__main__":
    unittest.main()
