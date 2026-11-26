from __future__ import annotations

import json
import unittest
from unittest.mock import patch

from worker.config import load_config
from worker.agents.article_acquisition import acquire_article
from worker.agents.contract import build_agent_input, build_agent_output, trace_entry_from_io
from worker.agents.commentary import COMMENTARY_STYLES, build_candidate_comments
from worker.agents.image_prompt import run_image_prompt_agent
from worker.agents.reddit_research import build_reddit_learning, build_reddit_query, fetch_reddit_comments
from worker.models import ArticleContext, StreamMessage
from worker.pipeline import runner
from worker.queue import redis_stream


class FakeRedis:
    def __init__(self) -> None:
        self.hashes: dict[str, dict[str, str]] = {}
        self.commands: list[tuple[str, ...]] = []

    def command(self, *args: str):
        self.commands.append(args)
        if args[0] == "SET":
            return "OK"
        if args[0] == "EVAL":
            return 1
        raise AssertionError(f"unexpected fake redis command: {args}")


class FakeEmbedder:
    def embed(self, text: str) -> list[float]:
        return [1.0, 0.0, 0.0]


class FakeRetriever:
    def __init__(self) -> None:
        self.embedder = FakeEmbedder()

    def retrieve(self, query: str, style: str, limit: int, topic_hint: str = "", language: str = "zh-CN"):
        return []


class WorkerPipelineContractTests(unittest.TestCase):
    def test_job_lease_ttl_env_var_sets_config_value(self) -> None:
        with patch.dict("os.environ", {"JOB_LEASE_TTL_MS": "123456"}, clear=True):
            cfg = load_config()

        self.assertEqual(cfg.job_lease_ttl_ms, 123456)

    def test_acquire_job_lease_uses_set_nx_px(self) -> None:
        class LeaseRedis:
            def __init__(self) -> None:
                self.commands: list[tuple[str, ...]] = []

            def command(self, *args: str):
                self.commands.append(args)
                return "OK"

        redis = LeaseRedis()
        cfg = runner.Config(job_lease_ttl_ms=900000)

        acquired = redis_stream.acquire_job_lease(redis, cfg, "job-1", "worker-1:1-0")

        self.assertTrue(acquired)
        self.assertEqual(
            redis.commands[0],
            ("SET", "lease:job:job-1", "worker-1:1-0", "NX", "PX", "900000"),
        )

    def test_release_job_lease_checks_token_before_delete(self) -> None:
        class LeaseRedis:
            def __init__(self) -> None:
                self.commands: list[tuple[str, ...]] = []

            def command(self, *args: str):
                self.commands.append(args)
                return 1

        redis = LeaseRedis()

        released = redis_stream.release_job_lease(redis, "job-1", "worker-1:1-0")

        self.assertTrue(released)
        command = redis.commands[0]
        self.assertEqual(command[0], "EVAL")
        self.assertIn("redis.call('GET', KEYS[1]) == ARGV[1]", command[1])
        self.assertEqual(command[-2:], ("lease:job:job-1", "worker-1:1-0"))

    def test_worker_consumer_env_var_sets_consumer_name(self) -> None:
        with patch.dict("os.environ", {"WORKER_CONSUMER": "worker-2"}, clear=True):
            cfg = load_config()

        self.assertEqual(cfg.consumer_name, "worker-2")

    def test_worker_name_env_var_still_works_as_legacy_fallback(self) -> None:
        with patch.dict("os.environ", {"WORKER_NAME": "legacy-worker"}, clear=True):
            cfg = load_config()

        self.assertEqual(cfg.consumer_name, "legacy-worker")

    def test_agent_io_trace_entry_matches_contract_shape(self) -> None:
        agent_input = build_agent_input(
            job_id="job-1",
            agent_name="understanding_agent",
            task="提炼新闻 hook",
            context={"article": {"title": "示例新闻", "text": "正文" * 80}},
            tools={"can_fetch_url": False, "can_call_llm": True},
            runtime={"agent_mode": "mock", "llm_backend": "mock", "budget_remaining": 0},
        )
        agent_output = build_agent_output(
            agent_name="understanding_agent",
            status="ok",
            observations=["提炼 2 个 hook"],
            artifacts={"summary": "示例摘要", "hook_points": ["hook"]},
            confidence=0.8,
            warnings=[],
            next_hints=["交给 local_rag_agent"],
            llm_usage={"backend": "mock", "model": "", "tokens_in": 0, "tokens_out": 0, "cost_estimate": 0},
            latency_ms=12,
        )

        trace = trace_entry_from_io(agent_input, agent_output)

        self.assertEqual(trace["stage"], "agent_completed")
        self.assertEqual(trace["agent"], "understanding_agent")
        self.assertEqual(trace["status"], "ok")
        self.assertEqual(trace["latency_ms"], 12)
        self.assertIn("input_summary", trace)
        self.assertIn("output_summary", trace)
        self.assertIn("warnings", trace)
        self.assertIn("llm_usage", trace)

    def test_article_acquisition_prefers_user_text_and_marks_mixed_source(self) -> None:
        job = {
            "url": " https://example.com/story?utm_source=test ",
            "title": "User title",
            "text": "User supplied article body with enough detail.",
            "image_urls": '["https://example.com/user.jpg"]',
        }

        fetched_html = '<html><head><meta property="og:image" content="/fetched.jpg"></head></html>'
        article, trace = acquire_article(runner.Config(), job, fetcher=lambda *_args, **_kwargs: fetched_html)

        self.assertEqual(article.source_url, "https://example.com/story?utm_source=test")
        self.assertEqual(article.canonical_url, "https://example.com/story?utm_source=test")
        self.assertEqual(article.title, "User title")
        self.assertEqual(article.text, "User supplied article body with enough detail.")
        self.assertEqual(article.source, "mixed")
        self.assertGreaterEqual(article.confidence, 0.8)
        self.assertEqual(article.image_urls, ["https://example.com/user.jpg", "https://example.com/fetched.jpg"])
        self.assertEqual(trace["agent"], "article_acquisition_agent")
        self.assertEqual(trace["source"], "mixed")

    def test_article_acquisition_fetches_when_only_url_is_provided(self) -> None:
        html = """
        <html>
          <head>
            <title>Fetched headline</title>
            <meta name="description" content="Fetched description">
            <meta property="og:image" content="/cover.jpg">
          </head>
          <body>
            <p>This fetched paragraph is deliberately long enough to pass the article extraction length filter.</p>
          </body>
        </html>
        """

        article, trace = acquire_article(
            runner.Config(),
            {"url": "https://example.com/news"},
            fetcher=lambda *_args, **_kwargs: html,
        )

        self.assertEqual(article.title, "Fetched headline")
        self.assertIn("Fetched description", article.text)
        self.assertIn("https://example.com/cover.jpg", article.image_urls)
        self.assertEqual(article.source, "direct_fetch")
        self.assertEqual(article.diagnostics["fetch_method"], "direct")
        self.assertGreater(article.confidence, 0.6)
        self.assertEqual(trace["status"], "ok")

    def test_article_acquisition_bad_url_degrades_without_crashing(self) -> None:
        def failing_fetcher(*_args, **_kwargs) -> str:
            raise OSError("network down")

        article, trace = acquire_article(
            runner.Config(),
            {"url": "https://example.com/bad"},
            fetcher=failing_fetcher,
        )

        self.assertEqual(article.source, "failed")
        self.assertIn("network down", " ".join(article.warnings))
        self.assertLess(article.confidence, 0.4)
        self.assertEqual(trace["status"], "fallback")

    def test_reddit_query_uses_understanding_signals(self) -> None:
        article = ArticleContext(
            source_url="https://example.com/news",
            title="White House dinner shooting suspect identified",
            text="Long article body with many incidental details that should not dominate retrieval.",
            image_urls=[],
            warnings=[],
        )
        understanding = {
            "summary": "The suspect was identified after a shooting tied to the White House correspondents dinner.",
            "hook_points": ["White House correspondents dinner", "security lapse"],
            "controversy_points": ["political event security failure"],
        }

        query = build_reddit_query(article, understanding)

        self.assertIn("white", query.lower())
        self.assertIn("house", query.lower())
        self.assertIn("security", query.lower())
        self.assertNotIn("incidental", query.lower())

    def test_reddit_comment_fetch_percent_encodes_non_ascii_permalink(self) -> None:
        captured_urls: list[str] = []

        def fake_reddit_get_json(url: str, timeout_ms: int):
            captured_urls.append(url)
            return [None, {"data": {"children": []}}]

        with patch("worker.agents.reddit_research.reddit_get_json", side_effect=fake_reddit_get_json):
            fetch_reddit_comments("/r/worldnews/comments/abc/el_niño_año/", runner.Config())

        self.assertTrue(captured_urls)
        self.assertIn("el_ni%C3%B1o_a%C3%B1o", captured_urls[0])
        self.assertNotIn("ñ", captured_urls[0])

    def test_reddit_learning_outputs_transferable_patterns_not_raw_comment_copies(self) -> None:
        article = ArticleContext(
            source_url="https://example.com/news",
            title="White House dinner security failure",
            text="The report focuses on event security and accountability after a political dinner incident.",
            image_urls=[],
            warnings=[],
        )
        understanding = {
            "summary": "A political dinner exposed an event security failure.",
            "hook_points": ["White House dinner", "security failure"],
            "controversy_points": ["who is accountable for event security"],
        }
        references = [
            {
                "title": "White House event security meltdown",
                "permalink": "https://www.reddit.com/r/news/comments/1/security",
                "score": 1800,
                "comments": [
                    {"body": "At this point the security plan is just a clipboard wearing a suit.", "score": 900},
                ],
            }
        ]

        learning = build_reddit_learning(references, article, understanding)

        self.assertEqual(learning["query"], build_reddit_query(article, understanding))
        self.assertGreater(learning["confidence"], 0.5)
        self.assertEqual(learning["references"][0]["url"], references[0]["permalink"])
        self.assertGreaterEqual(learning["references"][0]["relevance"], 0.2)
        self.assertIn("reason", learning["references"][0])
        self.assertTrue(learning["patterns"])
        pattern = learning["patterns"][0]
        self.assertIn("name", pattern)
        self.assertIn("mechanism", pattern)
        self.assertIn("why_it_works", pattern)
        self.assertIn("rewrite_hint", pattern)
        self.assertIn("risk", pattern)
        self.assertTrue(pattern["usable_for_current_article"])
        self.assertNotIn("reference_comment", pattern)
        self.assertNotIn("clipboard wearing a suit", json.dumps(pattern, ensure_ascii=False))

    def test_reddit_learning_returns_warning_and_empty_patterns_for_low_relevance(self) -> None:
        article = ArticleContext(
            source_url="https://example.com/news",
            title="White House dinner security failure",
            text="The report focuses on event security and accountability.",
            image_urls=[],
            warnings=[],
        )
        references = [
            {
                "title": "Best tomato soil mix for balcony gardening",
                "permalink": "https://www.reddit.com/r/gardening/comments/1/tomato",
                "score": 1200,
                "comments": [{"body": "Add compost and keep the soil damp.", "score": 300}],
            }
        ]

        learning = build_reddit_learning(references, article, {"summary": "security accountability"})

        self.assertEqual(learning["patterns"], [])
        self.assertTrue(learning["warnings"])
        self.assertLess(learning["confidence"], 0.5)

    def test_commentary_styles_stay_clean_chinese_labels(self) -> None:
        self.assertEqual(COMMENTARY_STYLES, ["抖机灵", "一针见血", "引战观点", "发问互动"])

        candidates = build_candidate_comments(
            "新闻标题",
            {
                "hook_points": ["政策口号", "普通人成本"],
                "controversy_points": ["谁受益，谁买单"],
                "joke_points": ["宏大叙事落到普通人身上就是账单"],
            },
            {"patterns": []},
        )

        self.assertEqual([item["style"] for item in candidates], COMMENTARY_STYLES)
        self.assertTrue(all("�" not in item["comment"] for item in candidates))

    def test_commentary_consumes_reddit_patterns_not_raw_reference_comments(self) -> None:
        raw_comment = "At this point the security plan is just a clipboard wearing a suit."
        candidates = build_candidate_comments(
            "White House dinner security failure",
            {
                "hook_points": ["security lapse"],
                "controversy_points": ["who is accountable"],
                "joke_points": ["official流程最后变成普通人的安全感账单"],
            },
            {
                "patterns": [
                    {
                        "name": "错位类比",
                        "mechanism": "把严肃安保事件转成日常门禁场景",
                        "why_it_works": "降低理解门槛，也更容易引发回复",
                        "rewrite_hint": "把安保流程类比成公司门禁签到",
                        "risk": "别冒犯受害者",
                        "usable_for_current_article": True,
                    }
                ],
                "references": [{"comments": [{"body": raw_comment}]}],
            },
        )

        serialized = json.dumps(candidates, ensure_ascii=False)
        self.assertIn("公司门禁签到", serialized)
        self.assertNotIn(raw_comment, serialized)

    def test_image_prompt_agent_prompt_only_returns_structured_prompt(self) -> None:
        candidates = [
            {
                "style": "抖机灵",
                "comment": "标题负责宏大叙事，评论区负责翻译成人话。",
                "why_it_might_trigger_discussion": "用反差降低回复门槛。",
                "meme_prompt": "Chinese internet meme about a grand headline translated by commenters",
            }
        ]

        payload, trace_meta = run_image_prompt_agent(
            candidates=candidates,
            article={"title": "示例新闻", "image_urls": ["https://example.com/cover.jpg"]},
            understanding={"summary": "一条带有反差的新消息。"},
            generate_images=True,
            cfg=runner.Config(image_backend="prompt_only", image_real_call_budget=0),
        )

        self.assertEqual(payload["mode"], "prompt_only")
        self.assertEqual(payload["images"], [])
        self.assertEqual(len(payload["prompts"]), 1)
        self.assertEqual(payload["prompts"][0]["type"], "meme")
        self.assertIn("negative_prompt", payload["prompts"][0])
        self.assertEqual(trace_meta["status"], "ok")
        self.assertEqual(trace_meta["provider"], "prompt_only")

    def test_image_prompt_agent_openai_backend_degrades_without_api_key(self) -> None:
        candidates = [
            {
                "style": "一针见血",
                "comment": "重点不是新闻本身，而是谁把代价包装成愿景。",
                "why_it_might_trigger_discussion": "直接切到利益分配。",
                "meme_prompt": "sharp editorial meme about incentives behind the headline",
            }
        ]

        payload, trace_meta = run_image_prompt_agent(
            candidates=candidates,
            article={"title": "示例新闻", "image_urls": []},
            understanding={"summary": "利益分配引发讨论。"},
            generate_images=True,
            cfg=runner.Config(
                image_backend="openai_compatible",
                image_real_call_budget=1,
                llm_api_key="",
            ),
        )

        selfEqual = self.assertEqual
        selfEqual(payload["mode"], "openai_compatible")
        selfEqual(payload["images"], [])
        self.assertTrue(any("missing_api_key" in item for item in payload["warnings"]))
        selfEqual(trace_meta["status"], "fallback")
        selfEqual(trace_meta["provider"], "openai_compatible")

    def test_process_job_completes_without_retry_when_understanding_fallback_is_used(self) -> None:
        redis = FakeRedis()
        redis.hashes["job:job-1"] = {
            "job_id": "job-1",
            "title": "White House dinner shooting suspect identified",
            "text": "Article body",
            "style": "skill_contract",
            "agent_mode": "mock",
            "enable_rag": "false",
            "enable_reddit": "false",
            "enable_exact_cache": "false",
            "enable_semantic_cache": "false",
            "generate_images": "false",
        }
        message = StreamMessage(message_id="1-0", fields={"job_id": "job-1", "retry_count": "0"}, source="worker")
        cfg = runner.Config()
        retriever = FakeRetriever()
        status_events: list[str] = []
        completed_payloads: list[dict[str, str]] = []

        article = ArticleContext(
            source_url="https://example.com/news",
            title="White House dinner shooting suspect identified",
            text="Article body with enough detail to summarize.",
            image_urls=[],
            warnings=[],
        )

        def fake_hgetall(_redis, key: str) -> dict[str, str]:
            return dict(redis.hashes.get(key, {}))

        def fake_set_status(_redis, _job_id: str, status: str, fields: dict[str, str]) -> None:
            status_events.append(status)
            if status == "completed":
                completed_payloads.append(fields)

        class FakeLLM:
            calls_used = 0

        with (
            patch.object(runner, "hgetall", side_effect=fake_hgetall),
            patch.object(runner, "set_status", side_effect=fake_set_status),
            patch.object(runner, "emit_agent_event"),
            patch.object(runner, "xack"),
            patch.object(runner, "acquire_article", return_value=(article, {"agent": "article_acquisition_agent"})),
            patch.object(runner, "build_llm_client", return_value=FakeLLM()),
            patch.object(runner, "lookup_exact_cache", return_value=None),
            patch.object(
                runner,
                "lookup_semantic_cache",
                return_value=(None, {"reuse_mode": "reject_reuse", "reuse_reason": "no_semantic_candidate"}),
            ),
            patch.object(runner, "schedule_retry") as mock_retry,
            patch.object(runner, "move_to_dead_letter") as mock_dead_letter,
            patch.object(runner.time, "sleep"),
        ):
            runner.process_job(redis, cfg, retriever, "memory", message)

        self.assertIn("completed", status_events)
        self.assertNotIn("retrying", status_events)
        self.assertFalse(mock_retry.called)
        self.assertFalse(mock_dead_letter.called)
        self.assertEqual(json.loads(completed_payloads[0]["output"])["post_understanding"]["summary"], article.text)
        self.assertEqual(json.loads(completed_payloads[0]["article_packet"])["source"], "user_text")
        trace = json.loads(completed_payloads[0]["agent_trace"])
        self.assertTrue(all(item.get("stage") == "agent_completed" for item in trace))
        self.assertTrue(all("input_summary" in item and "output_summary" in item for item in trace))
        self.assertIn("article_acquisition_agent", [item["agent"] for item in trace])
        self.assertIn("commentary_agent", [item["agent"] for item in trace])

    def test_process_job_records_claimed_by_on_running_and_completed_status(self) -> None:
        redis = FakeRedis()
        redis.hashes["job:job-1"] = {
            "job_id": "job-1",
            "title": "White House dinner shooting suspect identified",
            "text": "Article body",
            "style": "skill_contract",
            "agent_mode": "mock",
            "enable_rag": "false",
            "enable_reddit": "false",
            "enable_exact_cache": "false",
            "enable_semantic_cache": "false",
            "generate_images": "false",
        }
        message = StreamMessage(message_id="1-0", fields={"job_id": "job-1", "retry_count": "0"}, source="new")
        cfg = runner.Config(consumer_name="worker-2")
        retriever = FakeRetriever()
        status_payloads: list[tuple[str, dict[str, str]]] = []

        article = ArticleContext(
            source_url="https://example.com/news",
            title="White House dinner shooting suspect identified",
            text="Article body with enough detail to summarize.",
            image_urls=[],
            warnings=[],
        )

        def fake_hgetall(_redis, key: str) -> dict[str, str]:
            return dict(redis.hashes.get(key, {}))

        def fake_set_status(_redis, _job_id: str, status: str, fields: dict[str, str]) -> None:
            status_payloads.append((status, fields))

        class FakeLLM:
            calls_used = 0

        with (
            patch.object(runner, "hgetall", side_effect=fake_hgetall),
            patch.object(runner, "set_status", side_effect=fake_set_status),
            patch.object(runner, "emit_agent_event"),
            patch.object(runner, "xack"),
            patch.object(runner, "acquire_article", return_value=(article, {"agent": "article_acquisition_agent"})),
            patch.object(runner, "build_llm_client", return_value=FakeLLM()),
            patch.object(runner, "lookup_exact_cache", return_value=None),
            patch.object(
                runner,
                "lookup_semantic_cache",
                return_value=(None, {"reuse_mode": "reject_reuse", "reuse_reason": "no_semantic_candidate"}),
            ),
            patch.object(runner, "schedule_retry") as mock_retry,
            patch.object(runner, "move_to_dead_letter") as mock_dead_letter,
            patch.object(runner.time, "sleep"),
        ):
            runner.process_job(redis, cfg, retriever, "memory", message)

        self.assertFalse(mock_retry.called)
        self.assertFalse(mock_dead_letter.called)
        running_fields = next(fields for status, fields in status_payloads if status == "running")
        completed_fields = next(fields for status, fields in status_payloads if status == "completed")
        self.assertEqual(running_fields["claimed_by"], "worker-2")
        self.assertEqual(completed_fields["claimed_by"], "worker-2")

    def test_process_job_skips_without_ack_when_job_lease_is_busy(self) -> None:
        redis = FakeRedis()
        message = StreamMessage(message_id="1-0", fields={"job_id": "job-1", "retry_count": "0"}, source="reclaimed")
        cfg = runner.Config(consumer_name="worker-2")

        with (
            patch.object(runner, "acquire_job_lease", return_value=False) as mock_acquire,
            patch.object(runner, "set_status") as mock_set_status,
            patch.object(runner, "xack") as mock_xack,
            patch.object(runner, "release_job_lease") as mock_release,
            patch("builtins.print"),
        ):
            runner.process_job(redis, cfg, FakeRetriever(), "memory", message)

        self.assertTrue(mock_acquire.called)
        self.assertFalse(mock_set_status.called)
        self.assertFalse(mock_xack.called)
        self.assertFalse(mock_release.called)

    def test_process_job_releases_job_lease_after_completion(self) -> None:
        redis = FakeRedis()
        redis.hashes["job:job-1"] = {
            "job_id": "job-1",
            "title": "White House dinner shooting suspect identified",
            "text": "Article body",
            "style": "skill_contract",
            "agent_mode": "mock",
            "enable_rag": "false",
            "enable_reddit": "false",
            "enable_exact_cache": "false",
            "enable_semantic_cache": "false",
            "generate_images": "false",
        }
        message = StreamMessage(message_id="1-0", fields={"job_id": "job-1", "retry_count": "0"}, source="new")
        cfg = runner.Config(consumer_name="worker-1")
        article = ArticleContext(
            source_url="https://example.com/news",
            title="White House dinner shooting suspect identified",
            text="Article body with enough detail to summarize.",
            image_urls=[],
            warnings=[],
        )

        def fake_hgetall(_redis, key: str) -> dict[str, str]:
            return dict(redis.hashes.get(key, {}))

        class FakeLLM:
            calls_used = 0

        with (
            patch.object(runner, "acquire_job_lease", return_value=True),
            patch.object(runner, "release_job_lease") as mock_release,
            patch.object(runner, "hgetall", side_effect=fake_hgetall),
            patch.object(runner, "set_status"),
            patch.object(runner, "emit_agent_event"),
            patch.object(runner, "xack"),
            patch.object(runner, "acquire_article", return_value=(article, {"agent": "article_acquisition_agent"})),
            patch.object(runner, "build_llm_client", return_value=FakeLLM()),
            patch.object(runner, "lookup_exact_cache", return_value=None),
            patch.object(
                runner,
                "lookup_semantic_cache",
                return_value=(None, {"reuse_mode": "reject_reuse", "reuse_reason": "no_semantic_candidate"}),
            ),
            patch.object(runner.time, "sleep"),
        ):
            runner.process_job(redis, cfg, FakeRetriever(), "memory", message)

        self.assertTrue(mock_release.called)
        release_args = mock_release.call_args.args
        self.assertEqual(release_args[1], "job-1")
        self.assertIn("worker-1:1-0", release_args[2])

    def test_process_job_acks_terminal_job_without_rerunning_pipeline(self) -> None:
        redis = FakeRedis()
        redis.hashes["job:job-1"] = {
            "job_id": "job-1",
            "status": "completed",
        }
        message = StreamMessage(message_id="1-0", fields={"job_id": "job-1", "retry_count": "0"}, source="reclaimed")
        cfg = runner.Config(consumer_name="worker-2")

        def fake_hgetall(_redis, key: str) -> dict[str, str]:
            return dict(redis.hashes.get(key, {}))

        with (
            patch.object(runner, "acquire_job_lease", return_value=True),
            patch.object(runner, "release_job_lease"),
            patch.object(runner, "hgetall", side_effect=fake_hgetall),
            patch.object(runner, "set_status") as mock_set_status,
            patch.object(runner, "xack") as mock_xack,
            patch.object(runner, "acquire_article") as mock_acquire_article,
        ):
            runner.process_job(redis, cfg, FakeRetriever(), "memory", message)

        self.assertFalse(mock_set_status.called)
        self.assertFalse(mock_acquire_article.called)
        mock_xack.assert_called_once()

    def test_process_job_adds_image_prompt_trace_when_prompt_only_enabled(self) -> None:
        redis = FakeRedis()
        redis.hashes["job:job-1"] = {
            "job_id": "job-1",
            "title": "White House dinner shooting suspect identified",
            "text": "Article body",
            "style": "skill_contract",
            "agent_mode": "mock",
            "enable_rag": "false",
            "enable_reddit": "false",
            "enable_exact_cache": "false",
            "enable_semantic_cache": "false",
            "generate_images": "true",
        }
        message = StreamMessage(message_id="1-0", fields={"job_id": "job-1", "retry_count": "0"}, source="worker")
        cfg = runner.Config(image_backend="prompt_only", image_real_call_budget=0)
        retriever = FakeRetriever()
        completed_payloads: list[dict[str, str]] = []

        article = ArticleContext(
            source_url="https://example.com/news",
            title="White House dinner shooting suspect identified",
            text="Article body with enough detail to summarize.",
            image_urls=["https://example.com/cover.jpg"],
            warnings=[],
        )

        def fake_hgetall(_redis, key: str) -> dict[str, str]:
            return dict(redis.hashes.get(key, {}))

        def fake_set_status(_redis, _job_id: str, status: str, fields: dict[str, str]) -> None:
            if status == "completed":
                completed_payloads.append(fields)

        class FakeLLM:
            calls_used = 0

        with (
            patch.object(runner, "hgetall", side_effect=fake_hgetall),
            patch.object(runner, "set_status", side_effect=fake_set_status),
            patch.object(runner, "emit_agent_event"),
            patch.object(runner, "xack"),
            patch.object(runner, "acquire_article", return_value=(article, {"agent": "article_acquisition_agent"})),
            patch.object(runner, "build_llm_client", return_value=FakeLLM()),
            patch.object(runner, "lookup_exact_cache", return_value=None),
            patch.object(
                runner,
                "lookup_semantic_cache",
                return_value=(None, {"reuse_mode": "reject_reuse", "reuse_reason": "no_semantic_candidate"}),
            ),
            patch.object(runner, "schedule_retry") as mock_retry,
            patch.object(runner, "move_to_dead_letter") as mock_dead_letter,
            patch.object(runner.time, "sleep"),
        ):
            runner.process_job(redis, cfg, retriever, "memory", message)

        self.assertFalse(mock_retry.called)
        self.assertFalse(mock_dead_letter.called)
        output = json.loads(completed_payloads[0]["output"])
        self.assertEqual(output["image_generation"]["mode"], "prompt_only")
        self.assertGreaterEqual(len(output["image_generation"]["prompts"]), 1)
        trace = json.loads(completed_payloads[0]["agent_trace"])
        self.assertIn("image_prompt_agent", [item["agent"] for item in trace])


if __name__ == "__main__":
    unittest.main()
