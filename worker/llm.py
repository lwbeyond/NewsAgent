from __future__ import annotations

import json
import re
import time
import urllib.parse
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any


SILICONFLOW_CHAT_URL = "https://api.siliconflow.cn/v1/chat/completions"


@dataclass(frozen=True)
class LLMConfig:
    backend: str
    api_key: str
    model: str
    base_url: str
    timeout_ms: int
    max_tokens: int
    temperature: float
    real_call_budget: int


@dataclass(frozen=True)
class LLMResult:
    comment: str
    provider: str
    used_real_api: bool
    fallback_reason: str = ""


@dataclass(frozen=True)
class LLMJsonResult:
    payload: dict[str, Any]
    provider: str
    used_real_api: bool
    fallback_reason: str = ""


def extract_json_object(text: str) -> dict[str, Any]:
    stripped = text.strip()
    if stripped.startswith("```"):
        stripped = re.sub(r"^```(?:json)?\s*", "", stripped)
        stripped = re.sub(r"\s*```$", "", stripped)

    start = stripped.find("{")
    end = stripped.rfind("}")
    if start == -1 or end == -1 or end <= start:
        raise ValueError("model output does not contain a JSON object")

    candidate = stripped[start : end + 1]
    try:
        return json.loads(candidate)
    except json.JSONDecodeError as exc:
        snippet = re.sub(r"\s+", " ", candidate[:900])
        raise ValueError(f"model output contains malformed JSON: {exc}; snippet={snippet}") from exc


def build_messages(title: str, style: str, retrieval_examples: list[dict[str, Any]]) -> list[dict[str, str]]:
    examples_block = json.dumps(retrieval_examples, ensure_ascii=False, indent=2)

    system_prompt = (
        "You are a concise Chinese news commentary writer. "
        "Return exactly one JSON object with keys: comment, rationale. "
        "The comment should be short, internet-native, sharp, and written in Simplified Chinese. "
        "Do not copy retrieval examples verbatim."
    )

    user_prompt = (
        f"News title: {title or 'N/A'}\n"
        f"Style: {style}\n"
        f"Retrieved examples:\n{examples_block}\n\n"
        "Return JSON only."
    )

    return [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]


class MockLLMClient:
    backend_name = "mock"

    def __init__(self, cfg: LLMConfig) -> None:
        self.cfg = cfg

    def generate_comment(self, title: str, style: str, retrieval_examples: list[dict[str, Any]]) -> LLMResult:
        reference = retrieval_examples[0]["text"] if retrieval_examples else ""

        if style == "funny":
            if reference:
                comment = f"看完《{title}》，感觉评论区才是真正的财报电话会。参考味道：{reference}"
            else:
                comment = f"看完《{title}》，感觉评论区才是真正的财报电话会。"
        elif style == "serious":
            if reference:
                comment = f"《{title}》重点不只是标题，而是谁有资格重新分配成本和收益。参考视角：{reference}"
            else:
                comment = f"《{title}》重点不只是标题，而是谁有资格重新分配成本和收益。"
        else:
            if reference:
                comment = (
                    f"《{title}》最微妙的地方是大家都表现得很震惊，但其实没人真的意外。"
                    f"参考味道：{reference}"
                )
            else:
                comment = f"《{title}》最微妙的地方是大家都表现得很震惊，但其实没人真的意外。"

        return LLMResult(comment=comment, provider=self.backend_name, used_real_api=False)

    def complete_json(self, messages: list[dict[str, str]], fallback_payload: dict[str, Any]) -> LLMJsonResult:
        fallback_reason = "mock_agent_mode"
        if self.cfg.backend.strip().lower() not in {"", "mock"}:
            fallback_reason = f"unsupported_llm_backend:{self.cfg.backend}"
        return LLMJsonResult(
            payload=fallback_payload,
            provider=self.backend_name,
            used_real_api=False,
            fallback_reason=fallback_reason,
        )


class OpenAICompatibleClient:
    backend_name = "openai_compatible"

    def __init__(self, cfg: LLMConfig) -> None:
        self.cfg = cfg
        self.calls_used = 0

    def endpoint(self) -> str:
        return self.cfg.base_url.rstrip("/")

    def provider_name(self) -> str:
        return self.backend_name

    def _budget_fallback(self, fallback_payload: dict[str, Any], reason: str) -> LLMJsonResult:
        return LLMJsonResult(
            payload=fallback_payload,
            provider="mock",
            used_real_api=False,
            fallback_reason=reason,
        )

    def complete_json(self, messages: list[dict[str, str]], fallback_payload: dict[str, Any]) -> LLMJsonResult:
        if self.cfg.real_call_budget <= 0:
            return self._budget_fallback(fallback_payload, "real_llm_budget_disabled")

        if self.calls_used >= self.cfg.real_call_budget:
            return self._budget_fallback(fallback_payload, "real_llm_budget_exhausted")

        if not self.cfg.api_key:
            return self._budget_fallback(fallback_payload, "missing_api_key")

        payload = {
            "model": self.cfg.model,
            "messages": messages,
            "stream": False,
            "max_tokens": self.cfg.max_tokens,
            "temperature": self.cfg.temperature,
            "response_format": {"type": "json_object"},
        }

        raw = self._post(payload)
        parsed = json.loads(raw)
        content = parsed.get("choices", [{}])[0].get("message", {}).get("content", "")
        result = extract_json_object(content)
        self.calls_used += 1
        return LLMJsonResult(payload=result, provider=self.provider_name(), used_real_api=True)

    def generate_comment(self, title: str, style: str, retrieval_examples: list[dict[str, Any]]) -> LLMResult:
        if self.cfg.real_call_budget <= 0:
            fallback = MockLLMClient(self.cfg).generate_comment(title, style, retrieval_examples)  # type: ignore[arg-type]
            return LLMResult(
                comment=fallback.comment,
                provider=fallback.provider,
                used_real_api=False,
                fallback_reason="real_llm_budget_disabled",
            )

        if self.calls_used >= self.cfg.real_call_budget:
            fallback = MockLLMClient(self.cfg).generate_comment(title, style, retrieval_examples)  # type: ignore[arg-type]
            return LLMResult(
                comment=fallback.comment,
                provider=fallback.provider,
                used_real_api=False,
                fallback_reason="real_llm_budget_exhausted",
            )

        if not self.cfg.api_key:
            fallback = MockLLMClient(self.cfg).generate_comment(title, style, retrieval_examples)  # type: ignore[arg-type]
            return LLMResult(
                comment=fallback.comment,
                provider=fallback.provider,
                used_real_api=False,
                fallback_reason="missing_api_key",
            )

        payload = {
            "model": self.cfg.model,
            "messages": build_messages(title=title, style=style, retrieval_examples=retrieval_examples),
            "stream": False,
            "max_tokens": self.cfg.max_tokens,
            "temperature": self.cfg.temperature,
            "response_format": {"type": "text"},
        }

        raw = self._post(payload)
        parsed = json.loads(raw)
        content = parsed.get("choices", [{}])[0].get("message", {}).get("content", "")
        result = extract_json_object(content)
        comment = str(result.get("comment", "")).strip()
        if not comment:
            raise RuntimeError(f"{self.provider_name()} returned empty comment")

        self.calls_used += 1
        return LLMResult(comment=comment, provider=self.provider_name(), used_real_api=True)

    def _post(self, payload: dict[str, Any]) -> str:
        started = time.perf_counter()
        body = json.dumps(payload).encode("utf-8")
        endpoint = self.endpoint()
        host = urllib.parse.urlparse(endpoint).netloc or endpoint
        request = urllib.request.Request(
            endpoint,
            data=body,
            method="POST",
            headers={
                "content-type": "application/json",
                "authorization": f"Bearer {self.cfg.api_key}",
            },
        )

        try:
            with urllib.request.urlopen(request, timeout=self.cfg.timeout_ms / 1000.0) as response:
                raw = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            error_body = exc.read().decode("utf-8", errors="replace")
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            raise RuntimeError(
                f"{self.provider_name()} request failed: http_status={exc.code} host={host} elapsed_ms={elapsed_ms} timeout_ms={self.cfg.timeout_ms} body={error_body}"
            ) from exc
        except urllib.error.URLError as exc:
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            raise RuntimeError(
                f"{self.provider_name()} request failed: host={host} elapsed_ms={elapsed_ms} timeout_ms={self.cfg.timeout_ms} reason={exc}"
            ) from exc
        return raw


class SiliconFlowClient(OpenAICompatibleClient):
    backend_name = "siliconflow"

    def endpoint(self) -> str:
        return SILICONFLOW_CHAT_URL

    def provider_name(self) -> str:
        return self.backend_name


def build_llm_client(cfg: LLMConfig) -> MockLLMClient | OpenAICompatibleClient | SiliconFlowClient:
    backend = cfg.backend.strip().lower()
    if backend == "siliconflow":
        return SiliconFlowClient(cfg)
    if backend == "openai_compatible":
        return OpenAICompatibleClient(cfg)
    return MockLLMClient(cfg)
