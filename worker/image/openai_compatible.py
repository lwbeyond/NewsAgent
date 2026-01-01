from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

try:
    from worker.config import Config, SILICONFLOW_CHAT_URL
    from worker.image.base import ImageGenerationRequest, ImageGenerationResult
except ModuleNotFoundError:
    from config import Config, SILICONFLOW_CHAT_URL
    from image.base import ImageGenerationRequest, ImageGenerationResult


class OpenAICompatibleImageBackend:
    name = "openai_compatible"

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self.calls_used = 0

    def endpoint(self) -> str:
        configured = os.getenv("IMAGE_BASE_URL", "").strip()
        if configured:
            return configured
        base = self.cfg.llm_base_url.rstrip("/")
        if base.endswith("/chat/completions"):
            return base[: -len("/chat/completions")] + "/images/generations"
        return base.rstrip("/") + "/images/generations"

    def provider_name(self) -> str:
        return self.name

    def generate(self, requests: list[ImageGenerationRequest]) -> tuple[list[ImageGenerationResult], list[str]]:
        if self.cfg.image_real_call_budget <= 0:
            return [], ["image_generation_budget_disabled: returning prompts only"]
        if not self.cfg.llm_api_key:
            return [], ["image_generation_missing_api_key: returning prompts only"]

        images: list[ImageGenerationResult] = []
        warnings: list[str] = []
        for request in requests:
            if self.calls_used >= self.cfg.image_real_call_budget:
                warnings.append("image_generation_budget_exhausted: returning remaining prompts only")
                break
            try:
                images.append(self._generate_one(request))
                self.calls_used += 1
            except Exception as exc:
                warnings.append(f"image_generation_failed:{exc}")
                break
        return images, warnings

    def _generate_one(self, request: ImageGenerationRequest) -> ImageGenerationResult:
        raw = self._post(
            {
                "model": os.getenv("IMAGE_MODEL", self.cfg.llm_model),
                "prompt": request.prompt,
                "n": 1,
                "size": os.getenv("IMAGE_SIZE", "1024x1024"),
            }
        )
        payload = json.loads(raw)
        data = payload.get("data") if isinstance(payload, dict) else None
        first = data[0] if isinstance(data, list) and data else {}
        url = str(first.get("url") or first.get("b64_json") or "").strip()
        if not url:
            raise RuntimeError(f"{self.provider_name()} returned no image URL")
        return ImageGenerationResult(url=url, provider=self.provider_name(), prompt_id=request.prompt_id)

    def _post(self, payload: dict[str, Any]) -> str:
        started = time.perf_counter()
        endpoint = self.endpoint()
        host = urllib.parse.urlparse(endpoint).netloc or endpoint
        request = urllib.request.Request(
            endpoint,
            data=json.dumps(payload).encode("utf-8"),
            method="POST",
            headers={
                "content-type": "application/json",
                "authorization": f"Bearer {self.cfg.llm_api_key}",
            },
        )
        try:
            with urllib.request.urlopen(request, timeout=self.cfg.llm_timeout_ms / 1000.0) as response:
                return response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            error_body = exc.read().decode("utf-8", errors="replace")
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            raise RuntimeError(
                f"{self.provider_name()} request failed: http_status={exc.code} host={host} elapsed_ms={elapsed_ms} timeout_ms={self.cfg.llm_timeout_ms} body={error_body}"
            ) from exc
        except urllib.error.URLError as exc:
            elapsed_ms = int((time.perf_counter() - started) * 1000)
            raise RuntimeError(
                f"{self.provider_name()} request failed: host={host} elapsed_ms={elapsed_ms} timeout_ms={self.cfg.llm_timeout_ms} reason={exc}"
            ) from exc


class SiliconFlowImageBackend(OpenAICompatibleImageBackend):
    name = "siliconflow"

    def endpoint(self) -> str:
        configured = os.getenv("IMAGE_BASE_URL", "").strip()
        if configured:
            return configured
        return SILICONFLOW_CHAT_URL[: -len("/chat/completions")] + "/images/generations"
