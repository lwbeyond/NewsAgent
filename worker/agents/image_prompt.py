from __future__ import annotations

import time
from typing import Any

try:
    from worker.config import Config
    from worker.image.base import ImageGenerationRequest
    from worker.image.mock import MockImageBackend, PromptOnlyImageBackend
    from worker.image.openai_compatible import OpenAICompatibleImageBackend, SiliconFlowImageBackend
    from worker.pipeline.context import truncate_text
except ModuleNotFoundError:
    from config import Config
    from image.base import ImageGenerationRequest
    from image.mock import MockImageBackend, PromptOnlyImageBackend
    from image.openai_compatible import OpenAICompatibleImageBackend, SiliconFlowImageBackend
    from pipeline.context import truncate_text


DEFAULT_NEGATIVE_PROMPT = "不要血腥，不要真实人物恶搞，不要仇恨符号，不要侵犯隐私，不要误导性新闻截图。"


def build_image_backend(cfg: Config):
    backend = cfg.image_backend.strip().lower()
    if backend == "mock":
        return MockImageBackend()
    if backend == "siliconflow":
        return SiliconFlowImageBackend(cfg)
    if backend == "openai_compatible":
        return OpenAICompatibleImageBackend(cfg)
    return PromptOnlyImageBackend()


def build_image_prompts(
    candidates: list[dict[str, Any]],
    article: dict[str, Any],
    understanding: dict[str, Any],
) -> list[dict[str, str]]:
    prompts: list[dict[str, str]] = []
    title = str(article.get("title") or "这条新闻").strip() or "这条新闻"
    summary = str(understanding.get("summary") or "").strip()
    for index, candidate in enumerate(candidates[:4], start=1):
        prompt = str(candidate.get("meme_prompt") or "").strip()
        if not prompt:
            prompt = f"Chinese internet meme poster about {title}, editorial, witty, high contrast"
        reason = str(candidate.get("why_it_might_trigger_discussion") or "").strip()
        if not reason:
            reason = f"匹配评论风格：{candidate.get('style', 'meme')}。"
        prompts.append(
            {
                "id": f"prompt-{index}",
                "type": "meme",
                "style": str(candidate.get("style") or "meme"),
                "prompt": prompt,
                "negative_prompt": DEFAULT_NEGATIVE_PROMPT,
                "reason": truncate_text(reason, 180),
                "source_comment": truncate_text(str(candidate.get("comment") or ""), 160),
            }
        )

    if prompts:
        return prompts

    fallback_prompt = f"中文新闻梗图封面：{title}，用清晰视觉隐喻表达新闻反差，适合社交媒体讨论。"
    if summary:
        fallback_prompt += f" 核心信息：{truncate_text(summary, 120)}"
    return [
        {
            "id": "prompt-1",
            "type": "meme",
            "style": "meme",
            "prompt": fallback_prompt,
            "negative_prompt": DEFAULT_NEGATIVE_PROMPT,
            "reason": "评论候选不可见时，保留一条基于新闻理解的低成本图片 prompt。",
            "source_comment": "",
        }
    ]


def run_image_prompt_agent(
    candidates: list[dict[str, Any]],
    article: dict[str, Any],
    understanding: dict[str, Any],
    generate_images: bool,
    cfg: Config,
) -> tuple[dict[str, Any], dict[str, Any]]:
    started = time.perf_counter()
    backend = build_image_backend(cfg)
    prompts = build_image_prompts(candidates, article, understanding)
    images = []
    warnings: list[str] = []
    mode = backend.name

    if generate_images:
        requests = [
            ImageGenerationRequest(
                prompt_id=item["id"],
                prompt=item["prompt"],
                negative_prompt=item["negative_prompt"],
                prompt_type=item["type"],
            )
            for item in prompts
        ]
        generated, backend_warnings = backend.generate(requests)
        images = [item.to_payload() for item in generated]
        warnings.extend(backend_warnings)
    else:
        mode = "disabled"

    status = "ok"
    if warnings:
        status = "fallback"
    if not generate_images:
        status = "skipped"

    payload = {
        "mode": mode,
        "backend": backend.name,
        "prompts": prompts if generate_images else [],
        "images": images,
        "warnings": warnings,
    }
    trace_meta = {
        "status": status,
        "provider": backend.name,
        "mode": "api" if images and backend.name not in {"prompt_only", "mock"} else "mock",
        "latency_ms": int((time.perf_counter() - started) * 1000),
        "warnings": warnings,
        "prompt_count": len(prompts) if generate_images else 0,
        "image_count": len(images),
    }
    return payload, trace_meta
