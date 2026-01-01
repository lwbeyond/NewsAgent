from __future__ import annotations

import json
from typing import Any

try:
    from worker.config import Config
except ModuleNotFoundError:
    from config import Config

STYLE_JOKE = "抖机灵"
STYLE_SHARP = "一针见血"
STYLE_DEBATE = "引战观点"
STYLE_QUESTION = "发问互动"
COMMENTARY_STYLES = [STYLE_JOKE, STYLE_SHARP, STYLE_DEBATE, STYLE_QUESTION]
DEFAULT_BEST_PICK_REASON = "默认优先选择最容易降低回复门槛、最适合直接发出的版本。"

COMMENTARY_AGENT_SYSTEM_PROMPT = """
You are the commentary_agent in a multilingual "news god-commentary" workflow.
Write original high-engagement comments from post understanding plus Reddit-learned interaction patterns.

Rules:
- generate comments that feel internet-native, sharp, and concise
- prefer comments that are short enough to post directly
- keep factual claims tied to the article context
- learn from Reddit mechanisms but never copy wording
- return the final JSON in Simplified Chinese, but keep meme_prompt in English

You must produce exactly four distinct comment shapes:
- 抖机灵: irony, compression, and a clear punchline
- 一针见血: summarize the real incentive or hypocrisy in one hit
- 引战观点: create tension through provocative framing, but keep it platform-safe
- 发问互动: ask a sharp question that forces readers to take a side
""".strip()

COMMENTARY_AGENT_SCHEMA_HINT = (
    '{"candidate_comments":[{"style":"抖机灵 | 一针见血 | 引战观点 | 发问互动",'
    '"comment":"...","why_it_might_trigger_discussion":"...","meme_prompt":"English prompt"}],'
    '"best_pick":{"style":"...","comment":"...","reason":"..."}}'
)


def llm_messages(system_prompt: str, payload: dict[str, Any], schema_hint: str) -> list[dict[str, str]]:
    return [
        {"role": "system", "content": system_prompt},
        {
            "role": "user",
            "content": (
                "Input JSON:\n"
                + json.dumps(payload, ensure_ascii=False, indent=2)
                + "\n\nReturn JSON only. Required shape:\n"
                + schema_hint
            ),
        },
    ]


def maybe_complete_json(
    llm_client: Any,
    enabled: bool,
    fallback_payload: dict[str, Any],
    system_prompt: str,
    input_payload: dict[str, Any],
    schema_hint: str,
) -> tuple[dict[str, Any], dict[str, str]]:
    if not enabled or not hasattr(llm_client, "complete_json"):
        return fallback_payload, {
            "provider": "mock",
            "mode": "mock",
            "fallback_reason": "agent_llm_disabled",
        }

    try:
        result = llm_client.complete_json(
            llm_messages(system_prompt, input_payload, schema_hint),
            fallback_payload,
        )
    except Exception as exc:
        provider = getattr(llm_client, "backend_name", "unknown")
        return fallback_payload, {
            "provider": provider,
            "mode": "mock",
            "fallback_reason": f"llm_request_failed:{exc}",
        }
    return result.payload, {
        "provider": result.provider,
        "mode": "api" if result.used_real_api else "mock",
        "fallback_reason": result.fallback_reason,
    }


def normalize_agent_mode(job: dict[str, str]) -> str:
    mode = job.get("agent_mode", "mock").strip().lower()
    if mode in {"single_llm", "full_llm"}:
        return mode
    return "mock"


def build_candidate_comments(title: str, understanding: dict[str, Any], learning: dict[str, Any]) -> list[dict[str, str]]:
    short_title = title or "这条新闻"
    hook = "；".join(understanding.get("hook_points", [])[:2]) or short_title
    controversy = (understanding.get("controversy_points", []) or ["这件事到底利好谁，谁又在买单？"])[0]
    joke = (understanding.get("joke_points", []) or ["宏大叙事最后总会被评论区翻译成普通人的成本感。"])[0]
    patterns = [
        item
        for item in learning.get("patterns", [])
        if isinstance(item, dict) and item.get("usable_for_current_article", True)
    ]
    pattern_hint = ""
    if patterns:
        primary = patterns[0]
        pattern_hint = (
            f" Reddit 套路参考：{primary.get('name', '互动机制')}，"
            f"{primary.get('mechanism', '')}；改写提示：{primary.get('rewrite_hint', '')}"
        ).strip()
    candidates = [
        {
            "style": STYLE_JOKE,
            "comment": f"{short_title}：标题负责宏大叙事，评论区负责把它翻译成人话。",
            "why_it_might_trigger_discussion": f"用压缩和反差把切口落到更容易接梗的位置：{joke}{pattern_hint}",
            "meme_prompt": f"Chinese internet meme about {short_title}, witty, editorial, high contrast",
        },
        {
            "style": STYLE_SHARP,
            "comment": f"{short_title}，重点未必是新闻本身，而是谁把代价包装成了愿景。",
            "why_it_might_trigger_discussion": f"直接把讨论推到真实激励和利益分配：{hook}",
            "meme_prompt": f"sharp editorial meme about incentives behind {short_title}",
        },
        {
            "style": STYLE_DEBATE,
            "comment": "如果这也算好消息，那最好先说清楚到底是谁的好消息。",
            "why_it_might_trigger_discussion": f"把宏观叙事拆成利益归属，更容易引出不同立场：{controversy}",
            "meme_prompt": f"viral debate meme, ordinary users asking who benefits from {short_title}",
        },
        {
            "style": STYLE_QUESTION,
            "comment": "这更像长期判断，还是一次很贵的姿态管理？",
            "why_it_might_trigger_discussion": "用二选一问题降低回复门槛，让读者自然站队。",
            "meme_prompt": f"question style meme, investment or public relations move, {short_title}",
        },
    ]
    return candidates


def build_meme_assets(candidates: list[dict[str, str]], generate_images: bool, cfg: Config) -> tuple[list[dict[str, str]], list[str]]:
    assets: list[dict[str, str]] = []
    warnings: list[str] = []
    for index, candidate in enumerate(candidates):
        prompt = candidate.get("meme_prompt", "")
        if not generate_images:
            status = "prompt_only"
        elif cfg.image_backend != "siliconflow" or cfg.image_real_call_budget <= 0:
            status = "not_configured"
            if index == 0:
                warnings.append("image_generation_not_configured: returning meme prompts only")
        else:
            status = "queued_not_implemented"
            if index == 0:
                warnings.append("image_generation_adapter_not_implemented: returning meme prompts only")
        assets.append(
            {
                "style": candidate.get("style", ""),
                "prompt": prompt,
                "status": status,
            }
        )
    return assets, warnings


def coerce_commentary_payload(payload: dict[str, Any], fallback_candidates: list[dict[str, str]]) -> dict[str, Any]:
    raw_candidates = payload.get("candidate_comments")
    if not isinstance(raw_candidates, list):
        raw_candidates = []

    by_style: dict[str, dict[str, str]] = {}
    for item in raw_candidates:
        if not isinstance(item, dict):
            continue
        style = str(item.get("style", "")).strip()
        if style not in COMMENTARY_STYLES:
            continue
        comment = str(item.get("comment", "")).strip()
        if not comment:
            continue
        by_style[style] = {
            "style": style,
            "comment": comment,
            "why_it_might_trigger_discussion": str(item.get("why_it_might_trigger_discussion", "")).strip(),
            "meme_prompt": str(item.get("meme_prompt", "")).strip(),
        }

    fallback_by_style = {item["style"]: item for item in fallback_candidates}
    candidates = [by_style.get(style) or fallback_by_style[style] for style in COMMENTARY_STYLES]
    best_pick = payload.get("best_pick") if isinstance(payload.get("best_pick"), dict) else {}
    if not best_pick.get("comment"):
        best_pick = {
            "style": candidates[0]["style"],
            "comment": candidates[0]["comment"],
            "reason": DEFAULT_BEST_PICK_REASON,
        }
    return {
        "candidate_comments": candidates,
        "best_pick": best_pick,
    }
