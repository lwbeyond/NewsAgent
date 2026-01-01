from __future__ import annotations

import re

try:
    from worker.models import ArticleContext
    from worker.pipeline.context import truncate_text
except ModuleNotFoundError:
    from models import ArticleContext
    from pipeline.context import truncate_text

UNDERSTANDING_AGENT_SYSTEM_PROMPT = """
You are the understanding_agent in a multilingual "news god-commentary" workflow.
Read the post like a sharp Chinese internet commenter before any final comment is written.

Your job:
- identify the core viewpoint
- identify the joke angle or irony
- identify the frustration angle
- identify the controversy angle
- inspect what the image changes about the interpretation

Rules:
- stay tied to the article and image context
- do not write final comments yet
- prefer sharp, concrete observations over generic summaries
- return JSON in Simplified Chinese
""".strip()

UNDERSTANDING_AGENT_SCHEMA_HINT = (
    '{"summary":"...","hook_points":["..."],"joke_points":["..."],'
    '"controversy_points":["..."],"image_observations":["..."]}'
)


def summarize_article(article: ArticleContext) -> dict[str, object]:
    summary = truncate_text(article.text, 180)
    numbers = re.findall(
        r"(?:[$€£¥]?\d+(?:\.\d+)?\s?(?:billion|million|trillion|%|美元|亿元|万亿)?)",
        article.text,
        re.IGNORECASE,
    )
    hook_points: list[str] = []
    if article.title:
        hook_points.append(truncate_text(article.title, 60))
    hook_points.extend(numbers[:2])
    if not hook_points:
        hook_points.append("标题和评论区预期之间往往会有明显反差。")

    return {
        "summary": summary,
        "hook_points": hook_points[:3],
        "joke_points": [
            "表面是在更新新闻进展，评论区更容易盯上背后的权责和代价。",
            "如果标题讲的是宏大叙事，真正容易起量的评论通常会落到普通人的现实成本上。",
        ],
        "controversy_points": [
            "这到底是单点失误，还是一整套流程和安保判断都出了问题？",
            "公众看到的是事件本身，评论区往往会继续追问谁该负责、谁在粉饰风险。",
        ],
        "image_observations": (
            ["输入里包含图片 URL，图像信息也应该被视为帖子含义的一部分，而不是装饰。"]
            if article.image_urls
            else ["当前没有图片输入，理解主要依赖标题和正文。"]
        ),
    }
