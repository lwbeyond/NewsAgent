from __future__ import annotations

import json
import re
import urllib.parse
from typing import Any

try:
    from worker.config import Config
    from worker.models import ArticleContext
    from worker.pipeline.context import fetch_text, truncate_text
except ModuleNotFoundError:
    from config import Config
    from models import ArticleContext
    from pipeline.context import fetch_text, truncate_text

REDDIT_RESEARCH_AGENT_SYSTEM_PROMPT = """
You are the reddit_research_agent in a multilingual "news god-commentary" workflow.
Your job is not to copy comments. Your job is to learn the interaction mechanism from adjacent Reddit examples.

Look for patterns such as:
- reversal
- blunt summary
- meme compression
- uncomfortable question

Rules:
- search for adjacent topics, not only identical headlines
- learn the mechanism, not the wording
- never put raw Reddit comments into patterns
- mark low-relevance references and return empty patterns when the examples do not fit this article
- if the examples are weak, return fewer patterns instead of hallucinating
- return JSON in Simplified Chinese
""".strip()

REDDIT_RESEARCH_AGENT_SCHEMA_HINT = (
    '{"query":"...","references":[{"title":"...","url":"...","score":0,"relevance":0.0,'
    '"reason":"..."}],"patterns":[{"name":"...","mechanism":"...","why_it_works":"...",'
    '"usable_for_current_article":true,"rewrite_hint":"...","risk":"..."}],'
    '"anti_patterns":[{"name":"...","reason":"..."}],"confidence":0.0,"warnings":[]}'
)

_STOPWORDS = {
    "the",
    "and",
    "for",
    "into",
    "tied",
    "political",
    "event",
    "this",
    "that",
    "with",
    "from",
    "have",
    "been",
    "they",
    "their",
    "about",
    "after",
    "before",
    "there",
    "where",
    "which",
    "into",
    "while",
    "would",
    "could",
    "should",
    "article",
    "details",
    "incidental",
    "identified",
}


def _english_keywords(text: str) -> list[str]:
    tokens = re.findall(r"[a-z][a-z0-9_-]{2,}", text.lower())
    result: list[str] = []
    for token in tokens:
        if token in _STOPWORDS:
            continue
        if token not in result:
            result.append(token)
    return result


def build_reddit_query(article: ArticleContext, understanding: dict[str, Any] | None = None) -> str:
    title_keywords = _english_keywords(article.title)
    body_keywords = _english_keywords(article.text[:600])
    hook_keywords: list[str] = []
    controversy_keywords: list[str] = []
    summary_keywords: list[str] = []
    if understanding:
        hook_keywords = _english_keywords(" ".join(understanding.get("hook_points", [])[:3]))
        controversy_keywords = _english_keywords(" ".join(understanding.get("controversy_points", [])[:2]))
        summary_keywords = _english_keywords(str(understanding.get("summary", "")))

    query_terms: list[str] = []
    prioritized = (
        title_keywords[:3]
        + hook_keywords[:2]
        + controversy_keywords[:2]
        + title_keywords[3:]
        + summary_keywords
        + body_keywords
    )
    for token in prioritized:
        if token not in query_terms:
            query_terms.append(token)
        if len(query_terms) >= 6:
            break
    return " ".join(query_terms)


def reddit_get_json(url: str, timeout_ms: int) -> Any:
    raw = fetch_text(
        url,
        timeout_ms=timeout_ms,
        headers={
            "user-agent": "NewsAgent/0.1",
            "accept": "application/json",
        },
    )
    return json.loads(raw)


def reddit_permalink_json_url(permalink: str, cfg: Config) -> str:
    path = urllib.parse.quote(str(permalink), safe="/%")
    return f"https://www.reddit.com{path}.json?limit={cfg.reddit_comment_limit + 2}&sort=top"


def fetch_reddit_comments(permalink: str, cfg: Config) -> list[dict[str, Any]]:
    url = reddit_permalink_json_url(permalink, cfg)
    payload = reddit_get_json(url, timeout_ms=cfg.reddit_timeout_ms)
    comments = payload[1]["data"]["children"] if isinstance(payload, list) and len(payload) > 1 else []
    result: list[dict[str, Any]] = []
    for item in comments:
        data = item.get("data", {}) if isinstance(item, dict) else {}
        body = truncate_text(str(data.get("body", "")))
        if not body or data.get("stickied"):
            continue
        result.append(
            {
                "author": str(data.get("author", "")),
                "score": int(data.get("score", 0) or 0),
                "body": body,
            }
        )
    result.sort(key=lambda item: item["score"], reverse=True)
    return result[: cfg.reddit_comment_limit]


def search_reddit_references(
    cfg: Config,
    article: ArticleContext,
    understanding: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    query = build_reddit_query(article, understanding)
    if not query:
        return []

    search_url = (
        "https://www.reddit.com/search.json?"
        + urllib.parse.urlencode({"q": query, "limit": str(cfg.reddit_search_limit + 2), "sort": "top", "t": "year"})
    )
    payload = reddit_get_json(search_url, timeout_ms=cfg.reddit_timeout_ms)
    children = payload.get("data", {}).get("children", []) if isinstance(payload, dict) else []
    posts: list[dict[str, Any]] = []
    for item in children:
        data = item.get("data", {}) if isinstance(item, dict) else {}
        if not data.get("title") or not data.get("permalink"):
            continue
        posts.append(data)

    posts.sort(key=lambda item: int(item.get("score", 0) or 0) + int(item.get("num_comments", 0) or 0) * 3, reverse=True)
    references: list[dict[str, Any]] = []
    for post in posts[: cfg.reddit_search_limit]:
        comments = fetch_reddit_comments(str(post.get("permalink", "")), cfg)
        references.append(
            {
                "subreddit": str(post.get("subreddit", "")),
                "title": str(post.get("title", "")),
                "score": int(post.get("score", 0) or 0),
                "comments": comments,
                "permalink": f"https://www.reddit.com{post.get('permalink', '')}",
            }
        )
    return references


def _reference_url(reference: dict[str, Any]) -> str:
    return str(reference.get("url") or reference.get("permalink") or "")


def _reference_text(reference: dict[str, Any]) -> str:
    comments = " ".join(str(item.get("body", "")) for item in reference.get("comments", []) if isinstance(item, dict))
    return " ".join([str(reference.get("title", "")), str(reference.get("subreddit", "")), comments])


def _article_terms(article: ArticleContext | None, understanding: dict[str, Any] | None) -> list[str]:
    if not article:
        return []
    parts = [
        article.title,
        article.text[:800],
    ]
    if understanding:
        parts.extend(
            [
                str(understanding.get("summary", "")),
                " ".join(understanding.get("hook_points", [])[:3]),
                " ".join(understanding.get("controversy_points", [])[:3]),
            ]
        )
    terms: list[str] = []
    for token in _english_keywords(" ".join(parts)):
        if token not in terms:
            terms.append(token)
    return terms


def score_reference_relevance(reference: dict[str, Any], article_terms: list[str]) -> tuple[float, str]:
    if not article_terms:
        return 0.35, "no article terms available; kept as a weak adjacent reference"
    reference_terms = set(_english_keywords(_reference_text(reference)))
    if not reference_terms:
        return 0.0, "reference has no usable topical tokens"
    overlap = [term for term in article_terms if term in reference_terms]
    denominator = max(3, min(6, len(article_terms)))
    score = min(1.0, round(len(overlap) / denominator, 2))
    if overlap:
        return score, "shares topic tokens: " + ", ".join(overlap[:4])
    return 0.0, "no topical overlap with the current article"


def _pattern_from_comment(comment: str, index: int, article: ArticleContext | None) -> dict[str, object]:
    title = article.title if article and article.title else "当前新闻"
    lower = comment.lower()
    if "?" in comment:
        return {
            "name": "逼站队提问",
            "mechanism": "把复杂事件改写成一个必须表态的问题。",
            "why_it_works": "问题比结论更容易降低回复门槛，读者会自然补充自己的立场。",
            "usable_for_current_article": True,
            "rewrite_hint": f"围绕《{title}》追问谁负责、谁受益、谁承担后果。",
            "risk": "问题过尖锐时可能显得预设立场。",
        }
    if any(token in lower for token in ["basically", "just", "like", "as if"]):
        return {
            "name": "错位类比",
            "mechanism": "把严肃事件转成日常场景，制造反差。",
            "why_it_works": "降低理解门槛，也更容易引发读者接梗或反驳。",
            "usable_for_current_article": True,
            "rewrite_hint": f"把《{title}》里的制度流程类比成公司门禁、年会或客服工单。",
            "risk": "涉及伤亡或灾难时要避免拿当事人开玩笑。",
        }
    names = ["反转压缩", "一针见血", "代价翻译"]
    return {
        "name": names[index % len(names)],
        "mechanism": "把新闻里的宏大叙事压缩成一句利益或责任判断。",
        "why_it_works": "短句更容易被复述，也方便评论区继续追问真实动机。",
        "usable_for_current_article": True,
        "rewrite_hint": f"把《{title}》改写成一句“表面是什么，实际谁买单”的判断。",
        "risk": "过度概括会牺牲事实细节，需要贴住原文。",
    }


def build_reddit_learning(
    reddit_references: list[dict[str, Any]],
    article: ArticleContext | None = None,
    understanding: dict[str, Any] | None = None,
) -> dict[str, object]:
    query = build_reddit_query(article, understanding) if article else ""
    terms = _article_terms(article, understanding)
    scored_references: list[dict[str, object]] = []
    relevant_comments: list[str] = []

    for reference in reddit_references:
        relevance, reason = score_reference_relevance(reference, terms)
        scored_references.append(
            {
                "title": str(reference.get("title", "")),
                "url": _reference_url(reference),
                "score": int(reference.get("score", 0) or 0),
                "relevance": relevance,
                "reason": reason,
            }
        )
        if relevance < 0.2:
            continue
        for comment in reference.get("comments", []):
            body = str(comment.get("body", "")).strip() if isinstance(comment, dict) else ""
            if body:
                relevant_comments.append(body)
            if len(relevant_comments) >= 3:
                break
        if len(relevant_comments) >= 3:
            break

    warnings: list[str] = []
    if reddit_references and not relevant_comments:
        warnings.append("reddit_relevance_low: no references were relevant enough for pattern mining")

    patterns = [
        _pattern_from_comment(comment, index, article)
        for index, comment in enumerate(relevant_comments[:3])
    ]
    confidence = 0.0
    if scored_references:
        confidence = round(sum(float(item["relevance"]) for item in scored_references) / len(scored_references), 2)
    if patterns:
        confidence = max(confidence, 0.55)

    anti_patterns = [
        {
            "name": "直接搬运热评",
            "reason": "Reddit 原文只能作为参考，最终评论必须使用可迁移机制重新创作。",
        }
    ]
    if article and re.search(r"shooting|death|dead|fatal|死亡|遇难|枪击", article.text + " " + article.title, re.IGNORECASE):
        anti_patterns.append(
            {
                "name": "拿伤亡当梗",
                "reason": "涉及伤亡/灾难时，互动机制应落在责任、流程或公共议题上。",
            }
        )

    return {
        "query": query,
        "references": scored_references,
        "patterns": patterns,
        "anti_patterns": anti_patterns,
        "confidence": confidence,
        "warnings": warnings,
    }


def coerce_reddit_learning(payload: dict[str, Any], fallback_payload: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(payload, dict):
        return fallback_payload
    result = dict(fallback_payload)
    result["query"] = str(payload.get("query") or fallback_payload.get("query") or "")
    result["confidence"] = float(payload.get("confidence") or fallback_payload.get("confidence") or 0.0)
    result["warnings"] = payload.get("warnings") if isinstance(payload.get("warnings"), list) else fallback_payload.get("warnings", [])
    result["anti_patterns"] = (
        payload.get("anti_patterns")
        if isinstance(payload.get("anti_patterns"), list)
        else fallback_payload.get("anti_patterns", [])
    )
    result["references"] = (
        payload.get("references")
        if isinstance(payload.get("references"), list)
        else fallback_payload.get("references", [])
    )

    patterns: list[dict[str, Any]] = []
    for item in payload.get("patterns", []) if isinstance(payload.get("patterns"), list) else []:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or item.get("pattern_name") or "").strip()
        mechanism = str(item.get("mechanism") or item.get("why_it_works") or "").strip()
        why = str(item.get("why_it_works") or "").strip()
        hint = str(item.get("rewrite_hint") or item.get("example_rewrite_hint") or "").strip()
        if not (name and mechanism and why and hint):
            continue
        patterns.append(
            {
                "name": name,
                "mechanism": mechanism,
                "why_it_works": why,
                "usable_for_current_article": bool(item.get("usable_for_current_article", True)),
                "rewrite_hint": hint,
                "risk": str(item.get("risk") or "注意事实边界和语气强度。").strip(),
            }
        )
    result["patterns"] = patterns if patterns else fallback_payload.get("patterns", [])
    return result
