from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

MAX_TOTAL_CAP = 100
REDDIT_BASE_URL = "https://www.reddit.com"
REDDIT_HOST = "www.reddit.com"

QUESTION_STYLE = ("发问互动", "questioning")
SHARP_STYLE = ("一针见血", "sharp")
JOKE_STYLE = ("抖机灵", "wry")
DEBATE_STYLE = ("引战观点", "provocative")

URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
SPACE_RE = re.compile(r"\s+")
WORD_RE = re.compile(r"[a-z][a-z0-9_-]{2,}", re.IGNORECASE)


def normalize_max_total(value: int) -> int:
    if value < 1:
        raise ValueError("--max-total must be at least 1")
    if value > MAX_TOTAL_CAP:
        raise ValueError(f"--max-total must be <= {MAX_TOTAL_CAP}")
    return value


def normalize_fetch_limit(value: int, *, max_total: int) -> int:
    return min(max(1, int(value)), normalize_max_total(max_total))


def clean_comment_body(body: str) -> str:
    text = str(body or "").replace("\x00", " ")
    text = re.sub(r"&gt;", ">", text)
    text = re.sub(r"&lt;", "<", text)
    text = re.sub(r"&amp;", "&", text)
    text = SPACE_RE.sub(" ", text).strip()
    return text


def classify_style(text: str) -> tuple[str, str]:
    lowered = text.lower()
    if "?" in text:
        return QUESTION_STYLE
    if any(token in lowered for token in ["lol", "lmao", "meme", "shitpost", "hahaha"]):
        return JOKE_STYLE
    if any(token in lowered for token in ["actually", "basically", "but ", "just ", "literally", "the point is"]):
        return SHARP_STYLE
    return DEBATE_STYLE


def pattern_from_comment(text: str, title: str, pattern_language: str = "zh-CN") -> dict[str, str]:
    style, tone = classify_style(text)
    if pattern_language == "en":
        return _english_pattern(style, tone, title)

    short_title = title or "当前新闻"
    if style == "发问互动":
        return {
            "style": style,
            "tone": tone,
            "pattern_name": "逼站队提问",
            "mechanism": "把复杂新闻压缩成一个必须表态的问题，让读者自然选择立场。",
            "rewrite_hint": f"围绕《{short_title}》追问谁受益、谁买单、谁承担后果。",
            "risk": "问题过尖锐时可能显得预设立场，需要贴住事实边界。",
        }
    if style == "一针见血":
        return {
            "style": style,
            "tone": tone,
            "pattern_name": "利益翻译",
            "mechanism": "把宏大叙事翻译成资源、成本、责任或激励分配。",
            "rewrite_hint": f"把《{short_title}》改写成一句“表面说什么，实际谁得到什么”的判断。",
            "risk": "过度压缩会牺牲事实细节，需要避免替新闻补充未证实动机。",
        }
    if style == "抖机灵":
        return {
            "style": style,
            "tone": tone,
            "pattern_name": "梗化压缩",
            "mechanism": "把抽象议题压缩成一个容易接梗的反差判断。",
            "rewrite_hint": f"围绕《{short_title}》找一个普通人熟悉的场景来制造反差。",
            "risk": "涉及伤亡、灾难或个体苦难时不适合玩梗。",
        }
    return {
        "style": style,
        "tone": tone,
        "pattern_name": "立场挑明",
        "mechanism": "直接指出事件背后的价值冲突，让评论区围绕立场分歧展开。",
        "rewrite_hint": f"围绕《{short_title}》提出一个可辩论的价值判断，但不要编造事实。",
        "risk": "容易变成情绪化断言，需要保留讨论空间。",
    }


def _english_pattern(style: str, tone: str, title: str) -> dict[str, str]:
    short_title = title or "the current story"
    if style == "发问互动":
        return {
            "style": style,
            "tone": tone,
            "pattern_name": "Forced-Stance Question",
            "mechanism": "Compress a complicated story into a question that forces readers to choose a side.",
            "rewrite_hint": f"For '{short_title}', ask who benefits, who pays, or who carries the downside.",
            "risk": "A loaded question can sound like it has already judged the facts.",
        }
    if style == "一针见血":
        return {
            "style": style,
            "tone": tone,
            "pattern_name": "Incentive Translation",
            "mechanism": "Translate a grand narrative into incentives, costs, resources, or responsibility.",
            "rewrite_hint": f"For '{short_title}', contrast what is said on the surface with who actually gains or pays.",
            "risk": "Over-compression can imply motives that the article has not proven.",
        }
    if style == "抖机灵":
        return {
            "style": style,
            "tone": tone,
            "pattern_name": "Meme Compression",
            "mechanism": "Turn an abstract topic into a compact contrast that other users can riff on.",
            "rewrite_hint": f"For '{short_title}', map the situation to a familiar everyday scene.",
            "risk": "This is unsafe for deaths, disasters, or individual suffering.",
        }
    return {
        "style": style,
        "tone": tone,
        "pattern_name": "Value-Conflict Framing",
        "mechanism": "Name the value conflict behind the event so replies can organize around disagreement.",
        "rewrite_hint": f"For '{short_title}', make one debatable value judgment without inventing facts.",
        "risk": "It can become a flat emotional claim unless it leaves room for debate.",
    }


def comment_to_example(
    post: dict[str, Any],
    comment: dict[str, Any],
    *,
    min_score: int = 5,
    min_length: int = 20,
    max_length: int = 280,
    pattern_language: str = "zh-CN",
) -> dict[str, Any] | None:
    body = clean_comment_body(str(comment.get("body", "")))
    if not body or body.lower() in {"[deleted]", "[removed]"}:
        return None

    author = str(comment.get("author", "")).strip().lower()
    if author == "automoderator" or author.endswith("bot") or "_bot" in author:
        return None

    try:
        score = int(comment.get("score", 0) or 0)
    except (TypeError, ValueError):
        score = 0
    if score < min_score:
        return None

    body_without_urls = URL_RE.sub("", body).strip()
    if not body_without_urls or len(body_without_urls) < min_length:
        return None
    if len(body) > max_length:
        return None
    if _looks_like_url_only(body):
        return None

    post_id = _clean_id(post.get("id") or post.get("name") or "post")
    comment_id = _clean_id(comment.get("id") or comment.get("name") or "comment")
    subreddit = str(post.get("subreddit", "")).strip().lower()
    title = str(post.get("title", "")).strip()
    pattern = pattern_from_comment(body, title, pattern_language=pattern_language)
    topic = SPACE_RE.sub(" ", f"{title} r/{subreddit}".strip())
    if pattern_language == "en":
        pattern_text = (
            f"Pattern: {pattern['pattern_name']}. "
            f"Mechanism: {pattern['mechanism']} "
            f"Rewrite hint: {pattern['rewrite_hint']} "
            f"Risk: {pattern['risk']}"
        )
    else:
        pattern_text = (
            f"表达模式：{pattern['pattern_name']}。"
            f"机制：{pattern['mechanism']} "
            f"改写提示：{pattern['rewrite_hint']} "
            f"风险：{pattern['risk']}"
        )

    return {
        "id": f"reddit:{post_id}:{comment_id}",
        "text": pattern_text,
        "style": pattern["style"],
        "source": "reddit_pattern",
        "topic": topic,
        "language": "en" if pattern_language == "en" else "zh-CN",
        "tone": pattern["tone"],
        "tags": _tags_from_post(title, subreddit, pattern["pattern_name"]),
        "url": _comment_url(post, comment),
        "score": score,
        "subreddit": subreddit,
        "pattern_name": pattern["pattern_name"],
        "mechanism": pattern["mechanism"],
        "rewrite_hint": pattern["rewrite_hint"],
        "risk": pattern["risk"],
    }


def examples_from_fixture_payload(
    payload: dict[str, Any],
    *,
    min_score: int = 5,
    min_length: int = 20,
    max_length: int = 280,
    max_total: int = MAX_TOTAL_CAP,
    pattern_language: str = "zh-CN",
) -> list[dict[str, Any]]:
    normalized_total = normalize_max_total(max_total)
    examples: list[dict[str, Any]] = []
    seen_pattern_keys: set[tuple[str, str]] = set()

    for post in payload.get("posts", []):
        if not isinstance(post, dict):
            continue
        for comment in post.get("comments", []):
            if not isinstance(comment, dict):
                continue
            example = comment_to_example(
                post,
                comment,
                min_score=min_score,
                min_length=min_length,
                max_length=max_length,
                pattern_language=pattern_language,
            )
            if example is None:
                continue
            pattern_key = _pattern_dedupe_key(example)
            if pattern_key in seen_pattern_keys:
                continue
            seen_pattern_keys.add(pattern_key)
            examples.append(example)
            if len(examples) >= normalized_total:
                return examples
    return examples


def write_jsonl_dedup(examples: list[dict[str, Any]], output: Path) -> dict[str, int]:
    output.parent.mkdir(parents=True, exist_ok=True)
    existing_ids = _read_existing_ids(output)
    seen_in_batch: set[str] = set()
    written = 0
    skipped = 0

    with output.open("a", encoding="utf-8", newline="\n") as handle:
        for example in examples:
            example_id = str(example.get("id", "")).strip()
            if not example_id or example_id in existing_ids or example_id in seen_in_batch:
                skipped += 1
                continue
            handle.write(json.dumps(example, ensure_ascii=False, sort_keys=True) + "\n")
            seen_in_batch.add(example_id)
            written += 1

    return {"written": written, "skipped_duplicates": skipped}


def fetch_reddit_examples(
    query: str,
    *,
    post_limit: int,
    comment_limit: int,
    max_total: int,
    delay_ms: int,
    timeout_ms: int,
    min_score: int,
    min_length: int,
    max_length: int,
    pattern_language: str,
) -> list[dict[str, Any]]:
    normalized_total = normalize_max_total(max_total)
    bounded_post_limit = normalize_fetch_limit(post_limit, max_total=normalized_total)
    bounded_comment_limit = normalize_fetch_limit(comment_limit, max_total=normalized_total)
    search_url = _reddit_search_url(query, bounded_post_limit)
    search_payload = _fetch_json(search_url, timeout_ms=timeout_ms)
    posts = _posts_from_search_payload(search_payload)[:bounded_post_limit]
    examples: list[dict[str, Any]] = []
    seen_pattern_keys: set[tuple[str, str]] = set()

    for index, post in enumerate(posts):
        if delay_ms > 0:
            time.sleep(max(0, delay_ms) / 1000)
        comments_payload = _fetch_json(_comments_url(post, bounded_comment_limit), timeout_ms=timeout_ms)
        comments = _comments_from_post_payload(comments_payload)[:bounded_comment_limit]
        for comment in comments:
            example = comment_to_example(
                post,
                comment,
                min_score=min_score,
                min_length=min_length,
                max_length=max_length,
                pattern_language=pattern_language,
            )
            if example is None:
                continue
            pattern_key = _pattern_dedupe_key(example)
            if pattern_key in seen_pattern_keys:
                continue
            seen_pattern_keys.add(pattern_key)
            examples.append(example)
            if len(examples) >= normalized_total:
                return examples
    return examples


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        max_total = normalize_max_total(args.max_total)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2

    output = Path(args.output)
    try:
        if args.fixture:
            payload = json.loads(Path(args.fixture).read_text(encoding="utf-8"))
            examples = examples_from_fixture_payload(
                payload,
                min_score=args.min_score,
                min_length=args.min_length,
                max_length=args.max_length,
                max_total=max_total,
                pattern_language=args.pattern_language,
            )
        elif args.query:
            if not args.allow_network:
                print("network access requires --allow-network", file=sys.stderr)
                return 2
            examples = fetch_reddit_examples(
                args.query,
                post_limit=args.post_limit,
                comment_limit=args.comment_limit,
                max_total=max_total,
                delay_ms=args.delay_ms,
                timeout_ms=args.timeout_ms,
                min_score=args.min_score,
                min_length=args.min_length,
                max_length=args.max_length,
                pattern_language=args.pattern_language,
            )
        else:
            print("provide --fixture or --query", file=sys.stderr)
            return 2
    except Exception as exc:
        print(f"seed_reddit_patterns_failed: {exc}", file=sys.stderr)
        return 1

    result = write_jsonl_dedup(examples, output)
    summary = {
        "source": "fixture" if args.fixture else "reddit",
        "output": str(output),
        "examples": len(examples),
        **result,
    }
    print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Seed local RAG expression patterns from a bounded Reddit public sample.")
    parser.add_argument("--fixture", help="Local fixture JSON with posts/comments. Does not use the network.")
    parser.add_argument("--query", help="Reddit search query. Requires --allow-network.")
    parser.add_argument("--output", required=True, help="Output JSONL path.")
    parser.add_argument("--allow-network", action="store_true", help="Allow bounded GET requests to www.reddit.com.")
    parser.add_argument("--post-limit", type=int, default=3)
    parser.add_argument("--comment-limit", type=int, default=4)
    parser.add_argument("--max-total", type=int, default=MAX_TOTAL_CAP)
    parser.add_argument("--delay-ms", type=int, default=1500)
    parser.add_argument("--timeout-ms", type=int, default=12000)
    parser.add_argument("--min-score", type=int, default=5)
    parser.add_argument("--min-length", type=int, default=20)
    parser.add_argument("--max-length", type=int, default=280)
    parser.add_argument("--pattern-language", choices=["zh-CN", "en"], default="zh-CN")
    return parser


def _fetch_json(url: str, *, timeout_ms: int) -> Any:
    _assert_allowed_reddit_url(url)
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "NewsAgentRedditSeed/0.1 (offline demo sampler)",
        },
        method="GET",
    )
    with urllib.request.urlopen(request, timeout=max(1, timeout_ms / 1000)) as response:
        return json.loads(response.read().decode("utf-8"))


def _assert_allowed_reddit_url(url: str) -> None:
    parsed = urllib.parse.urlparse(url)
    if parsed.scheme != "https" or parsed.netloc.lower() != REDDIT_HOST:
        raise ValueError(f"blocked non-Reddit URL: {url}")


def _reddit_search_url(query: str, post_limit: int) -> str:
    encoded = urllib.parse.urlencode(
        {
            "q": query,
            "limit": str(max(1, post_limit)),
            "sort": "top",
            "t": "year",
        }
    )
    return f"{REDDIT_BASE_URL}/search.json?{encoded}"


def _comments_url(post: dict[str, Any], comment_limit: int) -> str:
    permalink = str(post.get("permalink", "")).strip()
    if not permalink.startswith("/"):
        raise ValueError("post permalink must be a Reddit path")
    path = urllib.parse.quote(permalink.rstrip("/"), safe="/")
    return f"{REDDIT_BASE_URL}{path}.json?limit={max(1, comment_limit)}&sort=top"


def _posts_from_search_payload(payload: Any) -> list[dict[str, Any]]:
    children = payload.get("data", {}).get("children", []) if isinstance(payload, dict) else []
    posts: list[dict[str, Any]] = []
    for child in children:
        data = child.get("data", {}) if isinstance(child, dict) else {}
        if not data.get("id") or not data.get("permalink"):
            continue
        posts.append(
            {
                "id": str(data.get("id", "")),
                "title": str(data.get("title", "")),
                "subreddit": str(data.get("subreddit", "")),
                "permalink": str(data.get("permalink", "")),
                "score": int(data.get("score", 0) or 0),
            }
        )
    posts.sort(key=lambda item: int(item.get("score", 0) or 0), reverse=True)
    return posts


def _comments_from_post_payload(payload: Any) -> list[dict[str, Any]]:
    children = payload[1].get("data", {}).get("children", []) if isinstance(payload, list) and len(payload) > 1 else []
    comments: list[dict[str, Any]] = []
    for child in children:
        data = child.get("data", {}) if isinstance(child, dict) else {}
        body = str(data.get("body", ""))
        if not body:
            continue
        comments.append(
            {
                "id": str(data.get("id", "")),
                "author": str(data.get("author", "")),
                "body": body,
                "score": int(data.get("score", 0) or 0),
                "permalink": str(data.get("permalink", "")),
            }
        )
    comments.sort(key=lambda item: int(item.get("score", 0) or 0), reverse=True)
    return comments


def _comment_url(post: dict[str, Any], comment: dict[str, Any]) -> str:
    permalink = str(comment.get("permalink") or "").strip() or str(post.get("permalink") or "").strip()
    if permalink.startswith("https://"):
        return permalink
    if permalink.startswith("/"):
        return REDDIT_BASE_URL + permalink
    return ""


def _looks_like_url_only(text: str) -> bool:
    urls = URL_RE.findall(text)
    if not urls:
        return False
    without_urls = URL_RE.sub("", text).strip()
    return len(without_urls) < 10


def _clean_id(value: Any) -> str:
    raw = str(value or "").strip()
    if "_" in raw and raw.split("_", 1)[0] in {"t1", "t3"}:
        raw = raw.split("_", 1)[1]
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "-", raw).strip("-")
    return cleaned or "unknown"


def _tags_from_post(title: str, subreddit: str, pattern_name: str = "") -> list[str]:
    tags = ["reddit", "pattern"]
    if subreddit:
        tags.append(subreddit)
    if pattern_name:
        tags.append(pattern_name)
    for token in WORD_RE.findall(title.lower()):
        if token not in tags and len(tags) < 6:
            tags.append(token)
    return tags


def _read_existing_ids(output: Path) -> set[str]:
    if not output.exists():
        return set()
    ids: set[str] = set()
    with output.open("r", encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                payload = json.loads(stripped)
            except json.JSONDecodeError:
                continue
            example_id = str(payload.get("id", "")).strip()
            if example_id:
                ids.add(example_id)
    return ids


def _pattern_dedupe_key(example: dict[str, Any]) -> tuple[str, str]:
    topic = SPACE_RE.sub(" ", str(example.get("topic", "")).lower()).strip()
    pattern_name = str(example.get("pattern_name", "")).strip()
    return topic, pattern_name


if __name__ == "__main__":
    raise SystemExit(main())
