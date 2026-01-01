from __future__ import annotations

import re
import time
import urllib.parse
from typing import Callable

try:
    from worker.config import Config
    from worker.models import ArticleContext
    from worker.pipeline.context import (
        collect_image_urls,
        fetch_text,
        match_meta,
        parse_json_list,
        strip_html,
        truncate_text,
    )
except ModuleNotFoundError:
    from config import Config
    from models import ArticleContext
    from pipeline.context import (
        collect_image_urls,
        fetch_text,
        match_meta,
        parse_json_list,
        strip_html,
        truncate_text,
    )

Fetcher = Callable[..., str]


def normalize_url(raw_url: str) -> str:
    value = (raw_url or "").strip()
    if not value:
        return ""
    parsed = urllib.parse.urlparse(value)
    if not parsed.scheme and parsed.netloc:
        parsed = parsed._replace(scheme="https")
    elif not parsed.scheme and "." in parsed.path:
        parsed = urllib.parse.urlparse(f"https://{value}")
    if parsed.scheme not in {"http", "https"}:
        return value
    return urllib.parse.urlunparse(parsed._replace(fragment=""))


def jina_fallback_url(source_url: str) -> str:
    parsed = urllib.parse.urlparse(source_url)
    if not parsed.netloc:
        return ""
    path = parsed.path or ""
    query = f"?{parsed.query}" if parsed.query else ""
    return f"https://r.jina.ai/http://{parsed.netloc}{path}{query}"


def extract_title(raw_html: str) -> str:
    match = re.search(r"<title[^>]*>([\s\S]*?)</title>", raw_html, re.IGNORECASE)
    return strip_html(match.group(1)) if match else ""


def extract_text(raw_html: str, title: str) -> str:
    description = match_meta(raw_html, "description") or match_meta(raw_html, "og:description")
    paragraphs = [
        strip_html(match.group(1))
        for match in re.finditer(r"<p[^>]*>([\s\S]*?)</p>", raw_html, re.IGNORECASE)
    ]
    paragraphs = [item for item in paragraphs if len(item) > 40][:12]
    return "\n\n".join([item for item in [title, description, *paragraphs] if item]).strip()


def article_packet(article: ArticleContext) -> dict[str, object]:
    return {
        "title": article.title,
        "canonical_url": article.canonical_url,
        "text": article.text,
        "summary_hint": article.summary_hint,
        "image_urls": article.image_urls,
        "source": article.source,
        "confidence": article.confidence,
        "diagnostics": article.diagnostics or {},
        "warnings": article.warnings,
    }


def acquire_article(cfg: Config, job: dict[str, str], fetcher: Fetcher = fetch_text) -> tuple[ArticleContext, dict[str, object]]:
    started = time.perf_counter()
    source_url = normalize_url(job.get("url", ""))
    user_title = job.get("title", "").strip()
    user_text = job.get("text", "").strip()
    image_urls = parse_json_list(job.get("image_urls", ""))
    warnings: list[str] = []
    diagnostics: dict[str, object] = {
        "fetch_method": "none",
        "http_status": 0,
        "content_length": 0,
    }

    fetched_title = ""
    fetched_text = ""
    fetched_images: list[str] = []
    fetched = False

    if source_url and cfg.enable_article_fetch:
        raw_html = ""
        try:
            raw_html = fetcher(source_url, timeout_ms=20000)
            diagnostics.update(
                {
                    "fetch_method": "direct",
                    "http_status": 200,
                    "content_length": len(raw_html),
                }
            )
        except Exception as exc:
            warnings.append(f"article_direct_fetch_failed: {exc}")

        if not raw_html:
            fallback_url = jina_fallback_url(source_url)
            if fallback_url:
                try:
                    raw_html = fetcher(fallback_url, timeout_ms=30000)
                    diagnostics.update(
                        {
                            "fetch_method": "jina",
                            "http_status": 200,
                            "content_length": len(raw_html),
                        }
                    )
                except Exception as exc:
                    warnings.append(f"article_jina_fetch_failed: {exc}")

        if raw_html:
            fetched = True
            fetched_title = extract_title(raw_html)
            fetched_text = extract_text(raw_html, fetched_title)
            fetched_images = collect_image_urls(raw_html, source_url, image_urls)

    title = user_title or fetched_title
    text = user_text or fetched_text or title or source_url or "general news"
    if fetched_images:
        image_urls = fetched_images

    has_user_content = bool(user_text or user_title or parse_json_list(job.get("image_urls", "")))
    has_fetched_content = bool(fetched_title or fetched_text or len(image_urls) > len(parse_json_list(job.get("image_urls", ""))))
    if user_text and has_fetched_content:
        source = "mixed"
    elif user_text:
        source = "user_text"
    elif fetched_text:
        source = "direct_fetch"
    elif fetched:
        source = "mixed" if has_user_content else "direct_fetch"
    else:
        source = "failed" if source_url else "user_text"

    confidence = 0.15
    if user_text:
        confidence += 0.55
    if fetched_text:
        confidence += 0.55
    if title:
        confidence += 0.12
    if image_urls:
        confidence += 0.08
    if warnings and not (user_text or fetched_text):
        confidence -= 0.15
    confidence = max(0.0, min(1.0, round(confidence, 2)))

    if source == "failed":
        warnings.append("article_acquisition_failed: no usable user text or fetched body")

    article = ArticleContext(
        source_url=source_url,
        canonical_url=source_url,
        title=title,
        text=text,
        summary_hint=truncate_text(text, 180),
        image_urls=image_urls,
        source=source,
        confidence=confidence,
        diagnostics=diagnostics,
        warnings=warnings,
    )
    latency_ms = int((time.perf_counter() - started) * 1000)
    trace_status = "ok" if source not in {"failed"} else "fallback"
    trace = {
        "agent": "article_acquisition_agent",
        "mode": "fetch" if source_url and cfg.enable_article_fetch else "merge",
        "provider": str(diagnostics.get("fetch_method", "none")),
        "status": trace_status,
        "source": source,
        "confidence": f"{confidence:.2f}",
        "latency_ms": str(latency_ms),
        "summary": f"{source}; text={len(text)} chars; images={len(image_urls)}",
        "warnings": warnings,
    }
    if warnings:
        trace["fallback_reason"] = "; ".join(warnings[:2])
    return article, trace
