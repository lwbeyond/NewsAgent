from __future__ import annotations

import html
import json
import re
import urllib.parse
import urllib.request

try:
    from worker.config import Config
    from worker.models import ArticleContext
except ModuleNotFoundError:
    from config import Config
    from models import ArticleContext


def parse_json_list(raw_value: str) -> list[str]:
    if not raw_value:
        return []
    try:
        parsed = json.loads(raw_value)
    except json.JSONDecodeError:
        return [item.strip() for item in raw_value.split(",") if item.strip()]
    if not isinstance(parsed, list):
        return []
    return [str(item).strip() for item in parsed if str(item).strip()]


def strip_html(raw_html: str) -> str:
    without_scripts = re.sub(r"<script[\s\S]*?</script>", " ", raw_html, flags=re.IGNORECASE)
    without_styles = re.sub(r"<style[\s\S]*?</style>", " ", without_scripts, flags=re.IGNORECASE)
    text = re.sub(r"<[^>]+>", " ", without_styles)
    return html.unescape(re.sub(r"\s+", " ", text).strip())


def match_meta(raw_html: str, property_name: str) -> str:
    pattern = (
        r"<meta[^>]+(?:property|name)=[\"']"
        + re.escape(property_name)
        + r"[\"'][^>]+content=[\"']([^\"']+)[\"'][^>]*>"
    )
    return html.unescape(re.search(pattern, raw_html, re.IGNORECASE).group(1)) if re.search(pattern, raw_html, re.IGNORECASE) else ""


def resolve_url(value: str, base_url: str) -> str:
    if not value:
        return ""
    try:
        return urllib.parse.urljoin(base_url, value)
    except Exception:
        return value


def collect_image_urls(raw_html: str, base_url: str, existing: list[str]) -> list[str]:
    candidates = [
        match_meta(raw_html, "og:image"),
        match_meta(raw_html, "twitter:image"),
    ]
    for match in re.finditer(
        r"<link[^>]+rel=[\"'][^\"']*image_src[^\"']*[\"'][^>]+href=[\"']([^\"']+)[\"'][^>]*>",
        raw_html,
        re.IGNORECASE,
    ):
        candidates.append(match.group(1))
    for match in re.finditer(
        r"<img[^>]+(?:src|data-src)=[\"']([^\"']+)[\"'][^>]*>",
        raw_html,
        re.IGNORECASE,
    ):
        candidates.append(match.group(1))
        if len(candidates) >= 8:
            break

    result = list(existing)
    seen = set(existing)
    for value in candidates:
        resolved = resolve_url(value.strip(), base_url)
        if not resolved or resolved in seen:
            continue
        seen.add(resolved)
        result.append(resolved)
        if len(result) >= 5:
            break
    return result


def fetch_text(url: str, timeout_ms: int, headers: dict[str, str] | None = None) -> str:
    request = urllib.request.Request(
        url,
        headers=headers
        or {
            "user-agent": "Mozilla/5.0 NewsAgent/0.1",
            "accept": "text/html,application/xhtml+xml,application/json,text/plain",
        },
    )
    with urllib.request.urlopen(request, timeout=timeout_ms / 1000.0) as response:
        return response.read().decode("utf-8", errors="replace")


def fetch_article_context(cfg: Config, job: dict[str, str]) -> ArticleContext:
    source_url = job.get("url", "").strip()
    title = job.get("title", "").strip()
    text = job.get("text", "").strip()
    image_urls = parse_json_list(job.get("image_urls", ""))
    warnings: list[str] = []

    if source_url and cfg.enable_article_fetch and not text:
        raw_html = ""
        try:
            raw_html = fetch_text(source_url, timeout_ms=20000)
        except Exception as exc:
            warnings.append(f"article_direct_fetch_failed: {exc}")

        if not raw_html:
            try:
                parsed = urllib.parse.urlparse(source_url)
                fallback_url = f"https://r.jina.ai/http://{parsed.netloc}{parsed.path}"
                if parsed.query:
                    fallback_url += f"?{parsed.query}"
                raw_html = fetch_text(fallback_url, timeout_ms=30000)
            except Exception as exc:
                warnings.append(f"article_jina_fetch_failed: {exc}")

        if raw_html:
            fetched_title = strip_html(re.search(r"<title[^>]*>([\s\S]*?)</title>", raw_html, re.IGNORECASE).group(1)) if re.search(r"<title[^>]*>([\s\S]*?)</title>", raw_html, re.IGNORECASE) else ""
            description = match_meta(raw_html, "description") or match_meta(raw_html, "og:description")
            paragraphs = [
                strip_html(match.group(1))
                for match in re.finditer(r"<p[^>]*>([\s\S]*?)</p>", raw_html, re.IGNORECASE)
            ]
            paragraphs = [item for item in paragraphs if len(item) > 40][:12]
            title = title or fetched_title
            text = "\n\n".join([item for item in [title, description, *paragraphs] if item]).strip()
            image_urls = collect_image_urls(raw_html, source_url, image_urls)

    return ArticleContext(
        source_url=source_url,
        title=title,
        text=text or title or source_url or "general news",
        image_urls=image_urls,
        warnings=warnings,
    )


def truncate_text(text: str, max_length: int = 280) -> str:
    cleaned = re.sub(r"\s+", " ", text or "").strip()
    if len(cleaned) <= max_length:
        return cleaned
    return cleaned[: max_length - 1] + "..."
