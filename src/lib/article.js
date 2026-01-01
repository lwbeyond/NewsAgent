import { fetchWithTimeout } from "./network.js";

const DEFAULT_HEADERS = {
  "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) NewsAgent/0.1",
  accept: "text/html,application/xhtml+xml"
};

async function fetchHtml(url, headers = DEFAULT_HEADERS, timeoutMs = 20000) {
  const response = await fetchWithTimeout(url, { headers }, timeoutMs);
  if (!response.ok) {
    throw new Error(`Failed to fetch article: ${response.status}`);
  }
  return response.text();
}

function decodeHtmlEntities(text) {
  return text
    .replace(/&nbsp;/g, " ")
    .replace(/&amp;/g, "&")
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">");
}

function stripTags(html) {
  return decodeHtmlEntities(
    html
      .replace(/<script[\s\S]*?<\/script>/gi, " ")
      .replace(/<style[\s\S]*?<\/style>/gi, " ")
      .replace(/<[^>]+>/g, " ")
      .replace(/\s+/g, " ")
      .trim()
  );
}

function matchMeta(html, property) {
  const regex = new RegExp(
    `<meta[^>]+(?:property|name)=["']${property}["'][^>]+content=["']([^"']+)["'][^>]*>`,
    "i"
  );
  return html.match(regex)?.[1] ?? "";
}

function resolveImageUrl(url, baseUrl) {
  if (!url) {
    return "";
  }

  try {
    return new URL(url, baseUrl).toString();
  } catch {
    return url;
  }
}

export async function fetchArticleContext(url) {
  let html = "";
  let lastError = null;

  try {
    html = await fetchHtml(url, DEFAULT_HEADERS, 20000);
  } catch (error) {
    lastError = error;
  }

  if (!html) {
    try {
      // Fallback through Jina AI's readability mirror. This often works when the
      // origin site is slow, geo-restricted, or blocks generic server clients.
      const jinaUrl = `https://r.jina.ai/http://${url.replace(/^https?:\/\//, "")}`;
      html = await fetchHtml(
        jinaUrl,
        {
          "user-agent": DEFAULT_HEADERS["user-agent"],
          accept: "text/plain,text/html,application/xhtml+xml"
        },
        30000
      );
    } catch (error) {
      throw new Error(`${lastError?.message || "Direct fetch failed"} | Fallback fetch failed: ${error.message}`);
    }
  }

  const title = stripTags(html.match(/<title[^>]*>([\s\S]*?)<\/title>/i)?.[1] ?? "");
  const description = decodeHtmlEntities(matchMeta(html, "description") || matchMeta(html, "og:description"));
  const imageUrl = resolveImageUrl(matchMeta(html, "og:image"), url);
  const paragraphs = Array.from(html.matchAll(/<p[^>]*>([\s\S]*?)<\/p>/gi))
    .map((match) => stripTags(match[1]))
    .filter((text) => text.length > 40)
    .slice(0, 12);

  return {
    sourceUrl: url,
    title,
    description,
    imageUrl,
    text: [title, description, ...paragraphs].filter(Boolean).join("\n\n")
  };
}
