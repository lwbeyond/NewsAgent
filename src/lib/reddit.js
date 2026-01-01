import { fetchWithTimeout } from "./network.js";

function truncate(text, max = 280) {
  if (!text || text.length <= max) {
    return text || "";
  }
  return `${text.slice(0, max - 1)}…`;
}

function cleanRedditText(text) {
  return (text || "").replace(/\s+/g, " ").trim();
}

function scorePost(post) {
  return (post.score || 0) + (post.num_comments || 0) * 3;
}

function buildQuery(articleText) {
  const tokens = articleText
    .toLowerCase()
    .replace(/[^a-z0-9\s]/g, " ")
    .split(/\s+/)
    .filter((token) => token.length > 3);

  const keywords = [];
  for (const token of tokens) {
    if (!keywords.includes(token)) {
      keywords.push(token);
    }
    if (keywords.length === 6) {
      break;
    }
  }

  return keywords.join(" ");
}

async function fetchTopComments(permalink) {
  const url = `https://www.reddit.com${permalink}.json?limit=6&sort=top`;
  const response = await fetchWithTimeout(url, {
    headers: {
      "user-agent": "NewsAgent/0.1"
    }
  }, 12000);

  if (!response.ok) {
    return [];
  }

  const json = await response.json();
  const comments = json?.[1]?.data?.children ?? [];

  return comments
    .map((item) => item.data)
    .filter((item) => item?.body && !item?.stickied)
    .sort((a, b) => (b.score || 0) - (a.score || 0))
    .slice(0, 4)
    .map((comment) => ({
      author: comment.author,
      score: comment.score,
      body: truncate(cleanRedditText(comment.body))
    }));
}

export async function searchRedditReferences(articleText) {
  const query = buildQuery(articleText);
  if (!query) {
    return [];
  }

  const searchUrl = `https://www.reddit.com/search.json?q=${encodeURIComponent(query)}&limit=5&sort=top&t=year`;
  const response = await fetchWithTimeout(searchUrl, {
    headers: {
      "user-agent": "NewsAgent/0.1"
    }
  }, 12000);

  if (!response.ok) {
    throw new Error(`Reddit search failed: ${response.status}`);
  }

  const json = await response.json();
  const posts = (json?.data?.children ?? [])
    .map((item) => item.data)
    .filter((post) => post?.title && post?.permalink)
    .sort((a, b) => scorePost(b) - scorePost(a))
    .slice(0, 3);

  const references = [];
  for (const post of posts) {
    const comments = await fetchTopComments(post.permalink);
    references.push({
      subreddit: post.subreddit,
      title: post.title,
      score: post.score,
      comments,
      permalink: `https://www.reddit.com${post.permalink}`
    });
  }

  return references;
}
