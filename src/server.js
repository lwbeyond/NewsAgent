import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { extname, join, normalize } from "node:path";
import { cwd, env } from "node:process";
import { fetchArticleContext } from "./lib/article.js";
import { loadDotEnv } from "./lib/env.js";
import { createCommentaryPlan, generateMemeImage } from "./lib/siliconflow.js";
import { publishComment } from "./lib/publisher.js";
import { buildSystemPrompt, buildUserPrompt } from "./lib/prompts.js";
import { searchRedditReferences } from "./lib/reddit.js";
import { safeJsonParse } from "./lib/json.js";

loadDotEnv(join(cwd(), ".env"));

const PORT = Number(env.PORT || 3100);
const SILICONFLOW_MODEL = env.SILICONFLOW_MODEL || "Pro/zai-org/GLM-4.7";
const SILICONFLOW_TIMEOUT_MS = Number(env.SILICONFLOW_TIMEOUT_MS || 60000);
const SILICONFLOW_IMAGE_MODEL = env.SILICONFLOW_IMAGE_MODEL || "Qwen/Qwen-Image-Edit-2509";
const SILICONFLOW_IMAGE_TIMEOUT_MS = Number(env.SILICONFLOW_IMAGE_TIMEOUT_MS || 90000);
const POST_MODE = env.POST_MODE || "mock";
const COMMENT_WEBHOOK_URL = env.COMMENT_WEBHOOK_URL || "";
const ENABLE_MEME_IMAGES = env.ENABLE_MEME_IMAGES === "true";
const PUBLIC_DIR = join(cwd(), "public");

const MIME_TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".css": "text/css; charset=utf-8",
  ".json": "application/json; charset=utf-8"
};

const SAMPLE_ARTICLE = {
  url: "https://www.ainvest.com/news/apple-100-billion-investment-sparks-market-rally-offers-glimpse-trump-tariff-carveout-framework-2508/",
  title: "Apple’s $100 billion investment sparks market rally and hints at a tariff carve-out playbook",
  text:
    "Apple announced a major U.S. investment plan that markets interpreted as more than capex. Analysts framed it as a strategic move to reduce tariff pressure and create a political shield while preserving supply-chain flexibility. The move also suggests a template other multinationals may copy: spend visibly at home, earn policy breathing room, and let investors price in a lower regulatory risk premium.",
  imageUrls: []
};

function jsonResponse(res, statusCode, payload) {
  res.writeHead(statusCode, {
    "content-type": "application/json; charset=utf-8"
  });
  res.end(JSON.stringify(payload));
}

async function parseBody(req) {
  const chunks = [];
  for await (const chunk of req) {
    chunks.push(chunk);
  }
  return safeJsonParse(Buffer.concat(chunks).toString("utf8"), {});
}

async function serveStatic(req, res) {
  const target = req.url === "/" ? "index.html" : req.url.replace(/^\//, "");
  const safeTarget = normalize(target).replace(/^(\.\.(\/|\\|$))+/, "");
  const filePath = join(PUBLIC_DIR, safeTarget);
  try {
    const content = await readFile(filePath);
    res.writeHead(200, {
      "content-type": MIME_TYPES[extname(filePath)] || "application/octet-stream"
    });
    res.end(content);
  } catch {
    res.writeHead(404);
    res.end("Not found");
  }
}

async function buildArticle(payload) {
  const article = {
    sourceUrl: payload.url || "",
    title: payload.title || "",
    text: payload.text || "",
    imageUrls: Array.isArray(payload.imageUrls) ? payload.imageUrls.filter(Boolean) : []
  };

  if (payload.url) {
    try {
      const fetched = await fetchArticleContext(payload.url);
      article.sourceUrl = payload.url;
      article.title = article.title || fetched.title;
      article.text = article.text || fetched.text;
      if (fetched.imageUrl && article.imageUrls.length === 0) {
        article.imageUrls.push(fetched.imageUrl);
      }
    } catch (error) {
      if (!article.text) {
        throw new Error(`News fetch failed. Paste the article text directly or check the link. ${error.message}`);
      }
    }
  }

  if (!article.text) {
    throw new Error("Please provide article text or a reachable URL.");
  }

  return article;
}

async function handleAnalyze(req, res) {
  try {
    const payload = await parseBody(req);
    const article = await buildArticle(payload);
    const shouldGenerateImages =
      typeof payload.generateImages === "boolean" ? payload.generateImages : ENABLE_MEME_IMAGES;
    const warnings = [];
    let redditReferences = [];
    try {
      redditReferences = await searchRedditReferences(`${article.title}\n${article.text}`);
    } catch (error) {
      warnings.push(`Reddit retrieval skipped: ${error.message}`);
    }

    const result = await createCommentaryPlan({
      apiKey: env.SILICONFLOW_API_KEY,
      model: SILICONFLOW_MODEL,
      timeoutMs: SILICONFLOW_TIMEOUT_MS,
      article,
      systemPrompt: buildSystemPrompt(),
      userPrompt: buildUserPrompt({
        article,
        references: redditReferences
      })
    });

    if (shouldGenerateImages) {
      const sourceImageUrl = article.imageUrls?.[0] || "";
      for (const candidate of result.candidate_comments || []) {
        if (!candidate.meme_prompt) {
          continue;
        }
        try {
          candidate.meme_image = await generateMemeImage({
            apiKey: env.SILICONFLOW_API_KEY,
            model: SILICONFLOW_IMAGE_MODEL,
            prompt: candidate.meme_prompt
              ? `${candidate.meme_prompt}. Keep it meme-like, internet-native, and visually punchy.`
              : "",
            imageUrl: sourceImageUrl,
            timeoutMs: SILICONFLOW_IMAGE_TIMEOUT_MS
          });
        } catch (error) {
          candidate.meme_image_error = error.message;
        }
      }
    }

    return jsonResponse(res, 200, {
      article,
      redditReferences,
      result,
      warnings
    });
  } catch (error) {
    return jsonResponse(res, 500, {
      error: error.message
    });
  }
}

async function handlePublish(req, res) {
  try {
    const payload = await parseBody(req);
    const publishResult = await publishComment({
      mode: POST_MODE,
      webhookUrl: COMMENT_WEBHOOK_URL,
      articleUrl: payload.articleUrl,
      comment: payload.comment
    });

    return jsonResponse(res, 200, publishResult);
  } catch (error) {
    return jsonResponse(res, 500, {
      error: error.message
    });
  }
}

const server = createServer(async (req, res) => {
  if (req.method === "GET" && req.url === "/api/sample") {
    return jsonResponse(res, 200, SAMPLE_ARTICLE);
  }

  if (req.method === "POST" && req.url === "/api/analyze") {
    return handleAnalyze(req, res);
  }

  if (req.method === "POST" && req.url === "/api/publish") {
    return handlePublish(req, res);
  }

  if (req.method === "GET") {
    return serveStatic(req, res);
  }

  res.writeHead(405);
  res.end("Method not allowed");
});

server.listen(PORT, () => {
  console.log(`News God Commentary Agent listening on http://localhost:${PORT}`);
});
