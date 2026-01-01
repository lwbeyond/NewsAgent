import { extractJsonObject } from "./json.js";
import { fetchWithTimeout } from "./network.js";

const SILICONFLOW_CHAT_URL = "https://api.siliconflow.cn/v1/chat/completions";
const SILICONFLOW_IMAGE_URL = "https://api.siliconflow.cn/v1/images/generations";

function ensureApiKey(apiKey) {
  if (!apiKey) {
    throw new Error("Missing SILICONFLOW_API_KEY.");
  }
}

function buildMessages(article, systemPrompt, userPrompt) {
  const imageNote =
    article.imageUrls && article.imageUrls.length
      ? `\n\nImage URLs for visual analysis:\n${article.imageUrls.map((url) => `- ${url}`).join("\n")}`
      : "";

  return [
    {
      role: "system",
      content: systemPrompt
    },
    {
      role: "user",
      content: `${userPrompt}${imageNote}`
    }
  ];
}

export async function createCommentaryPlan({
  apiKey,
  model,
  timeoutMs = 60000,
  article,
  systemPrompt,
  userPrompt
}) {
  ensureApiKey(apiKey);

  const response = await fetchWithTimeout(SILICONFLOW_CHAT_URL, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: `Bearer ${apiKey}`
    },
    body: JSON.stringify({
      model,
      messages: buildMessages(article, systemPrompt, userPrompt),
      stream: false,
      max_tokens: 2500,
      temperature: 0.7,
      top_p: 0.7,
      response_format: {
        type: "text"
      }
    })
  }, timeoutMs);

  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(`SiliconFlow Chat Completions failed: ${response.status} ${errorText}`);
  }

  const data = await response.json();
  const outputText = data?.choices?.[0]?.message?.content || "";
  return extractJsonObject(outputText);
}

export async function generateMemeImage({
  apiKey,
  model,
  prompt,
  imageUrl,
  timeoutMs = 90000
}) {
  ensureApiKey(apiKey);

  if (!prompt) {
    throw new Error("Missing image prompt.");
  }

  if (!imageUrl) {
    throw new Error("Missing source image URL for Qwen image edit.");
  }

  const response = await fetchWithTimeout(SILICONFLOW_IMAGE_URL, {
    method: "POST",
    headers: {
      "content-type": "application/json",
      authorization: `Bearer ${apiKey}`
    },
    body: JSON.stringify({
      model,
      prompt,
      image: imageUrl
    })
  }, timeoutMs);

  if (!response.ok) {
    const errorText = await response.text();
    throw new Error(`SiliconFlow image generation failed: ${response.status} ${errorText}`);
  }

  const data = await response.json();
  const image =
    data?.images?.[0]?.url ||
    data?.data?.[0]?.url ||
    data?.data?.[0]?.b64_json ||
    data?.image?.url ||
    null;

  if (!image) {
    throw new Error("SiliconFlow image generation returned no image payload.");
  }

  if (typeof image === "string" && image.startsWith("http")) {
    return image;
  }

  return `data:image/png;base64,${image}`;
}
