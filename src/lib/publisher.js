export async function publishComment({ mode, webhookUrl, articleUrl, comment }) {
  if (mode === "mock") {
    return {
      ok: true,
      provider: "mock",
      message: `Mock posted to ${articleUrl || "current thread"}`
    };
  }

  if (mode === "webhook") {
    if (!webhookUrl) {
      throw new Error("COMMENT_WEBHOOK_URL is required when POST_MODE=webhook.");
    }

    const response = await fetch(webhookUrl, {
      method: "POST",
      headers: {
        "content-type": "application/json"
      },
      body: JSON.stringify({
        articleUrl,
        comment
      })
    });

    if (!response.ok) {
      const errorText = await response.text();
      throw new Error(`Webhook publish failed: ${response.status} ${errorText}`);
    }

    return {
      ok: true,
      provider: "webhook",
      message: "Comment sent to webhook."
    };
  }

  throw new Error(`Unsupported POST_MODE: ${mode}`);
}
