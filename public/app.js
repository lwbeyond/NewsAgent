const urlInput = document.querySelector("#url");
const titleInput = document.querySelector("#title");
const textInput = document.querySelector("#text");
const imageUrlsInput = document.querySelector("#imageUrls");
const generateImagesInput = document.querySelector("#generateImages");
const statusEl = document.querySelector("#status");
const understandingEl = document.querySelector("#understanding");
const referencesEl = document.querySelector("#references");
const commentsEl = document.querySelector("#comments");

function setStatus(message, type = "info") {
  statusEl.textContent = message;
  statusEl.dataset.type = type;
}

function renderList(items) {
  return `<ul>${items.map((item) => `<li>${item}</li>`).join("")}</ul>`;
}

function renderUnderstanding(data) {
  understandingEl.classList.remove("placeholder");
  understandingEl.innerHTML = `
    <p class="summary-copy">${data.summary || ""}</p>
    <div class="pill-group">
      ${(data.hook_points || []).map((item) => `<span class="pill">${item}</span>`).join("")}
    </div>
    <div class="stack-grid">
      <div class="text-cluster">
        <h3>笑点 / 槽点</h3>
        ${renderList(data.joke_points || [])}
      </div>
      <div class="text-cluster">
        <h3>潜在争议</h3>
        ${renderList(data.controversy_points || [])}
      </div>
    </div>
    <div class="text-cluster">
      <h3>图片理解</h3>
      ${renderList(data.image_observations || ["未提供图片或未识别到明显视觉信息"])}
    </div>
  `;
}

function renderReferences(references, patterns) {
  referencesEl.classList.remove("placeholder");
  const patternHtml = (patterns || [])
    .map(
      (item) => `
        <article class="mini-card">
          <div class="meta-label">套路</div>
          <strong>${item.pattern_name}</strong>
          <p>${item.why_it_works}</p>
          <blockquote>${item.reference_comment}</blockquote>
        </article>
      `
    )
    .join("");

  const referenceHtml = references
    .map(
      (reference) => `
        <article class="mini-card">
          <div class="meta-label">来源</div>
          <a href="${reference.permalink}" target="_blank" rel="noreferrer">${reference.subreddit}: ${reference.title}</a>
          <p>帖子热度：${reference.score}</p>
          ${(reference.comments || [])
            .map((comment) => `<blockquote>${comment.body}</blockquote>`)
            .join("")}
        </article>
      `
    )
    .join("");

  referencesEl.innerHTML = patternHtml + referenceHtml;
}

async function postComment(comment, articleUrl) {
  const response = await fetch("/api/publish", {
    method: "POST",
    headers: {
      "content-type": "application/json"
    },
    body: JSON.stringify({
      articleUrl,
      comment
    })
  });
  return response.json();
}

function renderComments(result, articleUrl) {
  commentsEl.classList.remove("placeholder");
  const bestPick = result.best_pick?.comment || "";

  commentsEl.innerHTML = (result.candidate_comments || [])
    .map(
      (item) => `
        <article class="comment-card ${item.comment === bestPick ? "best" : ""}">
          <div class="comment-top">
            <span class="badge">${item.style}</span>
            ${item.comment === bestPick ? '<span class="pick">推荐发布</span>' : ""}
          </div>
          <p class="comment-body">${item.comment}</p>
          <p class="comment-note">${item.why_it_might_trigger_discussion || ""}</p>
          <details>
            <summary>Meme prompt</summary>
            <pre>${item.meme_prompt || "N/A"}</pre>
            ${item.meme_image ? `<img src="${item.meme_image}" alt="Generated meme" />` : ""}
            ${item.meme_image_error ? `<p class="inline-error">${item.meme_image_error}</p>` : ""}
          </details>
          <button class="publish-button" data-comment="${encodeURIComponent(item.comment)}">发送这条评论</button>
        </article>
      `
    )
    .join("");

  for (const button of commentsEl.querySelectorAll(".publish-button")) {
    button.addEventListener("click", async () => {
      button.disabled = true;
      const comment = decodeURIComponent(button.dataset.comment);
      try {
        const result = await postComment(comment, articleUrl);
        setStatus(result.message || "评论已发送。", "success");
      } catch (error) {
        setStatus(error.message, "error");
      } finally {
        button.disabled = false;
      }
    });
  }
}

document.querySelector("#loadSample").addEventListener("click", async () => {
  const response = await fetch("/api/sample");
  const sample = await response.json();
  urlInput.value = sample.url || "";
  titleInput.value = sample.title || "";
  textInput.value = sample.text || "";
  imageUrlsInput.value = (sample.imageUrls || []).join(", ");
  setStatus("已载入示例新闻。");
});

document.querySelector("#analyze").addEventListener("click", async () => {
  setStatus("Agent 正在理解新闻、检索 Reddit 并生成评论...");
  understandingEl.textContent = "分析中...";
  referencesEl.textContent = "抓取中...";
  commentsEl.textContent = "生成中...";
  understandingEl.classList.add("placeholder");
  referencesEl.classList.add("placeholder");
  commentsEl.classList.add("placeholder");

  try {
    const response = await fetch("/api/analyze", {
      method: "POST",
      headers: {
        "content-type": "application/json"
      },
      body: JSON.stringify({
        url: urlInput.value.trim(),
        title: titleInput.value.trim(),
        text: textInput.value.trim(),
        generateImages: generateImagesInput.checked,
        imageUrls: imageUrlsInput.value
          .split(",")
          .map((item) => item.trim())
          .filter(Boolean)
      })
    });

    const data = await response.json();
    if (!response.ok) {
      throw new Error(data.error || "生成失败");
    }

    renderUnderstanding(data.result.post_understanding || {});
    renderReferences(data.redditReferences || [], data.result.reddit_learning?.patterns || []);
    renderComments(data.result, data.article.sourceUrl);
    if (data.warnings?.length) {
      setStatus(`神评论已生成，但有降级步骤：${data.warnings.join(" | ")}`, "error");
    } else {
      setStatus("神评论已生成。", "success");
    }
  } catch (error) {
    understandingEl.textContent = "分析失败";
    referencesEl.textContent = "分析失败";
    commentsEl.textContent = "分析失败";
    setStatus(error.message, "error");
  }
});
