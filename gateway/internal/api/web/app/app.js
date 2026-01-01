import { compactDiagnosticText } from "./text-format.js";
import { buildRagExampleDisplay } from "./rag-display.js";

const state = {
  currentJobId: "",
  currentJob: null,
  source: null,
  clientId: loadClientId(),
  events: [],
  workerRuntime: {},
};

const stageMeta = {
  queued: { label: "已入队", detail: "Gateway 已创建任务并写入 Redis Stream，等待 Worker 认领。" },
  running: { label: "Worker 已认领", detail: "Consumer group 已读取到任务，后台开始异步处理。" },
  understanding: { label: "帖子理解", detail: "understanding_agent 正在提炼摘要、hook 和争议点。" },
  retrieving: { label: "样本检索", detail: "Worker 正在查询本地 RAG 样本和近邻缓存信号。" },
  reddit_searching: { label: "Reddit 学习", detail: "Worker 正在抓取 Reddit 公开样本，失败时会降级继续。" },
  generating: { label: "评论生成", detail: "commentary_agent 正在合成评论候选与 meme prompt。" },
  retrying: { label: "等待重试", detail: "本次处理失败，Worker 已重新入队，等待下一轮执行。" },
  completed: { label: "已完成", detail: "结果已写回 Redis，前端可以读取 output 和 retrieval。" },
  failed: { label: "失败", detail: "任务进入失败终态，请结合时间线和诊断信息排查。" },
  dead_lettered: { label: "死信", detail: "超过最大重试次数，任务进入 dead-letter stream。" },
};

const progressOrder = ["queued", "running", "understanding", "retrieving", "reddit_searching", "generating", "completed"];
const terminalStatuses = new Set(["completed", "failed", "dead_lettered"]);
const eventNames = ["queued", "running", "understanding", "retrieving", "reddit_searching", "generating", "retrying", "completed", "failed", "dead_lettered"];

const form = document.querySelector("#job-form");
const statusLine = document.querySelector("#status-line");
const runtimeNote = document.querySelector("#runtime-note");
const diagnosticsFold = document.querySelector("#diagnostics-fold");
const diagnosticsEl = document.querySelector("#diagnostics");
const resultEl = document.querySelector("#result");
const runTitle = document.querySelector("#run-title");
const jobPill = document.querySelector("#job-pill");
const progressItems = Array.from(document.querySelectorAll(".progress li"));
const asyncSummaryEl = document.querySelector("#async-summary");
const asyncTimelineEl = document.querySelector("#async-timeline");

const inputs = {
  url: document.querySelector("#url"),
  title: document.querySelector("#title"),
  text: document.querySelector("#text"),
  imageUrls: document.querySelector("#image-urls"),
  agentMode: document.querySelector("#agent-mode"),
  rag: document.querySelector("#enable-rag"),
  reddit: document.querySelector("#enable-reddit"),
  cache: document.querySelector("#enable-cache"),
  generateImages: document.querySelector("#generate-images"),
};

form.addEventListener("submit", submitJob);
document.querySelector("#load-sample")?.addEventListener("click", loadSample);
document.querySelector("#hero-load-sample")?.addEventListener("click", loadSampleFromHero);
document.querySelector("#preview-url")?.addEventListener("click", previewUrl);

await loadRuntimeStatus();
renderAsyncVisibility();
renderJob(null);

function loadClientId() {
  const existing = window.localStorage.getItem("news-agent-client-id");
  if (existing) return existing;
  const created = `client-${crypto.randomUUID()}`;
  window.localStorage.setItem("news-agent-client-id", created);
  return created;
}

async function loadSample() {
  renderDiagnostics();
  setStatus("正在载入示例...");
  try {
    const response = await fetch("/api/sample");
    const sample = await response.json();
    inputs.url.value = sample.url || "";
    inputs.title.value = sample.title || "";
    inputs.text.value = sample.text || "";
    inputs.imageUrls.value = coerceArray(sample.image_urls).join(", ");
    setStatus("示例已载入，可以直接提交任务。");
  } catch (error) {
    setStatus(`载入示例失败: ${error.message}`, "error");
  }
}

async function loadSampleFromHero() {
  await loadSample();
  document.querySelector("#composer")?.scrollIntoView({ behavior: "smooth", block: "start" });
}

async function previewUrl() {
  const url = inputs.url.value.trim();
  renderDiagnostics();

  if (!url) {
    setStatus("请先输入新闻链接。", "error");
    return;
  }

  setStatus("正在抓取链接...");

  let response;
  let payload;
  try {
    response = await fetch("/api/article/preview", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ url }),
    });
    payload = await response.json().catch(() => ({}));
  } catch (error) {
    setStatus(`浏览器无法连接 Gateway: ${error.message}`, "error");
    renderDiagnostics([
      {
        stage: "browser_to_gateway",
        ok: false,
        error_type: "gateway_unreachable",
        error: error.message,
        hint: "先确认 Gateway 已启动，再去 /ops/ 查看运行状态。",
      },
    ]);
    return;
  }

  renderDiagnostics(payload.diagnostics || [], payload.warnings || []);

  if (!response.ok) {
    setStatus(payload.error || "抓取失败。", "error");
    return;
  }

  if (payload.title) inputs.title.value = payload.title;
  if (payload.text) inputs.text.value = payload.text;
  const imageUrls = coerceArray(payload.image_urls);
  if (imageUrls.length) {
    inputs.imageUrls.value = imageUrls.join(", ");
  }

  const warnings = coerceArray(payload.warnings);
  const warningText = warnings.length ? ` 降级信息: ${warnings.map((item) => compactDiagnosticText(item, { head: 60, tail: 30 })).join(" / ")}` : "";
  if (payload.text) {
    setStatus(`链接已抓取并填入正文。${warningText}`.trim());
  } else {
    setStatus(`没有抓到正文，可以继续手动粘贴。${warningText}`.trim(), "error");
  }
}

function renderDiagnostics(diagnostics = [], warnings = []) {
  if (!diagnosticsEl) return;

  if (!diagnostics.length && !warnings.length) {
    if (diagnosticsFold) diagnosticsFold.hidden = true;
    diagnosticsEl.hidden = true;
    diagnosticsEl.innerHTML = "";
    return;
  }

  const rows = diagnostics
    .map((item) => {
      const ok = Boolean(item.ok);
      const status = item.http_status ? `HTTP ${item.http_status}` : item.error_type || (ok ? "ok" : "failed");
      const detail = ok ? `${item.bytes || 0} bytes` : item.error || "请求失败";
      return `
        <article class="diagnostic-row ${ok ? "ok" : "fail"}">
          <div>
            <strong>${escapeHtml(item.stage || "stage")}</strong>
            <span>${escapeHtml(status)} · ${escapeHtml(item.elapsed_ms ?? "n/a")} ms</span>
          </div>
          <p>${escapeHtml(detail)}</p>
          ${item.hint ? `<em>${escapeHtml(item.hint)}</em>` : ""}
          ${item.url ? `<code class="url-text" title="${escapeHtml(item.url)}">${escapeHtml(middleEllipsis(item.url))}</code>` : ""}
        </article>
      `;
    })
    .join("");

  const warningRows = warnings.map((item) => renderWarning(item)).join("");

  if (diagnosticsFold) diagnosticsFold.hidden = false;
  diagnosticsEl.hidden = false;
  diagnosticsEl.innerHTML = `
    <div class="diagnostics-head">
      <strong>抓取诊断</strong>
      <span>按阶段区分浏览器到 Gateway、目标站直连和降级抓取，方便快速判断卡点。</span>
    </div>
    ${rows}
    ${warningRows}
  `;
}

async function submitJob(event) {
  event.preventDefault();

  closeCurrentSource();
  state.currentJobId = "";
  state.currentJob = null;
  state.events = [];
  resetProgress();
  renderDiagnostics();
  renderAsyncVisibility();
  updateJobPill("idle");

  const displayTitle = inputs.title.value.trim() || inputs.url.value.trim() || "新闻任务";
  runTitle.textContent = middleEllipsis(displayTitle, 34, 18);
  runTitle.title = displayTitle;
  resultEl.className = "result empty";
  resultEl.textContent = "任务已提交，等待 Worker 在后台推进。";
  setStatus("正在提交任务...");

  try {
    const created = await createJob(buildPayload());
    state.currentJobId = created.job_id;
    state.currentJob = {
      job_id: created.job_id,
      status: created.status || "queued",
      agent_mode: inputs.agentMode.value,
    };

    updateJobPill(state.currentJob.status);
    setProgress(state.currentJob.status);
    renderAsyncVisibility();
    setStatus(`任务 ${middleEllipsis(created.job_id, 22, 10)} 已入队。`);

    subscribe(created.job_id);
    await refreshJob(created.job_id);
  } catch (error) {
    updateJobPill("failed");
    setStatus(error.message, "error");
    resultEl.className = "result empty";
    resultEl.textContent = "提交失败。";
  }
}

function buildPayload() {
  return {
    url: inputs.url.value.trim(),
    title: inputs.title.value.trim(),
    text: inputs.text.value.trim(),
    image_urls: inputs.imageUrls.value
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean),
    style: "skill_contract",
    agent_mode: inputs.agentMode.value,
    client_id: state.clientId,
    enable_rag: inputs.rag.checked,
    enable_reddit: inputs.reddit.checked,
    enable_exact_cache: inputs.cache.checked,
    enable_semantic_cache: inputs.cache.checked,
    generate_images: inputs.generateImages.checked,
  };
}

async function loadRuntimeStatus() {
  if (!runtimeNote) return;

  try {
    const response = await fetch("/api/ops/status");
    const payload = await response.json();
    const config = payload.config || {};
    const worker = payload.worker_runtime || {};
    state.workerRuntime = worker;

    const budget = Number(worker.llm_real_call_budget ?? config.llm_real_call_budget ?? 0);
    const backend = worker.llm_backend || config.llm_backend || "mock";
    const hasKey = String(worker.has_llm_api_key ?? config.has_llm_api_key) === "true" || config.has_llm_api_key === true;
    const imageBackend = worker.image_backend || config.image_backend || "prompt_only";
    const imageBudget = Number(worker.image_real_call_budget ?? config.image_real_call_budget ?? 0);
    const mockStageSleep = Number(worker.mock_stage_sleep_ms || 0);

    const notes = [];
    if (config.llm_backend_valid === false) {
      notes.push(`LLM_BACKEND=${backend} 不是有效后端。`);
    }
    if (backend === "mock" || !hasKey || budget <= 0) {
      notes.push(`当前不会真实调用 LLM: backend=${backend}，key=${hasKey ? "yes" : "no"}，每任务预算=${budget}。`);
    } else {
      notes.push(`LLM 已配置完成: backend=${backend}，每任务最多 ${budget} 次真实调用。`);
    }
    if (imageBackend === "prompt_only") {
      notes.push("图片链路为 prompt_only：勾选图片生成会输出结构化图片 prompt，不调用真实图片模型。");
    } else if (imageBackend === "mock") {
      notes.push("图片链路为 mock：勾选图片生成会输出模拟图片 URL，便于演示完整链路。");
    } else if (imageBudget <= 0) {
      notes.push(`图片后端=${imageBackend}，但预算为 0；勾选后会记录降级 warning 并保留 prompt。`);
    } else {
      notes.push(`图片后端=${imageBackend}，每任务最多 ${imageBudget} 次真实图片调用。`);
    }
    if (mockStageSleep > 0) {
      notes.push(`Mock 慢速演示已开启: 每阶段额外等待 ${mockStageSleep} ms。`);
    }
    runtimeNote.textContent = notes.join(" ");
  } catch (error) {
    runtimeNote.textContent = `无法读取运行时配置: ${error.message}`;
  }
}

async function createJob(payload) {
  const response = await fetch("/api/jobs", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload),
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    throw new Error(body.error || "任务提交失败");
  }
  return body;
}

function subscribe(jobId) {
  closeCurrentSource();
  const source = new EventSource(`/api/jobs/${jobId}/events`);
  state.source = source;

  for (const name of eventNames) {
    source.addEventListener(name, async (event) => {
      const payload = parseJSON(event.data) || {};
      const recorded = recordEvent(payload);
      const status = recorded?.status || payload.status || name;
      state.currentJob = {
        ...(state.currentJob || {}),
        status,
        cache_hit: payload.cache_hit ?? state.currentJob?.cache_hit,
        llm_mode: payload.llm_mode ?? state.currentJob?.llm_mode,
        llm_backend: payload.llm_backend ?? state.currentJob?.llm_backend,
      };

      updateJobPill(status);
      setProgress(status);
      renderAsyncVisibility();
      await refreshJob(jobId);

      if (terminalStatuses.has(status)) {
        closeCurrentSource();
      }
    });
  }

  source.addEventListener("error", () => {
    if (!terminalStatuses.has(state.currentJob?.status)) {
      setStatus("SSE 连接中断，已保留当前状态。", "error");
    }
    closeCurrentSource();
  });
}

function recordEvent(payload) {
  const normalized = {
    ...payload,
    _eventId: payload.id || `${payload.status || "event"}-${payload.timestamp || Date.now()}-${state.events.length}`,
  };
  if (state.events.some((item) => item._eventId === normalized._eventId)) {
    return null;
  }
  state.events.push(normalized);
  state.events.sort((left, right) => {
    const leftTime = Date.parse(left.timestamp || "");
    const rightTime = Date.parse(right.timestamp || "");
    return (Number.isNaN(leftTime) ? 0 : leftTime) - (Number.isNaN(rightTime) ? 0 : rightTime);
  });
  return normalized;
}

async function refreshJob(jobId) {
  try {
    const response = await fetch(`/api/jobs/${jobId}`);
    if (!response.ok) return;
    const job = await response.json();
    state.currentJob = job;
    renderAsyncVisibility();
    renderJob(job);
  } catch {
    // Keep the last known state on transient failures.
  }
}

function renderJob(job) {
  if (!job) {
    resultEl.className = "result empty";
    resultEl.textContent = "提交任务后，结果会显示在这里。";
    return;
  }

  if (!job.output) {
    renderPendingResult(job);
    return;
  }

  const output = parseJSON(job.output) || {};
  const retrieval = parseJSON(job.retrieval) || {};
  const understanding = output.post_understanding || null;
  const redditLearning = output.reddit_learning && typeof output.reddit_learning === "object" ? output.reddit_learning : {};
  const candidates = coerceArray(output.candidate_comments);
  const references = coerceArray(output.reddit_references);
  const examples = coerceArray(retrieval.examples);
  const warnings = uniqueStrings([...coerceArray(output.warnings), ...coerceArray(parseJSON(job.warnings))]);
  const agentTrace = coerceArray(output.agent_trace);
  const memeAssets = coerceArray(output.meme_assets);
  const imageGeneration = output.image_generation && typeof output.image_generation === "object" ? output.image_generation : {};
  const outputSuppressed = Boolean(output.output_suppressed);
  const bestPick = output.best_pick && typeof output.best_pick === "object" ? output.best_pick : null;

  resultEl.className = "result";
  resultEl.innerHTML = `
    <section class="result-stack">
      ${warnings.map((item) => renderWarning(item)).join("")}
      ${
        outputSuppressed
          ? renderSuppressedCard(job)
          : candidates.length
            ? renderCandidateSection(candidates, memeAssets, bestPick)
            : renderEmptyCommentsCard()
      }
      ${renderImageGenerationSection(imageGeneration)}
      ${renderUnderstandingSection(understanding)}
      ${renderReferencesFold(redditLearning, references, examples)}
      ${renderExecutionFold(agentTrace, job, retrieval, output, warnings)}
    </section>
  `;
}

function renderPendingResult(job) {
  resultEl.className = "result";
  resultEl.innerHTML = `
    <section class="result-stack">
      <article class="placeholder-card">
        <p class="eyebrow">Pending</p>
        <h3>任务正在后台推进</h3>
        <p>当前阶段: ${escapeHtml(stageLabel(job.status || "queued"))}</p>
        <p class="muted">首屏摘要会持续更新，完整时间线请展开下方折叠区查看。</p>
      </article>
    </section>
  `;
}

function renderSuppressedCard(job) {
  return `
    <article class="placeholder-card">
      <p class="eyebrow">No Output</p>
      <h3>这次没有直接展示评论结果</h3>
      <p>任务状态: ${escapeHtml(stageLabel(job.status || "completed"))}</p>
      <p class="muted">通常意味着没有拿到真实 API 结果，也没有命中可复用缓存。请展开"执行方式与缓存解释"查看线索。</p>
    </article>
  `;
}

function renderEmptyCommentsCard() {
  return `
    <article class="placeholder-card">
      <p class="eyebrow">Comments</p>
      <h3>还没有可展示的评论草稿</h3>
      <p class="muted">任务已经结束，但当前结果里没有可展示的评论候选。</p>
    </article>
  `;
}

function renderCandidateSection(items, memeAssets, bestPick) {
  return `
    <section class="candidate-section surface-soft">
      <div class="support-head">
        <div>
          <p class="eyebrow">Candidates</p>
          <h3>四种评论候选</h3>
        </div>
        <span class="section-pill">${items.length} 条</span>
      </div>
      <p class="muted">四种风格平权展示。若命中 best_pick，只做推荐标记，不单独放大。</p>
      <div class="candidate-grid">
        ${items.map((item) => renderCandidate(item, memeAssets, bestPick)).join("")}
      </div>
    </section>
  `;
}

function renderCandidate(item, memeAssets, bestPick) {
  const asset = memeAssets.find((entry) => entry.style === item.style);
  const recommended = isRecommendedCandidate(item, bestPick);
  return `
    <article class="candidate-card">
      <div class="result-head">
        <strong>${escapeHtml(item.style || "候选")}</strong>
        ${recommended ? `<span class="pill active">推荐</span>` : ""}
      </div>
      <p class="comment-body">${escapeHtml(item.comment || "")}</p>
      ${
        recommended && bestPick?.reason
          ? `<p class="comment-note">推荐理由：${escapeHtml(bestPick.reason)}</p>`
          : item.why_it_might_trigger_discussion
            ? `<p class="comment-note">${escapeHtml(item.why_it_might_trigger_discussion)}</p>`
            : ""
      }
      ${renderCandidateDetails(item, asset)}
    </article>
  `;
}

function isRecommendedCandidate(item, bestPick) {
  if (!item || !bestPick) return false;
  const styleMatch = item.style && bestPick.style && item.style === bestPick.style;
  const commentMatch = item.comment && bestPick.comment && item.comment === bestPick.comment;
  return Boolean(styleMatch || commentMatch);
}

function renderCandidateDetails(item, asset) {
  return `
    <details>
      <summary>Meme prompt 与补充说明</summary>
      <pre>${escapeHtml(item.meme_prompt || "N/A")}</pre>
      ${asset ? `<p class="muted">图片状态: ${escapeHtml(asset.status || "prompt_only")}</p>` : ""}
    </details>
  `;
}

function renderImageGenerationSection(imageGeneration) {
  const prompts = coerceArray(imageGeneration.prompts);
  const images = coerceArray(imageGeneration.images);
  const warnings = coerceArray(imageGeneration.warnings);
  if (!prompts.length && !images.length && !warnings.length) return "";

  return `
    <section class="support-card">
      <div class="support-head">
        <div>
          <p class="eyebrow">Image Prompt</p>
          <h3>图片链路</h3>
        </div>
        <span class="section-pill">${escapeHtml(imageGeneration.mode || imageGeneration.backend || "prompt_only")}</span>
      </div>
      ${warnings.map((item) => renderWarning(item)).join("")}
      ${
        prompts.length
          ? `<div class="sample-grid">${prompts.map(renderImagePrompt).join("")}</div>`
          : `<p class="muted">没有结构化图片 prompt。</p>`
      }
      ${images.length ? `<div class="image-gallery">${images.map(renderGeneratedImage).join("")}</div>` : ""}
    </section>
  `;
}

function renderImagePrompt(prompt) {
  return `
    <article class="sample-card">
      <strong>${escapeHtml(prompt.style || prompt.type || "meme")}</strong>
      <p>${escapeHtml(prompt.prompt || "")}</p>
      <p class="muted">negative: ${escapeHtml(prompt.negative_prompt || "")}</p>
      <p class="muted">${escapeHtml(prompt.reason || "")}</p>
    </article>
  `;
}

function renderGeneratedImage(image) {
  const url = String(image.url || "");
  const canPreview = /^https?:\/\//.test(url) || url.startsWith("data:image/");
  return `
    <article class="sample-card image-card">
      ${canPreview ? `<img src="${escapeHtml(url)}" alt="generated image" loading="lazy" />` : ""}
      <p class="muted">provider=${escapeHtml(image.provider || "n/a")} · prompt_id=${escapeHtml(image.prompt_id || "n/a")}</p>
      <code class="url-text">${escapeHtml(middleEllipsis(url, 42, 20))}</code>
    </article>
  `;
}

function renderUnderstandingSection(understanding) {
  return `
    <section class="support-card">
      <div class="support-head">
        <div>
          <p class="eyebrow">Understanding</p>
          <h3>帖子理解</h3>
        </div>
      </div>
      ${
        understanding
          ? `
            <p class="hero-text">${escapeHtml(understanding.summary || "")}</p>
            ${renderPills(coerceArray(understanding.hook_points))}
            <div class="understanding-grid">
              ${renderList("笑点 / 梗点", coerceArray(understanding.joke_points))}
              ${renderList("潜在争议", coerceArray(understanding.controversy_points))}
              ${renderList("图片理解", coerceArray(understanding.image_observations))}
            </div>
          `
          : `<p class="muted">暂时还没有帖子理解结果。</p>`
      }
    </section>
  `;
}

function renderReferencesFold(redditLearning, references, examples) {
  const patterns = coerceArray(redditLearning.patterns).filter((item) => item && item.usable_for_current_article !== false);
  const usefulExamples = examples.filter((item) => item.usable_for_current_article !== false && Number(item.score || 0) >= 0.2);
  const hiddenExampleCount = Math.max(0, examples.length - usefulExamples.length);
  return `
    <details class="detail-fold">
      <summary>参考样本与引用</summary>
      <div class="support-grid" style="margin-top: 14px;">
        <section class="support-card">
          <div class="support-head">
            <div>
              <p class="eyebrow">Reddit Patterns</p>
              <h3>互动套路总结</h3>
            </div>
          </div>
          ${
            patterns.length
              ? `<div class="sample-grid">${patterns.slice(0, 3).map(renderRedditPattern).join("")}</div>`
              : `<p class="muted">没有可迁移的 Reddit 互动套路，可能是样本相关性不足或任务走了降级路径。</p>`
          }
        </section>
        <section class="support-card">
          <div class="support-head">
            <div>
              <p class="eyebrow">Reddit</p>
              <h3>公开参考样本</h3>
            </div>
          </div>
          ${
            references.length
              ? `<div class="sample-grid">${references.map(renderReference).join("")}</div>`
              : `<p class="muted">没有 Reddit 样本，可能是开关关闭、网络失败或任务走了降级路径。</p>`
          }
        </section>
        <section class="support-card">
          <div class="support-head">
            <div>
              <p class="eyebrow">Local RAG</p>
              <h3>本地样本</h3>
            </div>
          </div>
          ${
            usefulExamples.length
              ? `<div class="sample-grid">${usefulExamples.map(renderExample).join("")}</div>${hiddenExampleCount ? `<p class="muted">已隐藏 ${hiddenExampleCount} 条低相关本地样本，避免误导最终生成。</p>` : ""}`
              : `<p class="muted">${examples.length ? "本地/Chroma 样本和当前新闻主题不适配，已跳过，不会交给评论 Agent。" : "没有命中高相关本地样本。"}</p>`
          }
        </section>
      </div>
    </details>
  `;
}

function renderRedditPattern(pattern) {
  return `
    <article class="sample-card">
      <strong>${escapeHtml(pattern.name || "互动机制")}</strong>
      <p>${escapeHtml(pattern.mechanism || "")}</p>
      <p class="muted">${escapeHtml(pattern.why_it_works || "")}</p>
      ${pattern.rewrite_hint ? `<p class="muted">改写提示: ${escapeHtml(pattern.rewrite_hint)}</p>` : ""}
      ${pattern.risk ? `<p class="warning">风险: ${escapeHtml(pattern.risk)}</p>` : ""}
    </article>
  `;
}

function renderExecutionFold(agentTrace, job, retrieval, output, warnings) {
  return `
    <details class="detail-fold">
      <summary>执行方式与缓存解释</summary>
      <div class="trace-grid" style="margin-top: 14px;">
        ${renderAgentTrace(agentTrace, job)}
      </div>
      <div class="support-grid" style="margin-top: 14px;">
        ${renderCacheCard(job, retrieval, output)}
        ${renderRunSignalsCard(job, warnings)}
      </div>
    </details>
  `;
}

function renderAgentTrace(trace, job) {
  if (!trace.length) {
    return `
      <article class="trace-card">
        <h4>Agent Trace</h4>
        <p>模式: ${escapeHtml(job.agent_mode || "mock")}</p>
        <p class="muted">当前任务没有更细的 agent trace，通常意味着它走了更轻的 mock 或降级路径。</p>
      </article>
    `;
  }

  return trace
    .map(
      (item) => `
        <article class="trace-card">
          <h4>${escapeHtml(item.agent || "agent")}</h4>
          <p>${escapeHtml(item.mode || "mock")} · ${escapeHtml(item.provider || "mock")}</p>
          ${item.fallback_reason ? `<p class="muted" title="${escapeHtml(item.fallback_reason)}">${escapeHtml(compactDiagnosticText(item.fallback_reason))}</p>` : `<p class="muted">本阶段未记录 fallback 原因。</p>`}
        </article>
      `,
    )
    .join("");
}

function renderCacheCard(job, retrieval, output) {
  const cacheHit = valueOr(job.cache_hit, retrieval.cache_hit, output.cache_hit, "n/a");
  const reuseMode = valueOr(job.semantic_cache_reuse_mode, retrieval.semantic_cache_reuse_mode, output.semantic_cache_reuse_mode, "n/a");
  const reuseReason = valueOr(
    job.semantic_cache_reuse_reason,
    retrieval.semantic_cache_reuse_reason,
    output.semantic_cache_reuse_reason,
    "没有提供解释",
  );
  const similarity = valueOr(job.semantic_cache_similarity, retrieval.semantic_cache_similarity, output.semantic_cache_similarity);
  const overlap = valueOr(job.semantic_cache_topic_overlap, retrieval.semantic_cache_topic_overlap, output.semantic_cache_topic_overlap);

  return `
    <article class="support-card">
      <div class="support-head">
        <div>
          <p class="eyebrow">Cache</p>
          <h3>缓存解释</h3>
        </div>
      </div>
      <div class="pill-row">
        <span class="pill muted">cache_hit=${escapeHtml(cacheHit)}</span>
        <span class="pill muted">reuse_mode=${escapeHtml(String(reuseMode))}</span>
      </div>
      <p class="muted">${escapeHtml(String(reuseReason))}</p>
      ${
        similarity != null || overlap != null
          ? `<p class="muted">similarity=${escapeHtml(formatNumber(similarity))} · topic_overlap=${escapeHtml(formatNumber(overlap))}</p>`
          : ""
      }
    </article>
  `;
}

function renderRunSignalsCard(job, warnings) {
  const llmMode = valueOr(job.llm_mode, job.agent_mode, "n/a");
  const backend = valueOr(job.llm_requested_backend, job.llm_backend, "n/a");
  const latency = Number(job.latency_ms || 0);

  return `
    <article class="support-card">
      <div class="support-head">
        <div>
          <p class="eyebrow">Run Signals</p>
          <h3>任务信号</h3>
        </div>
      </div>
      <div class="pill-row">
        <span class="pill muted">status=${escapeHtml(job.status || "queued")}</span>
        <span class="pill muted">llm_mode=${escapeHtml(String(llmMode))}</span>
        <span class="pill muted">backend=${escapeHtml(String(backend))}</span>
      </div>
      <p class="muted">${latency > 0 ? `总耗时 ${latency} ms。` : "总耗时暂未写回。"}${warnings.length ? ` 当前附带 ${warnings.length} 条 warning。` : ""}</p>
    </article>
  `;
}

function renderReference(reference) {
  const comments = coerceArray(reference.comments);
  const link = reference.permalink
    ? `<a class="url-text" href="${escapeHtml(reference.permalink)}" target="_blank" rel="noreferrer" title="${escapeHtml(reference.permalink)}">来源 · score ${escapeHtml(reference.score ?? "n/a")} · ${escapeHtml(middleEllipsis(reference.permalink, 24, 14))}</a>`
    : "";
  return `
    <article class="sample-card">
      <strong>${escapeHtml(reference.subreddit || "reddit")} · ${escapeHtml(reference.title || "")}</strong>
      ${link}
      ${comments.map((comment) => `<blockquote class="truncate-multiline" title="${escapeHtml(comment.body || "")}">${escapeHtml(comment.body || "")}</blockquote>`).join("")}
    </article>
  `;
}

function renderExample(example) {
  const display = buildRagExampleDisplay(example);
  const tags = coerceArray(display.tags);
  const link = display.linkUrl
    ? `<a class="url-text" href="${escapeHtml(display.linkUrl)}" target="_blank" rel="noreferrer" title="${escapeHtml(display.linkUrl)}">${escapeHtml(display.linkLabel || "来源链接")} · ${escapeHtml(middleEllipsis(display.linkUrl, 28, 16))}</a>`
    : "";
  return `
    <article class="sample-card">
      <strong>${escapeHtml(display.title)}</strong>
      ${link}
      <p>${escapeHtml(display.body)}</p>
      ${display.rewriteHint ? `<p class="muted">改写提示: ${escapeHtml(display.rewriteHint)}</p>` : ""}
      ${display.risk ? `<p class="warning">风险: ${escapeHtml(display.risk)}</p>` : ""}
      <p class="muted">${escapeHtml(display.sourceLine)}</p>
      <p class="muted">${escapeHtml(display.topicLine)}</p>
      <p class="muted">${escapeHtml(display.relevanceLine)}</p>
      ${tags.length ? `<p class="muted">tags: ${escapeHtml(tags.join(", "))}</p>` : ""}
    </article>
  `;
}

function renderList(title, items) {
  if (!items.length) {
    return `
      <div class="text-list">
        <strong>${escapeHtml(title)}</strong>
        <p class="muted">暂无内容。</p>
      </div>
    `;
  }

  return `
    <div class="text-list">
      <strong>${escapeHtml(title)}</strong>
      <ul>${items.map((item) => `<li>${escapeHtml(item)}</li>`).join("")}</ul>
    </div>
  `;
}

function renderPills(items) {
  if (!items.length) return "";
  return `<div class="pill-row">${items.map((item) => `<span class="pill muted">${escapeHtml(item)}</span>`).join("")}</div>`;
}

function renderAsyncVisibility() {
  const latestEvent = state.events.at(-1);
  const jobStatus = state.currentJob?.status || "";
  const latestStatus = terminalStatuses.has(jobStatus) ? jobStatus : latestEvent?.status || jobStatus || "idle";
  const totalDuration = computeTotalDuration(state.events, state.currentJob);
  const mockSlow = Number(state.workerRuntime.mock_stage_sleep_ms || 0);

  asyncSummaryEl.innerHTML = `
    ${renderAsyncCard("当前阶段", stageLabel(latestStatus))}
    ${renderAsyncCard("总耗时", totalDuration ? `${totalDuration} ms` : "n/a")}
    ${renderAsyncCard("SSE 事件数", String(state.events.length))}
    ${renderAsyncCard("缓存", String(valueOr(state.currentJob?.cache_hit, latestEvent?.cache_hit, "n/a")))}
    ${renderAsyncCard("LLM 模式", String(valueOr(state.currentJob?.llm_mode, state.currentJob?.agent_mode, "n/a")))}
    ${renderAsyncCard("Mock 慢速演示", mockSlow > 0 ? `${mockSlow} ms / 阶段` : "off")}
  `;

  updateJobPill(latestStatus);

  if (!state.events.length) {
    asyncTimelineEl.className = "timeline empty-timeline";
    asyncTimelineEl.textContent = state.currentJob
      ? `任务当前状态: ${stageLabel(state.currentJob.status || "queued")}。等待更多 SSE 事件...`
      : "提交任务后，这里会按时间线展示 Worker 如何异步推进。";
    return;
  }

  const latestId = latestEvent?._eventId;
  asyncTimelineEl.className = "timeline";
  asyncTimelineEl.innerHTML = state.events
    .map((item, index) => renderTimelineEvent(item, state.events[index + 1], item._eventId === latestId))
    .join("");
}

function renderAsyncCard(label, value) {
  return `
    <article class="async-card">
      <span>${escapeHtml(label)}</span>
      <strong>${escapeHtml(value)}</strong>
    </article>
  `;
}

function renderTimelineEvent(event, nextEvent, isCurrent) {
  const meta = stageMeta[event.status] || { label: event.status || "event", detail: "" };
  const duration = eventDurationMs(event, nextEvent);
  const durationLabel = duration ? `${duration} ms` : terminalStatuses.has(event.status) ? "已结束" : "进行中";
  const tags = buildEventTags(event);
  return `
    <article class="timeline-item ${isCurrent ? "current" : ""}">
      <div class="timeline-head">
        <div>
          <strong>${escapeHtml(meta.label)}</strong>
          <span>${escapeHtml(meta.detail)}</span>
        </div>
        <div class="timeline-side">
          <time>${escapeHtml(formatTimestamp(event.timestamp))}</time>
          <em>${escapeHtml(durationLabel)}</em>
        </div>
      </div>
      ${tags ? `<div class="timeline-tags">${tags}</div>` : ""}
      <details class="event-fold">
        <summary>事件 JSON</summary>
        <pre class="event-json">${escapeHtml(JSON.stringify(compactTimelineEvent(event), null, 2))}</pre>
      </details>
    </article>
  `;
}

function buildEventTags(event) {
  const keys = ["source", "cache_hit", "retrieval_backend", "llm_backend", "llm_mode", "image_backend", "agent", "retry_count", "reddit_count", "semantic_cache_reuse_mode"];
  const tags = [];
  for (const key of keys) {
    const value = event[key];
    if (value == null || value === "" || value === "0" || value === "miss") continue;
    const fullValue = String(value);
    tags.push(`<span title="${escapeHtml(`${key}=${fullValue}`)}">${escapeHtml(key)}=${escapeHtml(middleEllipsis(fullValue, 24, 12))}</span>`);
  }
  if (!tags.length && event.cache_hit === "miss") {
    tags.push("<span>cache=miss</span>");
  }
  return tags.join("");
}

function renderWarning(item) {
  return `<p class="warning" title="${escapeHtml(item)}">${escapeHtml(compactDiagnosticText(item))}</p>`;
}

function stageLabel(status) {
  return (stageMeta[status] || { label: status || "unknown" }).label;
}

function eventDurationMs(event, nextEvent) {
  const start = Date.parse(event?.timestamp || "");
  const end = Date.parse(nextEvent?.timestamp || "");
  if (Number.isNaN(start) || Number.isNaN(end)) return 0;
  return Math.max(0, end - start);
}

function computeTotalDuration(events, job) {
  if (events.length >= 2) {
    const first = Date.parse(events[0].timestamp || "");
    const last = Date.parse(events.at(-1).timestamp || "");
    if (!Number.isNaN(first) && !Number.isNaN(last) && last >= first) {
      return last - first;
    }
  }
  const latency = Number(job?.latency_ms || 0);
  return Number.isFinite(latency) && latency > 0 ? latency : 0;
}

function formatTimestamp(value) {
  const date = new Date(value || "");
  if (Number.isNaN(date.getTime())) return value || "n/a";
  return date.toLocaleString("zh-CN", { hour12: false });
}

function updateJobPill(status) {
  jobPill.textContent = status || "idle";
  jobPill.className = "pill";
  if (!status || status === "idle") {
    jobPill.classList.add("muted");
    return;
  }
  if (status === "failed" || status === "dead_lettered") {
    jobPill.classList.add("failed");
    return;
  }
  jobPill.classList.add("active");
}

function setProgress(status) {
  const active = progressOrder.indexOf(status);
  for (const [index, item] of progressItems.entries()) {
    item.classList.toggle("done", active >= 0 && index <= active);
  }
  if (status === "failed" || status === "dead_lettered") {
    for (const item of progressItems) {
      item.classList.add("done");
    }
  }
}

function resetProgress() {
  for (const item of progressItems) {
    item.classList.remove("done");
  }
}

function setStatus(message, type = "info") {
  statusLine.textContent = message;
  statusLine.dataset.type = type;
}

function closeCurrentSource() {
  if (state.source) {
    state.source.close();
    state.source = null;
  }
}

function parseJSON(text) {
  if (!text || typeof text !== "string") return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function coerceArray(value) {
  return Array.isArray(value) ? value : [];
}

function middleEllipsis(value, head = 36, tail = 18) {
  const text = String(value || "");
  if (!text || text.length <= head + tail + 3) return text;
  return `${text.slice(0, head)}...${text.slice(-tail)}`;
}

function compactTimelineEvent(event) {
  const { _eventId, ...rest } = event || {};
  return rest;
}

function uniqueStrings(items) {
  return [...new Set(items.filter((item) => typeof item === "string" && item.trim()))];
}

function valueOr(...values) {
  for (const value of values) {
    if (value != null && value !== "") return value;
  }
  return null;
}

function formatNumber(value) {
  const number = Number(value);
  if (!Number.isFinite(number)) return "n/a";
  return number.toFixed(number >= 1 ? 2 : 3);
}

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}
