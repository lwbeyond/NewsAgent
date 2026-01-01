import { compactDiagnosticText } from "./text-format.js";

const state = {
  jobs: [],
  activeJobId: "",
  source: null,
  activeEvents: [],
  workerRuntime: {},
};

const terminalStatuses = new Set(["completed", "failed", "dead_lettered"]);
const eventNames = [
  "queued",
  "running",
  "understanding",
  "retrieving",
  "reddit_searching",
  "generating",
  "agent_started",
  "tool_called",
  "agent_completed",
  "agent_failed",
  "handoff",
  "retrying",
  "completed",
  "failed",
  "dead_lettered",
];
const stageLabelMap = {
  queued: "Gateway 已入队",
  running: "Worker 已认领",
  understanding: "帖子理解",
  retrieving: "样本检索",
  reddit_searching: "Reddit 学习",
  generating: "评论生成",
  agent_started: "Agent 开始",
  tool_called: "工具调用",
  agent_completed: "Agent 完成",
  agent_failed: "Agent 失败",
  handoff: "Agent 交接",
  retrying: "等待重试",
  completed: "任务完成",
  failed: "任务失败",
  dead_lettered: "进入死信",
};
const stageDetailMap = {
  queued: "Gateway 已将任务写入 Redis Stream。",
  running: "Worker 已认领任务，开始异步处理。",
  understanding: "understanding_agent 提炼摘要、hook 和争议点。",
  retrieving: "本地 RAG 与缓存近邻正在提供参考信号。",
  reddit_searching: "Reddit 公共样本检索中，失败会走降级路径。",
  generating: "commentary_agent 正在合成评论候选。",
  agent_started: "Worker 发出了 Agent 级别的开始事件。",
  tool_called: "Agent 调用了本地工具或外部依赖。",
  agent_completed: "Agent I/O 合约摘要已写入任务事件流。",
  agent_failed: "Agent 级别步骤失败，任务可能继续降级或进入重试。",
  handoff: "Pipeline 上下文从一个 Agent 边界交给下一个边界。",
  retrying: "本次处理失败，任务已重新排队。",
  completed: "最终输出已写回 Redis。",
  failed: "任务进入失败终态。",
  dead_lettered: "超过最大重试次数，进入 dead-letter。",
};

const el = {
  gateway: document.querySelector("#gateway-status"),
  redis: document.querySelector("#redis-status"),
  worker: document.querySelector("#worker-status"),
  deadLetter: document.querySelector("#dead-letter"),
  heartbeat: document.querySelector("#worker-heartbeat"),
  config: document.querySelector("#config-grid"),
  evaluation: document.querySelector("#evaluation-grid"),
  recentActivity: document.querySelector("#recent-activity"),
  jobList: document.querySelector("#job-list"),
  jobCount: document.querySelector("#job-count"),
  detail: document.querySelector("#detail"),
  detailStatus: document.querySelector("#detail-status"),
  detailTimeline: document.querySelector("#detail-timeline"),
  eventFeed: document.querySelector("#event-feed"),
  template: document.querySelector("#job-template"),
  requeue: document.querySelector("#requeue-job"),
  clearRecent: document.querySelector("#clear-recent"),
  clearSemantic: document.querySelector("#clear-semantic"),
  runtimeForm: document.querySelector("#runtime-form"),
  runtimeStatus: document.querySelector("#runtime-status"),
  resetRuntime: document.querySelector("#reset-runtime"),
};

document.querySelector("#refresh")?.addEventListener("click", refreshAll);
el.requeue?.addEventListener("click", requeueActiveJob);
el.clearRecent?.addEventListener("click", clearRecentJobs);
el.clearSemantic?.addEventListener("click", clearSemanticCache);
el.runtimeForm?.addEventListener("submit", saveRuntimeConfig);
el.resetRuntime?.addEventListener("click", resetRuntimeConfig);

await refreshAll();
window.setInterval(refreshAll, 8000);

async function refreshAll() {
  await Promise.all([refreshStatus(), refreshRuntimeConfig(), refreshEvaluation(), refreshJobs()]);
}

async function refreshStatus() {
  try {
    const response = await fetch("/api/ops/status");
    const payload = await response.json();
    state.workerRuntime = payload.worker_runtime || {};
    renderStatus(payload);
  } catch (error) {
    el.gateway.textContent = "offline";
    el.config.innerHTML = `<div class="empty">${escapeHtml(error.message)}</div>`;
  }
}

function renderStatus(payload) {
  const config = payload.config || {};
  const runtime = payload.worker_runtime || {};
  const streams = payload.streams || {};
  const worker = payload.worker_group || {};

  el.gateway.textContent = payload.gateway?.status || "unknown";
  el.redis.textContent = payload.redis?.status || "unknown";
  el.worker.textContent = worker.status || (worker.name ? "ready" : "not_ready");
  el.deadLetter.textContent = String(streams.dead_letter_length ?? 0);
  el.heartbeat.textContent = formatHeartbeat(runtime.updated_at);

  const rows = [
    ["端口 Port", payload.gateway?.port],
    ["Redis 地址", config.redis_addr],
    ["任务流 Job Stream", config.job_stream],
    ["消费组 Group", config.job_group],
    ["Pending", worker.pending ?? "n/a"],
    ["Lag", worker.lag ?? "n/a"],
    ["Worker Consumer", runtime.consumer || "n/a"],
    ["Worker 最近上报", runtime.updated_at || "n/a"],
    ["Mock 慢速演示", runtime.mock_stage_sleep_ms ? `${runtime.mock_stage_sleep_ms} ms / 阶段` : "off"],
    ["LLM 配置", `${config.llm_backend || "mock"} / budget ${config.llm_real_call_budget || "0"}`],
    ["Worker 实际 LLM", `${runtime.llm_backend || "not_reported"} / budget ${runtime.llm_real_call_budget || "n/a"}`],
    ["图片生成", `${runtime.image_backend || config.image_backend || "prompt_only"} / budget ${runtime.image_real_call_budget || config.image_real_call_budget || "0"}`],
    ["语义索引", payload.cache?.semantic_index_size ?? 0],
    ["任务流长度", streams.job_stream_length ?? 0],
    ["Dead Letter 长度", streams.dead_letter_length ?? 0],
  ];

  el.config.innerHTML = rows.map(([key, value]) => kv(key, value)).join("");
}

async function refreshEvaluation() {
  try {
    const response = await fetch("/api/ops/evaluation?limit=50");
    const payload = await response.json();
    renderEvaluation(payload);
  } catch (error) {
    el.evaluation.innerHTML = `<div class="empty">${escapeHtml(error.message)}</div>`;
  }
}

async function refreshRuntimeConfig() {
  if (el.runtimeForm?.contains(document.activeElement)) return;
  try {
    const response = await fetch("/api/ops/runtime-config");
    const payload = await response.json();
    renderRuntimeForm(payload.overrides || {});
  } catch (error) {
    el.runtimeStatus.textContent = `运行覆盖读取失败: ${error.message}`;
  }
}

function renderRuntimeForm(overrides) {
  const defaults = {
    llm_backend: "siliconflow",
    llm_model: "Pro/zai-org/GLM-4.7",
    llm_real_call_budget: "3",
    llm_timeout_ms: "180000",
    llm_max_tokens: "1024",
    llm_temperature: "0.7",
    reddit_search_enabled: "true",
    rag_min_score: "0.08",
    semantic_cache_threshold: "0.88",
    image_backend: "prompt_only",
    image_real_call_budget: "0",
  };

  for (const [key, fallback] of Object.entries(defaults)) {
    const field = el.runtimeForm.elements[key];
    if (field) field.value = overrides[key] || fallback;
  }

  el.runtimeStatus.textContent = overrides.updated_at
    ? `当前 Redis 覆盖已启用，更新时间: ${overrides.updated_at}`
    : "当前使用 .env 默认值；保存后会影响后续新任务。";
}

async function saveRuntimeConfig(event) {
  event.preventDefault();
  const data = Object.fromEntries(new FormData(el.runtimeForm).entries());
  el.runtimeStatus.textContent = "正在保存运行覆盖...";
  try {
    const response = await fetch("/api/ops/runtime-config", {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(data),
    });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(payload.error || "runtime config save failed");
    renderRuntimeForm(payload.overrides || {});
    await refreshStatus();
  } catch (error) {
    el.runtimeStatus.textContent = `保存失败: ${error.message}`;
  }
}

async function resetRuntimeConfig() {
  el.runtimeStatus.textContent = "正在恢复 .env 默认值...";
  try {
    const response = await fetch("/api/ops/runtime-config", { method: "DELETE" });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(payload.error || "runtime config reset failed");
    renderRuntimeForm({});
    await Promise.all([refreshStatus(), refreshEvaluation(), refreshJobs()]);
  } catch (error) {
    el.runtimeStatus.textContent = `恢复失败: ${error.message}`;
  }
}

function renderEvaluation(payload) {
  const rows = [
    ["样本数", payload.sample_size],
    ["平均耗时", `${payload.avg_latency_ms || 0} ms`],
    ["状态", compactMap(payload.status_counts)],
    ["缓存", compactMap(payload.cache_counts)],
    ["LLM 模式", compactMap(payload.llm_mode_counts)],
    ["Claim Worker", compactMap(payload.worker_counts)],
    ["客户端", compactMap(payload.client_counts)],
  ];
  el.evaluation.innerHTML = rows.map(([key, value]) => kv(key, value)).join("");
}

function compactMap(value) {
  if (!value || typeof value !== "object") return "n/a";
  return Object.entries(value)
    .map(([key, count]) => `${key}:${count}`)
    .join(" · ");
}

async function refreshJobs() {
  try {
    const response = await fetch("/api/jobs?limit=40");
    const payload = await response.json();
    state.jobs = Array.isArray(payload.jobs) ? payload.jobs : [];
    renderJobs();
    renderRecentActivity();
    if (state.activeJobId) {
      const job = state.jobs.find((item) => item.job_id === state.activeJobId);
      if (job) renderDetail(job);
    }
  } catch (error) {
    el.jobList.innerHTML = `<div class="empty">${escapeHtml(error.message)}</div>`;
  }
}

function renderRecentActivity() {
  const jobs = [...state.jobs]
    .sort((left, right) => Date.parse(right.updated_at || "") - Date.parse(left.updated_at || ""))
    .slice(0, 8);

  if (!jobs.length) {
    el.recentActivity.innerHTML = '<div class="empty">暂无最近异步活动。</div>';
    return;
  }

  el.recentActivity.innerHTML = jobs
    .map(
      (job) => `
        <article class="activity-item">
          <strong>${escapeHtml(job.article_title || job.title || job.url || "(untitled)")}</strong>
          <span>${escapeHtml(stageLabel(job.status || "unknown"))}</span>
          <em>${escapeHtml(formatTimestamp(job.updated_at || job.created_at || ""))}</em>
        </article>
      `,
    )
    .join("");
}

async function clearRecentJobs() {
  el.clearRecent.disabled = true;
  try {
    const response = await fetch("/api/ops/recent-jobs", { method: "DELETE" });
    if (!response.ok) {
      const payload = await response.json().catch(() => ({}));
      throw new Error(payload.error || "failed to clear recent jobs");
    }
    state.jobs = [];
    state.activeJobId = "";
    state.activeEvents = [];
    closeSource();
    renderJobs();
    renderRecentActivity();
    renderDetailTimeline();
    el.eventFeed.innerHTML = "";
    el.detail.className = "empty";
    el.detail.textContent = "最近任务列表已清空。历史 job hash 仍在 Redis 中，后续可按 job_id 查询。";
    el.detailStatus.textContent = "idle";
    el.detailStatus.className = "pill muted";
    await refreshEvaluation();
  } catch (error) {
    el.jobList.innerHTML = `<div class="empty">${escapeHtml(error.message)}</div>`;
  } finally {
    el.clearRecent.disabled = false;
  }
}

async function clearSemanticCache() {
  el.clearSemantic.disabled = true;
  try {
    const response = await fetch("/api/ops/semantic-cache", { method: "DELETE" });
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) throw new Error(payload.error || "failed to clear semantic cache");
    await refreshStatus();
    el.eventFeed.innerHTML = `<article class="event"><strong>semantic_cache_cleared</strong><code>${escapeHtml(JSON.stringify(payload))}</code></article>`;
  } catch (error) {
    el.eventFeed.innerHTML = `<article class="event"><strong>clear_failed</strong><code>${escapeHtml(error.message)}</code></article>`;
  } finally {
    el.clearSemantic.disabled = false;
  }
}

function renderJobs() {
  el.jobCount.textContent = String(state.jobs.length);
  if (!state.jobs.length) {
    el.jobList.innerHTML = '<div class="empty">暂无 recent jobs 列表任务。</div>';
    return;
  }

  el.jobList.innerHTML = "";
  for (const job of state.jobs) {
    const node = el.template.content.firstElementChild.cloneNode(true);
    node.classList.toggle("active", job.job_id === state.activeJobId);
    node.querySelector("strong").textContent = job.article_title || job.title || job.url || "(untitled)";
    node.querySelector("span").textContent = job.job_id;
    node.querySelector("em").textContent = `${job.status || "unknown"} · ${job.claimed_by || "unclaimed"} · ${job.cache_hit || "cache n/a"} · ${formatAge(job.updated_at || job.created_at || "")}`;
    node.addEventListener("click", () => selectJob(job.job_id));
    el.jobList.appendChild(node);
  }
}

async function selectJob(jobId) {
  state.activeJobId = jobId;
  state.activeEvents = [];
  closeSource();
  el.eventFeed.innerHTML = "";
  renderDetailTimeline();
  const job = await fetchJob(jobId);
  renderDetail(job);
  renderJobs();
  subscribe(jobId);
}

async function fetchJob(jobId) {
  const response = await fetch(`/api/jobs/${jobId}`);
  if (!response.ok) throw new Error(`failed to load ${jobId}`);
  return response.json();
}

function subscribe(jobId) {
  const source = new EventSource(`/api/jobs/${jobId}/events`);
  state.source = source;

  for (const name of eventNames) {
    source.addEventListener(name, async (event) => {
      const payload = JSON.parse(event.data);
      recordEvent(payload);
      pushEvent(payload);
      renderDetailTimeline();
      const job = await fetchJob(jobId);
      renderDetail(job);
      if (terminalStatuses.has(payload.status)) closeSource();
    });
  }

  source.addEventListener("error", closeSource);
}

function recordEvent(payload) {
  const normalized = {
    ...payload,
    _eventId: payload.id || `${payload.status || "event"}-${payload.timestamp || Date.now()}-${state.activeEvents.length}`,
  };
  if (state.activeEvents.some((item) => item._eventId === normalized._eventId)) return;
  state.activeEvents.push(normalized);
  state.activeEvents.sort((left, right) => Date.parse(left.timestamp || "") - Date.parse(right.timestamp || ""));
}

function renderDetail(job) {
  el.detailStatus.textContent = job.status || "unknown";
  el.detailStatus.className = `pill ${statusKind(job.status)}`;
  el.requeue.disabled = !job.job_id;

  const output = parseJSON(job.output) || {};
  const candidates = Array.isArray(output.candidate_comments) ? output.candidate_comments : [];
  const warnings = Array.isArray(output.warnings) ? output.warnings : [];
  const trace = Array.isArray(output.agent_trace) ? output.agent_trace : parseJSON(job.agent_trace) || [];

  el.detail.className = "detail";
  el.detail.innerHTML = `
    <div class="kv-grid">
      ${kv("Job ID", job.job_id)}
      ${kv("状态", job.status)}
      ${kv("标题", job.article_title || job.title || "n/a")}
      ${kv("客户端", job.client_id || "anonymous")}
      ${kv("Claimed By", job.claimed_by || "n/a")}
      ${kv("Agent 模式", job.agent_mode || "mock")}
      ${kv("缓存", job.cache_hit || "n/a")}
      ${kv("LLM", `${job.llm_requested_backend || "mock"} / ${job.llm_mode || "n/a"}`)}
      ${kv("Reddit", job.reddit_count || "0")}
      ${kv("耗时", job.latency_ms ? `${job.latency_ms} ms` : "n/a")}
      ${kv("重试", job.retry_count || "0")}
      ${kv("语义缓存复用", job.semantic_cache_reuse_mode || "n/a")}
      ${kv("Topic Overlap", job.semantic_cache_topic_overlap || "n/a")}
    </div>
    <section>
      <h3>Agent Trace</h3>
      ${renderAgentTrace(trace)}
    </section>
    <section>
      <h3>输出摘要</h3>
      ${
        output.output_suppressed
          ? '<p class="muted">未展示评论：没有 API 成功结果，也没有命中 Redis 缓存。</p>'
          : candidates.length
            ? candidates.map((item) => `<p class="comment">${escapeHtml(item.comment || "")}</p>`).join("")
            : '<p class="muted">暂无输出。</p>'
      }
    </section>
    ${warnings.length ? `<section><h3>Warnings</h3>${warnings.map((item) => renderWarning(item)).join("")}</section>` : ""}
  `;
}

function renderAgentTrace(trace) {
  if (!trace.length) return '<p class="muted">暂无 trace。</p>';
  return `<div class="trace-grid">${trace.map(renderTraceCard).join("")}</div>`;
}

function renderTraceCard(item) {
  const warnings = Array.isArray(item.warnings) ? item.warnings : parseJSON(item.warnings) || [];
  const llmUsage = item.llm_usage && typeof item.llm_usage === "object" ? item.llm_usage : parseJSON(item.llm_usage) || {};
  return `
    <article class="trace-card">
      <div class="trace-card-head">
        <strong>${escapeHtml(item.agent || "agent")}</strong>
        <span>${escapeHtml(item.status || "ok")}</span>
      </div>
      <div class="trace-meta">
        <span>mode=${escapeHtml(item.mode || "mock")}</span>
        <span>provider=${escapeHtml(item.provider || llmUsage.backend || "mock")}</span>
        <span>latency=${escapeHtml(item.latency_ms ?? 0)} ms</span>
        <span>confidence=${escapeHtml(item.confidence ?? "n/a")}</span>
      </div>
      ${item.input_summary ? `<p>${escapeHtml(item.input_summary)}</p>` : ""}
      ${item.output_summary ? `<p>${escapeHtml(item.output_summary)}</p>` : ""}
      ${item.fallback_reason ? `<p class="muted" title="${escapeHtml(item.fallback_reason)}">fallback=${escapeHtml(compactDiagnosticText(item.fallback_reason))}</p>` : ""}
      ${warnings.length ? `<div class="trace-warnings">${warnings.map((warning) => `<span title="${escapeHtml(warning)}">${escapeHtml(compactDiagnosticText(warning, { head: 72, tail: 36 }))}</span>`).join("")}</div>` : ""}
    </article>
  `;
}

function renderDetailTimeline() {
  if (!state.activeEvents.length) {
    el.detailTimeline.className = "timeline empty-timeline";
    el.detailTimeline.textContent = state.activeJobId ? "等待该任务的 SSE 事件..." : "选择任务后，这里会按事件时间线展示异步推进。";
    return;
  }

  el.detailTimeline.className = "timeline";
  el.detailTimeline.innerHTML = state.activeEvents
    .map((event, index) => {
      const nextEvent = state.activeEvents[index + 1];
      const duration = eventDurationMs(event, nextEvent);
      return `
        <article class="timeline-item ${index === state.activeEvents.length - 1 ? "current" : ""}">
          <div class="timeline-head">
            <div>
              <strong>${escapeHtml(stageLabel(event.status || "event"))}</strong>
              <span>${escapeHtml(stageDetailMap[event.status] || "")}</span>
            </div>
            <div class="timeline-side">
              <time>${escapeHtml(formatTimestamp(event.timestamp))}</time>
              <em>${duration ? `${duration} ms` : "进行中"}</em>
            </div>
          </div>
          <div class="timeline-tags">${buildEventTags(event)}</div>
        </article>
      `;
    })
    .join("");
}

async function requeueActiveJob() {
  if (!state.activeJobId) return;
  el.requeue.disabled = true;
  try {
    const response = await fetch(`/api/jobs/${state.activeJobId}/requeue`, { method: "POST" });
    if (!response.ok) return;
    state.activeEvents = [];
    renderDetailTimeline();
    const job = await response.json();
    renderDetail(job);
    await refreshJobs();
    subscribe(state.activeJobId);
  } finally {
    el.requeue.disabled = false;
  }
}

function pushEvent(payload) {
  const node = document.createElement("article");
  node.className = "event";
  node.innerHTML = `
    <strong>${escapeHtml(stageLabel(payload.status || "event"))}</strong>
    <span>${escapeHtml(formatTimestamp(payload.timestamp || ""))}</span>
    <code>${escapeHtml(JSON.stringify(payload))}</code>
  `;
  el.eventFeed.prepend(node);
}

function buildEventTags(event) {
  const keys = [
    "source",
    "agent",
    "agent_status",
    "latency_ms",
    "confidence",
    "fallback_reason",
    "cache_hit",
    "claimed_by",
    "retrieval_backend",
    "llm_backend",
    "llm_mode",
    "retry_count",
    "reddit_count",
    "semantic_cache_reuse_mode",
  ];
  return keys
    .filter((key) => event[key])
    .map((key) => `<span title="${escapeHtml(`${key}=${event[key]}`)}">${escapeHtml(key)}=${escapeHtml(compactDiagnosticText(event[key], { head: 40, tail: 24 }))}</span>`)
    .join("");
}

function renderWarning(item) {
  return `<p class="warning" title="${escapeHtml(item)}">${escapeHtml(compactDiagnosticText(item))}</p>`;
}

function stageLabel(status) {
  return status in stageLabelMap ? stageLabelMap[status] : status || "unknown";
}

function formatHeartbeat(value) {
  if (!value) return "not_reported";
  const age = formatAge(value);
  return age === "n/a" ? value : `${age} 前`;
}

function formatAge(value) {
  const timestamp = Date.parse(value || "");
  if (Number.isNaN(timestamp)) return "n/a";
  const delta = Math.max(0, Date.now() - timestamp);
  if (delta < 1000) return "刚刚";
  if (delta < 60_000) return `${Math.round(delta / 1000)}s`;
  if (delta < 3_600_000) return `${Math.round(delta / 60_000)}m`;
  return `${Math.round(delta / 3_600_000)}h`;
}

function formatTimestamp(value) {
  const date = new Date(value || "");
  if (Number.isNaN(date.getTime())) return value || "n/a";
  return date.toLocaleString("zh-CN", { hour12: false });
}

function eventDurationMs(event, nextEvent) {
  const start = Date.parse(event?.timestamp || "");
  const end = Date.parse(nextEvent?.timestamp || "");
  if (Number.isNaN(start) || Number.isNaN(end)) return 0;
  return Math.max(0, end - start);
}

function kv(key, value) {
  return `
    <article class="kv">
      <span>${escapeHtml(key)}</span>
      <strong>${escapeHtml(value ?? "n/a")}</strong>
    </article>
  `;
}

function statusKind(status) {
  if (status === "completed") return "ok";
  if (status === "failed" || status === "dead_lettered") return "bad";
  if (status === "retrying") return "warn";
  return "muted";
}

function closeSource() {
  if (state.source) {
    state.source.close();
    state.source = null;
  }
}

function parseJSON(text) {
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}
