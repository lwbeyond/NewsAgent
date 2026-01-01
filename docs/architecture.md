# NewsAgent 架构说明

NewsAgent 是一个本地可运行的异步 AI Agent 任务系统。它的核心不是“调一次 LLM 生成文本”，而是展示如何把新闻抓取、RAG/Reddit 检索、LLM 生成、图片 Prompt 这类慢依赖放到后台任务系统里，让它们可排队、可重试、可观察、可降级。

## 系统总览

```text
Browser /app
  -> Go Gateway
  -> Redis Streams
  -> Python Worker
  -> Agent Pipeline
  -> Redis Job State + Job Event Stream
  -> SSE 回传给 /app 和 /ops
```

关键边界：

- 浏览器不会在一个 HTTP 请求里等待完整 LLM/RAG 流程。
- Gateway 负责接入、入队、状态查询、SSE 转发和运维接口。
- Redis 承担任务队列、任务状态、事件流、缓存和运行时配置。
- Worker 负责长耗时 Agent Pipeline。
- `/app` 面向用户体验，`/ops` 面向系统诊断和运维演示。

## 服务边界

### Go Gateway

`gateway/` 是系统的 HTTP 边界。

主要职责：

- 提供 `/app` 用户前台和 `/ops` 运维后台。
- 接收 `POST /api/jobs`，校验并规范化任务输入。
- 写入 Redis `job:{id}` 初始状态。
- 向 Redis Stream `news_comment_jobs` 投递任务。
- 提供任务详情、最近任务、健康检查、运行时配置、requeue 等 API。
- 把 `job:{id}:events` 转成 SSE，推送给浏览器。

Gateway 不执行 Agent Pipeline，也不直接调用 LLM。

### Redis Streams + Redis State

Redis 是本项目的本地协调层。

主要职责：

- 用 `news_comment_jobs` 作为主任务队列。
- 用 consumer group 支持多 Worker 消费。
- 用 pending list 和 `XAUTOCLAIM` 支持异常任务回收。
- 用 retry 和 dead-letter stream 处理终态失败。
- 用 `job:{id}` 保存任务状态和输出。
- 用 `job:{id}:events` 保存单任务事件流。
- 用 exact cache / semantic cache 降低重复生成成本。
- 用 `ops:runtime_config` 保存后台运行时覆盖配置。

默认情况下 Redis 不承担向量数据库职责；向量检索由 memory backend 或可选 Chroma 提供。

### Python Worker

`worker/` 是系统的异步执行层。

主要职责：

- 从 Redis Streams 消费任务。
- 认领任务并写入 `claimed_by`。
- 回收 stale pending message。
- 执行 article acquisition、understanding、RAG、Reddit research、commentary、image prompt 等阶段。
- 写入 output、retrieval、warnings、agent_trace、latency 等字段。
- 处理 retry 和 dead-letter。
- 写入 `worker:runtime` 心跳，供 `/ops` 展示当前运行配置。

Worker 内部是明确的 pipeline，不是不可解释的自主 Agent 循环。

## 任务生命周期

正常链路：

1. 用户在 `/app` 提交新闻 URL、标题、正文、图片 URL 和运行开关。
2. Gateway 创建 `job:{id}`，初始状态为 `queued`。
3. Gateway 向 `news_comment_jobs` 写入 job id。
4. 浏览器拿到 `job_id`，通过 SSE 订阅 `job:{id}:events`。
5. Worker 通过 consumer group 读取并认领任务。
6. Worker 先检查 exact cache，再检查 semantic cache。
7. 未命中缓存时，Worker 执行 Agent Pipeline。
8. Worker 持续写任务状态和事件。
9. 任务完成后写入 `completed`、输出结果、trace 和 warnings。
10. `/app` 展示用户可读结果，`/ops` 展示诊断信息。

失败链路：

- 可恢复失败：Worker 写入 `retrying` 并重新投递任务。
- 超过最大重试：Worker 写入 dead-letter stream，并把任务状态置为 `dead_lettered`。
- LLM、Reddit、图片生成等可选依赖失败：记录 warning/fallback，不直接拖垮整条评论任务。

## Agent Pipeline

当前 pipeline 是工程化 Multi-Agent Pipeline。多个 Agent 在同一 Worker 进程内串行执行，保证上下文清楚、trace 可解释；系统吞吐通过多个 Worker 进程并发消费任务扩展。

### `article_acquisition_agent`

职责：

- 规范化 URL。
- 抓取正文、标题和图片 URL。
- 合并用户手动输入与抓取结果。
- 输出 `source`、`confidence`、`diagnostics`、`warnings`。

它让用户只填 URL 也能提交任务，前台 preview 只是辅助工具。

### `understanding_agent`

职责：

- 摘要新闻。
- 提炼 hook、争议点、笑点和图片信号。
- 给后续评论生成提供结构化理解结果。

该阶段负责“看懂新闻”，不负责写最终评论。

### `local_rag_agent`

职责：

- 从 `data/comments.jsonl` 或 Chroma 中检索本地风格样本。
- 返回 score、topic、tone、tags、source 等解释字段。
- 过滤低相关样本，避免把不匹配内容塞给生成阶段。

默认 `VECTOR_BACKEND=memory`，可选 `VECTOR_BACKEND=chroma`。

### `reddit_research_agent`

职责：

- 拉取相邻话题的 Reddit 公共样本。
- 输出可迁移的互动套路 `patterns`。
- 输出不适合当前新闻的 `anti_patterns`。
- 避免直接复制 Reddit 原文。

该阶段的价值是学习“为什么容易引发回复”，而不是搬运评论。

### `commentary_agent`

职责：

- 综合新闻理解、本地样本、Reddit patterns 和运行约束。
- 生成四类中文评论候选。
- 给出 best pick 和原因。
- 在不可信输出时配合 `output_suppressed` 保护结果质量。

### `image_prompt_agent`

职责：

- 在 `generate_images=true` 时生成结构化图片 prompt。
- 默认 `IMAGE_BACKEND=prompt_only`，不调用真实图片模型。
- `mock` 后端返回确定性 mock URL，方便 UI 演示。
- `siliconflow/openai_compatible` 作为可插拔图片 adapter；失败只写 warning，不影响评论完成。

## Agent I/O 与 Trace

所有 Agent 遵循统一 I/O 思路：

```text
AgentInput:
  job_id / agent_name / task / context / constraints / tools / runtime

AgentOutput:
  agent_name / status / observations / artifacts / confidence
  warnings / next_hints / llm_usage / latency_ms
```

Worker 汇总每个阶段的输出，写入 `agent_trace`。`/ops` 展示每个 Agent 的状态、耗时、provider、confidence、warnings 和 fallback reason；`/app` 只展示用户需要理解的摘要。

## 缓存策略

### exact cache

请求签名完全一致时复用结果，适合重复提交和本地演示。

### semantic cache

语义缓存只写入可信结果，也就是来自真实 API 成功调用的输出。复用前检查：

- similarity
- topic overlap
- reuse mode

当前复用模式：

- `direct_reuse`：可直接复用。
- `light_rewrite`：相似但不直接复用。
- `reject_reuse`：拒绝复用。

fallback/mock 输出不会污染语义缓存。

## 可靠性设计

### Retry

Worker 处理失败后会增加 `retry_count`，重新投递到主 stream，并写 `retrying` 事件。

### Dead-letter

超过 `MAX_RETRIES` 后任务进入 `news_comment_jobs_dead_letter`，状态变为 `dead_lettered`。这样失败任务不会静默消失。

### Pending Reclaim

如果 Worker 崩溃或长时间未 ack，其他 Worker 可以通过 `XAUTOCLAIM` 回收 pending message。`delivery_source` 会标记任务来自 `new` 还是 `reclaimed`。

### 多 Worker

`npm start` 默认启动两个 Python Worker。多个 Worker 使用同一个 `JOB_GROUP`，但设置不同 `WORKER_CONSUMER`：

```powershell
$env:WORKER_CONSUMER="worker-1"; python worker/main.py
$env:WORKER_CONSUMER="worker-2"; python worker/main.py
```

每个任务会写入 `claimed_by`，`/ops` 和 `scripts/load-test.js` 都能看到 worker 分布。

为避免 pending reclaim 或重复投递导致同一个 job 被两个 Worker 同时处理，Worker 在执行 pipeline 前会抢 Redis job lease：

```text
SET job:{id}:lease <worker-token> NX PX <JOB_LEASE_TTL_MS>
```

抢不到 lease 的 Worker 会跳过该消息且不 ack；抢到 lease 的 Worker 在完成、重试或死信后用 token 校验释放 lease。若 Worker 崩溃，lease 会在 TTL 后过期，其他 Worker 可以接管。

## 可观测性

### `/app`

用户侧展示：

- 任务状态和进度条。
- 评论候选。
- 帖子理解。
- Reddit 互动套路。
- 本地/Chroma 样本。
- 图片 Prompt。
- 简化后的执行与缓存说明。

### `/ops`

运维侧展示：

- Gateway、Redis、Worker 状态。
- 最近任务和任务详情。
- Agent Trace。
- 异步时间线。
- warnings、fallback、cache reuse 原因。
- 运行时配置。
- 手动 requeue 和缓存清理。

这两个页面分离是有意的：前台保持可读，后台保持可诊断。

## 运行时配置

`.env` 是默认配置，`/ops` 的 runtime config 是热覆盖配置。Worker 每个新任务前读取运行时覆盖。

可热覆盖字段包括：

- `llm_backend`
- `llm_model`
- `llm_real_call_budget`
- `llm_timeout_ms`
- `llm_max_tokens`
- `llm_temperature`
- `reddit_search_enabled`
- `rag_min_score`
- `semantic_cache_threshold`
- `image_backend`
- `image_real_call_budget`

多 Worker 相关启动配置：

- `WORKER_COUNT`：`npm start` 启动的 Worker 进程数，默认 `2`。
- `WORKER_CONSUMER`：单 Worker 调试时使用的 consumer 名称；多 Worker 默认自动生成 `worker-1`、`worker-2`。
- `JOB_LEASE_TTL_MS`：单任务 Redis lease TTL，默认 `900000`。

不可热切换字段包括 `VECTOR_BACKEND`、`CHROMA_PATH`、`COMMENTS_DATA_PATH`、`EMBEDDING_DIMS`。这些会影响 Worker 启动期对象，需要重启 Worker。

## 设计取舍

这个项目刻意选择“本地可运行、可解释、边界清晰”，而不是伪装成大规模生产平台。

它优化的是：

- 异步任务架构表达。
- Redis Streams 可靠队列能力。
- Agent Pipeline 可解释性。
- LLM/RAG/Reddit/图片依赖的降级与诊断。
- 前台体验和后台运维分离。

它不刻意追求：

- 多区域高可用。
- Kafka/Milvus/数据库等重基础设施。
- 每个 Agent 一个独立服务。
- 自主规划型 Agent 的复杂行为。

复杂度足够覆盖异步任务系统的核心工程问题，同时边界保持清楚。
