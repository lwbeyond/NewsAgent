# 后续维护导览

本文档给后续接手本仓库的 AI 或开发者快速定位系统边界。先读这里，再读 [README.md](./README.md) 和 [docs/architecture.md](./docs/architecture.md)。

## 当前目标

项目目标是把新闻链接、正文和图片 URL 转成可发布的中文“神评论”。系统需要支持多人并发、慢 LLM 异步处理、Reddit/新闻站网络失败诊断、缓存降本和运维观察。

重要产品原则：

- `/app` 是用户提交新闻和查看结果的页面，不是运维看板。
- `/ops` 是运维和调试页面，需要能看状态、清缓存、重入队、调运行配置。
- Reddit 和本地样本都只能作为相关参考；不匹配时不要硬凑输出。
- 没有真实 API 成功结果、也没有 Redis 缓存命中时，不展示伪装成最终答案的评论。

## 目录地图

```text
gateway/
  cmd/server/main.go                Go Gateway 入口
  internal/api/                     HTTP 路由、API、SSE、嵌入静态资源
  internal/api/web/app/             用户前台
  internal/api/web/ops/             运维后台
  internal/job/model.go             任务结构
  internal/redis/client.go          Gateway Redis 封装

worker/
  main.py                           Python Worker 入口
  pipeline/runner.py                Agent pipeline 编排
  agents/                           article / understanding / reddit / commentary / image prompt 等 Agent
  image/                            prompt_only / mock / openai-compatible 图片后端
  retrieval/                        本地 RAG
  stores/                           job / cache 读写
  queue/redis_stream.py             Redis Stream 消费与 ack
  llm.py                            mock / SiliconFlow / OpenAI-compatible adapter

data/
  comments.jsonl                    本地 RAG 冷启动样本

scripts/
  start.js                          一键启动 Redis + Gateway + Worker
  load-test.js                      并发压测脚本

skills/news-god-commentary/
  SKILL.md                          原始 workflow 说明
  references/output-schema.md       目标 JSON 结构
  references/workflow.md            原始 Demo 思路
```

## HTTP 路由

主要入口在 `gateway/internal/api/`：

```text
GET    /                         -> /app/
GET    /app/                     用户前台静态页
GET    /ops/                     运维后台静态页
GET    /demo/                    兼容旧入口，重定向到 /ops/
GET    /healthz                  健康检查
POST   /api/article/preview      抓新闻链接并返回诊断
GET    /api/sample               本地示例
POST   /api/jobs                 创建任务
GET    /api/jobs                 最近任务
GET    /api/jobs/{job_id}        任务详情
GET    /api/jobs/{job_id}/events SSE 事件流
POST   /api/jobs/{job_id}/requeue 重新入队
GET    /api/ops/status           运维状态
GET    /api/ops/evaluation       最近任务评测
GET    /api/ops/runtime-config   读取运行时覆盖
PUT    /api/ops/runtime-config   写入运行时覆盖
DELETE /api/ops/runtime-config   恢复 .env 默认
DELETE /api/ops/recent-jobs      清空最近任务索引
DELETE /api/ops/semantic-cache   清空语义缓存
```

## Redis Key 约定

```text
news_comment_jobs                     主任务 stream
news_comment_jobs_dead_letter         死信 stream
job:{id}                              任务 hash
job:{id}:lease                        单任务执行租约，防止多 Worker 重复执行
job:{id}:events                       单任务事件 stream
jobs:recent                           全局最近任务 list
jobs:recent:client:{client_id}        单客户端最近任务 list
cache:exact:{digest}                  exact cache hash
cache:semantic:index                  semantic cache key set
cache:semantic:item:{digest}          semantic cache item hash
worker:runtime                        Worker 当前运行状态 hash
ops:runtime_config                    后台热覆盖配置 hash
```

## Worker 处理顺序

`worker/pipeline/runner.py` 的 `process_job()` 是主线：

1. 通过 `SET job:{id}:lease <token> NX PX <ttl>` 抢单任务 lease。
2. 读取任务 hash；如果任务已经是 `completed` / `failed` / `dead_lettered`，直接 ack 重复消息。
3. 根据任务 `agent_mode` 和运行时配置确定有效 LLM 后端。
4. 查 exact cache。
5. 查 semantic cache。
6. `article_acquisition_agent` 抓取新闻正文、标题和图片 URL；失败时记录 warning。
7. `understanding_agent` 生成帖子理解。
8. 本地 RAG 检索 `data/comments.jsonl` 或 Chroma。
9. 如果开启 Reddit，则调用 Reddit 公开 JSON；失败不阻塞。
10. `reddit_research_agent` 总结 Reddit 互动机制。
11. `commentary_agent` 生成四种风格评论。
12. 如果 `generate_images=true`，则运行 `image_prompt_agent`，默认只产出 prompt。
13. 如果真实 API 成功，则写 exact / semantic cache。
14. 写任务 `output`、`retrieval`、`warnings`、`agent_trace`、`claimed_by`，并发送 `completed` 事件。
15. ack stream message，并用 token 校验释放 job lease。

失败会进入 retry；超过 `MAX_RETRIES` 后进入 dead-letter。

## Agent Mode 和 LLM 后端

任务请求里的 `agent_mode` 控制本次调用方式：

```text
mock        不调真实 LLM
single_llm  只有 commentary_agent 尝试真实 LLM
full_llm    三段 Agent 都尝试真实 LLM
```

`.env` 或 `ops:runtime_config` 控制后端：

```text
LLM_BACKEND=mock | siliconflow | openai_compatible
LLM_REAL_CALL_BUDGET=0..n
LLM_MODEL=...
LLM_TIMEOUT_MS=...
LLM_MAX_TOKENS=...
LLM_TEMPERATURE=...
```

SiliconFlow 后端在 `worker/llm.py` 中使用内置 URL：`https://api.siliconflow.cn/v1/chat/completions`。`LLM_BASE_URL` 只用于 `openai_compatible`。

## 运行时覆盖

后台 `/ops/` 可改以下字段；Gateway 会写入 `ops:runtime_config`，Worker 每个新任务前读取：

```text
llm_backend
llm_model
llm_real_call_budget
llm_timeout_ms
llm_max_tokens
llm_temperature
reddit_search_enabled
rag_min_score
semantic_cache_threshold
image_backend
image_real_call_budget
```

不能热切换的内容：`VECTOR_BACKEND`、`CHROMA_PATH`、`COMMENTS_DATA_PATH`、`EMBEDDING_DIMS`。这些会影响 Worker 启动期对象，需要重启。

## 前端修改指南

用户前台：

- HTML: `gateway/internal/api/web/app/index.html`
- CSS: `gateway/internal/api/web/app/styles.css`
- JS: `gateway/internal/api/web/app/app.js`

运维后台：

- HTML: `gateway/internal/api/web/ops/index.html`
- CSS: `gateway/internal/api/web/ops/styles.css`
- JS: `gateway/internal/api/web/ops/app.js`

Go 使用 `embed` 打包静态资源。修改前端后，如果当前 Gateway 已在运行，需要重启开发服务才能看到最新嵌入文件。

前台 UI 原则：

- 第一屏要让用户马上知道下一步该做什么：填 URL、抓正文、选模式、提交。
- 控制项不要挤成竖排说明书；移动端优先单列布局。
- 诊断信息要能帮助区分浏览器网络、服务代理、目标站和代码问题。
- 输出区要清楚展示执行方式、帖子理解、评论候选、Reddit 样本和本地样本。

## 常见坑

- 改 `.env` 后不一定影响运行中的 Worker；只有后台 `runtime-config` 是热覆盖。
- `npm start` 默认启动 `WORKER_COUNT=2` 个 Worker；每个进程使用不同 `WORKER_CONSUMER`，但共享同一个 `JOB_GROUP`。
- 多 Worker 下重复执行由 Redis job lease 防护；`JOB_LEASE_TTL_MS` 过短会让长任务更容易被接管，过长会让崩溃恢复更慢。
- `VECTOR_BACKEND=chroma` 不是热切换项。
- 清最近任务索引不等于清每个任务 hash，也不等于关闭已打开的 SSE。
- 同一浏览器的 `client_id` 保存在 localStorage；无痕窗口会生成另一份。
- Reddit 失败通常不是 Redis 问题，而是网络、代理、限流或公开 JSON 请求失败。
- 语义缓存看起来像“相似命中”，本质上仍要结合 similarity、topic overlap 和 source job 去判断。

## 验证清单

修改后至少跑：

```powershell
cd gateway
go test ./...
cd ..
python -m py_compile worker/main.py worker/llm.py
node --check scripts/start.js
node --check scripts/load-test.js
node --check gateway/internal/api/web/app/app.js
node --check gateway/internal/api/web/ops/app.js
```

涉及前端时，启动服务后打开：

```text
http://localhost:8080/app/
http://localhost:8080/ops/
```

涉及并发时，跑：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock
```

输出中的 `claimed_by` 和 Worker distribution 可用于确认任务被不同 Worker claim。

涉及真实 LLM 时优先用 `single_llm`，并确认 `LLM_REAL_CALL_BUDGET`、API key、代理和超时配置。
