# NewsAgent

NewsAgent 是一个本地可运行的异步 AI Agent 任务系统，用 **Go Gateway + Redis Streams + Python Worker** 把新闻抓取、RAG/Reddit 检索、LLM 生成、图片 Prompt 等慢任务从同步 HTTP 请求链路中解耦出来。

```text
Browser /app
  -> Go Gateway
  -> Redis Streams
  -> Python Worker
  -> Article / Understanding / Reddit / Commentary / Image Prompt Agents
  -> Redis Job State + Job Event Stream
  -> SSE 回传给 /app 和 /ops
```

## 项目定位

这个项目不是“调用一次 LLM 返回文本”的普通 Demo，而是一个可解释、可观测、可重试的异步 Agent 系统。

核心特性：

- 慢依赖不进入同步请求链路：新闻抓取、Reddit、RAG、LLM、图片生成都在 Worker 后台执行。
- Redis Streams 承担任务队列、consumer group、pending reclaim、retry、dead-letter。
- Python Worker 采用明确的多阶段 Agent Pipeline，而不是不可解释的自主 Agent。
- `/app` 展示用户侧提交、进度和结果。
- `/ops` 展示运维侧队列、事件、trace、缓存、运行时配置和重试能力。
- 多个 Worker 可共享同一个 Redis Stream consumer group；每个任务会记录 `claimed_by`，方便演示横向扩展。

## 当前完成度

当前主线已经完成 UI Fusion、Article Acquisition Agent、Reddit Research Agent 2.0、Agent I/O Contract + Trace、Image Prompt Chain、Chroma Optional Backend、Multi-Worker Demo 和 Reddit RAG Seed Engineering。剩余边界主要是生产化能力，例如长期数据库、权限、审计和更强的真实图片生成链路。

## 快速启动

```powershell
cd NewsAgent
copy .env.example .env
npm start
```

默认入口：

- 用户前台：[http://localhost:8080/app/](http://localhost:8080/app/)
- 运维后台：[http://localhost:8080/ops/](http://localhost:8080/ops/)
- 健康检查：[http://localhost:8080/healthz](http://localhost:8080/healthz)

`npm start` 会尝试启动 Redis、Go Gateway 和 Python Worker。如果本机 Redis 已经在运行，可以在 `.env` 中设置：

```env
SKIP_DOCKER_REDIS=true
```

## 页面说明

### `/app`

用户侧流程：

- 输入新闻 URL、标题、正文和图片 URL。
- 可选择 `mock`、`single_llm`、`full_llm`。
- 提交异步任务。
- 通过 SSE 查看阶段进度。
- 查看评论候选、帖子理解、Reddit 套路、本地样本、图片 prompt 和执行说明。

### `/ops`

运维侧流程：

- 查看 Gateway / Redis / Worker 状态。
- 查看最近任务、任务详情和异步时间线。
- 查看 Agent Trace、warnings、LLM fallback、缓存复用原因。
- 修改运行时覆盖配置。
- 清理最近任务索引或语义缓存。
- 手动 requeue 任务。

## Agent Pipeline

Worker 内部是串行、可解释的 Agent Pipeline：

1. `article_acquisition_agent`
   读取用户输入和 URL，抓取正文、标题、图片，输出 article packet、source、confidence、warnings。

2. `understanding_agent`
   提炼新闻摘要、hook、争议点、笑点和图片信号。

3. `local_rag_agent`
   从 `data/comments.jsonl` 或 Chroma 中检索本地风格样本，并根据主题相关性过滤。

4. `reddit_research_agent`
   把 Reddit 公共样本转成可迁移的互动套路，不直接复制 Reddit 原文。

5. `commentary_agent`
   生成四类评论候选：`抖机灵`、`一针见血`、`引战观点`、`发问互动`。

6. `image_prompt_agent`
   当 `generate_images=true` 时生成结构化图片 prompt。默认 `IMAGE_BACKEND=prompt_only`，不会调用真实图片模型。

这是一套工程化 Multi-Agent Pipeline。当前多个 Agent 在同一个 Worker 进程内串行执行，保证本地可运行和 trace 可解释；吞吐扩展通过多个 Worker 进程消费同一个 Redis Stream 实现。

## 运行模式

任务级 `agent_mode`：

- `mock`：不调用真实 LLM，适合本地演示和压测。
- `single_llm`：只让评论 Agent 尝试真实 LLM。
- `full_llm`：理解、Reddit 研究、评论生成都可尝试真实 LLM。

运行时 LLM 后端：

```env
LLM_BACKEND=mock|siliconflow|openai_compatible
LLM_REAL_CALL_BUDGET=0
LLM_MODEL=Pro/zai-org/GLM-4.7
```

图片生成后端：

```env
IMAGE_BACKEND=prompt_only|mock|siliconflow|openai_compatible
IMAGE_REAL_CALL_BUDGET=0
```

默认 `prompt_only` 不花钱，只输出 prompt。真实图片后端没有 key、超时或预算不足时，只写 warning，不影响评论任务完成。

## 多 Worker 演示

`npm start` 默认启动两个 Python Worker：`worker-1` 和 `worker-2`。一个 job 内部 pipeline 仍然串行，但多个 job 可以被不同 Worker 并发 claim。

默认配置：

```env
WORKER_COUNT=2
JOB_LEASE_TTL_MS=900000
```

`JOB_LEASE_TTL_MS` 用于 Redis job lease。Worker 处理 job 前会抢 `job:{id}:lease`，避免 pending reclaim 或重复投递时两个 Worker 同时处理同一个 job。

如果要手动演示，也可以分别启动两个 Worker：

```powershell
$env:WORKER_CONSUMER="worker-1"; python worker/main.py
```

```powershell
$env:WORKER_CONSUMER="worker-2"; python worker/main.py
```

提交并发任务：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock
```

输出会包含：

- 每个 job 的 `claimed_by`
- Worker distribution 表

`/ops` 任务详情也会显示 `Claimed By`。

## RAG、Chroma 与缓存

默认检索后端为 `memory`，直接读取 `data/comments.jsonl`，保证零额外依赖可运行。

Phase H 新增了离线 Reddit 表达模式种子库：

```powershell
python scripts/seed_reddit_patterns.py --fixture tests/fixtures/reddit_sample.json --output data/patterns.reddit.jsonl
python scripts/seed_reddit_patterns.py --allow-network --query "ai valuation" --output data/patterns.reddit.jsonl --post-limit 3 --comment-limit 4 --max-total 100 --delay-ms 1500 --pattern-language en
$env:COMMENTS_DATA_PATH="data/patterns.reddit.jsonl"
```

`data/patterns.reddit.jsonl` 在公开仓库中只附带 4 条由 `tests/fixtures/reddit_sample.json` 生成的合成示例（2 条中文、2 条英文）；需要真实种子库时请用上面的 `--allow-network` 命令在本地自行生成（生成文件不建议提交）。样本只保存可复用的表达模式、机制、改写提示、风险、来源 URL 和分数，不保存 Reddit 原评论正文。`--pattern-language en` 适合外网新闻语境；脚本仍使用中文 `style` 标签以兼容现有评论生成链路。

可选 Chroma：

```powershell
python -m pip install -r worker/requirements-optional.txt
python scripts/seed_chroma.py
```

`seed_chroma.py` 会读取仓库根目录的 `.env`；如果当前 PowerShell 已显式设置同名 `$env:` 变量，则以当前 shell 变量为准，方便临时调试。

然后设置：

```env
VECTOR_BACKEND=chroma
CHROMA_PATH=data/chroma
CHROMA_COLLECTION=news_comment_examples
```

注意：`VECTOR_BACKEND` 不是热切换项，修改后需要重启 Worker。

Chroma 是可选向量后端，不是重排序器。当前 RAG 链路使用 memory/Chroma 做第一阶段检索，并在进入 prompt 前做主题相关性过滤；如果后续需要 rerank，应作为独立阶段补充，而不是把它等同于 Chroma。

缓存策略：

- exact cache：请求签名完全一致时复用。
- semantic cache：只缓存真实 API 成功结果；复用前检查 similarity、topic overlap 和 reuse mode。
- fallback/mock 输出不会写入语义缓存，避免污染可信结果。

## 验证命令

核心验证：

```powershell
cd gateway
go test ./...
cd ..
python -m py_compile worker/main.py worker/llm.py
node --check scripts/start.js
node --check scripts/load-test.js
node --check gateway/internal/api/web/app/app.js
node --check gateway/internal/api/web/ops/app.js
npm test
```

异步和并发验证：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock
```

## 目录结构

```text
gateway/   Go HTTP Gateway、API、SSE、静态资源、运维接口
worker/    Python Worker、Agent Pipeline、RAG、缓存、重试/死信
data/      本地 RAG 样本、Reddit 表达模式样本和可选 Chroma 数据
scripts/   启动脚本、压测脚本、Chroma seed 和 Reddit seed 脚本
docs/      架构、契约、规格和故障说明
```

## 关键文档

- [architecture-guide.md](./architecture-guide.md)：给后续维护者的快速导览。
- [docs/architecture.md](./docs/architecture.md)：正式架构说明。
- [docs/contracts/job_contract.md](./docs/contracts/job_contract.md)：任务契约。
- [docs/contracts/event_contract.md](./docs/contracts/event_contract.md)：事件/SSE 契约。
- [docs/contracts/agent_io_contract.md](./docs/contracts/agent_io_contract.md)：Agent I/O 契约。
- [docs/benchmark.md](./docs/benchmark.md)：压测和演示指标记录。
- [docs/failure_cases.md](./docs/failure_cases.md)：故障场景和处理方式。
