# 压测与演示记录

本文档用于记录 NewsAgent 的本地压测方式。目标不是声称生产级吞吐，而是让异步链路、缓存效果、多 Worker 分发和失败行为可以被稳定复现。

## 压测目标

压测要回答四个问题：

1. `/app` 提交任务后，HTTP 请求是否能快速返回 `job_id`。
2. Worker 是否能在后台处理多个任务。
3. 多 Worker 场景下，任务是否会被不同 consumer claim。
4. 缓存、retry、dead-letter 等状态是否能被 `/ops` 看见。

## 推荐命令

基础本地演示：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock
```

`mock` 模式不调用真实 LLM，最适合重复演示。

`npm start` 默认已经启动两个 Worker。也可以手动分别开两个终端：

```powershell
$env:WORKER_CONSUMER="worker-1"; python worker/main.py
```

```powershell
$env:WORKER_CONSUMER="worker-2"; python worker/main.py
```

然后运行：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode mock
```

输出中应包含：

- 每个 job 的 `claimed_by`
- worker distribution 汇总
- completed / failed / timeout 数量

如果只想启动一个 Worker 调试，可在 `.env` 中设置：

```env
WORKER_COUNT=1
```

## 可选命令

更多并发：

```powershell
node scripts/load-test.js --users 3 --jobs 3 --agent-mode mock
```

只验证一个真实 LLM 阶段：

```powershell
node scripts/load-test.js --users 2 --jobs 2 --agent-mode single_llm
```

完整真实链路：

```powershell
node scripts/load-test.js --users 1 --jobs 1 --agent-mode full_llm
```

使用 `full_llm` 前必须确认 API key、代理、超时和预算配置都可用。

## 建议记录指标

每次压测建议记录：

| 指标 | 含义 |
|---|---|
| `users` | 模拟用户数 |
| `jobs_per_user` | 每个用户提交任务数 |
| `agent_mode` | `mock` / `single_llm` / `full_llm` |
| `avg_latency_ms` | 平均完成耗时 |
| `p95_latency_ms` | 较慢任务体验 |
| `completion_rate` | 完成率 |
| `cache_hit_rate` | 缓存命中率 |
| `dead_letter_count` | 死信数量 |
| `worker_distribution` | 多 Worker 分发情况 |
| `notes` | 环境、异常和观察 |

也可以补充：

- `llm_backend`
- `reddit_search_enabled`
- `semantic_cache_threshold`
- Redis / Worker 是否已经 warm up

## 记录模板

| 日期 | 模式 | 用户数 | 每用户任务 | 平均耗时 | P95 耗时 | 完成率 | 缓存命中 | 死信 | Worker 分布 | 备注 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---|---|
| 2026-04-28 | mock | 2 | 2 | 待填 | 待填 | 待填 | 待填 | 待填 | worker-1: n, worker-2: n | 示例行 |

纯文本模板：

```text
日期：
agent_mode：
users：
jobs_per_user：
avg_latency_ms：
p95_latency_ms：
completion_rate：
cache_hit_rate：
dead_letter_count：
worker_distribution：
环境说明：
观察：
```

## 如何解读结果

### 平均耗时

平均耗时用于描述整体速度，但异步系统里平均值容易掩盖慢尾。演示时不要只讲平均值。

### P95 耗时

P95 更接近“较慢用户会感觉怎样”。如果 P95 很高，优先检查真实 LLM、Reddit 网络、重试和外部站点抓取。

### 完成率

本地演示最重要的是完成率。完成率下降时，先判断是：

- Redis / Worker 环境问题。
- 外部 API 或代理问题。
- retry / dead-letter 路径问题。
- 输入数据导致抓取失败。

### 缓存命中率

缓存命中率用于说明重复提交时是否减少了外部调用。比较 cold run 和 warm run 时很有用。

### 死信数量

非零死信说明有任务超过最大重试次数，应该打开 `/ops` 查看 `dead_lettered` 任务、warnings 和 `last_error`。

### Worker 分布

多 Worker 演示时，`claimed_by` 不一定绝对平均，但应能看到不同 consumer claim 到任务。若始终只有一个 Worker，检查：

- 是否真的启动了多个 Worker 进程。
- `WORKER_CONSUMER` 是否不同。
- 是否共享同一个 `JOB_GROUP`。
- 任务数量是否太少。

## 压测结论

这个压测的重点不是“每秒多少 QPS”，而是证明系统具备异步任务系统的基本行为：

- 请求快速入队。
- 慢任务后台执行。
- 任务状态可追踪。
- 失败可重试和进死信。
- 多 Worker 可横向处理多个 job。
