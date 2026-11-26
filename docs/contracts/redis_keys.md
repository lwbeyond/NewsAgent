# Redis Key 契约

本文档只记录当前代码已经使用的 Redis key 约定，不修改实现命名，也不引入新 key。

相关实现入口：

- `gateway/cmd/server/main.go`
- `gateway/internal/job/model.go`
- `gateway/internal/api/server.go`
- `worker/main.py`

## 命名规则

当前系统的 key 分为四类：

1. 任务队列 stream
2. 单任务状态与事件
3. 缓存
4. 运维 / 运行时配置

其中只有主任务 stream 和 dead-letter stream 支持通过环境变量改名，其余 key 当前都是硬编码常量。

## 队列 Stream

| Key | 类型 | 是否可配置 | 当前来源 | 用途 |
|---|---|---|---|---|
| `news_comment_jobs` | Stream | yes | `JOB_STREAM` 默认值 | 主任务队列 |
| `news_comment_jobs_dead_letter` | Stream | yes | `DEAD_LETTER_STREAM` 默认值 | 超过最大重试后的死信队列 |

说明：

- Worker 会在主 stream 上创建 consumer group。
- group 名默认是 `ai_workers`，可由 `JOB_GROUP` 覆盖。

## 任务状态 Key

| Key 模式 | 类型 | 写入方 | 读取方 | 用途 |
|---|---|---|---|---|
| `job:{job_id}` | Hash | gateway / worker | gateway / worker | 单任务状态与结果 |
| `lease:job:{job_id}` | String | worker | worker | 单任务执行租约，避免多 Worker 重复执行。独立 `lease:` 前缀，不会与 `job:{job_id}` hash 或 `job:{job_id}:events` 别名 |
| `job:{job_id}:events` | Stream | gateway / worker | gateway | 单任务事件流，供 SSE 转发 |
| `jobs:recent` | List | gateway | gateway | 全局最近任务 ID 列表 |
| `jobs:recent:client:{client_id}` | List | gateway | gateway | 按 client 维度保存最近任务 ID |

### 最近任务保留策略

当前代码中的保留策略：

- `jobs:recent`：`LPUSH` 后 `LTRIM 0 99`，最多保留 100 条
- `jobs:recent:client:{client_id}`：`LPUSH` 后 `LTRIM 0 49`，最多保留 50 条

### Client ID 规范化

`jobs:recent:client:{client_id}` 中的 `client_id` 不是原始输入值，而是经 Gateway 清洗后的值：

- 去掉前后空白
- 只保留字母、数字、`-`、`_`
- 如果清洗后为空，则写成 `anonymous`

### Job Lease

`lease:job:{job_id}` 当前由 Worker 在执行 pipeline 前写入：

```text
SET lease:job:{job_id} <worker-token> NX PX <JOB_LEASE_TTL_MS>
```

释放时使用 Lua 脚本先比对 token，再删除 key，避免误删其他 Worker 后续抢到的 lease。

## 缓存 Key

| Key 模式 | 类型 | 写入方 | 读取方 | 用途 |
|---|---|---|---|---|
| `cache:exact:{digest}` | Hash | worker | worker | exact cache 命中结果 |
| `cache:semantic:index` | Set | worker | worker / ops | semantic cache 条目索引 |
| `cache:semantic:item:{digest}` | Hash | worker | worker | semantic cache 条目 |

### 精确缓存

`cache:exact:{digest}` 当前字段包括：

- `output`
- `retrieval`
- `retrieval_backend`
- `llm_requested_backend`
- `llm_provider`
- `llm_mode`
- `style`
- `updated_at`

TTL：

- `EXACT_CACHE_TTL_SECONDS`
- 默认 86400 秒

### 语义缓存

`cache:semantic:index` 当前保存的是一组完整 key 名，例如：

```text
cache:semantic:item:<digest>
```

`cache:semantic:item:{digest}` 当前字段包括：

- `style`
- `llm_requested_backend`
- `query`
- `embedding`
- `output`
- `retrieval`
- `retrieval_backend`
- `llm_provider`
- `llm_mode`
- `updated_at`

TTL：

- `SEMANTIC_CACHE_TTL_SECONDS`
- 默认 86400 秒

清理行为：

- Worker 在扫描 semantic cache 时，如果发现 index 指向的 hash 已过期不存在，会把该 key 从 `cache:semantic:index` 中移除
- `DELETE /api/ops/semantic-cache` 会：
  - `SMEMBERS cache:semantic:index`
  - 逐个 `DEL` index 中列出的 item key
  - 最后 `DEL cache:semantic:index`

## 运行时与运维 Key

| Key | 类型 | 写入方 | 读取方 | 用途 |
|---|---|---|---|---|
| `worker:runtime` | Hash | worker | gateway / ops | Worker 心跳与当前运行配置快照 |
| `ops:runtime_config` | Hash | gateway / ops | worker / gateway | 运行时覆盖配置 |

### worker:runtime

当前字段包括：

- `updated_at`
- `consumer`
- `vector_backend`
- `comments_path`
- `rag_top_k`
- `rag_min_score`
- `semantic_cache_threshold`
- `llm_backend`
- `llm_model`
- `llm_base_url`
- `llm_real_call_budget`
- `llm_timeout_ms`
- `llm_max_tokens`
- `llm_budget_scope`
- `has_llm_api_key`
- `reddit_search_enabled`
- `image_backend`
- `image_real_call_budget`

TTL：

- 固定 `300` 秒

### ops:runtime_config

当前允许写入的字段只有：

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

Gateway 在 `PUT /api/ops/runtime-config` 成功后，还会额外写入：

- `updated_at`

## 访问规则

当前代码中的访问边界如下：

1. Gateway 可以创建 job、写 `queued` 事件、读 job hash、读 event stream、维护 recent jobs、写 `ops:runtime_config`。
2. Worker 可以消费主 stream、更新 job hash、写 event stream、读写 cache、写 `worker:runtime`、读 `ops:runtime_config`。
3. 前端不直接访问 Redis，只通过 Gateway API 间接读取。

## 说明

- `worker:runtime` 和 cache key 都有 TTL，`job:{job_id}`、`job:{job_id}:events`、`jobs:recent*` 当前没有代码级 TTL。
- 当前 `DELETE /api/ops/recent-jobs` 只删除 `jobs:recent`，不会同步删除各个 `jobs:recent:client:{client_id}` 列表。
- 如果未来修改 key 命名，需要同步更新：
  - Gateway
  - Worker
  - `docs/architecture.md`
  - 本目录下契约文档
