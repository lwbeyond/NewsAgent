# 事件契约

本文档只记录当前实现中 `job:{job_id}:events` 的事实契约，以及 Gateway 对它的 SSE 转发方式。

相关实现入口：

- `gateway/internal/api/server.go`
- `worker/main.py`

## Redis 事件流 Key

```text
job:{job_id}:events
```

## 事实来源

当前事件流只有两个写入方：

1. Gateway
2. Worker

Gateway 在创建任务和手工 requeue 时写事件。
Worker 在每次 `set_status()` 时写事件。

## 标准事件名

Gateway 和 Worker 现在共用同一套显式状态常量，并约定：

- 事件名直接等于状态名
- 不再维护独立的 event name vocabulary

常量定义位置：

- Go: `gateway/internal/job/model.go`
- Python: `worker/main.py`

共享命名集如下：

```text
queued
running
understanding
retrieving
reddit_searching
generating
retrying
completed
failed
dead_lettered
```

## Redis Stream 条目结构

当前 stream entry 没有单独的 `stage` 字段，`status` 本身既是任务状态，也是前端看到的事件名。

每条事件至少包含：

| 字段 | 类型 | 是否必需 | 写入方 | 说明 |
|---|---|---|---|---|
| `job_id` | string | yes | gateway/worker | 任务 ID |
| `status` | string | yes | gateway/worker | 当前状态，同时也是 SSE `event:` 名称 |
| `timestamp` | RFC3339Nano or RFC3339 string | yes | gateway/worker | Gateway 用 RFC3339Nano，Worker 用 `datetime.isoformat()` |
| `source` | string | yes | gateway/worker | `gateway` / `ops` / `worker` |

除此之外，Worker 会把状态附带字段原样写进事件流，因此事件对象是“基础字段 + 若干附加字段”的开放结构。

## 常见附加字段

按当前实现，事件中可能出现的附加字段包括但不限于：

| 字段 | 类型 | 常见状态 |
|---|---|---|
| `retry_count` | stringified int | `running` / `understanding` / `retrieving` / `reddit_searching` / `generating` / `retrying` / `completed` / `dead_lettered` |
| `delivery_source` | string | `running` |
| `claimed_by` | string | `running` / `completed` / `retrying` / `dead_lettered` |
| `cache_hit` | string | `understanding` / `retrieving` / `reddit_searching` / `generating` / `completed` |
| `retrieval_backend` | string | `retrieving` / `generating` / `completed` |
| `query_preview` | string | `retrieving` / `reddit_searching` |
| `agent` | string | `understanding` / `retrieving` / `reddit_searching` / `generating` |
| `retrieved_count` | stringified int | `generating` |
| `reddit_count` | stringified int | `generating` / `completed` |
| `agent_mode` | string | `generating` / `completed` |
| `llm_backend` | string | `generating` |
| `llm_requested_backend` | string | `completed` |
| `llm_provider` | string | `completed` |
| `llm_mode` | string | `completed` |
| `latency_ms` | stringified int | `completed` |
| `output` | JSON string | `completed` |
| `retrieval` | JSON string | `completed` |
| `warnings` | JSON string | `completed` |
| `agent_trace` | JSON string | `completed` |
| `cache_similarity` | stringified float | semantic cache 命中的 `completed` |
| `last_error` | string | `retrying` |
| `requeue_source` | string | `retrying` |
| `error` | string | `dead_lettered` |
| `dead_letter_stream` | string | `dead_lettered` |
| `dead_letter_source` | string | `dead_lettered` |

## 当前实际事件状态

当前代码实际写入事件流的状态值如下：

```text
queued
running
understanding
retrieving
reddit_searching
generating
retrying
completed
dead_lettered
```

说明：

- `queued` 由 Gateway 写入。
- 其余状态由 Worker 写入，`queued` 也会在 requeue 时由 Gateway 再写一次。
- `failed` 属于共享命名集，但当前代码路径还没有写出 `failed` 事件。

## SSE 传输契约

`GET /api/jobs/{job_id}/events` 会把 Redis stream 转成 SSE。

### 断点续传行为

- 优先读取请求头 `Last-Event-ID`
- 否则读取查询参数 `since`
- 都没有时，从 `0-0` 开始

### SSE 帧结构

当前 SSE 帧格式如下：

```text
id: <redis_stream_entry_id>
event: <status>
data: <json>

```

连接建立后会先发送：

```text
retry: 3000

```

空闲时会发送：

```text
: keep-alive

```

### SSE 数据载荷

Gateway 会把 Redis 字段读出后，额外补一个顶层 `id`，然后编码成 JSON：

```json
{
  "id": "1740000000000-0",
  "job_id": "uuid",
  "status": "generating",
  "timestamp": "2026-04-26T10:00:00.000000+00:00",
  "source": "worker"
}
```

如果该事件有附加字段，它们也会直接出现在同一层级。

## 流结束条件

Gateway 在收到以下 `status` 后会主动结束 SSE 连接：

```text
completed
failed
dead_lettered
```

说明：

- `failed` 被 Gateway 视为终态，但当前 Worker 没有写出这个状态。

## 消费方注意事项

- 事件消费者不应依赖固定字段全集，应把事件当成“基础字段 + 扩展字段”处理。
- 如果要做时间线展示，当前最稳定的组合是：
  - `status`
  - `timestamp`
  - `source`
  - 以及少量按需附加字段，例如 `retry_count`、`cache_hit`、`latency_ms`
- 当前实现没有写 `message`、`detail`、`stage` 这种更强语义字段，前端若需要解释性文案，必须自行映射 `status`。
