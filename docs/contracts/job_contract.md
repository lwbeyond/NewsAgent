# 任务契约

本文档只描述当前代码已经实现的任务契约，不新增、不推演未来字段。

相关实现入口：

- `gateway/internal/job/model.go`
- `gateway/internal/api/server.go`
- `worker/main.py`

## 范围

本契约覆盖三类内容：

1. `POST /api/jobs` 的请求与响应
2. Redis `job:{job_id}` hash 的当前字段
3. Worker 处理过程中 `status` 的实际取值

## 标准状态名

Gateway 和 Worker 现在维护同一套显式状态常量：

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

约定：

- job `status` 使用这套名字。
- job event stream 的事件名也使用这套名字。
- 事件名与状态名一一对应，不再额外定义另一套 event label。

## 创建任务请求

Gateway 当前接收的请求体字段如下：

| 字段 | 类型 | 是否必需 | 说明 |
|---|---|---|---|
| `url` | string | conditional | `url` / `title` / `text` 三者至少一个非空 |
| `title` | string | conditional | 同上 |
| `text` | string | conditional | 同上 |
| `image_urls` | string[] | no | 会去掉空字符串 |
| `style` | string | no | 空值会被规范化为 `sarcastic` |
| `agent_mode` | string | no | `mock` / `single_llm` / `full_llm`，其他值回落为 `mock` |
| `client_id` | string | no | 会被清洗，只保留字母、数字、`-`、`_` |
| `enable_rag` | boolean | no | 默认 `false` |
| `enable_reddit` | boolean | no | 默认 `false` |
| `enable_exact_cache` | boolean | no | 默认 `false` |
| `enable_semantic_cache` | boolean | no | 默认 `false` |
| `generate_images` | boolean | no | 默认 `false` |

## 创建任务响应

当前 `POST /api/jobs` 成功时返回：

```json
{
  "job_id": "<uuid>",
  "status": "queued"
}
```

HTTP 状态码为 `202 Accepted`。

## Redis 任务 Hash

Redis key：

```text
job:{job_id}
```

说明：

- Redis hash 中所有值都以字符串形式存储。
- JSON 结构字段在 Redis 中也是 JSON 字符串，不是嵌套对象。
- Gateway 负责写入初始字段，Worker 负责补充运行结果和诊断字段。

### Gateway 初始字段

下列字段由 Gateway 在创建任务时写入：

| 字段 | Redis 类型 | 负责人 | 说明 |
|---|---|---|---|
| `job_id` | string | gateway | 任务 ID。当前实现不写 `id`，只写 `job_id` |
| `status` | string | gateway | 初始值为 `queued` |
| `retry_count` | stringified int | gateway | 初始值为 `0` |
| `url` | string | gateway | 去掉前后空白 |
| `title` | string | gateway | 去掉前后空白 |
| `text` | string | gateway | 去掉前后空白 |
| `image_urls` | JSON string | gateway | 形如 `["..."]` |
| `style` | string | gateway | 默认为 `sarcastic` |
| `agent_mode` | string | gateway | 规范化后写入 |
| `client_id` | string | gateway | 清洗后的 client ID |
| `enable_rag` | `"true"` / `"false"` | gateway | 布尔字符串 |
| `enable_reddit` | `"true"` / `"false"` | gateway | 布尔字符串 |
| `enable_exact_cache` | `"true"` / `"false"` | gateway | 布尔字符串 |
| `enable_semantic_cache` | `"true"` / `"false"` | gateway | 布尔字符串 |
| `generate_images` | `"true"` / `"false"` | gateway | 布尔字符串 |
| `created_at` | RFC3339Nano string | gateway | UTC |
| `updated_at` | RFC3339Nano string | gateway | UTC |

### 重新入队字段

`POST /api/jobs/{job_id}/requeue` 会额外更新：

| 字段 | Redis 类型 | 负责人 | 说明 |
|---|---|---|---|
| `status` | string | gateway/ops | 重置为 `queued` |
| `retry_count` | stringified int | gateway/ops | 重置为 `0` |
| `updated_at` | RFC3339Nano string | gateway/ops | UTC |
| `requeued_at` | RFC3339Nano string | gateway/ops | UTC |
| `requeued_by` | string | gateway/ops | 固定为 `ops` |

### Worker 运行与结果字段

Worker 会按处理路径补充下列字段。不是每个任务都会拥有全部字段。

| 字段 | Redis 类型 | 负责人 | 说明 |
|---|---|---|---|
| `status` | string | worker | 见下方状态枚举 |
| `updated_at` | RFC3339 string | worker | 由 `set_status()` 更新 |
| `delivery_source` | string | worker | `new` 或 `reclaimed` |
| `claimed_by` | string | worker | 最近 claim / 处理该任务的 Worker consumer，例如 `worker-1` |
| `last_error` | string | worker | 重试前记录错误 |
| `requeue_source` | string | worker | 当前重试来源 |
| `output` | JSON string | worker | 最终输出 JSON |
| `retrieval` | JSON string | worker | RAG 检索结果 JSON |
| `warnings` | JSON string | worker | warning 数组 |
| `agent_trace` | JSON string | worker | agent 调用轨迹数组 |
| `latency_ms` | stringified int | worker | 总耗时 |
| `cache_hit` | string | worker | `exact` / `semantic` / `miss` |
| `cache_reuse_mode` | string | worker | semantic cache direct reuse mode |
| `cache_reuse_reason` | string | worker | semantic cache direct reuse reason |
| `cache_topic_overlap` | stringified float | worker | semantic cache topic overlap |
| `cache_similarity` | stringified float | worker | 仅 semantic cache 命中时写入 |
| `llm_requested_backend` | string | worker | 实际请求时使用的后端 |
| `llm_provider` | string | worker | 当前 provider 标识 |
| `llm_mode` | string | worker | 当前实现只写 `mock` 或 `api` |
| `llm_real_call_budget` | stringified int | worker | 完成时写入 |
| `llm_real_calls_used` | stringified int | worker | 完成时写入 |
| `llm_fallback_reason` | string | worker | 有 fallback 时写入 |
| `image_backend` | string | worker | 完成时写入，当前图片后端 |
| `image_real_call_budget` | stringified int | worker | 完成时写入，当前图片调用预算 |
| `retrieval_backend` | string | worker | `memory` 或 `chroma` 等 |
| `reddit_count` | stringified int | worker | Reddit 参考数量 |
| `reddit_references` | JSON string | worker | Reddit 参考 JSON |
| `article_title` | string | worker | 抓取/归一化后的文章标题 |
| `article_text_preview` | string | worker | 截断后的正文预览 |
| `article_image_urls` | JSON string | worker | 图片 URL 数组 |
| `agent_pipeline` | string | worker | 当前固定值为 `understanding_agent -> reddit_research_agent -> commentary_agent` |
| `agent` | string | worker | 中间阶段使用，例如 `understanding_agent` |
| `query_preview` | string | worker | 检索或 Reddit 查询预览 |
| `retrieved_count` | stringified int | worker | 生成阶段写入 |
| `llm_backend` | string | worker | 仅中间 `generating` 状态写入，不保证完成后仍存在 |
| `error` | string | worker | 仅 dead-letter 路径写入 |
| `dead_letter_stream` | string | worker | 仅 dead-letter 路径写入 |
| `dead_letter_source` | string | worker | 仅 dead-letter 路径写入 |

## 状态生命周期

当前实现里，`status` 既表达任务生命周期，也直接承担前端/运维时间线阶段。

当前实现实际会被写入 `job:{job_id}` 和 `job:{job_id}:events` 的状态值：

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

- `failed` 已进入 Gateway/Worker 的共享常量集合。
- 但当前 Worker 处理路径还不会真正写出 `failed`，而是进入 `retrying` 或 `dead_lettered`。

### 状态语义

| 状态 | 写入方 | 含义 |
|---|---|---|
| `queued` | gateway | 已入队，等待 Worker 消费 |
| `running` | worker | Worker 已 claim 到任务，并写入 `claimed_by` |
| `understanding` | worker | 正在执行文章理解阶段 |
| `retrieving` | worker | 正在做本地 RAG 检索 |
| `reddit_searching` | worker | 正在拉取/分析 Reddit 参考 |
| `generating` | worker | 正在生成评论 |
| `retrying` | worker | 本次处理失败，已重新投递到主 stream |
| `completed` | worker | 任务完成，包括 cache hit 的快速完成 |
| `dead_lettered` | worker | 超过最大重试次数后进入死信流 |

## 输出载荷结构

当 `status=completed` 且存在 `output` 时，`output` 当前是一个 JSON 字符串，解码后结构大致如下：

```json
{
  "article": {
    "source_url": "string",
    "title": "string",
    "text_preview": "string",
    "image_urls": ["string"]
  },
  "post_understanding": {},
  "reddit_learning": {},
  "reddit_references": [],
  "candidate_comments": [],
  "best_pick": {},
  "meme_assets": [],
  "image_generation": {
    "mode": "disabled|prompt_only|mock|siliconflow|openai_compatible",
    "backend": "prompt_only",
    "prompts": [],
    "images": [],
    "warnings": []
  },
  "agent_trace": [],
  "comments": [],
  "output_suppressed": true,
  "suppression_reason": "string",
  "warnings": []
}
```

说明：

- 当没有真实 API 成功结果且也没有 Redis cache 命中时，当前实现会返回 `output_suppressed=true`。
- `candidate_comments` 和 `best_pick` 在这种情况下可能为空。

## 检索载荷结构

`retrieval` 当前是 JSON 字符串，解码后结构如下：

```json
{
  "top_k": 0,
  "examples": [
    {
      "id": "string",
      "text": "string",
      "style": "string",
      "source": "string",
      "topic": "string",
      "language": "string",
      "tone": "string",
      "tags": ["string"],
      "score": 0.0
    }
  ]
}
```

## 消费方注意事项

- 前端和运维页面当前都是通过 Gateway API 读取 job hash，不直接访问 Redis。
- 消费方不应假设 hash 中存在原生 JSON 类型；需要自行反序列化 `output`、`retrieval`、`warnings`、`agent_trace` 等字符串字段。
- 如果只关心稳定展示，优先依赖：
  - `job_id`
  - `status`
  - `title`
  - `output`
  - `retrieval`
  - `warnings`
  - `agent_trace`
  - `latency_ms`
  - `cache_hit`
