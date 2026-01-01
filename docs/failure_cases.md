# 故障场景与处理手册

本文档记录 NewsAgent 在运行和演示中最需要关注的故障场景。目标不是枚举所有 bug，而是说明系统如何面对 Redis、LLM、Reddit、Worker、缓存和图片生成这些不稳定环节。

## Redis 不可用

### 现象

- `npm start` 能启动部分进程，但 Worker 无法连接 Redis。
- `/ops` 中 Redis 或 Worker 状态异常。
- 新任务无法推进，停留在 `queued` 或无法创建。

### 常见原因

- Redis 没有启动。
- `REDIS_ADDR` 配置错误。
- Docker Redis 没拉起或端口被占用。

### 预期行为

- Gateway 可以继续提供静态页面和部分健康信息。
- Worker 应等待或重试连接，而不是吞掉错误。
- 任务处理必须等 Redis 恢复后才能继续。

### 处理方式

1. 确认 Redis 监听地址和端口。
2. 检查 `.env` 中的 `REDIS_ADDR` 和 `SKIP_DOCKER_REDIS`。
3. 重启 Redis。
4. 打开 `/ops` 确认 Redis、Worker 心跳恢复。

## LLM 超时或降级

### 现象

- job 完成但带有 warnings。
- `agent_trace` 中出现 fallback reason。
- `llm_mode=mock` 或 `output_suppressed=true`。

### 常见原因

- API key 缺失或错误。
- 代理/网络不可用。
- 上游超时。
- `LLM_REAL_CALL_BUDGET=0`。
- 模型返回了无法解析的 JSON。

### 预期行为

- Worker 记录 warning 和 fallback reason。
- 不可信 fallback 输出不会写入 semantic cache。
- 没有真实 API 成功且没有缓存命中时，前台可以抑制最终评论输出。

### 处理方式

1. 在 `/ops` 查看 `agent_trace`、`warnings`、`llm_fallback_reason`。
2. 确认 `LLM_BACKEND`、API key、代理、timeout、budget。
3. 先用 `single_llm` 验证一个真实阶段。
4. 再考虑 `full_llm`。

## 新闻抓取失败

### 现象

- 文章正文为空或很短。
- `article_acquisition_agent` confidence 较低。
- warnings 中出现 fetch 或 parse 相关信息。

### 常见原因

- 目标站反爬。
- URL 无效或跳转异常。
- 服务进程无法走浏览器同样的代理。
- 用户未提供正文兜底。

### 预期行为

- 任务不应因为抓取失败直接崩溃。
- Worker 会合并用户输入和抓取结果。
- 如果正文不足，后续 Agent 会带着 warning 降级执行。

### 处理方式

1. 在 `/app` 使用“抓取链接并填入正文”辅助确认 URL。
2. 手动补充标题或正文。
3. 在 `/ops` 查看 article source、diagnostics 和 warnings。

## Reddit 请求失败

### 现象

- Reddit references 为空。
- warnings 中出现 Reddit fetch/search failure。
- 任务仍然可以完成。

### 常见原因

- Reddit 公共 JSON 被限制。
- 代理或网络失败。
- 目标话题没有合适参考。
- 后台关闭了 `reddit_search_enabled`。

### 预期行为

- Reddit 是可选增强，失败不阻断评论生成。
- `reddit_research_agent` 可输出空 patterns 和 warning。
- commentary 阶段不应直接依赖 Reddit 原文。

### 处理方式

1. 查看 `/ops` warnings。
2. 确认代理和 `REDDIT_SEARCH_ENABLED`。
3. 演示稳定性优先时，可以关闭 Reddit。

## Worker 崩溃或重启

### 现象

- `/ops` Worker heartbeat 变旧。
- in-flight 任务长时间不推进。
- Redis pending message 增加。

### 常见原因

- Worker 进程被手动杀掉。
- Python 异常。
- 本地依赖或环境问题。

### 预期行为

- 已入队任务仍留在 Redis。
- stale pending message 可被 `XAUTOCLAIM` 回收。
- 反复失败后进入 dead-letter，而不是静默丢失。

### 处理方式

1. 重启 Worker。
2. 查看 Worker 日志。
3. 在 `/ops` 观察 heartbeat 和任务 timeline。
4. 必要时手动 requeue。

## 输出被抑制

### 现象

- job 状态为 `completed`。
- `/app` 不展示可直接发布的评论。
- output 中存在 `output_suppressed=true`。

### 常见原因

- 没有真实 API 成功结果。
- 没有命中可信缓存。
- fallback 只产生了调试性结果。

### 预期行为

- 系统仍记录完整 trace、warnings 和运行信号。
- 前台说明未展示评论的原因。
- 这属于质量保护，不是 Worker 崩溃。

### 处理方式

1. 查看 `agent_trace` 和 `warnings`。
2. 检查 LLM budget 和 backend。
3. 用 `single_llm` 重试。

## 语义缓存拒绝复用

### 现象

- 看起来有相似任务，但没有 semantic cache hit。
- `cache_reuse_mode=light_rewrite` 或 `reject_reuse`。

### 常见原因

- similarity 未达到阈值。
- topic overlap 太低。
- 旧结果相似但不适合直接复用。

### 预期行为

- 系统宁愿 miss，也不应把不安全旧评论直接复用。
- `/ops` 展示 reuse reason、similarity 和 topic overlap。

### 处理方式

1. 查看 `cache_reuse_reason`。
2. 检查 `SEMANTIC_CACHE_THRESHOLD`。
3. 不要为了演示随意降低阈值。

## 图片生成失败

### 现象

- `image_generation.warnings` 非空。
- 没有真实图片 URL。
- 仍能看到结构化 image prompt。

### 常见原因

- `IMAGE_BACKEND=prompt_only`，本来就不生成图片。
- `IMAGE_REAL_CALL_BUDGET=0`。
- 图片模型 key、代理、timeout 或 provider 出错。

### 预期行为

- 图片生成不影响主评论任务。
- prompt_only 始终可作为降级结果。
- 真实图片失败只写 warning。

### 处理方式

1. 确认 `generate_images=true`。
2. 查看 `IMAGE_BACKEND` 和 `IMAGE_REAL_CALL_BUDGET`。
3. 先用 `mock` 后端验证 UI。
4. 再切真实 provider。

## 可靠性总结

NewsAgent 的可靠性重点不是“永远成功”，而是“不隐藏失败”：

- 失败会记录 warning。
- 可恢复失败会 retry。
- 终态失败会 dead-letter。
- 不可信输出会 suppress。
- 可选外部依赖会降级。
- `/ops` 能解释每一步发生了什么。
