# Agent I/O 契约

## 目的

统一 NewsAgent 中所有 Agent 的输入输出，避免每个阶段自己拼字段，导致 prompt、trace、前端和 ops 不一致。

## Agent 列表

| Agent | 是否必需 | 职责 |
|---|---:|---|
| article_acquisition_agent | yes | 自动抓取链接、合并用户输入、提取正文和图片 |
| understanding_agent | yes | 理解新闻、图片、争议、笑点和 hook |
| reddit_research_agent | optional | 学习相邻话题高互动评论套路 |
| local_rag_agent | optional | 检索本地/Chroma 风格样本 |
| commentary_agent | yes | 生成四种评论候选 |
| image_prompt_agent | optional | 生成 meme prompt 或图片生成 prompt |
| critic_agent | optional | 检查事实、低俗、重复和跑题风险 |

## AgentInput

```json
{
  "job_id": "string",
  "agent_name": "string",
  "task": "string",
  "context": {
    "article": {},
    "understanding": {},
    "reddit_research": {},
    "local_rag": {},
    "comments": []
  },
  "constraints": {
    "language": "zh-CN",
    "no_fabrication": true,
    "avoid_direct_copy": true,
    "style_targets": ["funny", "sharp", "controversial", "question"]
  },
  "tools": {
    "can_fetch_url": true,
    "can_search_reddit": false,
    "can_call_llm": true,
    "can_generate_image": false
  },
  "runtime": {
    "agent_mode": "mock|single_llm|full_llm",
    "llm_backend": "mock|siliconflow|openai_compatible",
    "budget_remaining": 0
  }
}
```

## AgentOutput

```json
{
  "agent_name": "string",
  "status": "ok|skipped|fallback|failed",
  "observations": [],
  "artifacts": {},
  "confidence": 0.0,
  "warnings": [],
  "next_hints": [],
  "llm_usage": {
    "backend": "mock",
    "model": "",
    "tokens_in": 0,
    "tokens_out": 0,
    "cost_estimate": 0
  },
  "latency_ms": 0
}
```

## Trace 事件

Every agent must emit:

```json
{
  "stage": "agent_completed",
  "agent": "understanding_agent",
  "status": "ok",
  "latency_ms": 1234,
  "summary": "extracted 3 hooks and 2 image signals",
  "warnings": []
}
```

## 规则

1. Agent 不直接写最终 job hash；由 pipeline runner 汇总。
2. Agent 可以写 event，但应通过 `observability/events.py`。
3. Agent 不直接读取 Redis。
4. Agent 的输出必须可 JSON 序列化。
5. 面向前台的文本和面向 ops 的 debug 字段分开。
