# Reddit Research Agent 契约

## 问题

当前 Reddit 学习容易退化成“复制几条热评”。这不够像 Agent，也容易和当前新闻不相关。

Reddit Research Agent 的目标不是搬运评论，而是总结可迁移的互动机制。

## 输入

```json
{
  "article": {
    "title": "...",
    "summary": "...",
    "topics": ["royal", "war memorial"],
    "controversies": ["..."]
  },
  "search_results": [
    {
      "title": "...",
      "url": "...",
      "score": 1000,
      "comments": ["..."]
    }
  ]
}
```

## 输出

```json
{
  "query": "string",
  "references": [
    {
      "title": "string",
      "url": "string",
      "score": 0,
      "relevance": 0.0,
      "reason": "why this reference is related"
    }
  ],
  "patterns": [
    {
      "name": "错位类比",
      "mechanism": "把严肃事件转成日常场景，制造反差",
      "why_it_works": "降低理解门槛，也更容易引发回复",
      "usable_for_current_article": true,
      "rewrite_hint": "把纪念仪式类比成公司年会流程",
      "risk": "可能显得不尊重"
    }
  ],
  "anti_patterns": [
    {
      "name": "过度冒犯当事人",
      "reason": "新闻涉及死亡/灾难时不适合玩梗"
    }
  ],
  "confidence": 0.72,
  "warnings": []
}
```

## Prompt 要求

Prompt 必须要求 LLM：

1. 避免复制 Reddit 评论原文。
2. 提取可复用的表达/互动套路。
3. 解释每个套路为什么有效。
4. 检查它和当前新闻的相关性。
5. 标记风险和不适合使用的反模式。

## 前端展示

用户前台：
- 展示 2-3 条“互动套路”
- 每条显示 mechanism、rewrite_hint、risk

运维后台：
- 展示 references、score、relevance、raw snippets

## 验收标准

1. Commentary Agent consumes `patterns`, not raw Reddit comments.
2. If relevance is low, Reddit Research Agent returns `warnings` and empty `patterns`.
3. Long Reddit snippets must be truncated in UI.
