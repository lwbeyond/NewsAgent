# Article Acquisition Agent 规格

## 目标

用户可以只填新闻 URL，Worker 后台自动抓取正文和图片，并把抓取结果交给后续理解 Agent。

## 背景

当前前台的“抓取链接并填充正文”更像手动工具。为了靠近 AI Agent 应用，Worker 也应具备获取上下文的能力。前台 preview 只是辅助，不是必要条件。

## 新增 Agent

`worker/agents/article_acquisition.py`

## 职责

1. 规范化 URL。
2. 抓取新闻正文。
3. 标题缺失时提取标题。
4. 提取图片 URL。
5. 合并用户手动提供的正文、标题和图片。
6. 生成 confidence 分数。
7. 输出 warnings 和 diagnostics。

## 输出

```json
{
  "title": "string",
  "canonical_url": "string",
  "text": "string",
  "summary_hint": "string",
  "image_urls": [],
  "source": "user_text|direct_fetch|preview_payload|mixed|failed",
  "confidence": 0.0,
  "diagnostics": {
    "fetch_method": "direct|jina|none",
    "http_status": 200,
    "content_length": 12345
  },
  "warnings": []
}
```

## Pipeline 位置

改造前：

```text
job -> exact cache -> semantic cache -> fetch article -> understanding
```

改造后：

```text
job -> exact cache -> semantic cache -> article_acquisition_agent -> understanding_agent
```

## 前端行为

- 用户可点击“抓取链接并填充正文”，但也可以不点直接提交。
- 如果正文为空但 URL 存在，提交仍然有效。
- 结果区展示“正文来源”。

## 验收标准

1. 只输入 URL 也能完成 mock job。
2. 坏 URL 会产生 warning，但不会导致 Worker 崩溃。
3. `/ops` 任务详情可以看到 article packet。
4. 长 URL 在 UI 中截断展示，并通过 title tooltip 保留完整值。
