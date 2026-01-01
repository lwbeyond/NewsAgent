# Image Prompt / Image Generation 规格

## 目标

补齐图片生成链路，但默认不花钱、不依赖真实图片模型。

## 模式

```env
IMAGE_BACKEND=prompt_only|mock|siliconflow|openai_compatible
IMAGE_REAL_CALL_BUDGET=0
```

默认本地模式是 `prompt_only`。它只生成结构化 prompt，不调用付费图片 API。

`mock` 返回确定性的 `mock://image/<prompt_id>` URL，用于 UI 和 trace 演示。

`siliconflow` 和 `openai_compatible` 是可插拔 adapter。缺少 key、预算不足、超时或 provider 报错时，只写 warnings，并保持评论任务完成。

## Agent

`image_prompt_agent`

输入：
- article understanding
- generated comments
- image_urls
- safety constraints

输出：

```json
{
  "mode": "prompt_only",
  "prompts": [
    {
      "type": "meme",
      "prompt": "中文描述...",
      "negative_prompt": "不要血腥、不要真实人物恶搞...",
      "reason": "why this image matches the comment"
    }
  ],
  "images": [],
  "warnings": []
}
```

如果真实图片生成成功：

```json
{
  "images": [
    {
      "url": "file_or_remote_url",
      "provider": "siliconflow",
      "prompt_id": "..."
    }
  ]
}
```

## UI 展示

- `generate_images=false`：在每条评论下展示 meme prompt。
- `prompt_only`：展示结构化 image prompt 卡片。
- 存在真实图片：展示图片 gallery。
- 图片生成失败：展示 warning，但保留评论结果。

前端读取 `output.image_generation`：

```json
{
  "mode": "prompt_only",
  "backend": "prompt_only",
  "prompts": [],
  "images": [],
  "warnings": []
}
```

## 验收标准

1. 关闭图片生成不影响评论生成。
2. `prompt_only` 模式至少产生一个 image prompt。
3. API 失败会记录 warning，但不会让整个 job 失败。
4. `/ops` 展示 image backend 和 budget。
5. 只有 `generate_images=true` 时，`agent_trace` 才包含 `image_prompt_agent`。
