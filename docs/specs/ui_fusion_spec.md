# UI Fusion 规格

## 目标

把旧 `public/` 的高级视觉风格迁移到当前主线 `/app`，但保留新系统的异步任务、SSE timeline、Agent Trace 和结果展示。

## 来源与目标

旧视觉参考：
- `public/index.html`
- `public/styles.css`
- `public/app.js`

当前主线：
- `gateway/internal/api/web/app/index.html`
- `gateway/internal/api/web/app/styles.css`
- `gateway/internal/api/web/app/app.js`

Go Gateway 使用 embed 打包 `gateway/internal/api/web/app`，所以不能只改根目录 `public/`。

## 布局

### 首屏

保留旧版大标题和右侧 floating cards：

```text
AI + SKILLS WORKFLOW
新闻神评论 Agent

看懂新闻和配图，学习 Reddit 高互动评论套路，再原创出能带动回复的神评论。
```

右侧三张卡：
- Hook Detection: 争议 / 反差 / 笑点
- Pattern Mining: Reddit 高互动套路学习
- Comment Forge: 原创评论 + Meme Prompt

### 输入区

输入区不再占满第一屏：

- 新闻链接
- 标题
- 正文
- 图片 URL
- 图片生成 checkbox
- 高级设置折叠

### 异步时间线

必须保留并强化：

```text
入队 -> 认领 -> 抓取 -> 理解 -> RAG -> Reddit -> 生成 -> 完成
```

### 输出区

输出区分成：

1. 帖子理解
2. Reddit 学习套路
3. 本地/Chroma 样本
4. 可直接发的评论草稿
5. Meme/Image Prompt
6. Warnings / 降级说明

## CSS 修复

长 URL 和长 JSON 必须兼容：

```css
.url-text,
.card,
pre,
textarea,
.event-json {
  overflow-wrap: anywhere;
  word-break: break-word;
}

.truncate-one-line {
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}

.truncate-multiline {
  display: -webkit-box;
  -webkit-line-clamp: 3;
  -webkit-box-orient: vertical;
  overflow: hidden;
}
```

## JS 工具函数

```js
function middleEllipsis(value, head = 36, tail = 18) {
  if (!value || value.length <= head + tail + 3) return value || "";
  return `${value.slice(0, head)}...${value.slice(-tail)}`;
}
```

用于：
- URL display
- Redis keys
- job IDs if needed
- source links

## 验收标准

1. `/app` looks closer to old `public/` hero page.
2. User can still submit a job.
3. SSE timeline still updates.
4. Long URLs do not break layout.
5. Advanced controls are collapsed by default.
6. `/ops` is not affected.
