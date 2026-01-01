# Chroma 集成规格

## 目标

让 Chroma 成为可选但真实可跑的向量后端。

## 当前默认值

```env
VECTOR_BACKEND=memory
```

Memory backend 适合作为零依赖本地演示方案。Chroma 是可选增强。

## 文件

新增或补齐：

```text
worker/retrieval/chroma_store.py
scripts/seed_chroma.py
```

## 安装与初始化

```powershell
pip install -r worker/requirements-optional.txt
python scripts/seed_chroma.py
```

`scripts/seed_chroma.py` 会读取仓库根目录 `.env`，并允许当前 shell 中显式设置的环境变量覆盖 `.env`，用于一次性调试不同 `COMMENTS_DATA_PATH`。

`.env`:

```env
VECTOR_BACKEND=chroma
CHROMA_PATH=data/chroma
CHROMA_COLLECTION=news_comment_examples
```

## 数据来源

```text
data/comments.jsonl
```

每条记录：

```json
{
  "id": "string",
  "text": "string",
  "style": "funny|sarcastic|sharp|question",
  "source": "manual",
  "tags": ["politics", "celebrity"]
}
```

## 检索输出

```json
{
  "backend": "chroma",
  "items": [
    {
      "text": "...",
      "style": "funny",
      "source": "manual",
      "score": 0.82,
      "reason": "topic/style match"
    }
  ]
}
```

## 验收标准

1. `VECTOR_BACKEND=memory` 在没有可选依赖时仍可运行。
2. 安装可选依赖并 seed 后，`VECTOR_BACKEND=chroma` 可运行。
3. `/ops` 展示 vector backend。
4. `/app` 展示本地样本的 backend 和 score。
