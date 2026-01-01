# Reddit RAG Seed Spec

## Goal

Build a small offline Reddit public-signal sampler that turns a bounded number of high-engagement comments into reusable expression-pattern JSONL examples for the existing local RAG pipeline.

The output must not store Reddit comment bodies. Raw comments are only transient signals used to classify the reusable pattern.

This phase improves the knowledge-base source. It does not change the runtime job pipeline.

## Scope

Create:

```text
scripts/seed_reddit_patterns.py
tests/test_reddit_rag_seed.py
```

Do not modify:

```text
worker/pipeline/runner.py
gateway/internal/api/
gateway/internal/api/web/
worker/stores/
worker/llm.py
```

## Safety Boundaries

The sampler is intentionally small and conservative:

1. Default mode reads a local fixture and does not access the network.
2. Network mode requires `--allow-network`.
3. Network mode only sends `GET` requests to `www.reddit.com`.
4. No login, cookies, credential use, proxy pools, browser automation, bypass behavior, or concurrent fetching.
5. Each request has a timeout.
6. Requests are rate-limited with a delay between calls.
7. `--max-total` is capped at 100.
8. Tests must not depend on network access.
9. Samples are expression-pattern references only. They are not training data and are not final generated comments.
10. Output JSONL must not include raw Reddit comment text.

## Input Modes

Fixture mode:

```powershell
python scripts/seed_reddit_patterns.py --fixture tests/fixtures/reddit_sample.json --output data/patterns.reddit.jsonl
```

Network mode:

```powershell
python scripts/seed_reddit_patterns.py --allow-network --query "ai valuation" --output data/patterns.reddit.jsonl --post-limit 3 --comment-limit 4 --max-total 100 --delay-ms 1500
```

English pattern mode for foreign-news topics:

```powershell
python scripts/seed_reddit_patterns.py --allow-network --query "ai valuation market hype" --output data/patterns.reddit.jsonl --post-limit 12 --comment-limit 12 --max-total 100 --delay-ms 800 --pattern-language en
```

`--pattern-language` defaults to `zh-CN`. When set to `en`, the sampler keeps the existing Chinese `style` enum for compatibility, but writes English `text`, `pattern_name`, `mechanism`, `rewrite_hint`, `risk`, and `language=en`.

## Output Contract

Each output line is JSON:

```json
{
  "id": "reddit:<post_id>:<comment_id>",
  "text": "表达模式：逼站队提问。机制：... 改写提示：... 风险：...",
  "style": "抖机灵",
  "source": "reddit_pattern",
  "topic": "post title subreddit",
  "language": "zh-CN",
  "tone": "wry",
  "tags": ["reddit", "pattern", "subreddit-name", "逼站队提问"],
  "url": "https://www.reddit.com/r/example/comments/post/comment/",
  "score": 123,
  "subreddit": "example",
  "pattern_name": "逼站队提问",
  "mechanism": "把复杂新闻压缩成一个必须表态的问题",
  "rewrite_hint": "围绕当前新闻追问谁受益、谁买单、谁承担后果",
  "risk": "问题过尖锐时可能显得预设立场"
}
```

Required fields for RAG compatibility:

- `id`
- `text`
- `style`
- `source`
- `topic`
- `language`
- `tone`
- `tags`

Extra fields are allowed because `worker.retrieval.local_rag.load_comment_examples()` ignores unknown fields.

English rows use the same contract:

```json
{
  "id": "reddit:<post_id>:<comment_id>",
  "text": "Pattern: Incentive Translation. Mechanism: ... Rewrite hint: ... Risk: ...",
  "style": "一针见血",
  "source": "reddit_pattern",
  "topic": "post title subreddit",
  "language": "en",
  "tone": "sharp",
  "tags": ["reddit", "pattern", "technology", "Incentive Translation"],
  "url": "https://www.reddit.com/r/example/comments/post/comment/",
  "score": 123,
  "subreddit": "technology",
  "pattern_name": "Incentive Translation",
  "mechanism": "Translate a grand narrative into incentives, costs, resources, or responsibility.",
  "rewrite_hint": "Contrast what is said on the surface with who actually gains or pays.",
  "risk": "Over-compression can imply motives that the article has not proven."
}
```

## Filtering Rules

Drop comments when:

- body is empty
- body is `[deleted]` or `[removed]`
- author looks like a bot
- score is below `--min-score`
- cleaned text is shorter than `--min-length`
- text is mostly URLs
- text is longer than `--max-length` after cleanup

## Style Heuristics

Use deterministic heuristics:

- contains `?` -> `发问互动` / `questioning`
- contains strong contrast words like `but`, `actually`, `basically`, `just` -> `一针见血` / `sharp`
- contains meme/laugh markers like `lol`, `lmao`, `meme` -> `抖机灵` / `wry`
- otherwise -> `引战观点` / `provocative`

## Pattern Mapping

The sampler maps style signals into reusable pattern records:

- `发问互动` -> `逼站队提问`: force a clear stance by asking who benefits, who pays, or who is responsible.
- `一针见血` -> `利益翻译`: translate a grand narrative into incentives, costs, resources, or responsibility.
- `抖机灵` -> `梗化压缩`: compress an abstract topic into a contrast that is easy to riff on.
- `引战观点` -> `立场挑明`: name the value conflict without inventing facts.

When `--pattern-language en` is used, the same style signals map to English pattern names:

- `发问互动` -> `Forced-Stance Question`
- `一针见血` -> `Incentive Translation`
- `抖机灵` -> `Meme Compression`
- `引战观点` -> `Value-Conflict Framing`

## Acceptance

1. Fixture mode generates valid JSONL.
2. Network mode is blocked unless `--allow-network` is present.
3. `--max-total` cannot exceed 100.
4. Duplicate ids are skipped when appending to an existing output file.
5. Output rows use `source=reddit_pattern`.
6. Output `text` contains the reusable pattern, mechanism, rewrite hint, and risk, not the raw comment body.
7. English rows are supported with `--pattern-language en` and still avoid raw comment bodies.
8. Tests cover filtering, style classification, pattern extraction, fixture conversion, duplicate handling, English output, and network guardrails.

## Seed Snapshot

The checked-in `data/patterns.reddit.jsonl` seed currently contains 200 rows:

- 100 `zh-CN` expression-pattern rows.
- 100 `en` expression-pattern rows for foreign-news style topics.
- 0 raw comment body fields (`body` / `raw_comment`).

Chroma remains optional. It is a vector backend, not a reranker; reranking would be a separate future stage after initial retrieval.
