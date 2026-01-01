---
name: news-god-commentary
description: Analyze a news article or social post, infer its hook, joke angle, controversy, and image-based signals, learn from successful Reddit comment patterns, and generate original high-engagement comments plus optional meme ideas. Use when Codex needs to turn news content, screenshots, charts, or article links into sharp social replies, "神评论", or comment-drafting workflows.
---

# News God Commentary

Use this skill to build or run a repeatable "read post -> learn interaction patterns -> write original comments" workflow.

Read [references/workflow.md](references/workflow.md) when you need the full step order.
Read [references/output-schema.md](references/output-schema.md) when you need the target JSON contract.

## Quick Start

1. Normalize the input into:
   - source URL
   - article title
   - article text
   - image URLs
2. Understand the post before writing:
   - what happened
   - why people care
   - what is funny, annoying, or contradictory
   - what the image adds
3. Retrieve adjacent Reddit examples and identify why the best comments worked.
4. Write multiple original comments in different styles.
5. If useful, return an English meme prompt for each comment.
6. Only publish automatically when the platform integration is known and safe.

## Core Rules

- Learn the pattern from Reddit comments, but do not copy wording.
- Prefer short comments that can be posted directly.
- Make each candidate feel distinct, not like four paraphrases.
- Keep factual claims tied to the article context.
- When the topic is sensitive, stay witty and observational instead of escalating into unsafe abuse.

## Comment Shapes

- `抖机灵`: use irony, compression, and a clear punchline.
- `一针见血`: summarize the real incentive, hypocrisy, or contradiction in one hit.
- `引战观点`: create tension through a provocative framing, but keep it platform-safe.
- `发问互动`: ask a sharp question that forces readers to take a side.

## Decision Notes

- If the post includes screenshots, charts, or memes, mention what the image changes about the interpretation.
- If Reddit retrieval fails, keep the workflow moving and write comments from the post understanding alone.
- If a platform-specific posting flow is unavailable, return the best candidate plus a publish-ready payload instead of pretending the post was sent.

## Output

Default to a single JSON object that follows [references/output-schema.md](references/output-schema.md).
