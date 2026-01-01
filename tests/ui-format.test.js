import test from "node:test";
import assert from "node:assert/strict";

import { compactDiagnosticText as compactAppText } from "../gateway/internal/api/web/app/text-format.js";
import { buildRagExampleDisplay } from "../gateway/internal/api/web/app/rag-display.js";
import { compactDiagnosticText as compactOpsText } from "../gateway/internal/api/web/ops/text-format.js";

test("compactDiagnosticText keeps short text unchanged", () => {
  assert.equal(compactAppText("short warning"), "short warning");
  assert.equal(compactOpsText("short warning"), "short warning");
});

test("compactDiagnosticText compresses long diagnostic text with a count", () => {
  const raw = "llm_request_failed: " + "malformed JSON ".repeat(80) + "tail marker";
  const compacted = compactAppText(raw, { head: 40, tail: 24 });

  assert.match(compacted, /^llm_request_failed:/);
  assert.match(compacted, /tail marker$/);
  assert.match(compacted, /\.\.\. \(\d+ chars\) \.\.\./);
  assert.ok(compacted.length < raw.length);
});

test("buildRagExampleDisplay labels reddit pattern hits as expression patterns", () => {
  const display = buildRagExampleDisplay({
    source: "reddit_pattern",
    pattern_name: "逼站队提问",
    style: "发问互动",
    score: 0.91,
    backend: "memory",
    text: "表达模式：逼站队提问。机制：把复杂新闻压缩成一个必须表态的问题。",
    rewrite_hint: "围绕当前新闻追问谁受益、谁买单。",
    risk: "问题过尖锐时可能显得预设立场。",
    url: "https://www.reddit.com/r/technology/comments/p1/example/c1/",
    topic: "ai valuation",
    tone: "questioning",
    tags: ["reddit", "pattern", "technology"],
  });

  assert.equal(display.isPattern, true);
  assert.equal(display.title, "表达模式 · 逼站队提问 · score 0.91");
  assert.equal(display.sourceLine, "backend=memory · source=reddit_pattern");
  assert.equal(display.linkLabel, "来源链接");
  assert.equal(display.linkUrl, "https://www.reddit.com/r/technology/comments/p1/example/c1/");
  assert.match(display.rewriteHint, /谁受益/);
  assert.match(display.risk, /预设立场/);
});
