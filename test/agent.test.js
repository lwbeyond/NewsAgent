import test from "node:test";
import assert from "node:assert/strict";
import { extractJsonObject } from "../src/lib/json.js";

test("extractJsonObject parses plain JSON", () => {
  const result = extractJsonObject('{"ok":true,"items":[1,2,3]}');
  assert.equal(result.ok, true);
  assert.deepEqual(result.items, [1, 2, 3]);
});

test("extractJsonObject parses fenced JSON", () => {
  const result = extractJsonObject("```json\n{\"name\":\"news-agent\"}\n```");
  assert.equal(result.name, "news-agent");
});
