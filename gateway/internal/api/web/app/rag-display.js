export function buildRagExampleDisplay(example) {
  const tags = Array.isArray(example.tags) ? example.tags : [];
  const isPattern = example.source === "reddit_pattern" || tags.includes("pattern");
  const score = example.score ?? "n/a";
  const patternName = example.pattern_name || example.style || "表达模式";

  if (isPattern) {
    return {
      isPattern: true,
      title: `表达模式 · ${patternName} · score ${score}`,
      body: example.text || "",
      sourceLine: `backend=${example.backend || "memory"} · source=${example.source || "n/a"}`,
      topicLine: `topic=${example.topic || "n/a"} · tone=${example.tone || "n/a"}`,
      relevanceLine: `topic_overlap=${formatDisplayNumber(example.topic_overlap)} · ${example.relevance_reason || "kept by score"}`,
      tags,
      rewriteHint: example.rewrite_hint || "",
      risk: example.risk || "",
      linkLabel: example.url ? "来源链接" : "",
      linkUrl: example.url || "",
    };
  }

  return {
    isPattern: false,
    title: `${example.style || "sample"} · score ${score}`,
    body: example.text || "",
    sourceLine: `backend=${example.backend || "memory"} · source=${example.source || "n/a"}`,
    topicLine: `topic=${example.topic || "n/a"} · tone=${example.tone || "n/a"}`,
    relevanceLine: `topic_overlap=${formatDisplayNumber(example.topic_overlap)} · ${example.relevance_reason || "kept by score"}`,
    tags,
    rewriteHint: "",
    risk: "",
    linkLabel: "",
    linkUrl: "",
  };
}

function formatDisplayNumber(value) {
  if (value === undefined || value === null || value === "") return "n/a";
  const number = Number(value);
  if (Number.isNaN(number)) return String(value);
  return number.toFixed(2);
}
