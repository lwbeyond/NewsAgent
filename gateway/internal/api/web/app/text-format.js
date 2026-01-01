export function compactDiagnosticText(value, options = {}) {
  const text = String(value ?? "").replace(/\s+/g, " ").trim();
  const head = options.head ?? 120;
  const tail = options.tail ?? 80;
  const limit = options.limit ?? head + tail + 28;
  if (text.length <= limit) return text;
  return `${text.slice(0, head)} ... (${text.length} chars) ... ${text.slice(-tail)}`;
}
