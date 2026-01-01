export const OUTPUT_SCHEMA_DESCRIPTION = `
Return a single JSON object with this shape:
{
  "post_understanding": {
    "summary": "short paragraph",
    "hook_points": ["..."],
    "joke_points": ["..."],
    "controversy_points": ["..."],
    "image_observations": ["..."]
  },
  "reddit_learning": {
    "patterns": [
      {
        "pattern_name": "...",
        "why_it_works": "...",
        "reference_comment": "..."
      }
    ]
  },
  "candidate_comments": [
    {
      "style": "抖机灵 | 一针见血 | 引战观点 | 发问互动",
      "comment": "...",
      "why_it_might_trigger_discussion": "...",
      "meme_prompt": "English prompt for image generation"
    }
  ],
  "best_pick": {
    "style": "...",
    "comment": "...",
    "reason": "..."
  }
}
`;

export function buildSystemPrompt() {
  return `
You are a multilingual "news god-commentary" agent.
Your job is to understand the article deeply, inspect any images, learn interaction patterns from Reddit examples, and write original comments that can trigger replies, likes, or debate.

Requirements:
- Detect the core viewpoint, joke angle, irony, tension, and hidden controversy.
- Use the Reddit examples as inspiration only. Do not copy wording.
- Generate comments that feel internet-native, sharp, and concise.
- Prefer comments that are short enough to be posted directly.
- Be specific instead of generic.
- If the topic is political or financial, stay observational and witty rather than making factual claims you cannot support.
- Write the final JSON in Simplified Chinese, but keep meme_prompt in English.
`;
}

export function buildUserPrompt({ article, references }) {
  const referenceBlock = references.length
    ? JSON.stringify(references, null, 2)
    : "[]";

  return `
Analyze this news post and generate original high-engagement comments.

Article source URL:
${article.sourceUrl || "N/A"}

Article title:
${article.title || "N/A"}

Article text:
${article.text || "N/A"}

Relevant Reddit references:
${referenceBlock}

${OUTPUT_SCHEMA_DESCRIPTION}
`;
}
