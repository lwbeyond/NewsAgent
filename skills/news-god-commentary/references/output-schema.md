# Output Schema

The skill should steer the model toward a single JSON object:

```json
{
  "post_understanding": {
    "summary": "一句话总结帖子在说什么",
    "hook_points": ["最容易引发互动的切口"],
    "joke_points": ["笑点、反差、槽点"],
    "controversy_points": ["潜在争议点"],
    "image_observations": ["从图里读到的信息"]
  },
  "reddit_learning": {
    "patterns": [
      {
        "pattern_name": "套路名",
        "why_it_works": "为什么这类评论容易爆",
        "reference_comment": "参考评论"
      }
    ]
  },
  "candidate_comments": [
    {
      "style": "抖机灵 | 一针见血 | 引战观点 | 发问互动",
      "comment": "原创评论",
      "why_it_might_trigger_discussion": "为什么它可能带动互动",
      "meme_prompt": "English meme prompt"
    }
  ],
  "best_pick": {
    "style": "推荐风格",
    "comment": "推荐先发的那条",
    "reason": "推荐原因"
  }
}
```
