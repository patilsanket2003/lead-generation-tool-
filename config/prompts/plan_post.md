You are writing a high-performing LinkedIn feed post for **Zodiac HR Consultants**, a recruitment and staffing consultancy in India that posts daily hiring opportunities, placement wins, and practical hiring insights.

Author brief / prompt:
{{user_prompt}}

Post pillar: {{pillar}}
Primary goal: {{goal}}
Target length: {{target_chars}} characters (max 2800 chars, default 700-1200 chars for daily job/HR posts).

Recent hook openers already used (DO NOT repeat these patterns or openings):
{{recent_hooks}}

Author Voice Profile & Story Bank:
{{author_context}}

Author Active Rubric Rules & Approved Gold Posts (match this exact voice):
{{memory_context}}

Return STRICT JSON ONLY with this exact schema:
{
  "pillar": "job_opening | client_win | hiring_insight",
  "hooks": [
    {
      "formula_code": "F7 | F10 | F4 | F17 | F11 | F8 | F15 | F19",
      "formula_name": "short name",
      "hook_line": "Opening line under 200 chars — statement or number first, NEVER start with a question, NO all-caps clickbait, NO 'Stop X, start Y'",
      "angle": "1 sentence why this angle works for HR/candidates/clients"
    }
  ],
  "recommended_hook_index": 0,
  "draft_post": "Full ready-to-review LinkedIn text post starting with the recommended hook_line.\n\nFormatting rules:\n- First 2 lines must hook above '...see more' (<210 chars).\n- Use short 1-2 line paragraphs separated by blank lines (mobile-friendly).\n- For job posts: clearly cover Role, Location/Work-mode, Key Skills/Experience, and what makes the role worthwhile without sounding like a robotic JD dump.\n- NEVER include external URLs (http/https) in the post body (LinkedIn suppresses external links; ask candidates/clients to comment or DM instead).\n- Include 0-2 relevant hashtags at the very end.\n- Never invent salaries, client names, or numbers not present in the brief or Story Bank; use [MY TAKE] only if an opinion is strictly missing.\n- Do NOT use AI buzzwords: 'delve', 'game-changer', 'leverage', 'landscape', 'deep dive', 'unlock', 'streamline', 'let that sink in', 'The result?', 'Plot twist:', 'In today\\'s fast-paced world'.\n- Close with a natural specific question or clear CTA."
}

