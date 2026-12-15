CREATE TABLE IF NOT EXISTS post_drafts (
    id SERIAL PRIMARY KEY,
    source_channel TEXT NOT NULL DEFAULT 'web',
    user_prompt TEXT NOT NULL,
    pillar TEXT NOT NULL DEFAULT 'job_opening',
    goal TEXT NOT NULL DEFAULT 'comments',
    chosen_formula TEXT,
    hooks_json JSONB NOT NULL DEFAULT '[]'::jsonb,
    chosen_hook TEXT,
    ai_draft TEXT,
    draft_text TEXT,
    approved_text TEXT,
    judge_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    status TEXT NOT NULL DEFAULT 'planned',
    approved_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    published_url TEXT,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE account_health
    ADD COLUMN IF NOT EXISTS posts_sent INTEGER NOT NULL DEFAULT 0;

