CREATE TABLE IF NOT EXISTS image_generation_jobs (
    id SERIAL PRIMARY KEY,
    draft_id INTEGER REFERENCES post_drafts(id) ON DELETE CASCADE,
    job_type TEXT NOT NULL DEFAULT 'job_poster_bg',
    prompt_version TEXT NOT NULL DEFAULT 'v1',
    provider_name TEXT NOT NULL DEFAULT 'chatgpt_browser',
    provider_request_id TEXT,
    idempotency_key TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'DRAFT',
    input_snapshot JSONB NOT NULL DEFAULT '{}'::jsonb,
    raw_image_path TEXT,
    composed_image_path TEXT,
    qa_report_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_type, prompt_version, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_image_jobs_status ON image_generation_jobs (status);
CREATE INDEX IF NOT EXISTS idx_image_jobs_draft_id ON image_generation_jobs (draft_id);

ALTER TABLE post_drafts
    ADD COLUMN IF NOT EXISTS with_image BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS image_job_id INTEGER REFERENCES image_generation_jobs(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS image_path TEXT,
    ADD COLUMN IF NOT EXISTS image_status TEXT NOT NULL DEFAULT 'none',
    ADD COLUMN IF NOT EXISTS poster_spec_json JSONB NOT NULL DEFAULT '{}'::jsonb;

