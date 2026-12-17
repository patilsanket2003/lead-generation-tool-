-- Migration 005: Email JD auto-posting ledger, RBAC users (Admin + Team Leads),
-- and zero-duplication multi-account post publication fan-out tracking.

CREATE TABLE IF NOT EXISTS users (
    id SERIAL PRIMARY KEY,
    email TEXT UNIQUE NOT NULL,
    full_name TEXT NOT NULL,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'tl' CHECK (role IN ('admin', 'tl')),
    linkedin_identity_name TEXT NOT NULL,
    is_active BOOLEAN NOT NULL DEFAULT TRUE,
    last_login_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS jd_emails (
    id SERIAL PRIMARY KEY,
    message_uid TEXT,
    rfc_message_id TEXT UNIQUE NOT NULL,
    sender_name TEXT,
    sender_email TEXT NOT NULL,
    assigned_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
    subject TEXT NOT NULL DEFAULT '',
    raw_body TEXT NOT NULL DEFAULT '',
    is_jd_email BOOLEAN NOT NULL DEFAULT FALSE,
    jd_fingerprint TEXT,
    parsed_jd_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    dedupe_status TEXT NOT NULL DEFAULT 'unique',
    duplicate_of_email_id INTEGER REFERENCES jd_emails(id) ON DELETE SET NULL,
    pipeline_status TEXT NOT NULL DEFAULT 'ingested',
    draft_id INTEGER REFERENCES post_drafts(id) ON DELETE SET NULL,
    error TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processed_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS post_publications (
    id SERIAL PRIMARY KEY,
    draft_id INTEGER NOT NULL REFERENCES post_drafts(id) ON DELETE CASCADE,
    target_identity TEXT NOT NULL,
    owner_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
    is_central_mirror BOOLEAN NOT NULL DEFAULT FALSE,
    used_text_fallback BOOLEAN NOT NULL DEFAULT FALSE,
    status TEXT NOT NULL DEFAULT 'queued',
    published_url TEXT,
    error TEXT,
    queued_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (draft_id, target_identity)
);

ALTER TABLE post_drafts
    ADD COLUMN IF NOT EXISTS created_by_user_id INTEGER REFERENCES users(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS jd_email_id INTEGER REFERENCES jd_emails(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS auto_publish BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS allow_text_fallback BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS target_identities_json JSONB NOT NULL DEFAULT '[]'::jsonb;

CREATE INDEX IF NOT EXISTS idx_users_role ON users (role);
CREATE INDEX IF NOT EXISTS idx_jd_emails_status ON jd_emails (pipeline_status);
CREATE INDEX IF NOT EXISTS idx_jd_emails_fingerprint ON jd_emails (jd_fingerprint);
CREATE INDEX IF NOT EXISTS idx_jd_emails_received ON jd_emails (received_at DESC);
CREATE INDEX IF NOT EXISTS idx_post_publications_draft ON post_publications (draft_id);
CREATE INDEX IF NOT EXISTS idx_post_publications_owner ON post_publications (owner_user_id, status);
CREATE INDEX IF NOT EXISTS idx_post_drafts_owner ON post_drafts (created_by_user_id, created_at DESC);

