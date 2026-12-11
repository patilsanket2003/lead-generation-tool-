CREATE TABLE IF NOT EXISTS clients_experience (
    id SERIAL PRIMARY KEY,
    industry TEXT NOT NULL,
    role_placed TEXT NOT NULL,
    client_name TEXT NOT NULL,
    key_skills TEXT[] NOT NULL DEFAULT '{}',
    anonymised BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS posts (
    id SERIAL PRIMARY KEY,
    source TEXT NOT NULL DEFAULT 'linkedin',
    source_post_id TEXT NOT NULL UNIQUE,
    author_name TEXT,
    author_url TEXT,
    author_headline TEXT,
    company TEXT,
    post_text TEXT NOT NULL,
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status TEXT NOT NULL DEFAULT 'new'
);

CREATE TABLE IF NOT EXISTS analyses (
    id SERIAL PRIMARY KEY,
    post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    role TEXT,
    skills TEXT[] NOT NULL DEFAULT '{}',
    industry TEXT,
    lead_score INTEGER NOT NULL,
    matched_client_id INTEGER REFERENCES clients_experience(id) ON DELETE SET NULL,
    llm_raw JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS prospects (
    id SERIAL PRIMARY KEY,
    linkedin_profile_url TEXT NOT NULL UNIQUE,
    name TEXT,
    headline TEXT,
    company TEXT,
    company_headcount TEXT,
    company_industry TEXT,
    enrichment_source TEXT,
    raw_enrichment JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS post_prospects (
    id SERIAL PRIMARY KEY,
    post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    prospect_id INTEGER NOT NULL REFERENCES prospects(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (post_id, prospect_id)
);

CREATE TABLE IF NOT EXISTS actions (
    id SERIAL PRIMARY KEY,
    post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    action_type TEXT NOT NULL,
    status TEXT NOT NULL,
    external_id TEXT,
    error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS replies (
    id SERIAL PRIMARY KEY,
    post_id INTEGER NOT NULL REFERENCES posts(id) ON DELETE CASCADE,
    reply_text TEXT NOT NULL,
    replied_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    notified BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS account_health (
    id SERIAL PRIMARY KEY,
    identity_name TEXT NOT NULL,
    date DATE NOT NULL,
    comments_sent INTEGER NOT NULL DEFAULT 0,
    connects_sent INTEGER NOT NULL DEFAULT 0,
    dms_sent INTEGER NOT NULL DEFAULT 0,
    restricted_at TIMESTAMPTZ,
    warmup_day INTEGER NOT NULL DEFAULT 1,
    UNIQUE (identity_name, date)
);

CREATE TABLE IF NOT EXISTS audit_log (
    id SERIAL PRIMARY KEY,
    level TEXT NOT NULL,
    service TEXT NOT NULL,
    message TEXT NOT NULL,
    meta JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

