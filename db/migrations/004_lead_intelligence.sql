-- Lead Intelligence upgrade: 0-100 scoring, evidence extraction, deduplication, and follow-up tracking

ALTER TABLE posts
    ADD COLUMN IF NOT EXISTS canonical_post_url TEXT,
    ADD COLUMN IF NOT EXISTS content_hash TEXT,
    ADD COLUMN IF NOT EXISTS post_published_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS is_duplicate BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS duplicate_of_post_id INTEGER REFERENCES posts(id) ON DELETE SET NULL,
    ADD COLUMN IF NOT EXISTS follow_up_status TEXT NOT NULL DEFAULT 'new',
    ADD COLUMN IF NOT EXISTS follow_up_notes TEXT,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW();

ALTER TABLE analyses
    ADD COLUMN IF NOT EXISTS priority TEXT,
    ADD COLUMN IF NOT EXISTS service_category TEXT,
    ADD COLUMN IF NOT EXISTS required_service TEXT,
    ADD COLUMN IF NOT EXISTS location TEXT,
    ADD COLUMN IF NOT EXISTS urgency TEXT,
    ADD COLUMN IF NOT EXISTS hiring_volume TEXT,
    ADD COLUMN IF NOT EXISTS buyer_intent TEXT,
    ADD COLUMN IF NOT EXISTS evidence_quote TEXT,
    ADD COLUMN IF NOT EXISTS contact_info TEXT,
    ADD COLUMN IF NOT EXISTS score_breakdown JSONB NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS matched_keywords TEXT[] NOT NULL DEFAULT '{}';

CREATE INDEX IF NOT EXISTS idx_posts_content_hash ON posts (content_hash);
CREATE INDEX IF NOT EXISTS idx_posts_canonical_url ON posts (canonical_post_url);
CREATE INDEX IF NOT EXISTS idx_posts_is_duplicate ON posts (is_duplicate);
CREATE INDEX IF NOT EXISTS idx_analyses_priority ON analyses (priority);

