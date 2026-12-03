-- ==========================================
-- Phase 1.5: Unified Extractor Credentials & OAuth Pending States
-- ==========================================

CREATE TABLE extractor_credentials (
    id                UUID PRIMARY KEY,
    provider          TEXT NOT NULL,          -- 'pixiv' | 'reddit' | 'mastodon' | 'flickr' | 'deviantart' | 'cookie'
    domain            TEXT NOT NULL DEFAULT '',
    credential_type   TEXT NOT NULL,          -- 'oauth_token' | 'netscape_cookie'
    encrypted_payload BYTEA NOT NULL,
    nonce             BYTEA NOT NULL,
    meta              JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (provider, domain)
);

CREATE TABLE oauth_pending_states (
    state         TEXT PRIMARY KEY,
    provider      TEXT NOT NULL,
    code_verifier TEXT NOT NULL,
    redirect_uri  TEXT,
    extra_meta    JSONB NOT NULL DEFAULT '{}'::jsonb,
    expires_at    TIMESTAMPTZ NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_oauth_pending_states_expires ON oauth_pending_states(expires_at);
