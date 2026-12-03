-- ==========================================
-- Phase 1.6: Owner OIDC Sessions, Scoped API Tokens (PAT), One-Time Share Links
-- ==========================================

CREATE TABLE owner_sessions (
    id          UUID PRIMARY KEY,
    token_hash  TEXT NOT NULL UNIQUE,
    subject     TEXT NOT NULL,
    username    TEXT NOT NULL,
    email       TEXT,
    expires_at  TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_owner_sessions_expires ON owner_sessions(expires_at);

CREATE TABLE api_tokens (
    id           UUID PRIMARY KEY,
    name         TEXT NOT NULL,
    token_prefix TEXT NOT NULL,
    token_hash   TEXT NOT NULL UNIQUE,
    scopes       TEXT[] NOT NULL,
    revoked      BOOLEAN NOT NULL DEFAULT FALSE,
    expires_at   TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE share_links
    ADD COLUMN IF NOT EXISTS max_uses INT,
    ADD COLUMN IF NOT EXISTS used_count INT NOT NULL DEFAULT 0;

CREATE TABLE guest_sessions (
    id               UUID PRIMARY KEY,
    token_hash       TEXT NOT NULL UNIQUE,
    share_token_hash TEXT NOT NULL REFERENCES share_links(token_hash) ON DELETE CASCADE,
    target_item_id   UUID REFERENCES items(id) ON DELETE CASCADE,
    allowed_acl_tags TEXT[],
    expires_at       TIMESTAMPTZ NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_guest_sessions_expires ON guest_sessions(expires_at);
