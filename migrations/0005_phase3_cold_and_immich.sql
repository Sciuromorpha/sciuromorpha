-- ==========================================
-- Phase 3: Immich Federation, Encrypted Cloud & Offline Cold Media
-- ==========================================

-- 1. Seed Phase 3 storage backends (disabled / offline by default until configured)
INSERT INTO storage_backends (id, driver, tier, read_priority, is_online, config)
VALUES
    ('immich-main', 'immich_api', 'warm', 40, FALSE, '{"description": "Read-only Immich federated photo upstream"}'::jsonb),
    ('rclone-crypt', 'rclone', 'cold', 80, FALSE, '{"description": "Encrypted external cloud backup via rclone crypt"}'::jsonb),
    ('cold-disk-01', 'offline_disk', 'offline', 150, FALSE, '{"description": "Removable cold backup hard drive (on-demand batch sync)"}'::jsonb),
    ('lto-tape-01', 'offline_tape', 'offline', 200, FALSE, '{"description": "Offline LTO-6 tape archive via ltoarc CLI"}'::jsonb)
ON CONFLICT (id) DO NOTHING;

-- 2. Persistent Stage-In queue for offline cold media (LTO tape / removable drives)
CREATE TABLE IF NOT EXISTS stage_in_requests (
    id              UUID PRIMARY KEY,
    item_id         UUID REFERENCES items(id) ON DELETE SET NULL,
    blob_sha256     TEXT NOT NULL REFERENCES blobs(sha256) ON DELETE CASCADE,
    backend_id      TEXT NOT NULL REFERENCES storage_backends(id) ON DELETE CASCADE,
    locator         TEXT NOT NULL,
    status          TEXT NOT NULL DEFAULT 'queued', -- 'queued' | 'in_progress' | 'completed' | 'failed'
    requested_by    TEXT NOT NULL DEFAULT 'owner',
    error_message   TEXT,
    requested_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ
);

-- Prevent duplicate active (queued / in_progress) stage-in requests for the same blob+backend
CREATE UNIQUE INDEX IF NOT EXISTS idx_stage_in_requests_active
    ON stage_in_requests (blob_sha256, backend_id)
    WHERE status IN ('queued', 'in_progress');

CREATE INDEX IF NOT EXISTS idx_stage_in_requests_backend_status
    ON stage_in_requests (backend_id, status, requested_at ASC);
