-- ==========================================
-- Phase 3.3: pgvector + PDQ (256-bit) Perceptual Hash Index
-- ==========================================

-- Install pgvector if not already present (safe for non-superuser when pre-installed by DBA)
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'vector') THEN
        CREATE EXTENSION vector;
    END IF;
END
$$;

CREATE TABLE IF NOT EXISTS blob_phash (
    blob_sha256 TEXT NOT NULL REFERENCES blobs(sha256) ON DELETE CASCADE,
    algorithm   TEXT NOT NULL DEFAULT 'pdq',
    hash_bits   bit(256) NOT NULL,
    quality     SMALLINT NOT NULL DEFAULT 100,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (blob_sha256, algorithm)
);

-- pgvector HNSW index for fast Hamming-distance (<~>) nearest-neighbor recall
CREATE INDEX IF NOT EXISTS idx_blob_phash_hnsw
    ON blob_phash
    USING hnsw (hash_bits bit_hamming_ops);
