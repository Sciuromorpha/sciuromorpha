-- ==========================================
-- Default Processing Rules (Phase 1)
-- ==========================================
-- Seed baseline rules for automatic WebP thumbnail generation,
-- dual-replica archival (zfs-hot + garage-s3), and tag-driven MP3 extraction.

INSERT INTO processing_rules (id, name, enabled, match_condition, actions)
VALUES
    (
        '01900000-0000-7000-8000-000000000001'::uuid,
        'Default: Auto WebP Thumbnail & ZFS/Garage-S3 Archival',
        TRUE,
        '{}'::jsonb,
        '{
            "thumbnail": {"max_width": 640},
            "extract_subtitle": true,
            "replica_backends": ["zfs-hot", "garage-s3"]
        }'::jsonb
    ),
    (
        '01900000-0000-7000-8000-000000000002'::uuid,
        'Music Tag: Auto MP3 Extraction',
        TRUE,
        '{
            "item_type": ["video"],
            "acl_tags_any": ["music"]
        }'::jsonb,
        '{
            "extract_audio": {"format": "mp3", "bitrate_kbps": 192}
        }'::jsonb
    )
ON CONFLICT (id) DO NOTHING;
