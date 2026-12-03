use anyhow::Context;
use chrono::{DateTime, Utc};
use sqlx::{PgPool, Row};
use uuid::Uuid;

use crate::mapper::{MappedBlob, MappedItem};

/// Loads `last_synced_at` RFC3339 cursor from `storage_backends.config`.
pub async fn load_cursor(pool: &PgPool, backend_id: &str) -> anyhow::Result<Option<DateTime<Utc>>> {
    let row = sqlx::query(
        r#"
        SELECT config->>'last_synced_at' AS last_synced_at
        FROM storage_backends
        WHERE id = $1
        "#,
    )
    .bind(backend_id)
    .fetch_optional(pool)
    .await
    .with_context(|| format!("failed to query cursor for backend {backend_id}"))?;

    let Some(row) = row else {
        return Ok(None);
    };
    let raw: Option<String> = row.try_get("last_synced_at")?;
    let Some(raw) = raw.filter(|s| !s.trim().is_empty()) else {
        return Ok(None);
    };

    let parsed = DateTime::parse_from_rfc3339(raw.trim())
        .with_context(|| format!("invalid last_synced_at timestamp in storage_backends.config: {raw}"))?
        .with_timezone(&Utc);
    Ok(Some(parsed))
}

/// Persists `last_synced_at` (if provided) into `storage_backends.config` and marks the backend online.
pub async fn save_cursor_and_online(
    pool: &PgPool,
    backend_id: &str,
    last_synced_at: Option<DateTime<Utc>>,
) -> anyhow::Result<()> {
    let rows_affected = if let Some(ts) = last_synced_at {
        sqlx::query(
            r#"
            UPDATE storage_backends
            SET is_online = TRUE,
                config = config || jsonb_build_object('last_synced_at', $1::text)
            WHERE id = $2
            "#,
        )
        .bind(ts.to_rfc3339())
        .bind(backend_id)
        .execute(pool)
        .await
        .with_context(|| format!("failed to persist cursor for backend {backend_id}"))?
        .rows_affected()
    } else {
        sqlx::query(
            r#"
            UPDATE storage_backends
            SET is_online = TRUE
            WHERE id = $1
            "#,
        )
        .bind(backend_id)
        .execute(pool)
        .await
        .with_context(|| format!("failed to mark backend {backend_id} online"))?
        .rows_affected()
    };

    if rows_affected == 0 {
        tracing::warn!(
            backend_id = %backend_id,
            "storage_backends row not found when updating cursor/online status"
        );
    }

    Ok(())
}

/// Idempotently upserts an Immich asset into `items`, `blobs`, `blob_replicas`, `item_blobs`,
/// and `authors`/`author_identities`/`item_authors`.
pub async fn upsert_mapped_item(
    pool: &PgPool,
    backend_id: &str,
    item: &MappedItem,
) -> anyhow::Result<Uuid> {
    let mut tx = pool.begin().await.context("failed to begin DB transaction")?;

    let new_item_id = Uuid::now_v7();
    let row = sqlx::query(
        r#"
        INSERT INTO items (
            id, item_type, title, description, extracted_text,
            source_type, source_url, source_external_id,
            original_created_at, acl_tags, extra_meta, status
        )
        VALUES ($1, $2, $3, $4, $5, 'immich', $6, $7, $8, $9, $10, 'ready')
        ON CONFLICT (source_type, source_external_id) DO UPDATE SET
            item_type = EXCLUDED.item_type,
            title = EXCLUDED.title,
            description = EXCLUDED.description,
            extracted_text = COALESCE(EXCLUDED.extracted_text, items.extracted_text),
            source_url = EXCLUDED.source_url,
            original_created_at = COALESCE(EXCLUDED.original_created_at, items.original_created_at),
            acl_tags = EXCLUDED.acl_tags,
            extra_meta = items.extra_meta || EXCLUDED.extra_meta,
            status = 'ready'
        RETURNING id
        "#,
    )
    .bind(new_item_id)
    .bind(&item.item_type)
    .bind(&item.title)
    .bind(&item.description)
    .bind(&item.extracted_text)
    .bind(&item.source_url)
    .bind(&item.source_external_id)
    .bind(item.original_created_at)
    .bind(&item.acl_tags)
    .bind(&item.extra_meta)
    .fetch_one(&mut *tx)
    .await
    .with_context(|| format!("failed to upsert item for Immich asset {}", item.source_external_id))?;

    let item_id: Uuid = row.try_get("id")?;

    upsert_blob_and_link(&mut tx, item_id, backend_id, &item.orig_blob, None).await?;
    upsert_blob_and_link(
        &mut tx,
        item_id,
        backend_id,
        &item.thumb_blob,
        Some(&item.orig_blob.sha256),
    )
    .await?;

    for person in &item.people {
        let existing_ident = sqlx::query(
            r#"
            SELECT id FROM author_identities
            WHERE platform = 'immich' AND platform_uid = $1
            "#,
        )
        .bind(&person.platform_uid)
        .fetch_optional(&mut *tx)
        .await?;

        let identity_id: Uuid = if let Some(ident_row) = existing_ident {
            let id: Uuid = ident_row.try_get("id")?;
            sqlx::query(
                r#"
                UPDATE author_identities
                SET handle = $1
                WHERE id = $2
                "#,
            )
            .bind(&person.name)
            .bind(id)
            .execute(&mut *tx)
            .await?;
            id
        } else {
            let new_author_id = Uuid::now_v7();
            sqlx::query(
                r#"
                INSERT INTO authors (id, display_name)
                VALUES ($1, $2)
                "#,
            )
            .bind(new_author_id)
            .bind(&person.name)
            .execute(&mut *tx)
            .await?;

            let new_ident_id = Uuid::now_v7();
            sqlx::query(
                r#"
                INSERT INTO author_identities (id, author_id, platform, platform_uid, handle)
                VALUES ($1, $2, 'immich', $3, $4)
                "#,
            )
            .bind(new_ident_id)
            .bind(new_author_id)
            .bind(&person.platform_uid)
            .bind(&person.name)
            .execute(&mut *tx)
            .await?;
            new_ident_id
        };

        sqlx::query(
            r#"
            INSERT INTO item_authors (item_id, identity_id, role)
            VALUES ($1, $2, 'depicted')
            ON CONFLICT (item_id, identity_id, role) DO NOTHING
            "#,
        )
        .bind(item_id)
        .bind(identity_id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await.context("failed to commit Immich item transaction")?;
    Ok(item_id)
}

async fn upsert_blob_and_link(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    item_id: Uuid,
    backend_id: &str,
    blob: &MappedBlob,
    derived_from_sha256: Option<&str>,
) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        INSERT INTO blobs (sha256, size_bytes, mime_type, staging_pinned)
        VALUES ($1, $2, $3, FALSE)
        ON CONFLICT (sha256) DO UPDATE SET
            size_bytes = GREATEST(blobs.size_bytes, EXCLUDED.size_bytes),
            mime_type = EXCLUDED.mime_type,
            staging_pinned = FALSE
        "#,
    )
    .bind(&blob.sha256)
    .bind(blob.size_bytes)
    .bind(&blob.mime_type)
    .execute(&mut **tx)
    .await
    .with_context(|| format!("failed to upsert blob {}", blob.sha256))?;

    sqlx::query(
        r#"
        INSERT INTO blob_replicas (
            blob_sha256, backend_id, locator, status, is_encrypted, last_verified_at, updated_at
        )
        VALUES ($1, $2, $3, 'synced', FALSE, NOW(), NOW())
        ON CONFLICT (blob_sha256, backend_id) DO UPDATE SET
            locator = EXCLUDED.locator,
            status = 'synced',
            last_verified_at = NOW(),
            updated_at = NOW()
        "#,
    )
    .bind(&blob.sha256)
    .bind(backend_id)
    .bind(&blob.locator)
    .execute(&mut **tx)
    .await
    .with_context(|| format!("failed to upsert blob_replica for {}", blob.sha256))?;

    let exists = sqlx::query(
        r#"
        SELECT 1 FROM item_blobs
        WHERE item_id = $1 AND blob_sha256 = $2 AND role = $3
        LIMIT 1
        "#,
    )
    .bind(item_id)
    .bind(&blob.sha256)
    .bind(&blob.role)
    .fetch_optional(&mut **tx)
    .await?;

    if exists.is_none() {
        sqlx::query(
            r#"
            INSERT INTO item_blobs (id, item_id, blob_sha256, role, derived_from_sha256, display_order)
            VALUES ($1, $2, $3, $4, $5, 0)
            "#,
        )
        .bind(Uuid::now_v7())
        .bind(item_id)
        .bind(&blob.sha256)
        .bind(&blob.role)
        .bind(derived_from_sha256)
        .execute(&mut **tx)
        .await
        .with_context(|| format!("failed to insert item_blobs for {}", blob.sha256))?;
    }

    Ok(())
}
