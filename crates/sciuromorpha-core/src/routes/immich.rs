use std::time::Duration;

use anyhow::Context;
use axum::extract::{Path, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Response};
use axum::Json;
use futures::StreamExt;
use sciuromorpha_common::{sharded_relative_path, StagingStore};
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::Row;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_util::io::StreamReader;
use tracing::{info, warn};
use uuid::Uuid;

use crate::auth::Actor;
use crate::routes::AppError;
use crate::AppState;

/// Resolves an `immich_api` replica locator (`<asset_id>:thumbnail`, `<asset_id>:original`,
/// or plain `<asset_id>`) into the corresponding Immich REST API URL.
pub fn immich_asset_url(api_url: &str, locator: &str) -> String {
    let base = api_url.trim_end_matches('/');
    if let Some(asset_id) = locator.strip_suffix(":thumbnail") {
        format!("{base}/api/assets/{asset_id}/thumbnail?size=preview")
    } else if let Some(asset_id) = locator.strip_suffix(":original") {
        format!("{base}/api/assets/{asset_id}/original")
    } else {
        format!("{base}/api/assets/{locator}/original")
    }
}

#[derive(Debug, Serialize)]
pub struct PromoteImmichResponse {
    pub status: &'static str,
    pub item_id: Uuid,
    pub blob_sha256: String,
    pub size_bytes: u64,
    pub immich_trashed: bool,
}

/// `POST /api/admin/items/{item_id}/promote-immich`
///
/// Copies an Immich-federated original asset into local CAS (`zfs-hot`), verifies SHA-256,
/// atomically updates PG, and (if configured) moves the upstream Immich asset to Trash
/// (`force: false` — never hard-deletes).
pub async fn promote_immich_handler(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
    headers: HeaderMap,
    Path(item_id): Path<Uuid>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let immich = state.immich.as_ref().ok_or_else(|| {
        AppError::BadRequest(
            "Immich integration is not configured (set IMMICH_API_URL and IMMICH_API_KEY)"
                .to_string(),
        )
    })?;

    // 1. Verify item exists, is from Immich, and has an unpromoted immich:orig:<asset_id> blob
    let item_row = sqlx::query(
        r#"
        SELECT source_type, source_external_id
        FROM items
        WHERE id = $1
        "#,
    )
    .bind(item_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound(format!("Item {item_id} not found")))?;

    let source_type: String = item_row.try_get("source_type")?;
    if source_type != "immich" {
        return Err(AppError::BadRequest(format!(
            "Item {item_id} has source_type '{source_type}', expected 'immich'"
        )));
    }

    let asset_id: String = item_row
        .try_get::<Option<String>, _>("source_external_id")?
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            AppError::BadRequest(format!("Item {item_id} is missing source_external_id"))
        })?;

    let old_immich_sha = format!("immich:orig:{asset_id}");
    let blob_row = sqlx::query(
        r#"
        SELECT b.mime_type
        FROM item_blobs ib
        JOIN blobs b ON b.sha256 = ib.blob_sha256
        WHERE ib.item_id = $1 AND b.sha256 = $2
        LIMIT 1
        "#,
    )
    .bind(item_id)
    .bind(&old_immich_sha)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| {
        AppError::BadRequest(format!(
            "Item {item_id} has no unpromoted '{old_immich_sha}' blob"
        ))
    })?;

    let existing_mime: String = blob_row.try_get("mime_type")?;

    // 2. Download original asset stream from Immich into staging (computes real 64-hex SHA-256)
    let download_url = immich_asset_url(&immich.api_url, &format!("{asset_id}:original"));
    let resp = state
        .http_client
        .get(&download_url)
        .header("x-api-key", &immich.api_key)
        .timeout(Duration::from_secs(3600))
        .send()
        .await
        .with_context(|| format!("failed to fetch Immich original asset {asset_id}"))?;

    if !resp.status().is_success() {
        return Err(anyhow::anyhow!(
            "Immich original download returned HTTP {} for asset {}",
            resp.status(),
            asset_id
        )
        .into());
    }

    let mime_type = resp
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or(s).trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or(existing_mime);

    let byte_stream = resp
        .bytes_stream()
        .map(|res| res.map_err(std::io::Error::other));
    let mut reader = StreamReader::new(Box::pin(byte_stream));
    let staged = state
        .staging
        .put_reader(&mut reader)
        .await
        .context("failed to stream Immich original into staging store")?;

    // 3. Copy from staging to ZFS local CAS atomically and verify SHA-256
    let rel_path_buf = sharded_relative_path(&staged.sha256)
        .context("invalid sha256 produced by staging store")?;
    let rel_path = rel_path_buf.to_string_lossy().replace('\\', "/");
    let target_path = state.zfs_archive_dir.join(&rel_path_buf);

    let parent_dir = target_path
        .parent()
        .context("target CAS path has no parent directory")?;
    tokio::fs::create_dir_all(parent_dir)
        .await
        .with_context(|| format!("failed to create CAS parent dir {:?}", parent_dir))?;

    let tmp_path = parent_dir.join(format!(".{}.promote-{}.tmp", staged.sha256, Uuid::now_v7()));
    let mut src = state
        .staging
        .open_reader(&staged.sha256)
        .await
        .context("failed to reopen staged blob for ZFS CAS copy")?;
    let mut dst = tokio::fs::File::create(&tmp_path)
        .await
        .with_context(|| format!("failed to create temp CAS file {:?}", tmp_path))?;

    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = src
            .read(&mut buf)
            .await
            .context("failed reading staged blob during promote")?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        dst.write_all(&buf[..n])
            .await
            .context("failed writing temp CAS file during promote")?;
    }
    dst.flush().await.context("failed to flush temp CAS file")?;
    dst.sync_all()
        .await
        .context("failed to fsync temp CAS file")?;
    drop(dst);

    let verified_sha = hex::encode(hasher.finalize());
    if verified_sha != staged.sha256 {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(anyhow::anyhow!(
            "SHA-256 verification mismatch during Immich promote: expected {}, got {}",
            staged.sha256,
            verified_sha
        )
        .into());
    }

    match tokio::fs::rename(&tmp_path, &target_path).await {
        Ok(()) => {}
        Err(_) if tokio::fs::try_exists(&target_path).await.unwrap_or(false) => {
            let _ = tokio::fs::remove_file(&tmp_path).await;
        }
        Err(err) => {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(anyhow::Error::from(err)
                .context(format!("failed to commit CAS file {:?}", target_path))
                .into());
        }
    }

    // 4. Atomically update PG: upsert real blob & zfs-hot replica, rebind item_blobs, clean orphan
    let size_i64 = i64::try_from(staged.size_bytes).unwrap_or(i64::MAX);
    let mut tx = state.db.begin().await?;

    sqlx::query(
        r#"
        INSERT INTO blobs (sha256, size_bytes, mime_type, staging_pinned)
        VALUES ($1, $2, $3, FALSE)
        ON CONFLICT (sha256) DO UPDATE SET
            size_bytes = EXCLUDED.size_bytes,
            mime_type = EXCLUDED.mime_type,
            staging_pinned = FALSE
        "#,
    )
    .bind(&staged.sha256)
    .bind(size_i64)
    .bind(&mime_type)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO blob_replicas (blob_sha256, backend_id, locator, status, is_encrypted, last_verified_at, updated_at)
        VALUES ($1, 'zfs-hot', $2, 'synced', FALSE, NOW(), NOW())
        ON CONFLICT (blob_sha256, backend_id) DO UPDATE SET
            locator = EXCLUDED.locator,
            status = 'synced',
            is_encrypted = FALSE,
            last_verified_at = NOW(),
            updated_at = NOW()
        "#,
    )
    .bind(&staged.sha256)
    .bind(&rel_path)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE item_blobs
        SET blob_sha256 = $1
        WHERE item_id = $2 AND blob_sha256 = $3
        "#,
    )
    .bind(&staged.sha256)
    .bind(item_id)
    .bind(&old_immich_sha)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE item_blobs
        SET derived_from_sha256 = $1
        WHERE item_id = $2 AND derived_from_sha256 = $3
        "#,
    )
    .bind(&staged.sha256)
    .bind(item_id)
    .bind(&old_immich_sha)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        DELETE FROM blobs
        WHERE sha256 = $1
          AND NOT EXISTS (
              SELECT 1 FROM item_blobs
              WHERE blob_sha256 = $1 OR derived_from_sha256 = $1
          )
        "#,
    )
    .bind(&old_immich_sha)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE items
        SET extra_meta = extra_meta || jsonb_build_object(
            'promoted_at', NOW(),
            'promoted_from_immich', true,
            'immich_asset_id', $2
        )
        WHERE id = $1
        "#,
    )
    .bind(item_id)
    .bind(&asset_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    info!(
        item_id = %item_id,
        asset_id = %asset_id,
        sha256 = %staged.sha256,
        size_bytes = staged.size_bytes,
        "Promoted Immich asset to local zfs-hot CAS"
    );

    // 5. Only AFTER PG commit & verified local CAS: move Immich asset to Trash (NEVER force: true!)
    let mut immich_trashed = false;
    if immich.promote_trash {
        let trash_url = format!("{}/api/assets", immich.api_url.trim_end_matches('/'));
        match state
            .http_client
            .delete(&trash_url)
            .header("x-api-key", &immich.api_key)
            .json(&serde_json::json!({
                "ids": [asset_id],
                "force": false
            }))
            .send()
            .await
        {
            Ok(resp) if resp.status().is_success() => {
                immich_trashed = true;
            }
            Ok(resp) => {
                warn!(
                    item_id = %item_id,
                    asset_id = %asset_id,
                    status = %resp.status(),
                    "Immich asset trash request returned non-success after local CAS commit"
                );
            }
            Err(err) => {
                warn!(
                    item_id = %item_id,
                    asset_id = %asset_id,
                    error = %err,
                    "Failed to move Immich asset to Trash after local CAS commit"
                );
            }
        }
    }

    if let Err(err) = sqlx::query(
        r#"
        UPDATE items
        SET extra_meta = extra_meta || jsonb_build_object('immich_trashed', $2)
        WHERE id = $1
        "#,
    )
    .bind(item_id)
    .bind(immich_trashed)
    .execute(&state.db)
    .await
    {
        warn!(error = %err, item_id = %item_id, "Failed to record immich_trashed in extra_meta");
    }

    if headers.get("HX-Request").is_some() {
        let mut resp_headers = HeaderMap::new();
        if let Ok(redirect_val) = HeaderValue::from_str(&format!("/items/{item_id}")) {
            resp_headers.insert("HX-Redirect", redirect_val);
        }
        let trash_note = if immich_trashed {
            i18n.t("item.promoted_trashed")
        } else {
            i18n.t("item.promoted_kept")
        };
        let status_label = i18n.t("item.promoted_status");
        let body = i18n.fmt(
            "item.promoted_body",
            &[("sha256", &staged.sha256), ("trash_note", trash_note)],
        );
        let snippet = format!(
            "<div class=\"notice notice-ok\"><strong>{status_label}</strong> {body}</div>"
        );
        return Ok((StatusCode::OK, resp_headers, Html(snippet)).into_response());
    }

    Ok(Json(PromoteImmichResponse {
        status: "promoted",
        item_id,
        blob_sha256: staged.sha256,
        size_bytes: staged.size_bytes,
        immich_trashed,
    })
    .into_response())
}

#[cfg(test)]
mod tests {
    use super::immich_asset_url;

    #[test]
    fn parses_immich_locator_variants() {
        assert_eq!(
            immich_asset_url("https://immich.example.com", "abc-123:thumbnail"),
            "https://immich.example.com/api/assets/abc-123/thumbnail?size=preview"
        );
        assert_eq!(
            immich_asset_url("https://immich.example.com/", "abc-123:original"),
            "https://immich.example.com/api/assets/abc-123/original"
        );
        assert_eq!(
            immich_asset_url("https://immich.example.com", "abc-123"),
            "https://immich.example.com/api/assets/abc-123/original"
        );
    }
}
