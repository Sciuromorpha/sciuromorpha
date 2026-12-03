use std::collections::{HashMap, HashSet};

use anyhow::Context;
use async_nats::jetstream::consumer::{pull, AckPolicy};
use futures::StreamExt;
use sciuromorpha_common::{
    subject_storage_replicate, DerivativeReadyEvt, ExtractAudioCmd, ExtractSubtitleCmd,
    IngestCompletedEvt, IngestFailedEvt, ItemMetaPatchEvt, PhashCmd, ReplicateBlobCmd,
    StorageStageReadyEvt, StorageSyncedEvt, ThumbnailCmd, STREAM_VAULT_EVT,
    SUBJECT_CMD_MEDIA_EXTRACT_AUDIO, SUBJECT_CMD_MEDIA_EXTRACT_SUBTITLE, SUBJECT_CMD_MEDIA_PHASH,
    SUBJECT_CMD_MEDIA_THUMBNAIL, SUBJECT_EVT_INGEST_COMPLETED, SUBJECT_EVT_INGEST_FAILED,
    SUBJECT_EVT_ITEM_META_PATCH, SUBJECT_EVT_MEDIA_DERIVATIVE_READY,
    SUBJECT_EVT_STORAGE_STAGE_READY, SUBJECT_EVT_STORAGE_SYNCED, SUBJECT_EVT_WILDCARD,
};
use sqlx::Row;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::rules::{
    self, RuleMatchContext, DEFAULT_AUDIO_BITRATE_KBPS, DEFAULT_REPLICA_BACKEND,
};
use crate::AppState;

const CONSUMER_CORE_STATE_MACHINE: &str = "core-state-machine";

pub fn spawn_event_loop(state: AppState) {
    tokio::spawn(async move {
        loop {
            if let Err(err) = run_event_consumer(&state).await {
                error!(error = %err, "VAULT_EVT consumer loop exited with error; retrying in 3s");
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            }
        }
    });
}

async fn run_event_consumer(state: &AppState) -> anyhow::Result<()> {
    let stream = state
        .jetstream
        .get_stream(STREAM_VAULT_EVT)
        .await
        .context("failed to get VAULT_EVT stream")?;

    let consumer = stream
        .get_or_create_consumer(
            CONSUMER_CORE_STATE_MACHINE,
            pull::Config {
                durable_name: Some(CONSUMER_CORE_STATE_MACHINE.to_string()),
                filter_subject: SUBJECT_EVT_WILDCARD.to_string(),
                ack_policy: AckPolicy::Explicit,
                ..Default::default()
            },
        )
        .await
        .context("failed to create durable consumer on VAULT_EVT")?;

    info!("State machine subscribed to VAULT_EVT ({SUBJECT_EVT_WILDCARD})");

    let mut messages = consumer
        .messages()
        .await
        .context("failed to open VAULT_EVT message stream")?;

    while let Some(msg_res) = messages.next().await {
        let msg = match msg_res {
            Ok(m) => m,
            Err(err) => {
                warn!(error = %err, "error reading message from VAULT_EVT");
                continue;
            }
        };

        let subject = msg.subject.to_string();
        let handle_res = match subject.as_str() {
            SUBJECT_EVT_INGEST_COMPLETED => {
                let evt: IngestCompletedEvt = serde_json::from_slice(&msg.payload)
                    .context("invalid IngestCompletedEvt JSON")?;
                handle_ingest_completed(state, evt).await
            }
            SUBJECT_EVT_INGEST_FAILED => {
                let evt: IngestFailedEvt = serde_json::from_slice(&msg.payload)
                    .context("invalid IngestFailedEvt JSON")?;
                handle_ingest_failed(state, evt).await
            }
            SUBJECT_EVT_MEDIA_DERIVATIVE_READY => {
                let evt: DerivativeReadyEvt = serde_json::from_slice(&msg.payload)
                    .context("invalid DerivativeReadyEvt JSON")?;
                handle_derivative_ready(state, evt).await
            }
            SUBJECT_EVT_ITEM_META_PATCH => {
                let evt: ItemMetaPatchEvt = serde_json::from_slice(&msg.payload)
                    .context("invalid ItemMetaPatchEvt JSON")?;
                handle_item_meta_patch(state, evt).await
            }
            SUBJECT_EVT_STORAGE_SYNCED => {
                let evt: StorageSyncedEvt = serde_json::from_slice(&msg.payload)
                    .context("invalid StorageSyncedEvt JSON")?;
                handle_storage_synced(state, evt).await
            }
            SUBJECT_EVT_STORAGE_STAGE_READY => {
                let evt: StorageStageReadyEvt = serde_json::from_slice(&msg.payload)
                    .context("invalid StorageStageReadyEvt JSON")?;
                handle_storage_stage_ready(state, evt).await
            }
            other => {
                info!(subject = %other, "Ignoring unhandled event subject in MVP state machine");
                Ok(())
            }
        };

        match handle_res {
            Ok(()) => {
                if let Err(err) = msg.ack().await {
                    warn!(error = %err, %subject, "failed to ack VAULT_EVT message");
                }
            }
            Err(err) => {
                error!(error = %err, %subject, "failed to process VAULT_EVT message");
            }
        }
    }

    Ok(())
}

async fn resolve_replica_backends(
    db: &sqlx::PgPool,
    requested: &[String],
) -> anyhow::Result<(Vec<String>, Vec<String>)> {
    let rows = sqlx::query("SELECT id, is_online FROM storage_backends")
        .fetch_all(db)
        .await?;

    let mut backends = HashMap::with_capacity(rows.len());
    for row in rows {
        let id: String = row.try_get("id")?;
        let is_online: bool = row.try_get("is_online")?;
        backends.insert(id, is_online);
    }

    let mut seen = HashSet::new();
    let mut online_backends = Vec::new();
    let mut offline_backends = Vec::new();

    for id in requested {
        if !seen.insert(id.as_str()) {
            continue;
        }
        match backends.get(id.as_str()) {
            Some(true) => online_backends.push(id.clone()),
            Some(false) => offline_backends.push(id.clone()),
            None => {}
        }
    }

    if online_backends.is_empty() && backends.get(DEFAULT_REPLICA_BACKEND) == Some(&true) {
        online_backends.push(DEFAULT_REPLICA_BACKEND.to_string());
    }

    Ok((online_backends, offline_backends))
}

async fn handle_ingest_completed(state: &AppState, evt: IngestCompletedEvt) -> anyhow::Result<()> {
    info!(item_id = %evt.item_id, title = %evt.title, blobs = evt.blobs.len(), "Processing IngestCompletedEvt");

    let enabled_rules = rules::load_enabled_rules(&state.db).await?;
    let rule_ctx = RuleMatchContext {
        source_type: evt.source_type.clone(),
        item_type: evt.item_type.clone(),
        acl_tags: evt.acl_tags.clone(),
        tags: rules::extract_tags_from_meta(&evt.extra_meta),
    };
    let actions = rules::evaluate_rules(&enabled_rules, &rule_ctx);
    let (online_backends, offline_backends) =
        resolve_replica_backends(&state.db, &actions.replica_backends).await?;

    let has_primary_video = evt.blobs.iter().any(|b| b.role == "primary_video");
    let has_thumb_source = evt
        .blobs
        .iter()
        .any(|b| b.role == "primary_video" || b.role == "primary_image");
    let will_extract_audio = (evt.extract_audio || actions.extract_audio.is_some()) && has_primary_video;
    let will_thumbnail = actions.thumbnail_max_width.is_some() && has_thumb_source;

    let next_status = if will_extract_audio || will_thumbnail {
        "processing"
    } else {
        "ready"
    };

    let cleaned_source_url = crate::routes::ingest::clean_source_url(&evt.source_url);

    let mut tx = state.db.begin().await?;

    // If another item already owns (source_type, source_external_id) (e.g. shortlink vs canonical URL),
    // merge into that existing item and remove the temporary placeholder row.
    let target_item_id: Uuid = if let Some(ref ext_id) = evt.source_external_id {
        let existing = sqlx::query(
            r#"
            SELECT id FROM items
            WHERE source_type = $1 AND source_external_id = $2 AND id <> $3
            LIMIT 1
            "#,
        )
        .bind(&evt.source_type)
        .bind(ext_id)
        .bind(evt.item_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some(row) = existing {
            let existing_id: Uuid = row.try_get("id")?;
            sqlx::query("DELETE FROM items WHERE id = $1")
                .bind(evt.item_id)
                .execute(&mut *tx)
                .await?;
            info!(
                placeholder_id = %evt.item_id,
                merged_into = %existing_id,
                source_type = %evt.source_type,
                source_external_id = %ext_id,
                "Merged duplicate external item into existing record"
            );
            existing_id
        } else {
            evt.item_id
        }
    } else {
        evt.item_id
    };

    sqlx::query(
        r#"
        INSERT INTO items (
            id, item_type, title, description, extracted_text,
            source_type, source_url, source_external_id,
            original_created_at, acl_tags, extra_meta, status
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
        ON CONFLICT (id) DO UPDATE SET
            item_type = EXCLUDED.item_type,
            title = EXCLUDED.title,
            description = COALESCE(EXCLUDED.description, items.description),
            extracted_text = COALESCE(EXCLUDED.extracted_text, items.extracted_text),
            source_type = EXCLUDED.source_type,
            source_url = EXCLUDED.source_url,
            source_external_id = COALESCE(EXCLUDED.source_external_id, items.source_external_id),
            original_created_at = COALESCE(EXCLUDED.original_created_at, items.original_created_at),
            captured_at = NOW(),
            acl_tags = ARRAY(SELECT DISTINCT t FROM unnest(items.acl_tags || EXCLUDED.acl_tags) AS t),
            extra_meta = items.extra_meta || EXCLUDED.extra_meta,
            status = EXCLUDED.status
        "#,
    )
    .bind(target_item_id)
    .bind(&evt.item_type)
    .bind(&evt.title)
    .bind(&evt.description)
    .bind(&evt.extracted_text)
    .bind(&evt.source_type)
    .bind(&cleaned_source_url)
    .bind(&evt.source_external_id)
    .bind(evt.original_created_at)
    .bind(&evt.acl_tags)
    .bind(&evt.extra_meta)
    .bind(next_status)
    .execute(&mut *tx)
    .await?;

    let mut primary_artist: Option<String> = None;

    for author in &evt.authors {
        let display_name = author
            .display_name
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or(&author.handle);

        if primary_artist.is_none() {
            primary_artist = Some(display_name.to_string());
        }

        let existing_ident = sqlx::query(
            r#"
            SELECT id FROM author_identities
            WHERE platform = $1 AND platform_uid = $2
            "#,
        )
        .bind(&author.platform)
        .bind(&author.platform_uid)
        .fetch_optional(&mut *tx)
        .await?;

        let identity_id: Uuid = if let Some(row) = existing_ident {
            let id: Uuid = row.try_get("id")?;
            sqlx::query(
                r#"
                UPDATE author_identities
                SET handle = $1, profile_url = COALESCE($2, profile_url)
                WHERE id = $3
                "#,
            )
            .bind(&author.handle)
            .bind(&author.profile_url)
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
            .bind(display_name)
            .execute(&mut *tx)
            .await?;

            let new_ident_id = Uuid::now_v7();
            sqlx::query(
                r#"
                INSERT INTO author_identities (id, author_id, platform, platform_uid, handle, profile_url)
                VALUES ($1, $2, $3, $4, $5, $6)
                "#,
            )
            .bind(new_ident_id)
            .bind(new_author_id)
            .bind(&author.platform)
            .bind(&author.platform_uid)
            .bind(&author.handle)
            .bind(&author.profile_url)
            .execute(&mut *tx)
            .await?;
            new_ident_id
        };

        sqlx::query(
            r#"
            INSERT INTO item_authors (item_id, identity_id, role)
            VALUES ($1, $2, $3)
            ON CONFLICT (item_id, identity_id, role) DO NOTHING
            "#,
        )
        .bind(target_item_id)
        .bind(identity_id)
        .bind(&author.role)
        .execute(&mut *tx)
        .await?;
    }

    for blob in &evt.blobs {
        sqlx::query(
            r#"
            INSERT INTO blobs (sha256, size_bytes, mime_type, staging_pinned)
            VALUES ($1, $2, $3, TRUE)
            ON CONFLICT (sha256) DO UPDATE SET staging_pinned = TRUE
            "#,
        )
        .bind(&blob.sha256)
        .bind(blob.size_bytes)
        .bind(&blob.mime_type)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO item_blobs (id, item_id, blob_sha256, role, display_order, meta)
            SELECT $1, $2, $3, $4, $5, $6
            WHERE NOT EXISTS (
                SELECT 1 FROM item_blobs
                WHERE item_id = $2 AND blob_sha256 = $3 AND role = $4
            )
            "#,
        )
        .bind(Uuid::now_v7())
        .bind(target_item_id)
        .bind(&blob.sha256)
        .bind(&blob.role)
        .bind(blob.display_order)
        .bind(&blob.meta)
        .execute(&mut *tx)
        .await?;

        for backend_id in online_backends.iter().chain(offline_backends.iter()) {
            sqlx::query(
                r#"
                INSERT INTO blob_replicas (blob_sha256, backend_id, locator, status)
                VALUES ($1, $2, '', 'pending')
                ON CONFLICT (blob_sha256, backend_id) DO NOTHING
                "#,
            )
            .bind(&blob.sha256)
            .bind(backend_id)
            .execute(&mut *tx)
            .await?;
        }
    }

    tx.commit().await?;

    // Dispatch storage replication commands ONLY for online backends (offline backends stay queued in PG)
    for backend_id in &online_backends {
        let replicate_subj = subject_storage_replicate(backend_id);
        for blob in &evt.blobs {
            let cmd = ReplicateBlobCmd {
                blob_sha256: blob.sha256.clone(),
                backend_id: backend_id.clone(),
                mime_type: Some(blob.mime_type.clone()),
            };
            let payload = serde_json::to_vec(&cmd)?;
            state
                .jetstream
                .publish(replicate_subj.clone(), payload.into())
                .await?
                .await?;
        }
    }

    // Dispatch MP3 extraction if requested on ingest or matched by processing_rules
    if evt.extract_audio || actions.extract_audio.is_some() {
        if let Some(video_blob) = evt.blobs.iter().find(|b| b.role == "primary_video") {
            let bitrate_kbps = actions
                .extract_audio
                .as_ref()
                .map(|a| a.bitrate_kbps)
                .unwrap_or(DEFAULT_AUDIO_BITRATE_KBPS);
            let audio_cmd = ExtractAudioCmd {
                item_id: target_item_id,
                source_blob_sha256: video_blob.sha256.clone(),
                bitrate_kbps,
                id3_title: Some(evt.title.clone()),
                id3_artist: primary_artist,
            };
            let payload = serde_json::to_vec(&audio_cmd)?;
            state
                .jetstream
                .publish(SUBJECT_CMD_MEDIA_EXTRACT_AUDIO, payload.into())
                .await?
                .await?;
            info!(item_id = %target_item_id, bitrate_kbps, "Dispatched ExtractAudioCmd to VAULT_CMD");
        }
    }

    // Dispatch WebP thumbnail generation if matched by processing_rules
    if let Some(max_width) = actions.thumbnail_max_width {
        if let Some(source_blob) = evt
            .blobs
            .iter()
            .find(|b| b.role == "primary_video" || b.role == "primary_image")
        {
            let thumb_cmd = ThumbnailCmd {
                item_id: target_item_id,
                source_blob_sha256: source_blob.sha256.clone(),
                max_width,
                source_mime_type: Some(source_blob.mime_type.clone()),
            };
            let payload = serde_json::to_vec(&thumb_cmd)?;
            state
                .jetstream
                .publish(SUBJECT_CMD_MEDIA_THUMBNAIL, payload.into())
                .await?
                .await?;
            info!(item_id = %target_item_id, max_width, "Dispatched ThumbnailCmd to VAULT_CMD");
        }
    }

    // Dispatch subtitle text extraction if matched by processing_rules
    if actions.extract_subtitle {
        let subtitle_source = evt
            .blobs
            .iter()
            .find(|b| b.role == "subtitle")
            .or_else(|| evt.blobs.iter().find(|b| b.role == "primary_video"));
        if let Some(source_blob) = subtitle_source {
            let sub_cmd = ExtractSubtitleCmd {
                item_id: target_item_id,
                source_blob_sha256: source_blob.sha256.clone(),
                source_mime_type: Some(source_blob.mime_type.clone()),
            };
            let payload = serde_json::to_vec(&sub_cmd)?;
            state
                .jetstream
                .publish(SUBJECT_CMD_MEDIA_EXTRACT_SUBTITLE, payload.into())
                .await?
                .await?;
            info!(
                item_id = %target_item_id,
                source_role = %source_blob.role,
                "Dispatched ExtractSubtitleCmd to VAULT_CMD"
            );
        }
    }

    // Auto-dispatch PDQ perceptual hash computation for primary images (or derived_thumbnail for photo/image_set)
    let phash_blobs: Vec<_> = {
        let primary: Vec<_> = evt
            .blobs
            .iter()
            .filter(|b| b.role == "primary_image")
            .collect();
        if !primary.is_empty() {
            primary
        } else if evt.item_type == "photo" || evt.item_type == "image_set" {
            evt.blobs
                .iter()
                .filter(|b| b.role == "derived_thumbnail")
                .collect()
        } else {
            Vec::new()
        }
    };
    for blob in phash_blobs {
        let phash_cmd = PhashCmd {
            item_id: target_item_id,
            source_blob_sha256: blob.sha256.clone(),
            source_mime_type: Some(blob.mime_type.clone()),
        };
        let payload = serde_json::to_vec(&phash_cmd)?;
        state
            .jetstream
            .publish(SUBJECT_CMD_MEDIA_PHASH, payload.into())
            .await?
            .await?;
        info!(
            item_id = %target_item_id,
            blob_sha256 = %blob.sha256,
            "Dispatched PhashCmd to VAULT_CMD"
        );
    }

    if let Err(err) = state.search.sync_item_by_id(&state.db, target_item_id).await {
        warn!(error = %err, item_id = %target_item_id, "Meilisearch sync failed after ingest");
    }

    Ok(())
}

async fn handle_derivative_ready(
    state: &AppState,
    evt: DerivativeReadyEvt,
) -> anyhow::Result<()> {
    info!(item_id = %evt.item_id, role = %evt.role, sha256 = %evt.blob_sha256, "Processing DerivativeReadyEvt");

    // Determine target online backends from item's processing_rules (fallback to zfs-hot)
    let requested_backends = match sqlx::query(
        r#"
        SELECT source_type, item_type, acl_tags, extra_meta
        FROM items
        WHERE id = $1
        "#,
    )
    .bind(evt.item_id)
    .fetch_optional(&state.db)
    .await?
    {
        Some(row) => {
            let enabled_rules = rules::load_enabled_rules(&state.db).await?;
            let extra_meta: serde_json::Value = row.try_get("extra_meta")?;
            let ctx = RuleMatchContext {
                source_type: row.try_get("source_type")?,
                item_type: row.try_get("item_type")?,
                acl_tags: row.try_get("acl_tags")?,
                tags: rules::extract_tags_from_meta(&extra_meta),
            };
            rules::evaluate_rules(&enabled_rules, &ctx).replica_backends
        }
        None => vec![DEFAULT_REPLICA_BACKEND.to_string()],
    };
    let (online_backends, offline_backends) =
        resolve_replica_backends(&state.db, &requested_backends).await?;

    let mut tx = state.db.begin().await?;

    sqlx::query(
        r#"
        INSERT INTO blobs (sha256, size_bytes, mime_type, staging_pinned)
        VALUES ($1, $2, $3, TRUE)
        ON CONFLICT (sha256) DO UPDATE SET staging_pinned = TRUE
        "#,
    )
    .bind(&evt.blob_sha256)
    .bind(evt.size_bytes)
    .bind(&evt.mime_type)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        INSERT INTO item_blobs (id, item_id, blob_sha256, role, derived_from_sha256, meta)
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
    )
    .bind(Uuid::now_v7())
    .bind(evt.item_id)
    .bind(&evt.blob_sha256)
    .bind(&evt.role)
    .bind(&evt.derived_from_sha256)
    .bind(&evt.meta)
    .execute(&mut *tx)
    .await?;

    for backend_id in online_backends.iter().chain(offline_backends.iter()) {
        sqlx::query(
            r#"
            INSERT INTO blob_replicas (blob_sha256, backend_id, locator, status)
            VALUES ($1, $2, '', 'pending')
            ON CONFLICT (blob_sha256, backend_id) DO NOTHING
            "#,
        )
        .bind(&evt.blob_sha256)
        .bind(backend_id)
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query(
        r#"
        UPDATE items
        SET status = 'ready',
            extracted_text = COALESCE($1, extracted_text)
        WHERE id = $2
        "#,
    )
    .bind(&evt.extracted_text)
    .bind(evt.item_id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;

    for backend_id in &online_backends {
        let replicate_cmd = ReplicateBlobCmd {
            blob_sha256: evt.blob_sha256.clone(),
            backend_id: backend_id.clone(),
            mime_type: Some(evt.mime_type.clone()),
        };
        let payload = serde_json::to_vec(&replicate_cmd)?;
        state
            .jetstream
            .publish(subject_storage_replicate(backend_id), payload.into())
            .await?
            .await?;
    }

    if let Err(err) = state.search.sync_item_by_id(&state.db, evt.item_id).await {
        warn!(error = %err, item_id = %evt.item_id, "Meilisearch sync failed after derivative_ready");
    }

    Ok(())
}

/// Section 4.3 Meta Merge: incremental JSONB merge (`extra_meta = extra_meta || $1`)
/// followed by Meilisearch re-indexing.
async fn handle_item_meta_patch(state: &AppState, evt: ItemMetaPatchEvt) -> anyhow::Result<()> {
    info!(
        item_id = %evt.item_id,
        source_agent = ?evt.source_agent,
        "Applying JSONB Meta Merge patch to items.extra_meta"
    );

    sqlx::query(
        r#"
        UPDATE items
        SET extra_meta = extra_meta || $1::jsonb,
            extracted_text = COALESCE($2, extracted_text)
        WHERE id = $3
        "#,
    )
    .bind(&evt.patch)
    .bind(&evt.extracted_text)
    .bind(evt.item_id)
    .execute(&state.db)
    .await?;

    if let Some(pdq) = evt.patch.get("pdq") {
        let hash_hex = pdq.get("hash_hex").and_then(|v| v.as_str());
        let quality = pdq
            .get("quality")
            .and_then(|v| v.as_i64())
            .filter(|&q| (0..=100).contains(&q))
            .and_then(|q| i16::try_from(q).ok());
        let blob_sha256 = pdq.get("blob_sha256").and_then(|v| v.as_str());

        match (hash_hex, quality, blob_sha256) {
            (Some(hex_str), Some(quality), Some(blob_sha256)) if !blob_sha256.is_empty() => {
                match hex64_to_bit256(hex_str) {
                    Ok(hash_bits) => {
                        sqlx::query(
                            r#"
                            INSERT INTO blob_phash (blob_sha256, algorithm, hash_bits, quality)
                            VALUES ($1, 'pdq', $2::bit(256), $3)
                            ON CONFLICT (blob_sha256, algorithm) DO UPDATE SET
                                hash_bits = EXCLUDED.hash_bits,
                                quality = EXCLUDED.quality
                            "#,
                        )
                        .bind(blob_sha256)
                        .bind(&hash_bits)
                        .bind(quality)
                        .execute(&state.db)
                        .await?;

                        let min_quality: i16 = std::env::var("PDQ_MIN_QUALITY")
                            .ok()
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(50);
                        let max_distance: i32 = std::env::var("PDQ_MAX_DISTANCE")
                            .ok()
                            .and_then(|v| v.parse().ok())
                            .unwrap_or(31);

                        if quality >= min_quality {
                            let rows = sqlx::query(
                                r#"
                                SELECT ib.item_id, MIN((bp.hash_bits <~> $1::bit(256))::int) AS dist
                                FROM blob_phash bp
                                JOIN item_blobs ib ON ib.blob_sha256 = bp.blob_sha256
                                WHERE bp.algorithm = 'pdq'
                                  AND bp.quality >= $2
                                  AND ib.item_id <> $3
                                  AND (bp.hash_bits <~> $1::bit(256)) <= $4
                                GROUP BY ib.item_id
                                ORDER BY dist ASC
                                LIMIT 20
                                "#,
                            )
                            .bind(&hash_bits)
                            .bind(min_quality)
                            .bind(evt.item_id)
                            .bind(f64::from(max_distance))
                            .fetch_all(&state.db)
                            .await?;

                            let mut linked_count: usize = 0;
                            for row in rows {
                                let target_item_id: Uuid = row.try_get("item_id")?;
                                let dist: i32 = row.try_get("dist")?;
                                let note = format!("pdq_dist={dist}");
                                for (src, dst) in [
                                    (evt.item_id, target_item_id),
                                    (target_item_id, evt.item_id),
                                ] {
                                    sqlx::query(
                                        r#"
                                        INSERT INTO item_relations (source_item_id, target_item_id, relation_type, notes)
                                        VALUES ($1, $2, 'similar_to', $3)
                                        ON CONFLICT (source_item_id, target_item_id, relation_type)
                                        DO UPDATE SET notes = EXCLUDED.notes
                                        "#,
                                    )
                                    .bind(src)
                                    .bind(dst)
                                    .bind(&note)
                                    .execute(&state.db)
                                    .await?;
                                }
                                linked_count += 1;
                            }

                            info!(
                                item_id = %evt.item_id,
                                blob_sha256,
                                quality,
                                linked_count,
                                "Stored PDQ hash and linked similar items"
                            );
                        } else {
                            info!(
                                item_id = %evt.item_id,
                                blob_sha256,
                                quality,
                                min_quality,
                                "Stored PDQ hash (skipped similarity recall below quality threshold)"
                            );
                        }
                    }
                    Err(err) => {
                        warn!(
                            item_id = %evt.item_id,
                            error = %err,
                            "Ignoring invalid PDQ hash_hex in meta_patch"
                        );
                    }
                }
            }
            _ => {
                warn!(
                    item_id = %evt.item_id,
                    "Ignoring incomplete or out-of-range pdq payload in meta_patch"
                );
            }
        }
    }

    if let Err(err) = state.search.sync_item_by_id(&state.db, evt.item_id).await {
        warn!(error = %err, item_id = %evt.item_id, "Meilisearch sync failed after meta_patch");
    }

    Ok(())
}

async fn handle_storage_synced(state: &AppState, evt: StorageSyncedEvt) -> anyhow::Result<()> {
    info!(
        sha256 = %evt.blob_sha256,
        backend = %evt.backend_id,
        locator = %evt.locator,
        "Recording synced storage replica"
    );

    sqlx::query(
        r#"
        INSERT INTO blob_replicas (blob_sha256, backend_id, locator, status, is_encrypted, last_verified_at, updated_at)
        VALUES ($1, $2, $3, 'synced', $4, $5, NOW())
        ON CONFLICT (blob_sha256, backend_id) DO UPDATE SET
            locator = EXCLUDED.locator,
            status = 'synced',
            is_encrypted = EXCLUDED.is_encrypted,
            last_verified_at = EXCLUDED.last_verified_at,
            updated_at = NOW()
        "#,
    )
    .bind(&evt.blob_sha256)
    .bind(&evt.backend_id)
    .bind(&evt.locator)
    .bind(evt.is_encrypted)
    .bind(evt.verified_at)
    .execute(&state.db)
    .await?;

    // Unpin from staging once at least one online durable replica is synced and no linked item is still processing
    sqlx::query(
        r#"
        UPDATE blobs b
        SET staging_pinned = FALSE
        WHERE b.sha256 = $1
          AND EXISTS (
              SELECT 1
              FROM blob_replicas br
              JOIN storage_backends sb ON sb.id = br.backend_id
              WHERE br.blob_sha256 = b.sha256
                AND br.status = 'synced'
                AND sb.is_online = TRUE
          )
          AND NOT EXISTS (
              SELECT 1
              FROM item_blobs ib
              JOIN items i ON i.id = ib.item_id
              WHERE ib.blob_sha256 = b.sha256
                AND i.status IN ('ingesting', 'processing')
          )
        "#,
    )
    .bind(&evt.blob_sha256)
    .execute(&state.db)
    .await?;

    Ok(())
}

async fn handle_storage_stage_ready(
    state: &AppState,
    evt: StorageStageReadyEvt,
) -> anyhow::Result<()> {
    info!(
        sha256 = %evt.blob_sha256,
        backend = %evt.backend_id,
        item_id = ?evt.item_id,
        "Recording stage-in ready lease and completing stage_in_requests"
    );

    sqlx::query(
        r#"
        UPDATE blobs
        SET staging_lease_until = NOW() + INTERVAL '7 days'
        WHERE sha256 = $1
        "#,
    )
    .bind(&evt.blob_sha256)
    .execute(&state.db)
    .await?;

    sqlx::query(
        r#"
        UPDATE stage_in_requests
        SET status = 'completed',
            completed_at = NOW(),
            error_message = NULL
        WHERE blob_sha256 = $1
          AND backend_id = $2
          AND status IN ('queued', 'in_progress')
        "#,
    )
    .bind(&evt.blob_sha256)
    .bind(&evt.backend_id)
    .execute(&state.db)
    .await?;

    Ok(())
}

async fn handle_ingest_failed(state: &AppState, evt: IngestFailedEvt) -> anyhow::Result<()> {
    sqlx::query(
        r#"
        UPDATE items
        SET status = 'failed',
            extra_meta = extra_meta || jsonb_build_object(
                'last_error', $2,
                'failed_attempts', $3,
                'failed_at', NOW()
            )
        WHERE id = $1 AND status <> 'ready'
        "#,
    )
    .bind(evt.item_id)
    .bind(&evt.error)
    .bind(evt.attempts as i64)
    .execute(&state.db)
    .await?;

    warn!(
        item_id = %evt.item_id,
        attempts = evt.attempts,
        error = %evt.error,
        "Marked item as failed after max ingest retries"
    );
    Ok(())
}

pub fn hex64_to_bit256(hex_str: &str) -> anyhow::Result<String> {
    if hex_str.len() != 64 {
        anyhow::bail!(
            "PDQ hex string must be exactly 64 hex characters, got {}",
            hex_str.len()
        );
    }

    let mut bits = String::with_capacity(256);
    for ch in hex_str.chars() {
        let nibble = ch
            .to_digit(16)
            .ok_or_else(|| anyhow::anyhow!("invalid hex character in PDQ hash: {ch:?}"))?;
        for shift in (0..4).rev() {
            bits.push(if (nibble >> shift) & 1 == 1 { '1' } else { '0' });
        }
    }
    Ok(bits)
}

#[cfg(test)]
mod tests {
    use super::hex64_to_bit256;

    #[test]
    fn hex64_to_bit256_converts_valid_hex() {
        let zeros = "0".repeat(64);
        assert_eq!(
            hex64_to_bit256(&zeros).expect("all-zero hex should convert"),
            "0".repeat(256)
        );

        let ones = "f".repeat(64);
        assert_eq!(
            hex64_to_bit256(&ones).expect("all-f hex should convert"),
            "1".repeat(256)
        );

        let mixed = format!("a5F0{}", "0".repeat(60));
        let bits = hex64_to_bit256(&mixed).expect("mixed-case hex should convert");
        assert_eq!(bits.len(), 256);
        assert!(bits.starts_with("1010010111110000"));
        assert!(bits[16..].chars().all(|c| c == '0'));
    }

    #[test]
    fn hex64_to_bit256_rejects_invalid_inputs() {
        assert!(hex64_to_bit256("").is_err());
        assert!(hex64_to_bit256(&"0".repeat(63)).is_err());
        assert!(hex64_to_bit256(&"0".repeat(65)).is_err());
        let bad_char = format!("g{}", "0".repeat(63));
        assert!(hex64_to_bit256(&bad_char).is_err());
    }
}
