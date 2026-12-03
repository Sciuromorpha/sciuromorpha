use askama::Template;
use axum::extract::{Path, State};
use axum::Json;
use chrono::{DateTime, Utc};
use sciuromorpha_common::{subject_storage_stage_in, StageInBlobCmd};
use serde::Serialize;
use sqlx::{PgPool, Row};
use tracing::info;
use uuid::Uuid;

use crate::auth::Actor;
use crate::routes::blobs::{verify_item_access, StageInStatusPartial};
use crate::routes::{AppError, HtmlTemplate};
use crate::AppState;

#[derive(Debug, Clone, Serialize)]
pub struct BackendColdSummary {
    pub id: String,
    pub driver: String,
    pub tier: String,
    pub is_online: bool,
    pub pending_count: i64,
    pub pending_bytes: i64,
    pub pending_size_human: String,
    pub synced_count: i64,
    pub synced_bytes: i64,
    pub synced_size_human: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StageInRequestSummary {
    pub id: Uuid,
    pub item_id: Option<Uuid>,
    pub blob_sha256: String,
    pub backend_id: String,
    pub locator: String,
    pub status: String,
    pub requested_by: String,
    pub error_message: Option<String>,
    pub requested_at: DateTime<Utc>,
    pub requested_at_display: String,
    pub completed_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct ColdStorageSummaryResponse {
    pub backends: Vec<BackendColdSummary>,
    pub stage_in_requests: Vec<StageInRequestSummary>,
}

#[derive(Template)]
#[template(path = "cold_storage.html")]
pub struct ColdStorageTemplate {
    pub i18n: crate::i18n::I18n,
    pub active_nav: &'static str,
    pub is_owner: bool,
    pub is_authenticated: bool,
    pub backends: Vec<BackendColdSummary>,
    pub stage_in_requests: Vec<StageInRequestSummary>,
}

pub fn format_bytes(bytes: i64) -> String {
    if bytes <= 0 {
        return "0 B".to_string();
    }
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let mut val = bytes as f64;
    let mut unit_idx = 0usize;
    while val >= 1024.0 && unit_idx + 1 < UNITS.len() {
        val /= 1024.0;
        unit_idx += 1;
    }
    if unit_idx == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.2} {}", UNITS[unit_idx])
    }
}

async fn load_cold_storage_summary(db: &PgPool) -> Result<ColdStorageSummaryResponse, AppError> {
    let backend_rows = sqlx::query(
        r#"
        SELECT
            sb.id,
            sb.driver,
            sb.tier,
            sb.is_online,
            COUNT(br.blob_sha256) FILTER (WHERE br.status = 'pending') AS pending_count,
            COALESCE(SUM(b.size_bytes) FILTER (WHERE br.status = 'pending'), 0)::BIGINT AS pending_bytes,
            COUNT(br.blob_sha256) FILTER (WHERE br.status = 'synced') AS synced_count,
            COALESCE(SUM(b.size_bytes) FILTER (WHERE br.status = 'synced'), 0)::BIGINT AS synced_bytes
        FROM storage_backends sb
        LEFT JOIN blob_replicas br ON br.backend_id = sb.id
        LEFT JOIN blobs b ON b.sha256 = br.blob_sha256
        GROUP BY sb.id, sb.driver, sb.tier, sb.is_online, sb.read_priority
        ORDER BY sb.read_priority ASC, sb.id ASC
        "#,
    )
    .fetch_all(db)
    .await?;

    let mut backends = Vec::with_capacity(backend_rows.len());
    for row in backend_rows {
        let pending_bytes: i64 = row.try_get("pending_bytes")?;
        let synced_bytes: i64 = row.try_get("synced_bytes")?;
        backends.push(BackendColdSummary {
            id: row.try_get("id")?,
            driver: row.try_get("driver")?,
            tier: row.try_get("tier")?,
            is_online: row.try_get("is_online")?,
            pending_count: row.try_get("pending_count")?,
            pending_bytes,
            pending_size_human: format_bytes(pending_bytes),
            synced_count: row.try_get("synced_count")?,
            synced_bytes,
            synced_size_human: format_bytes(synced_bytes),
        });
    }

    let req_rows = sqlx::query(
        r#"
        SELECT
            id, item_id, blob_sha256, backend_id, locator, status,
            requested_by, error_message, requested_at, completed_at
        FROM stage_in_requests
        ORDER BY
            CASE status
                WHEN 'in_progress' THEN 0
                WHEN 'queued' THEN 1
                WHEN 'failed' THEN 2
                ELSE 3
            END ASC,
            requested_at DESC
        LIMIT 100
        "#,
    )
    .fetch_all(db)
    .await?;

    let mut stage_in_requests = Vec::with_capacity(req_rows.len());
    for row in req_rows {
        let requested_at: DateTime<Utc> = row.try_get("requested_at")?;
        stage_in_requests.push(StageInRequestSummary {
            id: row.try_get("id")?,
            item_id: row.try_get("item_id")?,
            blob_sha256: row.try_get("blob_sha256")?,
            backend_id: row.try_get("backend_id")?,
            locator: row.try_get("locator")?,
            status: row.try_get("status")?,
            requested_by: row.try_get("requested_by")?,
            error_message: row.try_get("error_message")?,
            requested_at,
            requested_at_display: requested_at.format("%Y-%m-%d %H:%M UTC").to_string(),
            completed_at: row.try_get("completed_at")?,
        });
    }

    Ok(ColdStorageSummaryResponse {
        backends,
        stage_in_requests,
    })
}

pub async fn cold_storage_page(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
) -> Result<HtmlTemplate<ColdStorageTemplate>, AppError> {
    actor.require_owner()?;
    let summary = load_cold_storage_summary(&state.db).await?;
    Ok(HtmlTemplate(ColdStorageTemplate {
        i18n,
        active_nav: "cold",
        is_owner: true,
        is_authenticated: true,
        backends: summary.backends,
        stage_in_requests: summary.stage_in_requests,
    }))
}

pub async fn cold_storage_summary_handler(
    State(state): State<AppState>,
    actor: Actor,
) -> Result<Json<ColdStorageSummaryResponse>, AppError> {
    actor.require_owner()?;
    let summary = load_cold_storage_summary(&state.db).await?;
    Ok(Json(summary))
}

fn actor_requester_label(actor: &Actor) -> String {
    match actor {
        Actor::Owner => "owner".to_string(),
        Actor::ApiToken { name, .. } => format!("api_token:{name}"),
        Actor::Peer { label, .. } => format!("peer:{label}"),
        Actor::Guest { .. } => "guest".to_string(),
        Actor::Anonymous => "anonymous".to_string(),
    }
}

/// `POST /api/blobs/{item_id}/sha256/{sha256}/stage-in`
///
/// Requests stage-in for a blob: dispatches `StageInBlobCmd` over NATS if held by an online
/// warm/cold backend, or queues a persistent `stage_in_requests` row if held by an offline
/// cold backend (LTO tape / removable disk).
pub async fn request_stage_in_handler(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
    Path((item_id, sha256)): Path<(Uuid, String)>,
) -> Result<HtmlTemplate<StageInStatusPartial>, AppError> {
    if actor.is_anonymous() {
        return Err(AppError::Unauthorized(
            "Authentication required to request stage-in".to_string(),
        ));
    }
    verify_item_access(&state, &actor, item_id).await?;

    let linked = sqlx::query(
        r#"
        SELECT 1
        FROM item_blobs
        WHERE item_id = $1 AND blob_sha256 = $2
        LIMIT 1
        "#,
    )
    .bind(item_id)
    .bind(&sha256)
    .fetch_optional(&state.db)
    .await?;

    if linked.is_none() {
        return Err(AppError::NotFound(format!(
            "Blob '{sha256}' not linked to item {item_id}"
        )));
    }

    let replica = sqlx::query(
        r#"
        SELECT br.backend_id, br.locator, sb.is_online
        FROM blob_replicas br
        JOIN storage_backends sb ON sb.id = br.backend_id
        WHERE br.blob_sha256 = $1
          AND br.status = 'synced'
        ORDER BY sb.is_online DESC, sb.read_priority ASC
        LIMIT 1
        "#,
    )
    .bind(&sha256)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| {
        AppError::NotFound(format!("Blob '{sha256}' has no synced replica to stage in"))
    })?;

    let backend_id: String = replica.try_get("backend_id")?;
    let locator: String = replica.try_get("locator")?;
    let is_online: bool = replica.try_get("is_online")?;

    let status_message = if is_online {
        let cmd = StageInBlobCmd {
            item_id: Some(item_id),
            blob_sha256: sha256.clone(),
            backend_id: backend_id.clone(),
            locator: locator.clone(),
        };
        let payload = serde_json::to_vec(&cmd).map_err(anyhow::Error::from)?;
        state
            .jetstream
            .publish(subject_storage_stage_in(&backend_id), payload.into())
            .await
            .map_err(anyhow::Error::from)?
            .await
            .map_err(anyhow::Error::from)?;

        info!(
            item_id = %item_id,
            sha256 = %sha256,
            backend_id = %backend_id,
            "Dispatched online StageInBlobCmd"
        );
        i18n.fmt("stage_in.dispatched_online", &[("backend_id", &backend_id)])
    } else {
        let requested_by = actor_requester_label(&actor);
        sqlx::query(
            r#"
            INSERT INTO stage_in_requests (id, item_id, blob_sha256, backend_id, locator, status, requested_by)
            VALUES ($1, $2, $3, $4, $5, 'queued', $6)
            ON CONFLICT (blob_sha256, backend_id) WHERE status IN ('queued', 'in_progress')
            DO NOTHING
            "#,
        )
        .bind(Uuid::now_v7())
        .bind(item_id)
        .bind(&sha256)
        .bind(&backend_id)
        .bind(&locator)
        .bind(&requested_by)
        .execute(&state.db)
        .await?;

        info!(
            item_id = %item_id,
            sha256 = %sha256,
            backend_id = %backend_id,
            locator = %locator,
            "Queued offline stage_in_requests entry"
        );
        i18n.fmt(
            "stage_in.queued_offline",
            &[("backend_id", &backend_id), ("locator", &locator)],
        )
    };

    Ok(HtmlTemplate(StageInStatusPartial {
        i18n,
        item_id,
        blob_sha256: sha256,
        backend_id,
        status_message: Some(status_message),
    }))
}

#[cfg(test)]
mod tests {
    use super::format_bytes;

    #[test]
    fn formats_human_readable_byte_sizes() {
        assert_eq!(format_bytes(-10), "0 B");
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024), "1.00 KiB");
        assert_eq!(format_bytes(1536), "1.50 KiB");
        assert_eq!(format_bytes(1024 * 1024), "1.00 MiB");
        assert_eq!(format_bytes(5 * 1024 * 1024 * 1024), "5.00 GiB");
        assert_eq!(format_bytes(2 * 1024_i64.pow(4)), "2.00 TiB");
    }
}
