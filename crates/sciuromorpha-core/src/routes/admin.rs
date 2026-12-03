use axum::extract::{Form, Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tracing::{info, warn};
use uuid::Uuid;

use crate::auth::Actor;
use crate::routes::AppError;
use crate::rules::ProcessingRuleRow;
use crate::AppState;

// ==========================================
// Processing Rules CRUD (Owner-only)
// ==========================================

#[derive(Debug, Deserialize)]
pub struct CreateRuleRequest {
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "empty_json_object")]
    pub match_condition: serde_json::Value,
    pub actions: serde_json::Value,
}

fn default_true() -> bool {
    true
}

fn empty_json_object() -> serde_json::Value {
    serde_json::Value::Object(serde_json::Map::new())
}

pub async fn list_rules_handler(
    State(state): State<AppState>,
    actor: Actor,
) -> Result<Json<Vec<ProcessingRuleRow>>, AppError> {
    actor.require_owner()?;

    let rows = sqlx::query(
        r#"
        SELECT id, name, enabled, match_condition, actions, created_at
        FROM processing_rules
        ORDER BY created_at ASC
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    let mut rules = Vec::with_capacity(rows.len());
    for row in rows {
        rules.push(ProcessingRuleRow {
            id: row.try_get("id")?,
            name: row.try_get("name")?,
            enabled: row.try_get("enabled")?,
            match_condition: row.try_get("match_condition")?,
            actions: row.try_get("actions")?,
            created_at: row.try_get("created_at")?,
        });
    }

    Ok(Json(rules))
}

pub async fn create_rule_handler(
    State(state): State<AppState>,
    actor: Actor,
    Json(req): Json<CreateRuleRequest>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let name = req.name.trim();
    if name.is_empty() {
        return Err(AppError::BadRequest("Rule name must not be empty".to_string()));
    }
    if !req.match_condition.is_object() {
        return Err(AppError::BadRequest(
            "match_condition must be a JSON object".to_string(),
        ));
    }
    if !req.actions.is_object() {
        return Err(AppError::BadRequest(
            "actions must be a JSON object".to_string(),
        ));
    }

    let id = Uuid::now_v7();
    let row = sqlx::query(
        r#"
        INSERT INTO processing_rules (id, name, enabled, match_condition, actions)
        VALUES ($1, $2, $3, $4, $5)
        RETURNING id, name, enabled, match_condition, actions, created_at
        "#,
    )
    .bind(id)
    .bind(name)
    .bind(req.enabled)
    .bind(&req.match_condition)
    .bind(&req.actions)
    .fetch_one(&state.db)
    .await?;

    let created = ProcessingRuleRow {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        enabled: row.try_get("enabled")?,
        match_condition: row.try_get("match_condition")?,
        actions: row.try_get("actions")?,
        created_at: row.try_get("created_at")?,
    };

    info!(rule_id = %created.id, name = %created.name, "Created processing rule");
    Ok((StatusCode::CREATED, Json(created)).into_response())
}

#[derive(Debug, Serialize)]
pub struct DeleteRuleResponse {
    pub deleted: bool,
    pub id: Uuid,
}

pub async fn delete_rule_handler(
    State(state): State<AppState>,
    actor: Actor,
    Path(id): Path<Uuid>,
) -> Result<Json<DeleteRuleResponse>, AppError> {
    actor.require_owner()?;

    let res = sqlx::query("DELETE FROM processing_rules WHERE id = $1")
        .bind(id)
        .execute(&state.db)
        .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::NotFound(format!("Processing rule {id} not found")));
    }

    info!(rule_id = %id, "Deleted processing rule");
    Ok(Json(DeleteRuleResponse { deleted: true, id }))
}

// ==========================================
// Author Identity Merge (Owner-only)
// ==========================================

#[derive(Debug, Deserialize)]
pub struct MergeAuthorsRequest {
    pub target_author_id: Uuid,
    #[serde(default)]
    pub identity_id: Option<Uuid>,
    #[serde(default)]
    pub source_author_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
pub struct MergeAuthorsForm {
    pub target_author_id: String,
    #[serde(default)]
    pub identity_id: Option<String>,
    #[serde(default)]
    pub source_author_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct MergeAuthorsResponse {
    pub target_author_id: Uuid,
    pub moved_identities: usize,
    pub reindexed_items: usize,
}

pub async fn merge_authors_api_handler(
    State(state): State<AppState>,
    actor: Actor,
    Json(req): Json<MergeAuthorsRequest>,
) -> Result<Json<MergeAuthorsResponse>, AppError> {
    actor.require_owner()?;
    let res = perform_author_merge(&state, req).await?;
    Ok(Json(res))
}

pub async fn merge_authors_form_handler(
    State(state): State<AppState>,
    actor: Actor,
    Form(form): Form<MergeAuthorsForm>,
) -> Result<Redirect, AppError> {
    actor.require_owner()?;

    let target_author_id = Uuid::parse_str(form.target_author_id.trim())
        .map_err(|_| AppError::BadRequest("Invalid target_author_id UUID".to_string()))?;

    let identity_id = match form.identity_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => Some(
            Uuid::parse_str(s)
                .map_err(|_| AppError::BadRequest("Invalid identity_id UUID".to_string()))?,
        ),
        None => None,
    };

    let source_author_id = match form
        .source_author_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(s) => Some(
            Uuid::parse_str(s)
                .map_err(|_| AppError::BadRequest("Invalid source_author_id UUID".to_string()))?,
        ),
        None => None,
    };

    perform_author_merge(
        &state,
        MergeAuthorsRequest {
            target_author_id,
            identity_id,
            source_author_id,
        },
    )
    .await?;

    Ok(Redirect::to("/authors"))
}

async fn perform_author_merge(
    state: &AppState,
    req: MergeAuthorsRequest,
) -> Result<MergeAuthorsResponse, AppError> {
    if req.identity_id.is_none() && req.source_author_id.is_none() {
        return Err(AppError::BadRequest(
            "Either identity_id or source_author_id must be provided".to_string(),
        ));
    }

    if req.source_author_id == Some(req.target_author_id) {
        return Err(AppError::BadRequest(
            "source_author_id and target_author_id must differ".to_string(),
        ));
    }

    let mut tx = state.db.begin().await?;

    let target_exists: Option<Uuid> =
        sqlx::query_scalar("SELECT id FROM authors WHERE id = $1")
            .bind(req.target_author_id)
            .fetch_optional(&mut *tx)
            .await?;

    if target_exists.is_none() {
        return Err(AppError::NotFound(format!(
            "Target author {} not found",
            req.target_author_id
        )));
    }

    let mut moved_identity_ids: Vec<Uuid> = Vec::new();

    if let Some(identity_id) = req.identity_id {
        let updated: Option<Uuid> = sqlx::query_scalar(
            r#"
            UPDATE author_identities
            SET author_id = $1
            WHERE id = $2
            RETURNING id
            "#,
        )
        .bind(req.target_author_id)
        .bind(identity_id)
        .fetch_optional(&mut *tx)
        .await?;

        let Some(moved_id) = updated else {
            return Err(AppError::NotFound(format!(
                "Author identity {identity_id} not found"
            )));
        };
        moved_identity_ids.push(moved_id);
    }

    if let Some(source_author_id) = req.source_author_id {
        let rows = sqlx::query(
            r#"
            UPDATE author_identities
            SET author_id = $1
            WHERE author_id = $2
            RETURNING id
            "#,
        )
        .bind(req.target_author_id)
        .bind(source_author_id)
        .fetch_all(&mut *tx)
        .await?;

        for row in rows {
            let id: Uuid = row.try_get("id")?;
            if !moved_identity_ids.contains(&id) {
                moved_identity_ids.push(id);
            }
        }

        sqlx::query(
            r#"
            DELETE FROM authors
            WHERE id = $1
              AND NOT EXISTS (
                  SELECT 1 FROM author_identities WHERE author_id = $1
              )
            "#,
        )
        .bind(source_author_id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;

    let mut reindexed_items = 0usize;
    if !moved_identity_ids.is_empty() {
        let item_rows = sqlx::query(
            r#"
            SELECT DISTINCT item_id
            FROM item_authors
            WHERE identity_id = ANY($1)
            "#,
        )
        .bind(&moved_identity_ids)
        .fetch_all(&state.db)
        .await?;

        for row in item_rows {
            let item_id: Uuid = row.try_get("item_id")?;
            match state.search.sync_item_by_id(&state.db, item_id).await {
                Ok(()) => reindexed_items += 1,
                Err(err) => {
                    warn!(
                        error = %err,
                        %item_id,
                        "Meilisearch re-index failed after author identity merge"
                    );
                }
            }
        }
    }

    info!(
        target_author_id = %req.target_author_id,
        moved_identities = moved_identity_ids.len(),
        reindexed_items,
        "Merged author identities"
    );

    Ok(MergeAuthorsResponse {
        target_author_id: req.target_author_id,
        moved_identities: moved_identity_ids.len(),
        reindexed_items,
    })
}

// ==========================================
// Item & Asset / Derivative Deletion (Owner-only)
// ==========================================

#[derive(Debug, Serialize)]
pub struct DeleteItemResponse {
    pub deleted: bool,
    pub id: Uuid,
    pub removed_orphan_blobs: usize,
}

#[derive(Debug, Serialize)]
pub struct DeleteItemBlobResponse {
    pub deleted: bool,
    pub item_id: Uuid,
    pub blob_id: Uuid,
    pub removed_orphan_blobs: usize,
}

fn is_htmx(headers: &HeaderMap) -> bool {
    headers
        .get("HX-Request")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
}

struct OrphanReplica {
    driver: String,
    locator: String,
}

async fn delete_orphan_blobs_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    candidate_hashes: &[String],
) -> Result<(Vec<String>, Vec<OrphanReplica>), AppError> {
    let mut removed_hashes = Vec::new();
    let mut replicas_to_purge = Vec::new();

    for sha in candidate_hashes {
        let still_used: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS(
                SELECT 1 FROM item_blobs
                WHERE blob_sha256 = $1 OR derived_from_sha256 = $1
            )
            "#,
        )
        .bind(sha)
        .fetch_one(&mut **tx)
        .await?;

        if still_used {
            continue;
        }

        let rep_rows = sqlx::query(
            r#"
            SELECT sb.driver, br.locator
            FROM blob_replicas br
            JOIN storage_backends sb ON sb.id = br.backend_id
            WHERE br.blob_sha256 = $1 AND br.locator <> ''
            "#,
        )
        .bind(sha)
        .fetch_all(&mut **tx)
        .await?;

        for r in rep_rows {
            replicas_to_purge.push(OrphanReplica {
                driver: r.try_get("driver")?,
                locator: r.try_get("locator")?,
            });
        }

        sqlx::query("DELETE FROM blobs WHERE sha256 = $1")
            .bind(sha)
            .execute(&mut **tx)
            .await?;

        removed_hashes.push(sha.clone());
    }

    Ok((removed_hashes, replicas_to_purge))
}

async fn purge_physical_blobs(
    state: &AppState,
    removed_hashes: &[String],
    replicas: &[OrphanReplica],
) {
    for sha in removed_hashes {
        if sha.len() >= 4 {
            let staging_path = state
                .staging
                .root()
                .join(&sha[0..2])
                .join(&sha[2..4])
                .join(sha);
            let _ = tokio::fs::remove_file(&staging_path).await;
        }
    }

    for rep in replicas {
        match rep.driver.as_str() {
            "local_fs" => {
                let archive_path = state.zfs_archive_dir.join(&rep.locator);
                if let Err(err) = tokio::fs::remove_file(&archive_path).await {
                    if err.kind() != std::io::ErrorKind::NotFound {
                        warn!(error = %err, path = ?archive_path, "Failed removing orphan local_fs blob");
                    }
                }
            }
            "s3" => {
                if let Some(ref s3) = state.s3 {
                    if let Err(err) = s3
                        .client
                        .delete_object()
                        .bucket(&s3.bucket)
                        .key(&rep.locator)
                        .send()
                        .await
                    {
                        warn!(error = %err, key = %rep.locator, "Failed removing orphan S3 blob");
                    }
                }
            }
            _ => {}
        }
    }
}

/// `DELETE /api/admin/items/{item_id}`: remove an item, its relations/shares/links,
/// any orphaned primary/derived blobs (DB + staging + ZFS/S3), and its Meilisearch doc.
pub async fn delete_item_handler(
    State(state): State<AppState>,
    actor: Actor,
    headers: HeaderMap,
    Path(item_id): Path<Uuid>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let mut tx = state.db.begin().await?;

    let candidate_hashes: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT DISTINCT blob_sha256
        FROM item_blobs
        WHERE item_id = $1
        "#,
    )
    .bind(item_id)
    .fetch_all(&mut *tx)
    .await?;

    let deleted = sqlx::query("DELETE FROM items WHERE id = $1")
        .bind(item_id)
        .execute(&mut *tx)
        .await?;

    if deleted.rows_affected() == 0 {
        return Err(AppError::NotFound(format!("Item {item_id} not found")));
    }

    let (removed_hashes, replicas) = delete_orphan_blobs_in_tx(&mut tx, &candidate_hashes).await?;
    tx.commit().await?;

    purge_physical_blobs(&state, &removed_hashes, &replicas).await;

    if let Err(err) = state.search.delete_item(item_id).await {
        warn!(error = %err, %item_id, "Failed deleting item from Meilisearch");
    }

    info!(
        %item_id,
        removed_orphan_blobs = removed_hashes.len(),
        "Deleted item and orphaned assets"
    );

    if is_htmx(&headers) {
        let mut resp_headers = HeaderMap::new();
        resp_headers.insert("HX-Redirect", HeaderValue::from_static("/"));
        Ok((StatusCode::OK, resp_headers, "").into_response())
    } else {
        Ok(Json(DeleteItemResponse {
            deleted: true,
            id: item_id,
            removed_orphan_blobs: removed_hashes.len(),
        })
        .into_response())
    }
}

/// `DELETE /api/admin/items/{item_id}/blobs/{blob_id}`: remove a single asset or derivative
/// (e.g. bad `derived_audio`, `derived_thumbnail`, or corrupt media file) and purge if orphaned.
pub async fn delete_item_blob_handler(
    State(state): State<AppState>,
    actor: Actor,
    headers: HeaderMap,
    Path((item_id, blob_id)): Path<(Uuid, Uuid)>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let mut tx = state.db.begin().await?;

    let sha: Option<String> = sqlx::query_scalar(
        r#"
        DELETE FROM item_blobs
        WHERE id = $1 AND item_id = $2
        RETURNING blob_sha256
        "#,
    )
    .bind(blob_id)
    .bind(item_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(sha) = sha else {
        return Err(AppError::NotFound(format!(
            "Asset {blob_id} on item {item_id} not found"
        )));
    };

    let (removed_hashes, replicas) = delete_orphan_blobs_in_tx(&mut tx, &[sha]).await?;
    tx.commit().await?;

    purge_physical_blobs(&state, &removed_hashes, &replicas).await;

    if let Err(err) = state.search.sync_item_by_id(&state.db, item_id).await {
        warn!(error = %err, %item_id, "Meilisearch sync failed after deleting item asset");
    }

    info!(
        %item_id,
        %blob_id,
        removed_orphan_blobs = removed_hashes.len(),
        "Deleted item asset"
    );

    if is_htmx(&headers) {
        Ok((StatusCode::OK, "").into_response())
    } else {
        Ok(Json(DeleteItemBlobResponse {
            deleted: true,
            item_id,
            blob_id,
            removed_orphan_blobs: removed_hashes.len(),
        })
        .into_response())
    }
}
