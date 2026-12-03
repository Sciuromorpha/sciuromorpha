use askama::Template;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use serde::Deserialize;
use sqlx::Row;
use uuid::Uuid;

use crate::auth::{Actor, SCOPE_CLIPPER_INGEST};
use crate::credentials::check_credential_status_for_url;
use crate::i18n::I18n;
use crate::routes::ingest::{clean_source_url, infer_source_type};
use crate::routes::{infer_base_url, AppError, HtmlTemplate};
use crate::AppState;

#[derive(Debug, Deserialize)]
pub struct ClipperPanelQuery {
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub title: String,
}

#[derive(Template)]
#[template(path = "partials/clipper_panel.html")]
pub struct ClipperPanelPartial {
    pub i18n: I18n,
    pub base_url: String,
    pub url: String,
    pub title: String,
    pub platform: String,
    pub existing_item_id: Option<Uuid>,
    pub existing_item_status: Option<String>,
    pub credential_status: Option<String>,
}

pub async fn clipper_panel_handler(
    State(state): State<AppState>,
    actor: Actor,
    i18n: I18n,
    headers: HeaderMap,
    Query(query): Query<ClipperPanelQuery>,
) -> Result<HtmlTemplate<ClipperPanelPartial>, AppError> {
    actor.require_scope(SCOPE_CLIPPER_INGEST)?;

    let url = query.url.trim().to_string();
    let title = query.title.trim().to_string();
    let base_url = infer_base_url(&headers, state.public_base_url.as_deref());
    let platform = infer_source_type(&url).to_string();

    let cleaned_url = clean_source_url(&url);
    let (existing_item_id, existing_item_status) = if !url.is_empty() {
        let row = sqlx::query(
            r#"
            SELECT id, status
            FROM items
            WHERE source_url = $1 OR source_url = $2
            ORDER BY captured_at DESC
            LIMIT 1
            "#,
        )
        .bind(&cleaned_url)
        .bind(&url)
        .fetch_optional(&state.db)
        .await?;

        if let Some(row) = row {
            let id: Uuid = row.try_get("id")?;
            let status: String = row.try_get("status")?;
            (Some(id), Some(status))
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    let credential_status = if !url.is_empty() {
        check_credential_status_for_url(&state.db, &url).await?
    } else {
        None
    };

    Ok(HtmlTemplate(ClipperPanelPartial {
        i18n,
        base_url,
        url,
        title,
        platform,
        existing_item_id,
        existing_item_status,
        credential_status,
    }))
}
