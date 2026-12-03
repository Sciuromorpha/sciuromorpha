use askama::Template;
use axum::extract::{Path, Query, State};
use axum::http::HeaderMap;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use sqlx::Row;
use uuid::Uuid;

use crate::auth::Actor;
use crate::i18n::I18n;
use crate::routes::{AppError, HtmlTemplate};
use crate::search::{parse_search_query, ItemCardView, MediaTypeFilter};
use crate::AppState;

#[derive(Debug, Deserialize)]
pub struct SearchParams {
    #[serde(default)]
    pub q: String,
    #[serde(default)]
    pub media_type: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub offset: Option<usize>,
}

impl SearchParams {
    pub fn media_type_filter(&self) -> MediaTypeFilter {
        MediaTypeFilter::from_param(self.media_type.as_deref())
    }
}

#[derive(Template)]
#[template(path = "index.html")]
pub struct IndexTemplate {
    pub i18n: I18n,
    pub active_nav: &'static str,
    pub query: String,
    pub media_type: String,
    pub is_owner: bool,
    pub is_authenticated: bool,
    pub items: Vec<ItemCardView>,
    pub has_more: bool,
    pub next_page_url: String,
    pub is_append: bool,
}

#[derive(Template)]
#[template(path = "partials/item_list.html")]
pub struct ItemListPartialTemplate {
    pub i18n: I18n,
    pub items: Vec<ItemCardView>,
    pub has_more: bool,
    pub next_page_url: String,
    pub is_append: bool,
}

fn build_next_page_url(
    raw_q: &str,
    media_type: &str,
    limit: usize,
    next_offset: usize,
) -> String {
    let mut qs = url::form_urlencoded::Serializer::new(String::new());
    if !raw_q.is_empty() {
        qs.append_pair("q", raw_q);
    }
    if media_type != "all" {
        qs.append_pair("media_type", media_type);
    }
    qs.append_pair("limit", &limit.to_string());
    qs.append_pair("offset", &next_offset.to_string());
    format!("/?{}", qs.finish())
}

pub async fn index_page(
    State(state): State<AppState>,
    actor: Actor,
    i18n: I18n,
    headers: HeaderMap,
    Query(params): Query<SearchParams>,
) -> Result<Response, AppError> {
    let media_type = params.media_type_filter();
    let parsed = parse_search_query(&params.q);
    let effective_limit = parsed
        .limit_override
        .or(params.limit)
        .unwrap_or(state.search_default_limit)
        .clamp(1, state.search_max_limit);
    let offset = params.offset.unwrap_or(0);

    let page = state
        .search
        .search_items(
            &state.db,
            &actor,
            &parsed.text,
            media_type,
            parsed.source_type.as_deref(),
            effective_limit,
            offset,
        )
        .await?;

    let next_offset = offset.saturating_add(page.items.len());
    let next_page_url = build_next_page_url(
        &params.q,
        media_type.as_str(),
        effective_limit,
        next_offset,
    );
    let is_append = offset > 0;

    let is_hx = headers
        .get("HX-Request")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "true");

    if is_hx {
        Ok(HtmlTemplate(ItemListPartialTemplate {
            i18n,
            items: page.items,
            has_more: page.has_more,
            next_page_url,
            is_append,
        })
        .into_response())
    } else {
        Ok(HtmlTemplate(IndexTemplate {
            i18n,
            active_nav: "library",
            query: params.q,
            media_type: media_type.as_str().to_string(),
            is_owner: actor.is_owner(),
            is_authenticated: !actor.is_anonymous(),
            items: page.items,
            has_more: page.has_more,
            next_page_url,
            is_append,
        })
        .into_response())
    }
}

#[derive(Debug, Clone)]
pub struct BlobSummaryView {
    pub id: Uuid,
    pub role: String,
    pub sha256: String,
    pub mime_type: String,
    pub size_bytes: i64,
}

#[derive(Debug, Clone)]
pub struct RelatedItemView {
    pub item_id: Uuid,
    pub title: String,
    pub source_type: String,
    pub item_type: String,
    pub relation_type: String,
    pub notes: Option<String>,
}

#[derive(Template)]
#[template(path = "item_detail.html")]
pub struct ItemDetailTemplate {
    pub i18n: I18n,
    pub active_nav: &'static str,
    pub item: ItemCardView,
    pub is_owner: bool,
    pub is_authenticated: bool,
    pub immich_open_url: Option<String>,
    pub can_promote_immich: bool,
    pub description: Option<String>,
    pub extracted_text: Option<String>,
    pub has_primary_video: bool,
    pub primary_images: Vec<BlobSummaryView>,
    pub blobs: Vec<BlobSummaryView>,
    pub related_items: Vec<RelatedItemView>,
    pub extra_meta_pretty: String,
}

pub async fn item_detail_page(
    State(state): State<AppState>,
    actor: Actor,
    i18n: I18n,
    Path(item_id): Path<Uuid>,
) -> Result<HtmlTemplate<ItemDetailTemplate>, AppError> {
    let row = sqlx::query(
        r#"
        SELECT
            i.id, i.title, i.description, i.extracted_text, i.item_type, i.source_type,
            i.source_url, i.source_external_id, i.status, i.acl_tags, i.extra_meta, i.captured_at,
            COALESCE(
                ARRAY(
                    SELECT DISTINCT a.display_name
                    FROM item_authors ia
                    JOIN author_identities ai ON ai.id = ia.identity_id
                    JOIN authors a ON a.id = ai.author_id
                    WHERE ia.item_id = i.id
                ),
                ARRAY[]::TEXT[]
            ) AS author_names
        FROM items i
        WHERE i.id = $1
        "#,
    )
    .bind(item_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound(format!("Item {item_id} not found")))?;

    let acl_tags: Vec<String> = row.try_get("acl_tags")?;
    if !actor.can_read_item(item_id, &acl_tags) {
        return Err(AppError::Forbidden(
            "You do not have permission to view this item".to_string(),
        ));
    }

    let blob_rows = sqlx::query(
        r#"
        SELECT ib.id, ib.role, ib.blob_sha256, b.mime_type, b.size_bytes
        FROM item_blobs ib
        JOIN blobs b ON b.sha256 = ib.blob_sha256
        WHERE ib.item_id = $1
        ORDER BY ib.display_order ASC, ib.created_at ASC
        "#,
    )
    .bind(item_id)
    .fetch_all(&state.db)
    .await?;

    let mut blobs = Vec::with_capacity(blob_rows.len());
    let mut primary_images = Vec::new();
    let mut has_primary_video = false;
    let mut has_derived_audio = false;
    let mut has_thumbnail = false;
    for b in blob_rows {
        let role: String = b.try_get("role")?;
        if role == "primary_video" {
            has_primary_video = true;
        }
        if role == "derived_audio" {
            has_derived_audio = true;
        }
        if role == "derived_thumbnail" {
            has_thumbnail = true;
        }
        let summary = BlobSummaryView {
            id: b.try_get("id")?,
            role,
            sha256: b.try_get("blob_sha256")?,
            mime_type: b.try_get("mime_type")?,
            size_bytes: b.try_get("size_bytes")?,
        };
        if summary.role == "primary_image" {
            primary_images.push(summary.clone());
        }
        blobs.push(summary);
    }

    let captured_at: DateTime<Utc> = row.try_get("captured_at")?;
    let extra_meta: serde_json::Value = row.try_get("extra_meta")?;
    let extra_meta_pretty =
        serde_json::to_string_pretty(&extra_meta).unwrap_or_else(|_| "{}".to_string());

    let source_type: String = row.try_get("source_type")?;
    let source_url: Option<String> = row.try_get("source_url")?;
    let source_external_id: Option<String> = row.try_get("source_external_id")?;
    let is_owner = actor.is_owner();

    let immich_open_url = if is_owner && source_type == "immich" {
        match (&state.immich, source_external_id.as_deref()) {
            (Some(cfg), Some(ext_id)) if !ext_id.trim().is_empty() => {
                Some(format!("{}/photos/{}", cfg.public_url, ext_id.trim()))
            }
            _ => source_url.clone().filter(|u| !u.trim().is_empty()),
        }
    } else {
        None
    };

    let can_promote_immich = is_owner
        && source_type == "immich"
        && blobs.iter().any(|b| b.sha256.starts_with("immich:"));

    let item = ItemCardView {
        id: item_id,
        title: row.try_get("title")?,
        item_type: row.try_get("item_type")?,
        source_type,
        source_url,
        status: row.try_get("status")?,
        acl_tags,
        author_names: row.try_get("author_names")?,
        has_derived_audio,
        has_thumbnail,
        captured_at_display: captured_at.format("%Y-%m-%d %H:%M UTC").to_string(),
    };

    let related_rows = sqlx::query(
        r#"
        SELECT ir.target_item_id, i.title, i.source_type, i.item_type, i.acl_tags, ir.relation_type, ir.notes
        FROM item_relations ir
        JOIN items i ON i.id = ir.target_item_id
        WHERE ir.source_item_id = $1
        ORDER BY ir.created_at DESC
        LIMIT 20
        "#,
    )
    .bind(item_id)
    .fetch_all(&state.db)
    .await?;

    let mut related_items = Vec::with_capacity(related_rows.len());
    for r in related_rows {
        let rel_item_id: Uuid = r.try_get("target_item_id")?;
        let rel_acl_tags: Vec<String> = r.try_get("acl_tags")?;
        if !actor.can_read_item(rel_item_id, &rel_acl_tags) {
            continue;
        }
        related_items.push(RelatedItemView {
            item_id: rel_item_id,
            title: r.try_get("title")?,
            source_type: r.try_get("source_type")?,
            item_type: r.try_get("item_type")?,
            relation_type: r.try_get("relation_type")?,
            notes: r.try_get("notes")?,
        });
    }

    Ok(HtmlTemplate(ItemDetailTemplate {
        i18n,
        active_nav: "library",
        item,
        is_owner,
        is_authenticated: !actor.is_anonymous(),
        immich_open_url,
        can_promote_immich,
        description: row.try_get("description")?,
        extracted_text: row.try_get("extracted_text")?,
        has_primary_video,
        primary_images,
        blobs,
        related_items,
        extra_meta_pretty,
    }))
}

pub struct AuthorSummaryView {
    pub id: Uuid,
    pub display_name: String,
}

pub struct AuthorIdentityRowView {
    pub author_id: Uuid,
    pub author_display_name: String,
    pub identity_id: Uuid,
    pub platform: String,
    pub platform_uid: String,
    pub handle: String,
}

#[derive(Template)]
#[template(path = "authors.html")]
pub struct AuthorsTemplate {
    pub i18n: I18n,
    pub active_nav: &'static str,
    pub is_owner: bool,
    pub is_authenticated: bool,
    pub authors: Vec<AuthorSummaryView>,
    pub identities: Vec<AuthorIdentityRowView>,
}

pub async fn authors_page(
    State(state): State<AppState>,
    actor: Actor,
    i18n: I18n,
) -> Result<axum::response::Response, AppError> {
    if actor.is_anonymous() && state.oidc.is_some() {
        return Ok(axum::response::IntoResponse::into_response(
            axum::response::Redirect::temporary("/auth/login"),
        ));
    }
    actor.require_owner()?;

    let author_rows = sqlx::query(
        r#"
        SELECT id, display_name
        FROM authors
        ORDER BY display_name ASC
        LIMIT 200
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    let mut authors = Vec::with_capacity(author_rows.len());
    for a in author_rows {
        authors.push(AuthorSummaryView {
            id: a.try_get("id")?,
            display_name: a.try_get("display_name")?,
        });
    }

    let rows = sqlx::query(
        r#"
        SELECT a.id AS author_id, a.display_name,
               ai.id AS identity_id, ai.platform, ai.platform_uid, ai.handle
        FROM author_identities ai
        JOIN authors a ON a.id = ai.author_id
        ORDER BY a.display_name ASC, ai.platform ASC
        LIMIT 200
        "#,
    )
    .fetch_all(&state.db)
    .await?;

    let mut identities = Vec::with_capacity(rows.len());
    for r in rows {
        identities.push(AuthorIdentityRowView {
            author_id: r.try_get("author_id")?,
            author_display_name: r.try_get("display_name")?,
            identity_id: r.try_get("identity_id")?,
            platform: r.try_get("platform")?,
            platform_uid: r.try_get("platform_uid")?,
            handle: r.try_get("handle")?,
        });
    }

    Ok(axum::response::IntoResponse::into_response(HtmlTemplate(
        AuthorsTemplate {
            i18n,
            active_nav: "authors",
            is_owner: true,
            is_authenticated: true,
            authors,
            identities,
        },
    )))
}
