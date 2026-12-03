use anyhow::Context;
use chrono::{DateTime, Utc};
use meilisearch_sdk::client::Client;
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use tracing::warn;
use uuid::Uuid;

use crate::auth::Actor;

pub const MEILI_INDEX_VAULT_ITEMS: &str = "vault_items";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VaultSearchDoc {
    pub id: Uuid,
    pub title: String,
    pub description: Option<String>,
    pub extracted_text: Option<String>,
    pub item_type: String,
    pub source_type: String,
    pub author_ids: Vec<Uuid>,
    pub author_names: Vec<String>,
    pub author_handles: Vec<String>,
    pub available_roles: Vec<String>,
    pub acl_tags: Vec<String>,
    pub tags: Vec<String>,
    pub original_created_at: Option<i64>,
    pub captured_at: i64,
}

/// Minimal hit shape matching `displayedAttributes` (which omits `author_ids`, `author_handles`, `tags`, `captured_at`).
#[derive(Debug, Deserialize)]
struct VaultSearchHit {
    id: Uuid,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MediaTypeFilter {
    #[default]
    All,
    Video,
    Image,
    Audio,
    Document,
}

impl MediaTypeFilter {
    pub fn from_param(value: Option<&str>) -> Self {
        match value.map(str::trim) {
            Some("video") => Self::Video,
            Some("image") => Self::Image,
            Some("audio") => Self::Audio,
            Some("document") => Self::Document,
            _ => Self::All,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::All => "all",
            Self::Video => "video",
            Self::Image => "image",
            Self::Audio => "audio",
            Self::Document => "document",
        }
    }

    fn meili_clause(self) -> Option<&'static str> {
        match self {
            Self::All => None,
            Self::Video => Some("item_type = \"video\""),
            Self::Image => {
                Some("(item_type IN [\"image_set\", \"photo\"] OR available_roles = \"primary_image\")")
            }
            Self::Audio => Some("(item_type = \"audio\" OR available_roles = \"derived_audio\")"),
            Self::Document => Some("item_type IN [\"document\", \"note\"]"),
        }
    }

    fn matches(self, item_type: &str, has_derived_audio: bool, has_primary_image: bool) -> bool {
        match self {
            Self::All => true,
            Self::Video => item_type == "video",
            Self::Image => matches!(item_type, "image_set" | "photo") || has_primary_image,
            Self::Audio => item_type == "audio" || has_derived_audio,
            Self::Document => matches!(item_type, "document" | "note"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ItemCardView {
    pub id: Uuid,
    pub title: String,
    pub item_type: String,
    pub source_type: String,
    pub source_url: Option<String>,
    pub status: String,
    pub acl_tags: Vec<String>,
    pub author_names: Vec<String>,
    pub has_derived_audio: bool,
    pub has_thumbnail: bool,
    pub captured_at_display: String,
}

#[derive(Debug, Clone)]
pub struct SearchPage {
    pub items: Vec<ItemCardView>,
    pub has_more: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSearchQuery {
    pub text: String,
    pub limit_override: Option<usize>,
    pub source_type: Option<String>,
}

/// Extracts optional inline directives (`limit:<N>`, `source:<type>`) from the search input.
pub fn parse_search_query(raw: &str) -> ParsedSearchQuery {
    let mut text_parts = Vec::new();
    let mut limit_override = None;
    let mut source_type = None;

    for token in raw.split_whitespace() {
        let lower = token.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("limit:") {
            if let Ok(n) = rest.parse::<usize>() {
                if n > 0 {
                    limit_override = Some(n);
                    continue;
                }
            }
        } else if let Some(rest) = lower.strip_prefix("source:") {
            if !rest.is_empty()
                && rest
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
            {
                source_type = Some(rest.to_string());
                continue;
            }
        }
        text_parts.push(token);
    }

    ParsedSearchQuery {
        text: text_parts.join(" "),
        limit_override,
        source_type,
    }
}

#[derive(Clone)]
pub struct SearchService {
    client: Client,
}

impl SearchService {
    pub fn new(meili_url: &str, api_key: Option<&str>) -> anyhow::Result<Self> {
        let client = Client::new(meili_url, api_key)
            .context("failed to construct Meilisearch client")?;
        Ok(Self { client })
    }

    /// Configures `vault_items` index schema according to Section 6.1 of ARCHITECTURE.md.
    pub async fn configure_index(&self) -> anyhow::Result<()> {
        let index = self.client.index(MEILI_INDEX_VAULT_ITEMS);

        index
            .set_searchable_attributes([
                "title",
                "author_names",
                "author_handles",
                "description",
                "extracted_text",
                "tags",
            ])
            .await
            .context("failed to set Meilisearch searchableAttributes")?;

        index
            .set_filterable_attributes([
                "acl_tags",
                "item_type",
                "source_type",
                "author_ids",
                "available_roles",
                "original_created_at",
                "captured_at",
            ])
            .await
            .context("failed to set Meilisearch filterableAttributes")?;

        index
            .set_sortable_attributes(["original_created_at", "captured_at"])
            .await
            .context("failed to set Meilisearch sortableAttributes")?;

        index
            .set_displayed_attributes([
                "id",
                "title",
                "item_type",
                "source_type",
                "author_names",
                "available_roles",
                "acl_tags",
                "original_created_at",
            ])
            .await
            .context("failed to set Meilisearch displayedAttributes")?;

        Ok(())
    }

    /// Rebuilds the search document for `item_id` from PostgreSQL (Single Source of Truth)
    /// and pushes it to Meilisearch `vault_items`.
    pub async fn sync_item_by_id(&self, db: &PgPool, item_id: Uuid) -> anyhow::Result<()> {
        let item_row = sqlx::query(
            r#"
            SELECT id, item_type, title, description, extracted_text, source_type,
                   original_created_at, captured_at, acl_tags, extra_meta
            FROM items
            WHERE id = $1
            "#,
        )
        .bind(item_id)
        .fetch_optional(db)
        .await?;

        let Some(row) = item_row else {
            return Ok(());
        };

        let author_rows = sqlx::query(
            r#"
            SELECT DISTINCT a.id AS author_id, a.display_name, ai.handle
            FROM item_authors ia
            JOIN author_identities ai ON ai.id = ia.identity_id
            JOIN authors a ON a.id = ai.author_id
            WHERE ia.item_id = $1
            "#,
        )
        .bind(item_id)
        .fetch_all(db)
        .await?;

        let role_rows = sqlx::query(
            r#"
            SELECT DISTINCT role
            FROM item_blobs
            WHERE item_id = $1
            "#,
        )
        .bind(item_id)
        .fetch_all(db)
        .await?;

        let mut author_ids = Vec::with_capacity(author_rows.len());
        let mut author_names = Vec::with_capacity(author_rows.len());
        let mut author_handles = Vec::with_capacity(author_rows.len());
        for a in author_rows {
            author_ids.push(a.try_get("author_id")?);
            author_names.push(a.try_get("display_name")?);
            author_handles.push(a.try_get("handle")?);
        }

        let mut available_roles = Vec::with_capacity(role_rows.len());
        for r in role_rows {
            available_roles.push(r.try_get("role")?);
        }

        let acl_tags: Vec<String> = row.try_get("acl_tags")?;
        let extra_meta: serde_json::Value = row.try_get("extra_meta")?;

        let mut tags = Vec::new();
        if let Some(arr) = extra_meta.get("tags").and_then(|v| v.as_array()) {
            for val in arr {
                if let Some(s) = val.as_str() {
                    tags.push(s.to_string());
                }
            }
        }

        let original_created_at: Option<DateTime<Utc>> = row.try_get("original_created_at")?;
        let captured_at: DateTime<Utc> = row.try_get("captured_at")?;

        let doc = VaultSearchDoc {
            id: row.try_get("id")?,
            title: row.try_get("title")?,
            description: row.try_get("description")?,
            extracted_text: row.try_get("extracted_text")?,
            item_type: row.try_get("item_type")?,
            source_type: row.try_get("source_type")?,
            author_ids,
            author_names,
            author_handles,
            available_roles,
            acl_tags,
            tags,
            original_created_at: original_created_at.map(|dt| dt.timestamp()),
            captured_at: captured_at.timestamp(),
        };

        let index = self.client.index(MEILI_INDEX_VAULT_ITEMS);
        index
            .add_or_replace(&[doc], Some("id"))
            .await
            .context("failed to upsert VaultSearchDoc into Meilisearch")?;

        Ok(())
    }

    /// Removes `item_id` from the Meilisearch `vault_items` index.
    pub async fn delete_item(&self, item_id: Uuid) -> anyhow::Result<()> {
        let index = self.client.index(MEILI_INDEX_VAULT_ITEMS);
        index
            .delete_document(item_id.to_string())
            .await
            .context("failed to delete VaultSearchDoc from Meilisearch")?;
        Ok(())
    }

    /// Dual-guarded search (Section 6.2):
    /// 1. Injects `acl_tags`, optional target `media_type`, and optional `source_type` filter into Meilisearch.
    /// 2. Re-verifies every candidate `item_id` against PostgreSQL `items.acl_tags` before rendering.
    pub async fn search_items(
        &self,
        db: &PgPool,
        actor: &Actor,
        query: &str,
        media_type: MediaTypeFilter,
        source_type: Option<&str>,
        limit: usize,
        offset: usize,
    ) -> anyhow::Result<SearchPage> {
        let Some(meili_filter) = build_meili_filter(actor, media_type, source_type) else {
            return Ok(SearchPage {
                items: Vec::new(),
                has_more: false,
            });
        };

        let fetch_limit = limit.saturating_add(1);
        let index = self.client.index(MEILI_INDEX_VAULT_ITEMS);
        let sort_criteria = ["captured_at:desc"];
        let mut search_req = index.search();
        search_req
            .with_query(query)
            .with_limit(fetch_limit)
            .with_offset(offset)
            .with_sort(&sort_criteria);

        if !meili_filter.is_empty() {
            search_req.with_filter(&meili_filter);
        }

        let candidate_ids: Vec<Uuid> = match search_req.execute::<VaultSearchHit>().await {
            Ok(results) => results.hits.into_iter().map(|h| h.result.id).collect(),
            Err(err) => {
                warn!(error = %err, "Meilisearch query failed; falling back to PostgreSQL scan");
                fallback_pg_candidate_ids(
                    db,
                    query,
                    media_type,
                    source_type,
                    fetch_limit as i64,
                    offset as i64,
                )
                .await?
            }
        };

        // When browsing the homepage with an empty query while async Meilisearch indexing is catching up,
        // supplement from PostgreSQL so freshly submitted items appear immediately.
        let ordered_ids = if candidate_ids.is_empty() && query.trim().is_empty() && offset == 0 {
            fallback_pg_candidate_ids(
                db,
                "",
                media_type,
                source_type,
                fetch_limit as i64,
                offset as i64,
            )
            .await?
        } else {
            candidate_ids
        };

        if ordered_ids.is_empty() {
            return Ok(SearchPage {
                items: Vec::new(),
                has_more: false,
            });
        }

        let has_more = ordered_ids.len() > limit;
        let page_ids = if has_more {
            &ordered_ids[..limit]
        } else {
            &ordered_ids[..]
        };

        let items = hydrate_and_verify_cards(db, actor, page_ids, media_type).await?;
        Ok(SearchPage { items, has_more })
    }
}

fn escape_meili_str(val: &str) -> String {
    let escaped = val.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

/// Returns `None` if the actor has zero permitted ACL scope, or `Some(filter_string)` otherwise.
fn build_meili_filter(
    actor: &Actor,
    media_type: MediaTypeFilter,
    source_type: Option<&str>,
) -> Option<String> {
    let mut clauses = Vec::new();

    match actor {
        Actor::Owner => {}
        Actor::ApiToken { .. } => {
            if !actor.is_owner() {
                clauses.push("acl_tags = \"public\"".to_string());
            }
        }
        Actor::Peer {
            allowed_acl_tags, ..
        } => {
            let mut tags = allowed_acl_tags.clone();
            if !tags.iter().any(|t| t == "public") {
                tags.push("public".to_string());
            }
            let list = tags
                .iter()
                .map(|t| escape_meili_str(t))
                .collect::<Vec<_>>()
                .join(", ");
            clauses.push(format!("acl_tags IN [{list}]"));
        }
        Actor::Guest {
            target_item_id,
            allowed_acl_tags,
        } => {
            let mut sub = Vec::new();
            if let Some(id) = target_item_id {
                sub.push(format!("id = {}", escape_meili_str(&id.to_string())));
            }
            if let Some(tags) = allowed_acl_tags {
                if !tags.is_empty() {
                    let list = tags
                        .iter()
                        .map(|t| escape_meili_str(t))
                        .collect::<Vec<_>>()
                        .join(", ");
                    sub.push(format!("acl_tags IN [{list}]"));
                }
            }
            if sub.is_empty() {
                return None;
            }
            clauses.push(format!("({})", sub.join(" OR ")));
        }
        Actor::Anonymous => {
            clauses.push("acl_tags = \"public\"".to_string());
        }
    }

    if let Some(clause) = media_type.meili_clause() {
        clauses.push(clause.to_string());
    }
    if let Some(src) = source_type {
        clauses.push(format!("source_type = {}", escape_meili_str(src)));
    }

    Some(clauses.join(" AND "))
}

async fn fallback_pg_candidate_ids(
    db: &PgPool,
    query: &str,
    media_type: MediaTypeFilter,
    source_type: Option<&str>,
    limit: i64,
    offset: i64,
) -> anyhow::Result<Vec<Uuid>> {
    let pattern = format!("%{}%", query.trim());
    let rows = sqlx::query(
        r#"
        SELECT i.id
        FROM items i
        WHERE (
            $1 = '%%'
            OR i.title ILIKE $1
            OR COALESCE(i.description, '') ILIKE $1
            OR COALESCE(i.extracted_text, '') ILIKE $1
            OR EXISTS (
                SELECT 1
                FROM item_authors ia
                JOIN author_identities ai ON ai.id = ia.identity_id
                JOIN authors a ON a.id = ai.author_id
                WHERE ia.item_id = i.id
                  AND (a.display_name ILIKE $1 OR ai.handle ILIKE $1)
            )
            OR EXISTS (
                SELECT 1
                FROM jsonb_array_elements_text(
                    CASE
                        WHEN jsonb_typeof(i.extra_meta->'tags') = 'array' THEN i.extra_meta->'tags'
                        ELSE '[]'::jsonb
                    END
                ) AS t(tag)
                WHERE t.tag ILIKE $1
            )
        )
          AND (
              $2 = 'all'
              OR ($2 = 'video' AND i.item_type = 'video')
              OR ($2 = 'image' AND (
                  i.item_type IN ('image_set', 'photo')
                  OR EXISTS (
                      SELECT 1 FROM item_blobs ib
                      WHERE ib.item_id = i.id AND ib.role = 'primary_image'
                  )
              ))
              OR ($2 = 'audio' AND (
                  i.item_type = 'audio'
                  OR EXISTS (
                      SELECT 1 FROM item_blobs ib
                      WHERE ib.item_id = i.id AND ib.role = 'derived_audio'
                  )
              ))
              OR ($2 = 'document' AND i.item_type IN ('document', 'note'))
          )
          AND ($3::text IS NULL OR i.source_type = $3)
        ORDER BY i.captured_at DESC
        LIMIT $4
        OFFSET $5
        "#,
    )
    .bind(pattern)
    .bind(media_type.as_str())
    .bind(source_type)
    .bind(limit)
    .bind(offset)
    .fetch_all(db)
    .await?;

    let mut ids = Vec::with_capacity(rows.len());
    for row in rows {
        ids.push(row.try_get("id")?);
    }
    Ok(ids)
}

async fn hydrate_and_verify_cards(
    db: &PgPool,
    actor: &Actor,
    ordered_ids: &[Uuid],
    media_type: MediaTypeFilter,
) -> anyhow::Result<Vec<ItemCardView>> {
    let rows = sqlx::query(
        r#"
        SELECT
            i.id,
            i.title,
            i.item_type,
            i.source_type,
            i.source_url,
            i.status,
            i.acl_tags,
            i.captured_at,
            COALESCE(
                ARRAY(
                    SELECT DISTINCT a.display_name
                    FROM item_authors ia
                    JOIN author_identities ai ON ai.id = ia.identity_id
                    JOIN authors a ON a.id = ai.author_id
                    WHERE ia.item_id = i.id
                ),
                ARRAY[]::TEXT[]
            ) AS author_names,
            EXISTS (
                SELECT 1 FROM item_blobs ib
                WHERE ib.item_id = i.id AND ib.role = 'derived_audio'
            ) AS has_derived_audio,
            EXISTS (
                SELECT 1 FROM item_blobs ib
                WHERE ib.item_id = i.id AND ib.role = 'primary_image'
            ) AS has_primary_image,
            EXISTS (
                SELECT 1 FROM item_blobs ib
                WHERE ib.item_id = i.id AND ib.role = 'derived_thumbnail'
            ) AS has_thumbnail
        FROM items i
        WHERE i.id = ANY($1)
        "#,
    )
    .bind(ordered_ids)
    .fetch_all(db)
    .await?;

    let mut by_id = std::collections::HashMap::with_capacity(rows.len());
    for row in rows {
        let id: Uuid = row.try_get("id")?;
        let item_type: String = row.try_get("item_type")?;
        let acl_tags: Vec<String> = row.try_get("acl_tags")?;
        let has_derived_audio: bool = row.try_get("has_derived_audio")?;
        let has_primary_image: bool = row.try_get("has_primary_image")?;
        let has_thumbnail: bool = row.try_get("has_thumbnail")?;

        // Secondary PostgreSQL ACL verification (Section 6.2 dual guard)
        if !actor.can_read_item(id, &acl_tags) {
            continue;
        }
        if !media_type.matches(&item_type, has_derived_audio, has_primary_image) {
            continue;
        }

        let captured_at: DateTime<Utc> = row.try_get("captured_at")?;
        let view = ItemCardView {
            id,
            title: row.try_get("title")?,
            item_type,
            source_type: row.try_get("source_type")?,
            source_url: row.try_get("source_url")?,
            status: row.try_get("status")?,
            acl_tags,
            author_names: row.try_get("author_names")?,
            has_derived_audio,
            has_thumbnail,
            captured_at_display: captured_at.format("%Y-%m-%d %H:%M UTC").to_string(),
        };
        by_id.insert(id, view);
    }

    let mut cards = Vec::with_capacity(by_id.len());
    for id in ordered_ids {
        if let Some(card) = by_id.remove(id) {
            cards.push(card);
        }
    }
    Ok(cards)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vault_search_hit_deserializes_from_displayed_attributes_subset() {
        let id = Uuid::now_v7();
        // Mirrors Meilisearch `displayedAttributes`: omits author_ids, author_handles, tags, captured_at.
        let hit_json = serde_json::json!({
            "id": id,
            "title": "Sample video",
            "item_type": "video",
            "source_type": "bilibili",
            "author_names": ["测试作者"],
            "available_roles": ["primary_video", "derived_audio"],
            "acl_tags": ["private"],
            "original_created_at": 1700000000
        });

        let hit: VaultSearchHit = serde_json::from_value(hit_json)
            .expect("displayedAttributes hit must deserialize into VaultSearchHit");
        assert_eq!(hit.id, id);
    }

    #[test]
    fn media_type_filter_builds_meili_clauses_and_matches_items() {
        assert_eq!(
            build_meili_filter(&Actor::Owner, MediaTypeFilter::All, None).as_deref(),
            Some("")
        );
        assert_eq!(
            build_meili_filter(&Actor::Owner, MediaTypeFilter::Audio, None).as_deref(),
            Some("(item_type = \"audio\" OR available_roles = \"derived_audio\")")
        );
        assert_eq!(
            build_meili_filter(&Actor::Owner, MediaTypeFilter::Image, None).as_deref(),
            Some("(item_type IN [\"image_set\", \"photo\"] OR available_roles = \"primary_image\")")
        );
        assert!(MediaTypeFilter::Audio.matches("video", true, false));
        assert!(!MediaTypeFilter::Audio.matches("video", false, false));
        assert!(MediaTypeFilter::Image.matches("social_post", false, true));
        assert!(MediaTypeFilter::Document.matches("note", false, false));
    }

    #[test]
    fn parse_search_query_extracts_limit_and_source_directives() {
        let parsed = parse_search_query("鳴潮 limit:5 source:Pixiv illustration");
        assert_eq!(parsed.text, "鳴潮 illustration");
        assert_eq!(parsed.limit_override, Some(5));
        assert_eq!(parsed.source_type.as_deref(), Some("pixiv"));

        let invalid = parse_search_query("limit:0 source:bad/val hello");
        assert_eq!(invalid.text, "limit:0 source:bad/val hello");
        assert_eq!(invalid.limit_override, None);
        assert_eq!(invalid.source_type, None);

        let filter = build_meili_filter(&Actor::Owner, MediaTypeFilter::Image, Some("immich"));
        assert_eq!(
            filter.as_deref(),
            Some(
                "(item_type IN [\"image_set\", \"photo\"] OR available_roles = \"primary_image\") AND source_type = \"immich\""
            )
        );
    }
}
