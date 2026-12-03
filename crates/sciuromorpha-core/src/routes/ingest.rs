use anyhow::Context;
use askama::Template;
use axum::extract::State;
use axum::http::{header, HeaderMap};
use axum::Form;
use chrono::Utc;
use sciuromorpha_common::{IngestUrlCmd, SUBJECT_CMD_INGEST_URL};
use serde::Deserialize;
use sqlx::Row;
use tracing::{info, warn};
use url::Url;
use uuid::Uuid;

use crate::auth::{Actor, SCOPE_CLIPPER_INGEST};
use crate::credentials::write_ephemeral_cookie;
use crate::routes::{infer_base_url, AppError, HtmlTemplate};
use crate::AppState;

#[derive(Debug, Deserialize)]
pub struct IngestUrlForm {
    pub url: String,
    #[serde(default)]
    pub extract_audio: Option<String>,
    #[serde(default)]
    pub acl_tags: Option<String>,
    #[serde(default)]
    pub ephemeral_cookies: Option<String>,
    #[serde(default)]
    pub from_clipper: Option<String>,
}

impl IngestUrlForm {
    pub fn should_extract_audio(&self) -> bool {
        matches!(
            self.extract_audio.as_deref(),
            Some("true" | "1" | "on" | "yes")
        )
    }

    pub fn is_from_clipper(&self) -> bool {
        matches!(
            self.from_clipper.as_deref(),
            Some("true" | "1" | "on" | "yes")
        )
    }

    pub fn parsed_acl_tags(&self) -> Vec<String> {
        let mut tags = Vec::new();
        if let Some(raw) = self.acl_tags.as_deref() {
            for part in raw.split(',') {
                let trimmed = part.trim();
                if !trimmed.is_empty() && !tags.iter().any(|existing| existing == trimmed) {
                    tags.push(trimmed.to_string());
                }
            }
        }
        if tags.is_empty() {
            tags.push("private".to_string());
        }
        tags
    }
}

#[derive(Template)]
#[template(path = "partials/ingest_status.html")]
pub struct IngestStatusPartial {
    pub i18n: crate::i18n::I18n,
    pub item_id: Uuid,
    pub item_url: String,
    pub open_in_new_tab: bool,
    pub url: String,
    pub extract_audio: bool,
    pub acl_tags_display: String,
    pub used_ephemeral_cookies: bool,
    pub merged_existing: bool,
    pub requeued: bool,
}

const GENERIC_TRACKING_PARAMS: &[&str] = &[
    "fbclid",
    "gclid",
    "dclid",
    "msclkid",
    "mc_cid",
    "mc_eid",
    "yclid",
    "_hsenc",
    "_hsmi",
    "igshid",
    "igsh",
    "trackid",
    "track_id",
    "spm",
    "spm_id_from",
    "vd_source",
    "si",
    "feature",
];

/// Normalizes a submitted URL by stripping fragments, trailing slashes on non-root paths,
/// and common tracking query parameters (aligned with `sciuromorpha-clipper`).
pub fn clean_source_url(raw: &str) -> String {
    let trimmed = raw.trim();
    let Ok(mut parsed) = Url::parse(trimmed) else {
        return trimmed.to_string();
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return trimmed.to_string();
    }

    parsed.set_fragment(None);

    let path_owned = parsed.path().to_string();
    let mut trimmed_path = if path_owned.len() > 1 {
        path_owned.trim_end_matches('/').to_string()
    } else {
        path_owned
    };
    if trimmed_path != parsed.path() {
        parsed.set_path(&trimmed_path);
    }

    let host = parsed
        .host_str()
        .unwrap_or_default()
        .to_ascii_lowercase();
    let is_host = |domain: &str| host == domain || host.ends_with(&format!(".{domain}"));

    // Strip Bilibili locale path prefixes (e.g. /zh-Hans/video/BV...) so yt-dlp matches BiliBiliIE.
    if is_host("bilibili.com") {
        let mut segs = trimmed_path.trim_start_matches('/').splitn(2, '/');
        if let (Some(first), Some(rest)) = (segs.next(), segs.next()) {
            let first_lower = first.to_ascii_lowercase();
            let rest_lower = rest.to_ascii_lowercase();
            if matches!(
                first_lower.as_str(),
                "zh-hans" | "zh-hant" | "en" | "ja" | "ko" | "vi" | "th" | "id"
            ) && (rest_lower.starts_with("video/")
                || rest_lower.starts_with("bangumi/")
                || rest_lower.starts_with("opus/")
                || rest_lower.starts_with("read/"))
            {
                trimmed_path = format!("/{rest}");
                parsed.set_path(&trimmed_path);
            }
        }
    }

    let path_lower = trimmed_path.to_ascii_lowercase();

    let allowlist: Option<&[&str]> = if is_host("bilibili.com") && path_lower.starts_with("/video/") {
        Some(&["p", "t"])
    } else if is_host("bilibili.com")
        && (path_lower.starts_with("/bangumi/play")
            || path_lower.starts_with("/opus")
            || path_lower.starts_with("/read/cv"))
    {
        Some(&[])
    } else if is_host("youtube.com") && path_lower == "/watch" {
        Some(&["v", "t", "list", "index"])
    } else if is_host("youtube.com") && path_lower.starts_with("/shorts/") {
        Some(&[])
    } else if is_host("youtu.be") && path_lower.len() > 1 {
        Some(&["t", "list", "index"])
    } else if (is_host("x.com") || is_host("twitter.com")) && path_lower.contains("/status/") {
        Some(&[])
    } else if is_host("pixiv.net")
        && (path_lower.starts_with("/artworks/") || path_lower.starts_with("/en/artworks/"))
    {
        Some(&[])
    } else {
        None
    };

    let kept_pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .filter(|(k, _)| {
            let kl = k.to_ascii_lowercase();
            if let Some(allowed) = allowlist {
                allowed.contains(&kl.as_str())
            } else {
                !kl.starts_with("utm_")
                    && !GENERIC_TRACKING_PARAMS.contains(&kl.as_str())
                    && !((is_host("x.com") || is_host("twitter.com"))
                        && matches!(kl.as_str(), "s" | "t"))
            }
        })
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();

    if kept_pairs.is_empty() {
        parsed.set_query(None);
    } else {
        let mut qp = parsed.query_pairs_mut();
        qp.clear();
        for (k, v) in kept_pairs {
            qp.append_pair(&k, &v);
        }
    }

    parsed.to_string()
}

pub fn infer_source_type(url: &str) -> &'static str {
    let lower = url.to_ascii_lowercase();
    if lower.contains("bilibili.com") || lower.contains("b23.tv") {
        "bilibili"
    } else if lower.contains("youtube.com") || lower.contains("youtu.be") {
        "youtube"
    } else if lower.contains("twitter.com") || lower.contains("x.com") {
        "twitter"
    } else if lower.contains("pixiv.net") {
        "pixiv"
    } else if lower.contains("reddit.com") || lower.contains("redd.it") {
        "reddit"
    } else if lower.contains("flickr.com") || lower.contains("flic.kr") {
        "flickr"
    } else if lower.contains("deviantart.com") {
        "deviantart"
    } else {
        "manual"
    }
}

pub async fn ingest_url_handler(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
    headers: HeaderMap,
    Form(form): Form<IngestUrlForm>,
) -> Result<HtmlTemplate<IngestStatusPartial>, AppError> {
    actor.require_scope(SCOPE_CLIPPER_INGEST)?;

    let raw_url = form.url.trim().to_string();
    if !raw_url.starts_with("http://") && !raw_url.starts_with("https://") {
        return Err(AppError::BadRequest(
            "URL must start with http:// or https://".to_string(),
        ));
    }
    let url = clean_source_url(&raw_url);

    let extract_audio = form.should_extract_audio();
    let source_type = infer_source_type(&url);
    let acl_tags = form.parsed_acl_tags();
    let acl_tags_display = acl_tags.join(", ");

    let existing_row = sqlx::query(
        r#"
        SELECT id, status
        FROM items
        WHERE source_url = $1 OR source_url = $2
        ORDER BY captured_at DESC
        LIMIT 1
        "#,
    )
    .bind(&url)
    .bind(&raw_url)
    .fetch_optional(&state.db)
    .await?;

    let (item_id, merged_existing, requeued, ephemeral_cookie_id) =
        if let Some(row) = existing_row {
            let existing_id: Uuid = row.try_get("id")?;
            let existing_status: String = row.try_get("status")?;
            let should_requeue = existing_status != "ready" || extract_audio;

            if should_requeue {
                let cookie_id = if let Some(raw_cookies) = form
                    .ephemeral_cookies
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    let cid = Uuid::now_v7();
                    write_ephemeral_cookie(state.staging.root(), cid, raw_cookies)
                        .await
                        .context("failed to persist ephemeral cookie file")?;
                    Some(cid)
                } else {
                    None
                };

                sqlx::query(
                    r#"
                    UPDATE items
                    SET source_url = $2,
                        captured_at = NOW(),
                        acl_tags = ARRAY(SELECT DISTINCT t FROM unnest(acl_tags || $3::text[]) AS t),
                        status = 'ingesting'
                    WHERE id = $1
                    "#,
                )
                .bind(existing_id)
                .bind(&url)
                .bind(&acl_tags)
                .execute(&state.db)
                .await?;

                let cmd = IngestUrlCmd {
                    item_id: existing_id,
                    url: url.clone(),
                    extract_audio,
                    acl_tags,
                    ephemeral_cookie_id: cookie_id,
                    requested_at: Utc::now(),
                };
                let payload =
                    serde_json::to_vec(&cmd).context("failed to serialize IngestUrlCmd")?;
                state
                    .jetstream
                    .publish(SUBJECT_CMD_INGEST_URL, payload.into())
                    .await
                    .context("failed to publish IngestUrlCmd to NATS")?
                    .await
                    .context("failed awaiting JetStream publish ack for IngestUrlCmd")?;

                info!(
                    item_id = %existing_id,
                    %url,
                    existing_status,
                    extract_audio,
                    "Merged duplicate URL into existing item and requeued IngestUrlCmd"
                );
                (existing_id, true, true, cookie_id)
            } else {
                sqlx::query(
                    r#"
                    UPDATE items
                    SET source_url = $2,
                        captured_at = NOW(),
                        acl_tags = ARRAY(SELECT DISTINCT t FROM unnest(acl_tags || $3::text[]) AS t)
                    WHERE id = $1
                    "#,
                )
                .bind(existing_id)
                .bind(&url)
                .bind(&acl_tags)
                .execute(&state.db)
                .await?;

                if let Err(err) = state.search.sync_item_by_id(&state.db, existing_id).await {
                    warn!(
                        error = %err,
                        item_id = %existing_id,
                        "Meilisearch sync failed after duplicate URL timestamp refresh"
                    );
                }

                info!(
                    item_id = %existing_id,
                    %url,
                    "Merged duplicate URL into ready item and refreshed captured_at"
                );
                (existing_id, true, false, None)
            }
        } else {
            let new_id = Uuid::now_v7();
            let cookie_id = if let Some(raw_cookies) = form
                .ephemeral_cookies
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let cid = Uuid::now_v7();
                write_ephemeral_cookie(state.staging.root(), cid, raw_cookies)
                    .await
                    .context("failed to persist ephemeral cookie file")?;
                Some(cid)
            } else {
                None
            };

            // Pre-register placeholder item in PostgreSQL so UI tracks ingesting status immediately
            sqlx::query(
                r#"
                INSERT INTO items (id, item_type, title, source_type, source_url, acl_tags, status)
                VALUES ($1, 'video', $2, $3, $4, $5, 'ingesting')
                "#,
            )
            .bind(new_id)
            .bind(&url)
            .bind(source_type)
            .bind(&url)
            .bind(&acl_tags)
            .execute(&state.db)
            .await?;

            let cmd = IngestUrlCmd {
                item_id: new_id,
                url: url.clone(),
                extract_audio,
                acl_tags,
                ephemeral_cookie_id: cookie_id,
                requested_at: Utc::now(),
            };

            let payload = serde_json::to_vec(&cmd).context("failed to serialize IngestUrlCmd")?;
            state
                .jetstream
                .publish(SUBJECT_CMD_INGEST_URL, payload.into())
                .await
                .context("failed to publish IngestUrlCmd to NATS")?
                .await
                .context("failed awaiting JetStream publish ack for IngestUrlCmd")?;

            info!(
                item_id = %new_id,
                %url,
                extract_audio,
                has_ephemeral_cookies = cookie_id.is_some(),
                "Published IngestUrlCmd to vault.cmd.ingest.url"
            );
            (new_id, false, true, cookie_id)
        };

    let is_extension_origin = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(|o| o.starts_with("chrome-extension://") || o.starts_with("moz-extension://"))
        .unwrap_or(false);
    let open_in_new_tab = form.is_from_clipper() || is_extension_origin;
    let item_url = if open_in_new_tab {
        let base_url = infer_base_url(&headers, state.public_base_url.as_deref());
        if base_url.is_empty() {
            format!("/items/{item_id}")
        } else {
            format!("{base_url}/items/{item_id}")
        }
    } else {
        format!("/items/{item_id}")
    };

    Ok(HtmlTemplate(IngestStatusPartial {
        i18n,
        item_id,
        item_url,
        open_in_new_tab,
        url,
        extract_audio,
        acl_tags_display,
        used_ephemeral_cookies: ephemeral_cookie_id.is_some(),
        merged_existing,
        requeued,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clean_source_url() {
        assert_eq!(
            clean_source_url("https://www.pixiv.net/artworks/123456/?utm_source=test#top"),
            "https://www.pixiv.net/artworks/123456"
        );
        assert_eq!(
            clean_source_url("https://www.bilibili.com/video/BV1xx411c7mD/?p=2&spm_id_from=333.1007&vd_source=abc"),
            "https://www.bilibili.com/video/BV1xx411c7mD?p=2"
        );
        assert_eq!(
            clean_source_url("https://www.bilibili.com/zh-Hans/video/BV1fYpn6SEk9?p=2&spm_id_from=333"),
            "https://www.bilibili.com/video/BV1fYpn6SEk9?p=2"
        );
        assert_eq!(
            clean_source_url("https://www.youtube.com/watch?v=dQw4w9WgXcQ&si=xyz&t=12"),
            "https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=12"
        );
        assert_eq!(
            clean_source_url("https://x.com/user/status/1899999999?s=20&t=abc"),
            "https://x.com/user/status/1899999999"
        );
        assert_eq!(
            clean_source_url("https://example.com/post?id=42&utm_medium=social&fbclid=zzz#sec"),
            "https://example.com/post?id=42"
        );
    }
}
