use axum::extract::FromRequestParts;
use axum::http::header::{AUTHORIZATION, COOKIE};
use axum::http::request::Parts;
use sha2::{Digest, Sha256};
use sqlx::Row;
use uuid::Uuid;

use crate::routes::AppError;
use crate::AppState;

pub const SCOPE_CLIPPER_INGEST: &str = "clipper:ingest";
pub const SCOPE_CREDENTIALS_READ: &str = "credentials:read";
pub const SCOPE_CREDENTIALS_SYNC: &str = "credentials:sync";
pub const SCOPE_ADMIN: &str = "admin";

pub const VALID_API_TOKEN_SCOPES: &[&str] = &[
    SCOPE_CLIPPER_INGEST,
    SCOPE_CREDENTIALS_READ,
    SCOPE_CREDENTIALS_SYNC,
    SCOPE_ADMIN,
];

#[derive(Debug, Clone)]
pub enum Actor {
    Owner,
    ApiToken {
        token_id: Uuid,
        name: String,
        scopes: Vec<String>,
    },
    Peer {
        token_id: Uuid,
        label: String,
        allowed_acl_tags: Vec<String>,
    },
    Guest {
        target_item_id: Option<Uuid>,
        allowed_acl_tags: Option<Vec<String>>,
    },
    Anonymous,
}

impl Actor {
    pub fn is_owner(&self) -> bool {
        match self {
            Self::Owner => true,
            Self::ApiToken { scopes, .. } => scopes.iter().any(|s| s == SCOPE_ADMIN),
            _ => false,
        }
    }

    pub fn is_anonymous(&self) -> bool {
        matches!(self, Self::Anonymous)
    }

    pub fn require_owner(&self) -> Result<(), AppError> {
        if self.is_owner() {
            Ok(())
        } else if self.is_anonymous() {
            Err(AppError::Unauthorized(
                "Authentication required (sign in at /auth/login or provide an API token)"
                    .to_string(),
            ))
        } else {
            Err(AppError::Forbidden(
                "Owner privileges required for this operation".to_string(),
            ))
        }
    }

    pub fn require_scope(&self, required_scope: &str) -> Result<(), AppError> {
        match self {
            Self::Owner => Ok(()),
            Self::ApiToken { scopes, .. } => {
                if scopes
                    .iter()
                    .any(|s| s == required_scope || s == SCOPE_ADMIN)
                {
                    Ok(())
                } else {
                    Err(AppError::Forbidden(format!(
                        "API token missing required scope '{required_scope}'"
                    )))
                }
            }
            Self::Anonymous => Err(AppError::Unauthorized(
                "Authentication required (provide a valid Bearer token or sign in)".to_string(),
            )),
            Self::Peer { .. } | Self::Guest { .. } => Err(AppError::Forbidden(
                "Insufficient privileges for this operation".to_string(),
            )),
        }
    }

    pub fn can_read_item(&self, item_id: Uuid, item_acl_tags: &[String]) -> bool {
        match self {
            Self::Owner => true,
            Self::ApiToken { scopes, .. } => {
                scopes.iter().any(|s| s == SCOPE_ADMIN)
                    || item_acl_tags.iter().any(|tag| tag == "public")
            }
            Self::Peer {
                allowed_acl_tags, ..
            } => item_acl_tags
                .iter()
                .any(|tag| tag == "public" || allowed_acl_tags.contains(tag)),
            Self::Guest {
                target_item_id,
                allowed_acl_tags,
            } => {
                if target_item_id == &Some(item_id) {
                    return true;
                }
                if let Some(allowed) = allowed_acl_tags {
                    return item_acl_tags.iter().any(|tag| allowed.contains(tag));
                }
                false
            }
            Self::Anonymous => item_acl_tags.iter().any(|tag| tag == "public"),
        }
    }
}

pub fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    hex::encode(hasher.finalize())
}

pub(crate) fn extract_cookie_value(cookie_header: &str, key: &str) -> Option<String> {
    for pair in cookie_header.split(';') {
        let trimmed = pair.trim();
        if let Some((k, v)) = trimmed.split_once('=') {
            if k.trim() == key && !v.trim().is_empty() {
                return Some(v.trim().to_string());
            }
        }
    }
    None
}

impl FromRequestParts<AppState> for Actor {
    type Rejection = AppError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let cookie_header = parts
            .headers
            .get(COOKIE)
            .and_then(|v| v.to_str().ok());

        // 1. Owner OIDC session cookie (`sciuromorpha_owner`)
        if let Some(raw_session) =
            cookie_header.and_then(|c| extract_cookie_value(c, "sciuromorpha_owner"))
        {
            let token_hash = sha256_hex(&raw_session);
            let exists: Option<Uuid> = sqlx::query_scalar(
                r#"
                SELECT id
                FROM owner_sessions
                WHERE token_hash = $1
                  AND expires_at > NOW()
                "#,
            )
            .bind(&token_hash)
            .fetch_optional(&state.db)
            .await?;

            if exists.is_some() {
                return Ok(Actor::Owner);
            }
        }

        // 2. Bearer token: database-managed scoped API tokens (`api_tokens`) or explicit legacy `ADMIN_BEARER_TOKEN`
        if let Some(bearer) = parts
            .headers
            .get(AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let token_hash = sha256_hex(bearer);
            let row = sqlx::query(
                r#"
                UPDATE api_tokens
                SET last_used_at = NOW()
                WHERE token_hash = $1
                  AND revoked = FALSE
                  AND (expires_at IS NULL OR expires_at > NOW())
                RETURNING id, name, scopes
                "#,
            )
            .bind(&token_hash)
            .fetch_optional(&state.db)
            .await?;

            if let Some(row) = row {
                return Ok(Actor::ApiToken {
                    token_id: row.try_get("id")?,
                    name: row.try_get("name")?,
                    scopes: row.try_get("scopes")?,
                });
            }

            if let Some(expected) = state.admin_bearer_token.as_deref() {
                if bearer == expected {
                    return Ok(Actor::Owner);
                }
            }
        }

        // 3. Peer token via X-Peer-Token header or sciuromorpha_peer HttpOnly cookie
        let raw_peer_token = parts
            .headers
            .get("X-Peer-Token")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .or_else(|| cookie_header.and_then(|c| extract_cookie_value(c, "sciuromorpha_peer")));

        if let Some(raw_token) = raw_peer_token {
            let token_hash = sha256_hex(&raw_token);
            let row = sqlx::query(
                r#"
                SELECT id, label, allowed_acl_tags
                FROM peer_tokens
                WHERE token_hash = $1
                  AND is_active = TRUE
                  AND (expires_at IS NULL OR expires_at > NOW())
                "#,
            )
            .bind(&token_hash)
            .fetch_optional(&state.db)
            .await?;

            if let Some(row) = row {
                return Ok(Actor::Peer {
                    token_id: row.try_get("id")?,
                    label: row.try_get("label")?,
                    allowed_acl_tags: row.try_get("allowed_acl_tags")?,
                });
            }
        }

        // 4a. Guest session cookie (`sciuromorpha_guest`, minted by `/s/{share_token}` including one-time links)
        if let Some(raw_guest_session) =
            cookie_header.and_then(|c| extract_cookie_value(c, "sciuromorpha_guest"))
        {
            let token_hash = sha256_hex(&raw_guest_session);
            let row = sqlx::query(
                r#"
                SELECT gs.target_item_id, gs.allowed_acl_tags
                FROM guest_sessions gs
                JOIN share_links sl ON sl.token_hash = gs.share_token_hash
                WHERE gs.token_hash = $1
                  AND gs.expires_at > NOW()
                  AND sl.revoked = FALSE
                  AND (sl.expires_at IS NULL OR sl.expires_at > NOW())
                "#,
            )
            .bind(&token_hash)
            .fetch_optional(&state.db)
            .await?;

            if let Some(row) = row {
                return Ok(Actor::Guest {
                    target_item_id: row.try_get("target_item_id")?,
                    allowed_acl_tags: row.try_get("allowed_acl_tags")?,
                });
            }
        }

        // 4b. Direct unlimited share token via header/query/legacy cookie (`max_uses IS NULL` only)
        let raw_share_token = parts
            .headers
            .get("X-Share-Token")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .or_else(|| {
                parts.uri.query().and_then(|q| {
                    q.split('&').find_map(|kv| {
                        let (k, v) = kv.split_once('=')?;
                        (k == "share_token" && !v.is_empty()).then(|| v.to_string())
                    })
                })
            })
            .or_else(|| cookie_header.and_then(|c| extract_cookie_value(c, "sciuromorpha_share")));

        if let Some(raw_share) = raw_share_token {
            let token_hash = sha256_hex(&raw_share);
            let row = sqlx::query(
                r#"
                SELECT target_item_id, allowed_acl_tags
                FROM share_links
                WHERE token_hash = $1
                  AND revoked = FALSE
                  AND max_uses IS NULL
                  AND (expires_at IS NULL OR expires_at > NOW())
                "#,
            )
            .bind(&token_hash)
            .fetch_optional(&state.db)
            .await?;

            if let Some(row) = row {
                return Ok(Actor::Guest {
                    target_item_id: row.try_get("target_item_id")?,
                    allowed_acl_tags: row.try_get("allowed_acl_tags")?,
                });
            }
        }

        // 5. Explicit local dev fallback (disabled by default)
        if state.dev_owner_mode {
            return Ok(Actor::Owner);
        }

        Ok(Actor::Anonymous)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_owner_and_anonymous_acl() {
        let item_id = Uuid::new_v4();
        let private_tags = vec!["private".to_string()];
        let public_tags = vec!["public".to_string()];

        assert!(Actor::Owner.is_owner());
        assert!(Actor::Owner.require_owner().is_ok());
        assert!(Actor::Owner.can_read_item(item_id, &private_tags));
        assert!(Actor::Owner.can_read_item(item_id, &[]));

        assert!(!Actor::Anonymous.is_owner());
        assert!(Actor::Anonymous.require_owner().is_err());
        assert!(!Actor::Anonymous.can_read_item(item_id, &private_tags));
        assert!(Actor::Anonymous.can_read_item(item_id, &public_tags));
    }

    #[test]
    fn test_peer_acl() {
        let item_id = Uuid::new_v4();
        let peer = Actor::Peer {
            token_id: Uuid::new_v4(),
            label: "friend".to_string(),
            allowed_acl_tags: vec!["music".to_string(), "friends".to_string()],
        };

        assert!(!peer.is_owner());
        assert!(peer.require_owner().is_err());
        assert!(peer.can_read_item(item_id, &["public".to_string()]));
        assert!(peer.can_read_item(item_id, &["music".to_string()]));
        assert!(!peer.can_read_item(item_id, &["private".to_string()]));
    }

    #[test]
    fn test_guest_acl() {
        let target_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();

        let item_guest = Actor::Guest {
            target_item_id: Some(target_id),
            allowed_acl_tags: None,
        };
        assert!(item_guest.can_read_item(target_id, &["private".to_string()]));
        assert!(!item_guest.can_read_item(other_id, &["private".to_string()]));
        assert!(!item_guest.can_read_item(other_id, &["public".to_string()]));

        let tag_guest = Actor::Guest {
            target_item_id: None,
            allowed_acl_tags: Some(vec!["family".to_string()]),
        };
        assert!(tag_guest.can_read_item(other_id, &["family".to_string()]));
        assert!(!tag_guest.can_read_item(other_id, &["private".to_string()]));
    }

    #[test]
    fn test_extract_cookie_value() {
        let header = "foo=bar; sciuromorpha_peer=abc123; sciuromorpha_share=xyz789";
        assert_eq!(
            extract_cookie_value(header, "sciuromorpha_peer"),
            Some("abc123".to_string())
        );
        assert_eq!(
            extract_cookie_value(header, "sciuromorpha_share"),
            Some("xyz789".to_string())
        );
        assert_eq!(extract_cookie_value(header, "missing"), None);
        assert_eq!(extract_cookie_value("sciuromorpha_share=", "sciuromorpha_share"), None);
    }

    #[test]
    fn test_scoped_api_token() {
        let clipper_token = Actor::ApiToken {
            token_id: Uuid::new_v4(),
            name: "Chrome Clipper".to_string(),
            scopes: vec![
                SCOPE_CLIPPER_INGEST.to_string(),
                SCOPE_CREDENTIALS_READ.to_string(),
                SCOPE_CREDENTIALS_SYNC.to_string(),
            ],
        };
        assert!(!clipper_token.is_owner());
        assert!(clipper_token.require_owner().is_err());
        assert!(clipper_token.require_scope(SCOPE_CLIPPER_INGEST).is_ok());
        assert!(clipper_token.require_scope(SCOPE_CREDENTIALS_SYNC).is_ok());
        assert!(clipper_token.require_scope(SCOPE_ADMIN).is_err());

        let admin_token = Actor::ApiToken {
            token_id: Uuid::new_v4(),
            name: "Admin CLI".to_string(),
            scopes: vec![SCOPE_ADMIN.to_string()],
        };
        assert!(admin_token.is_owner());
        assert!(admin_token.require_owner().is_ok());
        assert!(admin_token.require_scope(SCOPE_CLIPPER_INGEST).is_ok());
    }
}
