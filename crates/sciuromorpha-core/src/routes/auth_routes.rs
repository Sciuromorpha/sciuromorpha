use anyhow::Context;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::Json;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tracing::{info, warn};
use url::Url;
use uuid::Uuid;

use crate::auth::{
    extract_cookie_value, sha256_hex, Actor, SCOPE_CLIPPER_INGEST, SCOPE_CREDENTIALS_READ,
    SCOPE_CREDENTIALS_SYNC, VALID_API_TOKEN_SCOPES,
};
use crate::credentials::{generate_oauth_state, generate_pkce_pair};
use crate::routes::{infer_base_url, AppError};
use crate::{AppState, OidcConfig};

fn is_secure_cookie(headers: &HeaderMap, state: &AppState) -> bool {
    let forwarded_https = headers
        .get("X-Forwarded-Proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.eq_ignore_ascii_case("https"));
    forwarded_https || !state.dev_owner_mode
}

fn generate_random_hex_token() -> String {
    format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple())
}

fn build_cookie_value(
    name: &str,
    value: &str,
    max_age_secs: Option<i64>,
    secure: bool,
) -> String {
    let mut parts = vec![
        format!("{name}={value}"),
        "HttpOnly".to_string(),
        "SameSite=Lax".to_string(),
        "Path=/".to_string(),
    ];
    if let Some(secs) = max_age_secs {
        parts.push(format!("Max-Age={secs}"));
    }
    if secure {
        parts.push("Secure".to_string());
    }
    parts.join("; ")
}

fn redirect_with_cookies(location: &str, cookies: &[String]) -> Result<Response, AppError> {
    let mut headers = HeaderMap::new();
    let loc_val = HeaderValue::from_str(location)
        .map_err(|err| AppError::Internal(anyhow::anyhow!("invalid redirect location: {err}")))?;
    headers.insert(header::LOCATION, loc_val);

    for cookie in cookies {
        let val = HeaderValue::from_str(cookie)
            .map_err(|err| AppError::Internal(anyhow::anyhow!("invalid Set-Cookie header: {err}")))?;
        headers.append(header::SET_COOKIE, val);
    }

    Ok((StatusCode::SEE_OTHER, headers).into_response())
}

// ==========================================
// Owner OIDC SSO (Authelia / standard OIDC)
// ==========================================

#[derive(Debug, Deserialize)]
struct OidcDiscovery {
    authorization_endpoint: String,
    token_endpoint: String,
    userinfo_endpoint: String,
}

#[derive(Debug, Deserialize)]
struct OidcTokenResponse {
    access_token: String,
}

#[derive(Debug, Deserialize)]
struct OidcUserInfo {
    sub: String,
    #[serde(default)]
    preferred_username: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    groups: Vec<String>,
}

async fn fetch_oidc_discovery(
    client: &reqwest::Client,
    cfg: &OidcConfig,
) -> Result<OidcDiscovery, AppError> {
    let url = format!("{}/.well-known/openid-configuration", cfg.issuer_url);
    let resp = client
        .get(&url)
        .send()
        .await
        .with_context(|| format!("failed fetching OIDC discovery from {url}"))?;
    if !resp.status().is_success() {
        let status = resp.status();
        return Err(AppError::Internal(anyhow::anyhow!(
            "OIDC discovery endpoint returned HTTP {status}"
        )));
    }
    let doc: OidcDiscovery = resp
        .json()
        .await
        .context("failed parsing OIDC discovery JSON")?;
    Ok(doc)
}

fn is_oidc_user_authorized(cfg: &OidcConfig, user: &OidcUserInfo) -> bool {
    if cfg.allowed_groups.is_empty() && cfg.allowed_users.is_empty() {
        return false;
    }
    if !cfg.allowed_groups.is_empty()
        && user
            .groups
            .iter()
            .any(|g| cfg.allowed_groups.iter().any(|allowed| allowed == g))
    {
        return true;
    }
    if !cfg.allowed_users.is_empty() {
        let matches_user = |candidate: &str| {
            cfg.allowed_users
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(candidate))
        };
        if matches_user(&user.sub)
            || user
                .preferred_username
                .as_deref()
                .is_some_and(matches_user)
            || user.email.as_deref().is_some_and(matches_user)
        {
            return true;
        }
    }
    false
}

/// `GET /auth/login`: initiate OIDC Authorization Code + PKCE login flow.
pub async fn oidc_login_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Redirect, AppError> {
    let Some(ref oidc) = state.oidc else {
        return Err(AppError::BadRequest(
            "OIDC SSO is not configured on the server (set OIDC_ISSUER_URL, OIDC_CLIENT_ID, OIDC_CLIENT_SECRET)"
                .to_string(),
        ));
    };

    let discovery = fetch_oidc_discovery(&state.http_client, oidc).await?;
    let (code_verifier, code_challenge) = generate_pkce_pair();
    let oauth_state = generate_oauth_state();
    let expires_at = Utc::now() + Duration::minutes(10);

    let base_url = infer_base_url(&headers, state.public_base_url.as_deref());
    let redirect_uri = format!("{base_url}/auth/oidc/callback");

    sqlx::query(
        r#"
        INSERT INTO oauth_pending_states (state, provider, code_verifier, redirect_uri, expires_at)
        VALUES ($1, 'oidc', $2, $3, $4)
        "#,
    )
    .bind(&oauth_state)
    .bind(&code_verifier)
    .bind(&redirect_uri)
    .bind(expires_at)
    .execute(&state.db)
    .await?;

    let mut auth_url = Url::parse(&discovery.authorization_endpoint)
        .context("invalid OIDC authorization_endpoint URL")?;
    auth_url
        .query_pairs_mut()
        .append_pair("response_type", "code")
        .append_pair("client_id", &oidc.client_id)
        .append_pair("redirect_uri", &redirect_uri)
        .append_pair("scope", "openid profile email groups")
        .append_pair("state", &oauth_state)
        .append_pair("code_challenge", &code_challenge)
        .append_pair("code_challenge_method", "S256");

    info!(state = %oauth_state, "Redirecting Owner to OIDC SSO provider");
    Ok(Redirect::temporary(auth_url.as_str()))
}

#[derive(Debug, Deserialize)]
pub struct OidcCallbackQuery {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub error_description: Option<String>,
}

/// `GET /auth/oidc/callback`: exchange OIDC code, verify userinfo & allowed group/user, set Owner session cookie.
pub async fn oidc_callback_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<OidcCallbackQuery>,
) -> Result<Response, AppError> {
    let Some(ref oidc) = state.oidc else {
        return Err(AppError::BadRequest(
            "OIDC SSO is not configured on the server".to_string(),
        ));
    };

    if let Some(err) = query.error.filter(|s| !s.trim().is_empty()) {
        let desc = query.error_description.unwrap_or_default();
        return Err(AppError::Forbidden(format!(
            "OIDC login denied ({err}): {desc}"
        )));
    }

    let code = query
        .code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("Missing OIDC `code` parameter".to_string()))?;
    let oauth_state = query
        .state
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("Missing OIDC `state` parameter".to_string()))?;

    let row = sqlx::query(
        r#"
        DELETE FROM oauth_pending_states
        WHERE state = $1
          AND provider = 'oidc'
          AND expires_at > NOW()
        RETURNING code_verifier, redirect_uri
        "#,
    )
    .bind(oauth_state)
    .fetch_optional(&state.db)
    .await?;

    let Some(row) = row else {
        return Err(AppError::BadRequest(
            "Invalid or expired OIDC login state; please try /auth/login again".to_string(),
        ));
    };

    let code_verifier: String = row.try_get("code_verifier")?;
    let redirect_uri: String = row
        .try_get::<Option<String>, _>("redirect_uri")?
        .unwrap_or_default();

    let discovery = fetch_oidc_discovery(&state.http_client, oidc).await?;

    let token_resp = state
        .http_client
        .post(&discovery.token_endpoint)
        .basic_auth(&oidc.client_id, Some(&oidc.client_secret))
        .form(&[
            ("grant_type", "authorization_code"),
            ("code", code),
            ("redirect_uri", redirect_uri.as_str()),
            ("code_verifier", code_verifier.as_str()),
        ])
        .send()
        .await
        .context("failed exchanging OIDC authorization code")?;

    if !token_resp.status().is_success() {
        let status = token_resp.status();
        let body = token_resp.text().await.unwrap_or_default();
        warn!(%status, %body, "OIDC token exchange failed");
        return Err(AppError::Forbidden(format!(
            "OIDC token exchange failed ({status})"
        )));
    }

    let token_data: OidcTokenResponse = token_resp
        .json()
        .await
        .context("failed parsing OIDC token response JSON")?;

    let userinfo_resp = state
        .http_client
        .get(&discovery.userinfo_endpoint)
        .bearer_auth(&token_data.access_token)
        .send()
        .await
        .context("failed fetching OIDC userinfo")?;

    if !userinfo_resp.status().is_success() {
        let status = userinfo_resp.status();
        return Err(AppError::Forbidden(format!(
            "OIDC userinfo request failed ({status})"
        )));
    }

    let user: OidcUserInfo = userinfo_resp
        .json()
        .await
        .context("failed parsing OIDC userinfo JSON")?;

    if !is_oidc_user_authorized(oidc, &user) {
        warn!(
            sub = %user.sub,
            username = ?user.preferred_username,
            groups = ?user.groups,
            "OIDC user authenticated but is not in OIDC_ALLOWED_GROUPS/OIDC_ALLOWED_USERS"
        );
        return Err(AppError::Forbidden(
            "Your SSO account is not authorized as Owner of this Vault".to_string(),
        ));
    }

    let session_id = Uuid::now_v7();
    let raw_session = generate_random_hex_token();
    let token_hash = sha256_hex(&raw_session);
    let max_age_secs: i64 = 14 * 24 * 3600;
    let expires_at = Utc::now() + Duration::seconds(max_age_secs);
    let username = user
        .preferred_username
        .clone()
        .unwrap_or_else(|| user.sub.clone());

    sqlx::query(
        r#"
        INSERT INTO owner_sessions (id, token_hash, subject, username, email, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
    )
    .bind(session_id)
    .bind(&token_hash)
    .bind(&user.sub)
    .bind(&username)
    .bind(&user.email)
    .bind(expires_at)
    .execute(&state.db)
    .await?;

    info!(%session_id, %username, "Owner OIDC login succeeded");

    let secure = is_secure_cookie(&headers, &state);
    let cookie = build_cookie_value("sciuromorpha_owner", &raw_session, Some(max_age_secs), secure);
    redirect_with_cookies("/", &[cookie])
}

/// `GET /auth/peer/{token}`: validate active non-expired peer token, set HttpOnly cookie, redirect to `/`.
pub async fn peer_magic_login_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> Result<Response, AppError> {
    let raw_token = token.trim();
    if raw_token.is_empty() {
        return Err(AppError::Forbidden("Invalid or expired peer token".to_string()));
    }

    let token_hash = sha256_hex(raw_token);
    let row = sqlx::query(
        r#"
        SELECT id, label
        FROM peer_tokens
        WHERE token_hash = $1
          AND is_active = TRUE
          AND (expires_at IS NULL OR expires_at > NOW())
        "#,
    )
    .bind(&token_hash)
    .fetch_optional(&state.db)
    .await?;

    let Some(row) = row else {
        return Err(AppError::Forbidden(
            "Invalid or expired peer token".to_string(),
        ));
    };

    let token_id: Uuid = row.try_get("id")?;
    let label: String = row.try_get("label")?;
    info!(%token_id, %label, "Peer magic link login succeeded");

    let secure = is_secure_cookie(&headers, &state);
    let cookie = build_cookie_value("sciuromorpha_peer", raw_token, None, secure);
    redirect_with_cookies("/", &[cookie])
}

/// `GET /auth/logout` and `POST /auth/logout`: revoke active sessions, clear cookies, and redirect to `/`.
pub async fn logout_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    if let Some(cookie_hdr) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) {
        if let Some(raw_owner) = extract_cookie_value(cookie_hdr, "sciuromorpha_owner") {
            let _ = sqlx::query("DELETE FROM owner_sessions WHERE token_hash = $1")
                .bind(sha256_hex(&raw_owner))
                .execute(&state.db)
                .await;
        }
        if let Some(raw_guest) = extract_cookie_value(cookie_hdr, "sciuromorpha_guest") {
            let _ = sqlx::query("DELETE FROM guest_sessions WHERE token_hash = $1")
                .bind(sha256_hex(&raw_guest))
                .execute(&state.db)
                .await;
        }
    }

    let secure = is_secure_cookie(&headers, &state);
    let owner_clear = build_cookie_value("sciuromorpha_owner", "", Some(0), secure);
    let peer_clear = build_cookie_value("sciuromorpha_peer", "", Some(0), secure);
    let share_clear = build_cookie_value("sciuromorpha_share", "", Some(0), secure);
    let guest_clear = build_cookie_value("sciuromorpha_guest", "", Some(0), secure);
    redirect_with_cookies("/", &[owner_clear, peer_clear, share_clear, guest_clear])
}

/// `GET /s/{share_token}`: atomically redeem share link (supporting one-time/limited `max_uses`),
/// mint a short-lived `sciuromorpha_guest` session cookie, and redirect to the target item or `/`.
pub async fn guest_share_entry_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(share_token): Path<String>,
) -> Result<Response, AppError> {
    let raw_token = share_token.trim();
    if raw_token.is_empty() {
        return Err(AppError::Forbidden(
            "Invalid, revoked, or expired share link".to_string(),
        ));
    }

    let token_hash = sha256_hex(raw_token);
    let row = sqlx::query(
        r#"
        UPDATE share_links
        SET used_count = used_count + 1
        WHERE token_hash = $1
          AND revoked = FALSE
          AND (expires_at IS NULL OR expires_at > NOW())
          AND (max_uses IS NULL OR used_count < max_uses)
        RETURNING target_item_id, allowed_acl_tags, expires_at
        "#,
    )
    .bind(&token_hash)
    .fetch_optional(&state.db)
    .await?;

    let Some(row) = row else {
        return Err(AppError::Forbidden(
            "Invalid, revoked, exhausted, or expired share link".to_string(),
        ));
    };

    let target_item_id: Option<Uuid> = row.try_get("target_item_id")?;
    let allowed_acl_tags: Option<Vec<String>> = row.try_get("allowed_acl_tags")?;
    let share_expires_at: Option<DateTime<Utc>> = row.try_get("expires_at")?;

    let default_session_exp = Utc::now() + Duration::hours(24);
    let session_expires_at = match share_expires_at {
        Some(exp) if exp < default_session_exp => exp,
        _ => default_session_exp,
    };
    let max_age_secs = (session_expires_at - Utc::now()).num_seconds().max(60);

    let guest_session_id = Uuid::now_v7();
    let raw_guest_session = generate_random_hex_token();
    let guest_session_hash = sha256_hex(&raw_guest_session);

    sqlx::query(
        r#"
        INSERT INTO guest_sessions (id, token_hash, share_token_hash, target_item_id, allowed_acl_tags, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
    )
    .bind(guest_session_id)
    .bind(&guest_session_hash)
    .bind(&token_hash)
    .bind(target_item_id)
    .bind(&allowed_acl_tags)
    .bind(session_expires_at)
    .execute(&state.db)
    .await?;

    let redirect_to = match target_item_id {
        Some(item_id) => format!("/items/{item_id}"),
        None => "/".to_string(),
    };

    let secure = is_secure_cookie(&headers, &state);
    let cookie = build_cookie_value(
        "sciuromorpha_guest",
        &raw_guest_session,
        Some(max_age_secs),
        secure,
    );
    redirect_with_cookies(&redirect_to, &[cookie])
}

// ==========================================
// Owner-only Token Creation APIs
// ==========================================

#[derive(Debug, Deserialize)]
pub struct CreatePeerTokenRequest {
    pub label: String,
    pub allowed_acl_tags: Vec<String>,
    #[serde(default)]
    pub expires_in_days: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct CreatePeerTokenResponse {
    pub id: Uuid,
    pub label: String,
    pub token: String,
    pub magic_link: String,
}

pub async fn create_peer_token_handler(
    State(state): State<AppState>,
    actor: Actor,
    Json(req): Json<CreatePeerTokenRequest>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let label = req.label.trim();
    if label.is_empty() {
        return Err(AppError::BadRequest(
            "Peer token label must not be empty".to_string(),
        ));
    }

    let expires_at = match req.expires_in_days {
        Some(days) if days > 0 => Some(Utc::now() + Duration::days(days)),
        Some(_) => {
            return Err(AppError::BadRequest(
                "expires_in_days must be greater than 0".to_string(),
            ))
        }
        None => None,
    };

    let id = Uuid::now_v7();
    let token = generate_random_hex_token();
    let token_hash = sha256_hex(&token);

    sqlx::query(
        r#"
        INSERT INTO peer_tokens (id, label, token_hash, allowed_acl_tags, expires_at)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(id)
    .bind(label)
    .bind(&token_hash)
    .bind(&req.allowed_acl_tags)
    .bind(expires_at)
    .execute(&state.db)
    .await?;

    info!(token_id = %id, %label, "Created peer magic link token");

    let magic_link = format!("/auth/peer/{token}");
    Ok((
        StatusCode::CREATED,
        Json(CreatePeerTokenResponse {
            id,
            label: label.to_string(),
            token,
            magic_link,
        }),
    )
        .into_response())
}

#[derive(Debug, Deserialize)]
pub struct CreateShareLinkRequest {
    #[serde(default)]
    pub target_item_id: Option<Uuid>,
    #[serde(default)]
    pub allowed_acl_tags: Option<Vec<String>>,
    #[serde(default)]
    pub expires_in_days: Option<i64>,
    #[serde(default)]
    pub max_uses: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct CreateShareLinkResponse {
    pub token: String,
    pub share_url: String,
    pub max_uses: Option<i32>,
}

pub async fn create_share_link_handler(
    State(state): State<AppState>,
    actor: Actor,
    Json(req): Json<CreateShareLinkRequest>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let has_tags = req
        .allowed_acl_tags
        .as_ref()
        .is_some_and(|tags| !tags.is_empty());
    if req.target_item_id.is_none() && !has_tags {
        return Err(AppError::BadRequest(
            "Either target_item_id or non-empty allowed_acl_tags must be provided".to_string(),
        ));
    }

    let expires_at = match req.expires_in_days {
        Some(days) if days > 0 => Some(Utc::now() + Duration::days(days)),
        Some(_) => {
            return Err(AppError::BadRequest(
                "expires_in_days must be greater than 0".to_string(),
            ))
        }
        None => None,
    };

    if matches!(req.max_uses, Some(n) if n <= 0) {
        return Err(AppError::BadRequest(
            "max_uses must be greater than 0".to_string(),
        ));
    }

    let token = generate_random_hex_token();
    let token_hash = sha256_hex(&token);

    sqlx::query(
        r#"
        INSERT INTO share_links (token_hash, target_item_id, allowed_acl_tags, expires_at, max_uses)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(&token_hash)
    .bind(req.target_item_id)
    .bind(&req.allowed_acl_tags)
    .bind(expires_at)
    .bind(req.max_uses)
    .execute(&state.db)
    .await?;

    info!(target_item_id = ?req.target_item_id, max_uses = ?req.max_uses, "Created guest share link");

    let share_url = format!("/s/{token}");
    Ok((
        StatusCode::CREATED,
        Json(CreateShareLinkResponse {
            token,
            share_url,
            max_uses: req.max_uses,
        }),
    )
        .into_response())
}

// ==========================================
// Scoped API Tokens (PATs for Clipper / CLI)
// ==========================================

#[derive(Debug, Serialize)]
pub struct ApiTokenSummary {
    pub id: Uuid,
    pub name: String,
    pub token_prefix: String,
    pub scopes: Vec<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct CreateApiTokenRequest {
    pub name: String,
    #[serde(default)]
    pub scopes: Vec<String>,
    #[serde(default)]
    pub expires_in_days: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct CreateApiTokenResponse {
    pub id: Uuid,
    pub name: String,
    pub token: String,
    pub token_prefix: String,
    pub scopes: Vec<String>,
}

pub async fn list_api_tokens(db: &sqlx::PgPool) -> Result<Vec<ApiTokenSummary>, AppError> {
    let rows = sqlx::query(
        r#"
        SELECT id, name, token_prefix, scopes, expires_at, last_used_at, created_at
        FROM api_tokens
        WHERE revoked = FALSE
        ORDER BY created_at DESC
        "#,
    )
    .fetch_all(db)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(ApiTokenSummary {
            id: r.try_get("id")?,
            name: r.try_get("name")?,
            token_prefix: r.try_get("token_prefix")?,
            scopes: r.try_get("scopes")?,
            expires_at: r.try_get("expires_at")?,
            last_used_at: r.try_get("last_used_at")?,
            created_at: r.try_get("created_at")?,
        });
    }
    Ok(out)
}

pub async fn list_api_tokens_handler(
    State(state): State<AppState>,
    actor: Actor,
) -> Result<Json<Vec<ApiTokenSummary>>, AppError> {
    actor.require_owner()?;
    Ok(Json(list_api_tokens(&state.db).await?))
}

pub async fn create_api_token_handler(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let is_json = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.to_ascii_lowercase().contains("application/json"))
        .unwrap_or(false);

    let req: CreateApiTokenRequest = if is_json {
        serde_json::from_slice(&body)
            .map_err(|err| AppError::BadRequest(format!("Invalid JSON payload: {err}")))?
    } else {
        let mut name = String::new();
        let mut scopes = Vec::new();
        let mut expires_in_days = None;
        for (k, v) in url::form_urlencoded::parse(&body) {
            match k.as_ref() {
                "name" => name = v.into_owned(),
                "scopes" => {
                    let s = v.trim();
                    if !s.is_empty() {
                        scopes.push(s.to_string());
                    }
                }
                "expires_in_days" => {
                    if let Ok(d) = v.trim().parse::<i64>() {
                        expires_in_days = Some(d);
                    }
                }
                _ => {}
            }
        }
        CreateApiTokenRequest {
            name,
            scopes,
            expires_in_days,
        }
    };

    let name = req.name.trim();
    if name.is_empty() {
        return Err(AppError::BadRequest("Token name must not be empty".to_string()));
    }

    let mut scopes: Vec<String> = req
        .scopes
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| VALID_API_TOKEN_SCOPES.contains(&s.as_str()))
        .collect();
    scopes.sort();
    scopes.dedup();
    if scopes.is_empty() {
        scopes = vec![
            SCOPE_CLIPPER_INGEST.to_string(),
            SCOPE_CREDENTIALS_READ.to_string(),
            SCOPE_CREDENTIALS_SYNC.to_string(),
        ];
    }

    let expires_at = match req.expires_in_days {
        Some(days) if days > 0 => Some(Utc::now() + Duration::days(days)),
        Some(_) => {
            return Err(AppError::BadRequest(
                "expires_in_days must be greater than 0".to_string(),
            ))
        }
        None => None,
    };

    let id = Uuid::now_v7();
    let raw_token = format!("sci_pat_{}", generate_random_hex_token());
    let token_prefix: String = raw_token.chars().take(16).collect();
    let token_hash = sha256_hex(&raw_token);

    sqlx::query(
        r#"
        INSERT INTO api_tokens (id, name, token_prefix, token_hash, scopes, expires_at)
        VALUES ($1, $2, $3, $4, $5, $6)
        "#,
    )
    .bind(id)
    .bind(name)
    .bind(&token_prefix)
    .bind(&token_hash)
    .bind(&scopes)
    .bind(expires_at)
    .execute(&state.db)
    .await?;

    info!(token_id = %id, %name, ?scopes, "Issued scoped API token");

    let is_htmx = headers
        .get("HX-Request")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    if is_htmx && !is_json {
        let scopes_str = scopes.join(", ");
        let created_label = i18n.t("credentials.token_created_badge");
        let scopes_label = i18n.t("credentials.token_created_scopes");
        let refresh_label = i18n.t("credentials.refresh_list");
        Ok(Html(format!(
            "<div class=\"notice notice-ok\"><div class=\"notice-title\">{created_label}</div><div class=\"token-reveal\"><code>{raw_token}</code></div><div class=\"meta-line\">{scopes_label}: {scopes_str} · <a href=\"/settings/credentials\">{refresh_label}</a></div></div>"
        ))
        .into_response())
    } else {
        Ok((
            StatusCode::CREATED,
            Json(CreateApiTokenResponse {
                id,
                name: name.to_string(),
                token: raw_token,
                token_prefix,
                scopes,
            }),
        )
            .into_response())
    }
}

pub async fn revoke_api_token_handler(
    State(state): State<AppState>,
    actor: Actor,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let res = sqlx::query("UPDATE api_tokens SET revoked = TRUE WHERE id = $1 AND revoked = FALSE")
        .bind(id)
        .execute(&state.db)
        .await?;

    if res.rows_affected() == 0 {
        return Err(AppError::NotFound(format!("API token {id} not found")));
    }

    info!(token_id = %id, "Revoked scoped API token");
    let is_htmx = headers
        .get("HX-Request")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);

    if is_htmx {
        Ok((StatusCode::OK, "").into_response())
    } else {
        Ok(StatusCode::NO_CONTENT.into_response())
    }
}
