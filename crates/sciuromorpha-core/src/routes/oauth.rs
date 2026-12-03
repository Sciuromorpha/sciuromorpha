use std::collections::HashMap;
use std::env;

use anyhow::Context;
use askama::Template;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::Json;
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use tracing::{info, warn};
use url::Url;
use uuid::Uuid;

use crate::auth::{Actor, SCOPE_CREDENTIALS_READ, SCOPE_CREDENTIALS_SYNC};
use crate::credentials::{
    delete_credential, extract_host_from_url, find_matching_cookie_credential,
    generate_oauth_state, generate_pkce_pair, get_decrypted_credential, list_credentials,
    normalize_domain, oauth_provider_for_host, upsert_credential, CredentialSummary,
};
use crate::routes::auth_routes::list_api_tokens;
use crate::routes::{infer_base_url, AppError, HtmlTemplate};
use crate::AppState;

const PIXIV_DEFAULT_CLIENT_ID: &str = "MOBrBDS8blbauoSck0ZfDbtuzpyT";
const PIXIV_DEFAULT_CLIENT_SECRET: &str = "lsACyCD94FhDUtGTXi3QzcFE2uU1hqtDaKeqrdwj";
const PIXIV_LOGIN_BASE_URL: &str = "https://app-api.pixiv.net/web/v1/login";
const PIXIV_TOKEN_URL: &str = "https://oauth.secure.pixiv.net/auth/token";
const PIXIV_REDIRECT_URI: &str = "https://app-api.pixiv.net/web/v1/users/auth/pixiv/callback";
const PIXIV_USER_AGENT: &str = "PixivAndroidApp/5.0.234 (Android 11; Pixel 5)";

const WEB_OAUTH_PROVIDERS: &[(&str, &str)] = &[
    ("reddit", "Reddit"),
    ("mastodon", "Mastodon"),
    ("flickr", "Flickr"),
    ("deviantart", "DeviantArt"),
];

// ==========================================
// Settings UI (/settings/credentials)
// ==========================================

#[derive(Debug, Deserialize, Default)]
pub struct SettingsQuery {
    #[serde(default)]
    pub oauth_ok: Option<String>,
    #[serde(default)]
    pub cookie_saved: Option<String>,
}

pub struct CredentialView {
    pub id: Uuid,
    pub provider: String,
    pub domain: String,
    pub credential_type: String,
    pub meta_summary: String,
    pub updated_at_display: String,
}

pub struct WebOAuthProviderView {
    pub provider: String,
    pub display_name: String,
    pub configured: bool,
}

pub struct ApiTokenView {
    pub id: Uuid,
    pub name: String,
    pub token_prefix: String,
    pub scopes_display: String,
    pub last_used_display: String,
    pub created_at_display: String,
}

#[derive(Template)]
#[template(path = "settings_credentials.html")]
pub struct SettingsCredentialsTemplate {
    pub i18n: crate::i18n::I18n,
    pub active_nav: &'static str,
    pub is_owner: bool,
    pub is_authenticated: bool,
    pub credentials: Vec<CredentialView>,
    pub api_tokens: Vec<ApiTokenView>,
    pub oauth_providers: Vec<WebOAuthProviderView>,
    pub flash_message: Option<String>,
}

#[derive(Template)]
#[template(path = "partials/pixiv_oauth_start.html")]
pub struct PixivOAuthStartPartial {
    pub i18n: crate::i18n::I18n,
    pub state: String,
    pub auth_url: String,
    pub expires_at_display: String,
}

pub async fn settings_credentials_page(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
    Query(query): Query<SettingsQuery>,
) -> Result<Response, AppError> {
    if actor.is_anonymous() && state.oidc.is_some() {
        return Ok(Redirect::temporary("/auth/login").into_response());
    }
    actor.require_owner()?;

    let rows = list_credentials(&state.db).await?;
    let credentials = rows
        .into_iter()
        .map(|c| CredentialView {
            id: c.id,
            provider: c.provider,
            domain: if c.domain.is_empty() {
                "—".to_string()
            } else {
                c.domain
            },
            credential_type: c.credential_type,
            meta_summary: format_meta_summary(&c.meta),
            updated_at_display: c.updated_at.format("%Y-%m-%d %H:%M UTC").to_string(),
        })
        .collect();

    let api_tokens = list_api_tokens(&state.db)
        .await?
        .into_iter()
        .map(|t| ApiTokenView {
            id: t.id,
            name: t.name,
            token_prefix: t.token_prefix,
            scopes_display: t.scopes.join(", "),
            last_used_display: t
                .last_used_at
                .map(|ts| ts.format("%Y-%m-%d %H:%M UTC").to_string())
                .unwrap_or_else(|| i18n.t("credentials.never_used").to_string()),
            created_at_display: t.created_at.format("%Y-%m-%d %H:%M UTC").to_string(),
        })
        .collect();

    let oauth_providers = WEB_OAUTH_PROVIDERS
        .iter()
        .map(|(provider, display_name)| WebOAuthProviderView {
            provider: (*provider).to_string(),
            display_name: (*display_name).to_string(),
            configured: load_web_oauth_config(provider).is_ok(),
        })
        .collect();

    let flash_message = query
        .oauth_ok
        .filter(|s| !s.trim().is_empty())
        .map(|provider| i18n.fmt("credentials.flash_oauth_ok", &[("provider", &provider)]))
        .or_else(|| {
            query
                .cookie_saved
                .filter(|s| !s.trim().is_empty())
                .map(|domain| i18n.fmt("credentials.flash_cookie_saved", &[("domain", &domain)]))
        });

    Ok(HtmlTemplate(SettingsCredentialsTemplate {
        i18n,
        active_nav: "credentials",
        is_owner: true,
        is_authenticated: true,
        credentials,
        api_tokens,
        oauth_providers,
        flash_message,
    })
    .into_response())
}

fn format_meta_summary(meta: &serde_json::Value) -> String {
    let Some(obj) = meta.as_object() else {
        return "—".to_string();
    };
    if obj.is_empty() {
        return "—".to_string();
    }
    let mut parts = Vec::new();
    if let Some(count) = obj.get("cookie_count").and_then(|v| v.as_u64()) {
        parts.push(format!("{count} 条 Cookie"));
    }
    if let Some(user) = obj.get("account").and_then(|v| v.as_str()) {
        parts.push(format!("账号: {user}"));
    }
    if let Some(name) = obj.get("name").and_then(|v| v.as_str()) {
        parts.push(format!("昵称: {name}"));
    }
    if let Some(scope) = obj.get("scope").and_then(|v| v.as_str()) {
        if !scope.is_empty() {
            parts.push(format!("scope: {scope}"));
        }
    }
    if parts.is_empty() {
        serde_json::to_string(meta).unwrap_or_else(|_| "—".to_string())
    } else {
        parts.join(" · ")
    }
}

// ==========================================
// Admin Credentials API (Owner-only)
// ==========================================

pub async fn list_credentials_handler(
    State(state): State<AppState>,
    actor: Actor,
) -> Result<Json<Vec<CredentialSummary>>, AppError> {
    actor.require_scope(SCOPE_CREDENTIALS_READ)?;
    let rows = list_credentials(&state.db).await?;
    Ok(Json(rows))
}

#[derive(Debug, Deserialize)]
pub struct UpsertCookieRequest {
    pub domain: String,
    pub cookies_txt: String,
    #[serde(default)]
    pub cookie_count: Option<usize>,
}

pub async fn upsert_cookie_credential_handler(
    State(state): State<AppState>,
    actor: Actor,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    actor.require_scope(SCOPE_CREDENTIALS_SYNC)?;

    let is_json = is_json_content_type(&headers);
    let req: UpsertCookieRequest = if is_json {
        serde_json::from_slice(&body)
            .map_err(|err| AppError::BadRequest(format!("Invalid JSON payload: {err}")))?
    } else {
        let fields = parse_form_fields(&body);
        UpsertCookieRequest {
            domain: fields.get("domain").cloned().unwrap_or_default(),
            cookies_txt: fields.get("cookies_txt").cloned().unwrap_or_default(),
            cookie_count: fields
                .get("cookie_count")
                .and_then(|v| v.trim().parse::<usize>().ok()),
        }
    };

    let normalized_domain = normalize_domain(&req.domain);
    if normalized_domain.is_empty() {
        return Err(AppError::BadRequest(
            "domain must not be empty".to_string(),
        ));
    }
    let cookies_txt = req.cookies_txt.trim();
    if cookies_txt.is_empty() {
        return Err(AppError::BadRequest(
            "cookies_txt must not be empty".to_string(),
        ));
    }

    let cookie_count = req.cookie_count.unwrap_or_else(|| {
        cookies_txt
            .lines()
            .filter(|line| {
                let t = line.trim();
                !t.is_empty() && !t.starts_with('#')
            })
            .count()
    });

    let meta = serde_json::json!({
        "cookie_count": cookie_count,
    });

    let summary = upsert_credential(
        &state.db,
        &state.credentials_cipher,
        "cookie",
        &normalized_domain,
        "netscape_cookie",
        cookies_txt.as_bytes(),
        &meta,
    )
    .await?;

    info!(
        cred_id = %summary.id,
        domain = %summary.domain,
        cookie_count,
        "Encrypted and stored hosted Netscape cookie credential"
    );

    if is_json {
        Ok((StatusCode::CREATED, Json(summary)).into_response())
    } else {
        let encoded_domain: String =
            url::form_urlencoded::byte_serialize(normalized_domain.as_bytes()).collect();
        Ok(Redirect::to(&format!(
            "/settings/credentials?cookie_saved={encoded_domain}"
        ))
        .into_response())
    }
}

pub async fn delete_credential_handler(
    State(state): State<AppState>,
    actor: Actor,
    headers: HeaderMap,
    Path(id): Path<Uuid>,
) -> Result<Response, AppError> {
    actor.require_owner()?;

    let deleted = delete_credential(&state.db, id).await?;
    if !deleted {
        return Err(AppError::NotFound(format!("Credential {id} not found")));
    }

    info!(cred_id = %id, "Deleted extractor credential");
    if is_htmx_request(&headers) {
        // Return 200 OK with empty body so HTMX `hx-swap="outerHTML"` removes the row cleanly
        Ok((StatusCode::OK, "").into_response())
    } else {
        Ok(StatusCode::NO_CONTENT.into_response())
    }
}

// ==========================================
// Pixiv PKCE OAuth Flow (Owner-only)
// ==========================================

#[derive(Debug, Serialize)]
pub struct PixivOAuthStartResponse {
    pub state: String,
    pub auth_url: String,
    pub expires_at: DateTime<Utc>,
}

pub async fn pixiv_oauth_start_handler(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
    headers: HeaderMap,
) -> Result<Response, AppError> {
    actor.require_scope(SCOPE_CREDENTIALS_SYNC)?;

    let (code_verifier, code_challenge) = generate_pkce_pair();
    let oauth_state = generate_oauth_state();
    let expires_at = Utc::now() + Duration::minutes(10);

    sqlx::query(
        r#"
        INSERT INTO oauth_pending_states (state, provider, code_verifier, redirect_uri, expires_at)
        VALUES ($1, 'pixiv', $2, $3, $4)
        "#,
    )
    .bind(&oauth_state)
    .bind(&code_verifier)
    .bind(PIXIV_REDIRECT_URI)
    .bind(expires_at)
    .execute(&state.db)
    .await?;

    let mut auth_url = Url::parse(PIXIV_LOGIN_BASE_URL)
        .context("failed parsing Pixiv OAuth login base URL")?;
    auth_url
        .query_pairs_mut()
        .append_pair("code_challenge", &code_challenge)
        .append_pair("code_challenge_method", "S256")
        .append_pair("client", "pixiv-android");

    let auth_url_str = auth_url.to_string();
    info!(state = %oauth_state, "Created Pixiv PKCE OAuth pending state");

    if is_htmx_request(&headers) && !prefers_json(&headers) {
        Ok(HtmlTemplate(PixivOAuthStartPartial {
            i18n,
            state: oauth_state,
            auth_url: auth_url_str,
            expires_at_display: expires_at.format("%H:%M:%S UTC").to_string(),
        })
        .into_response())
    } else {
        Ok(Json(PixivOAuthStartResponse {
            state: oauth_state,
            auth_url: auth_url_str,
            expires_at,
        })
        .into_response())
    }
}

#[derive(Debug, Deserialize)]
pub struct PixivOAuthCallbackRequest {
    pub state: String,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub callback_url: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct PixivOAuthCallbackResponse {
    pub ok: bool,
    pub provider: String,
    pub id: Uuid,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
struct PixivTokenResponse {
    refresh_token: Option<String>,
    response: Option<PixivTokenInner>,
    user: Option<PixivUserInfo>,
}

#[derive(Debug, Deserialize)]
struct PixivTokenInner {
    refresh_token: Option<String>,
    user: Option<PixivUserInfo>,
}

#[derive(Debug, Deserialize)]
struct PixivUserInfo {
    id: Option<String>,
    name: Option<String>,
    account: Option<String>,
}

pub async fn pixiv_oauth_callback_handler(
    State(state): State<AppState>,
    actor: Actor,
    i18n: crate::i18n::I18n,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Response, AppError> {
    actor.require_scope(SCOPE_CREDENTIALS_SYNC)?;

    let is_json = is_json_content_type(&headers);
    let req: PixivOAuthCallbackRequest = if is_json {
        serde_json::from_slice(&body)
            .map_err(|err| AppError::BadRequest(format!("Invalid JSON payload: {err}")))?
    } else {
        let fields = parse_form_fields(&body);
        PixivOAuthCallbackRequest {
            state: fields.get("state").cloned().unwrap_or_default(),
            code: fields.get("code").cloned(),
            callback_url: fields.get("callback_url").cloned(),
        }
    };

    let oauth_state = req.state.trim();
    if oauth_state.is_empty() {
        return htmx_or_err(
            &headers,
            i18n,
            AppError::BadRequest("state must not be empty".to_string()),
        );
    }

    let Some(code) = extract_oauth_code(req.code.as_deref(), req.callback_url.as_deref()) else {
        return htmx_or_err(
            &headers,
            i18n,
            AppError::BadRequest(
                "Missing OAuth authorization code (provide `code` or `callback_url` containing `?code=...`)"
                    .to_string(),
            ),
        );
    };

    // Consume pending state atomically (one-time use)
    let row = sqlx::query(
        r#"
        DELETE FROM oauth_pending_states
        WHERE state = $1
          AND provider = 'pixiv'
          AND expires_at > NOW()
        RETURNING code_verifier, redirect_uri
        "#,
    )
    .bind(oauth_state)
    .fetch_optional(&state.db)
    .await?;

    let Some(row) = row else {
        return htmx_or_err(
            &headers,
            i18n,
            AppError::BadRequest(
                "Invalid or expired Pixiv OAuth state; please restart authorization".to_string(),
            ),
        );
    };

    let code_verifier: String = row.try_get("code_verifier")?;
    let redirect_uri: String = row
        .try_get::<Option<String>, _>("redirect_uri")?
        .unwrap_or_else(|| PIXIV_REDIRECT_URI.to_string());

    let client_id = env_non_empty("OAUTH_PIXIV_CLIENT_ID")
        .unwrap_or_else(|| PIXIV_DEFAULT_CLIENT_ID.to_string());
    let client_secret = env_non_empty("OAUTH_PIXIV_CLIENT_SECRET")
        .unwrap_or_else(|| PIXIV_DEFAULT_CLIENT_SECRET.to_string());

    let token_resp = state
        .http_client
        .post(PIXIV_TOKEN_URL)
        .header(header::USER_AGENT, PIXIV_USER_AGENT)
        .form(&[
            ("client_id", client_id.as_str()),
            ("client_secret", client_secret.as_str()),
            ("code", code.as_str()),
            ("code_verifier", code_verifier.as_str()),
            ("grant_type", "authorization_code"),
            ("include_policy", "true"),
            ("redirect_uri", redirect_uri.as_str()),
        ])
        .send()
        .await
        .context("failed calling Pixiv OAuth token endpoint")?;

    if !token_resp.status().is_success() {
        let status = token_resp.status();
        let err_body = token_resp.text().await.unwrap_or_default();
        warn!(%status, body = %err_body, "Pixiv OAuth token exchange rejected");
        return htmx_or_err(
            &headers,
            i18n,
            AppError::BadRequest(format!(
                "Pixiv token exchange failed ({status}): {err_body}"
            )),
        );
    }

    let parsed: PixivTokenResponse = token_resp
        .json()
        .await
        .context("failed parsing Pixiv OAuth token response JSON")?;

    let Some(refresh_token) = parsed
        .refresh_token
        .or_else(|| parsed.response.as_ref().and_then(|r| r.refresh_token.clone()))
        .filter(|s| !s.trim().is_empty())
    else {
        return htmx_or_err(
            &headers,
            i18n,
            AppError::Internal(anyhow::anyhow!(
                "Pixiv OAuth response did not include refresh_token"
            )),
        );
    };

    let user_info = parsed
        .user
        .or_else(|| parsed.response.and_then(|r| r.user));
    let meta = match user_info {
        Some(u) => serde_json::json!({
            "user_id": u.id,
            "name": u.name,
            "account": u.account,
        }),
        None => serde_json::json!({}),
    };

    let summary = upsert_credential(
        &state.db,
        &state.credentials_cipher,
        "pixiv",
        "",
        "oauth_token",
        refresh_token.as_bytes(),
        &meta,
    )
    .await?;

    info!(cred_id = %summary.id, "Stored encrypted Pixiv OAuth refresh_token");

    if is_json || prefers_json(&headers) {
        Ok(Json(PixivOAuthCallbackResponse {
            ok: true,
            provider: "pixiv".to_string(),
            id: summary.id,
            updated_at: summary.updated_at,
        })
        .into_response())
    } else if is_htmx_request(&headers) {
        Ok(Html(format!(
            "<div class=\"notice notice-ok\"><strong>{}</strong> {} <a href=\"/settings/credentials\">{}</a></div>",
            escape_html(i18n.t("credentials.pixiv_success_badge")),
            escape_html(i18n.t("credentials.pixiv_success_body")),
            escape_html(i18n.t("credentials.refresh_list")),
        ))
        .into_response())
    } else {
        Ok(Redirect::to("/settings/credentials?oauth_ok=pixiv").into_response())
    }
}

// ==========================================
// Standard Web OAuth Flow (Reddit/Mastodon/Flickr/DeviantArt)
// ==========================================

struct WebOAuthConfig {
    client_id: String,
    client_secret: String,
    auth_url: String,
    token_url: String,
    scope: Option<String>,
}

fn load_web_oauth_config(provider: &str) -> Result<WebOAuthConfig, AppError> {
    let normalized = provider.to_ascii_lowercase();
    if !WEB_OAUTH_PROVIDERS.iter().any(|(p, _)| *p == normalized) {
        return Err(AppError::BadRequest(format!(
            "Unsupported Web OAuth provider '{provider}'"
        )));
    }
    let upper = normalized.to_ascii_uppercase();

    let client_id = env_non_empty(&format!("OAUTH_{upper}_CLIENT_ID")).ok_or_else(|| {
        AppError::BadRequest(format!(
            "OAUTH_{upper}_CLIENT_ID is not configured on the server"
        ))
    })?;
    let client_secret =
        env_non_empty(&format!("OAUTH_{upper}_CLIENT_SECRET")).ok_or_else(|| {
            AppError::BadRequest(format!(
                "OAUTH_{upper}_CLIENT_SECRET is not configured on the server"
            ))
        })?;

    let default_auth_url = match normalized.as_str() {
        "reddit" => Some("https://www.reddit.com/api/v1/authorize"),
        "deviantart" => Some("https://www.deviantart.com/oauth2/authorize"),
        _ => None,
    };
    let default_token_url = match normalized.as_str() {
        "reddit" => Some("https://www.reddit.com/api/v1/access_token"),
        "deviantart" => Some("https://www.deviantart.com/oauth2/token"),
        _ => None,
    };

    let auth_url = env_non_empty(&format!("OAUTH_{upper}_AUTH_URL"))
        .or_else(|| default_auth_url.map(str::to_string))
        .ok_or_else(|| {
            AppError::BadRequest(format!(
                "OAUTH_{upper}_AUTH_URL is not configured on the server"
            ))
        })?;
    let token_url = env_non_empty(&format!("OAUTH_{upper}_TOKEN_URL"))
        .or_else(|| default_token_url.map(str::to_string))
        .ok_or_else(|| {
            AppError::BadRequest(format!(
                "OAUTH_{upper}_TOKEN_URL is not configured on the server"
            ))
        })?;
    let scope = env_non_empty(&format!("OAUTH_{upper}_SCOPE"));

    Ok(WebOAuthConfig {
        client_id,
        client_secret,
        auth_url,
        token_url,
        scope,
    })
}

pub async fn web_oauth_start_handler(
    State(state): State<AppState>,
    actor: Actor,
    headers: HeaderMap,
    Path(provider): Path<String>,
) -> Result<Redirect, AppError> {
    actor.require_owner()?;

    let provider_norm = provider.to_ascii_lowercase();
    let cfg = load_web_oauth_config(&provider_norm)?;

    let (code_verifier, code_challenge) = generate_pkce_pair();
    let oauth_state = generate_oauth_state();
    let expires_at = Utc::now() + Duration::minutes(10);

    let base_url = infer_base_url(&headers, state.public_base_url.as_deref());
    let redirect_uri = format!("{base_url}/api/admin/oauth/{provider_norm}/callback");

    sqlx::query(
        r#"
        INSERT INTO oauth_pending_states (state, provider, code_verifier, redirect_uri, expires_at)
        VALUES ($1, $2, $3, $4, $5)
        "#,
    )
    .bind(&oauth_state)
    .bind(&provider_norm)
    .bind(&code_verifier)
    .bind(&redirect_uri)
    .bind(expires_at)
    .execute(&state.db)
    .await?;

    let mut auth_url = Url::parse(&cfg.auth_url)
        .map_err(|err| AppError::BadRequest(format!("Invalid OAuth auth_url: {err}")))?;
    {
        let mut pairs = auth_url.query_pairs_mut();
        pairs
            .append_pair("response_type", "code")
            .append_pair("client_id", &cfg.client_id)
            .append_pair("redirect_uri", &redirect_uri)
            .append_pair("state", &oauth_state)
            .append_pair("code_challenge", &code_challenge)
            .append_pair("code_challenge_method", "S256");
        if let Some(ref scope) = cfg.scope {
            pairs.append_pair("scope", scope);
        }
        if provider_norm == "reddit" {
            pairs.append_pair("duration", "permanent");
        }
    }

    info!(provider = %provider_norm, state = %oauth_state, "Redirecting owner to Web OAuth provider");
    Ok(Redirect::temporary(auth_url.as_str()))
}

#[derive(Debug, Deserialize)]
pub struct WebOAuthCallbackQuery {
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
}

pub async fn web_oauth_callback_handler(
    State(state): State<AppState>,
    actor: Actor,
    Path(provider): Path<String>,
    Query(query): Query<WebOAuthCallbackQuery>,
) -> Result<Redirect, AppError> {
    actor.require_owner()?;

    let provider_norm = provider.to_ascii_lowercase();
    if let Some(err_msg) = query.error.filter(|s| !s.trim().is_empty()) {
        return Err(AppError::BadRequest(format!(
            "OAuth provider '{provider_norm}' returned error: {err_msg}"
        )));
    }

    let code = query
        .code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("Missing OAuth `code` query parameter".to_string()))?;
    let oauth_state = query
        .state
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| AppError::BadRequest("Missing OAuth `state` query parameter".to_string()))?;

    let cfg = load_web_oauth_config(&provider_norm)?;

    let row = sqlx::query(
        r#"
        DELETE FROM oauth_pending_states
        WHERE state = $1
          AND provider = $2
          AND expires_at > NOW()
        RETURNING code_verifier, redirect_uri
        "#,
    )
    .bind(oauth_state)
    .bind(&provider_norm)
    .fetch_optional(&state.db)
    .await?;

    let Some(row) = row else {
        return Err(AppError::BadRequest(
            "Invalid or expired OAuth state".to_string(),
        ));
    };

    let code_verifier: String = row.try_get("code_verifier")?;
    let redirect_uri: String = row
        .try_get::<Option<String>, _>("redirect_uri")?
        .unwrap_or_default();

    let mut req_builder = state
        .http_client
        .post(&cfg.token_url)
        .header(header::USER_AGENT, "Sciuromorpha/0.1");

    let mut form_params = vec![
        ("grant_type", "authorization_code"),
        ("code", code),
        ("redirect_uri", redirect_uri.as_str()),
        ("code_verifier", code_verifier.as_str()),
    ];

    if provider_norm == "reddit" {
        req_builder = req_builder.basic_auth(&cfg.client_id, Some(&cfg.client_secret));
    } else {
        form_params.push(("client_id", cfg.client_id.as_str()));
        form_params.push(("client_secret", cfg.client_secret.as_str()));
    }

    let resp = req_builder
        .form(&form_params)
        .send()
        .await
        .with_context(|| format!("failed exchanging OAuth token for {provider_norm}"))?;

    if !resp.status().is_success() {
        let status = resp.status();
        let err_body = resp.text().await.unwrap_or_default();
        return Err(AppError::BadRequest(format!(
            "{provider_norm} token exchange failed ({status}): {err_body}"
        )));
    }

    let token_json: serde_json::Value = resp
        .json()
        .await
        .with_context(|| format!("failed parsing {provider_norm} OAuth token JSON"))?;

    let serialized = serde_json::to_vec(&token_json)
        .context("failed serializing OAuth token payload for encryption")?;
    let meta = serde_json::json!({
        "scope": token_json.get("scope").and_then(|v| v.as_str()).unwrap_or(""),
        "token_type": token_json.get("token_type").and_then(|v| v.as_str()).unwrap_or(""),
    });

    upsert_credential(
        &state.db,
        &state.credentials_cipher,
        &provider_norm,
        "",
        "oauth_token",
        &serialized,
        &meta,
    )
    .await?;

    info!(provider = %provider_norm, "Stored encrypted Web OAuth credential");
    Ok(Redirect::to(&format!(
        "/settings/credentials?oauth_ok={provider_norm}"
    )))
}

// ==========================================
// Internal Worker Credential Resolver
// ==========================================

#[derive(Debug, Deserialize)]
pub struct ResolveCredentialsRequest {
    pub url: String,
}

#[derive(Debug, Serialize)]
pub struct ResolveCredentialsResponse {
    pub cookies_txt: Option<String>,
    pub pixiv_refresh_token: Option<String>,
}

fn verify_internal_worker_auth(headers: &HeaderMap, state: &AppState) -> Result<(), AppError> {
    let expected = state
        .worker_internal_token
        .as_deref()
        .or(state.admin_bearer_token.as_deref());

    if let Some(expected_token) = expected {
        if let Some(auth_val) = headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
        {
            if let Some(bearer) = auth_val.strip_prefix("Bearer ") {
                if bearer.trim() == expected_token {
                    return Ok(());
                }
            }
        }
        return Err(AppError::Forbidden(
            "Valid internal worker Bearer token required".to_string(),
        ));
    }

    if state.dev_owner_mode {
        return Ok(());
    }

    Err(AppError::Forbidden(
        "WORKER_INTERNAL_TOKEN or ADMIN_BEARER_TOKEN must be configured".to_string(),
    ))
}

pub async fn resolve_internal_credentials_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<ResolveCredentialsRequest>,
) -> Result<Json<ResolveCredentialsResponse>, AppError> {
    verify_internal_worker_auth(&headers, &state)?;

    let Some(host) = extract_host_from_url(&req.url) else {
        return Ok(Json(ResolveCredentialsResponse {
            cookies_txt: None,
            pixiv_refresh_token: None,
        }));
    };

    let cookies_txt =
        find_matching_cookie_credential(&state.db, &state.credentials_cipher, &host).await?;

    let pixiv_refresh_token = if oauth_provider_for_host(&host) == Some("pixiv") {
        get_decrypted_credential(&state.db, &state.credentials_cipher, "pixiv", "").await?
    } else {
        None
    };

    Ok(Json(ResolveCredentialsResponse {
        cookies_txt,
        pixiv_refresh_token,
    }))
}

// ==========================================
// Helper Utilities
// ==========================================

fn env_non_empty(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn is_json_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|ct| ct.to_ascii_lowercase().contains("application/json"))
        .unwrap_or(false)
}

fn is_htmx_request(headers: &HeaderMap) -> bool {
    headers
        .get("HX-Request")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("true"))
        .unwrap_or(false)
}

fn prefers_json(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .map(|a| a.to_ascii_lowercase().contains("application/json"))
        .unwrap_or(false)
}

fn parse_form_fields(body: &[u8]) -> HashMap<String, String> {
    url::form_urlencoded::parse(body)
        .into_owned()
        .collect()
}

pub(crate) fn extract_oauth_code(
    code: Option<&str>,
    callback_url: Option<&str>,
) -> Option<String> {
    if let Some(c) = code.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(c.to_string());
    }
    let raw_url = callback_url.map(str::trim).filter(|s| !s.is_empty())?;
    if let Ok(parsed) = Url::parse(raw_url) {
        for (k, v) in parsed.query_pairs() {
            if k == "code" && !v.trim().is_empty() {
                return Some(v.trim().to_string());
            }
        }
    }
    // Fallback if someone pasted just `code=...` or `pixiv://...?code=...`
    if let Some((_, query)) = raw_url.split_once('?') {
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            if k == "code" && !v.trim().is_empty() {
                return Some(v.trim().to_string());
            }
        }
    }
    None
}

fn escape_html(input: &str) -> String {
    input
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

fn htmx_or_err(
    headers: &HeaderMap,
    i18n: crate::i18n::I18n,
    err: AppError,
) -> Result<Response, AppError> {
    if is_htmx_request(headers) && !prefers_json(headers) {
        let escaped = escape_html(&err.to_string());
        let label = escape_html(i18n.t("credentials.oauth_failed_badge"));
        Ok(Html(format!(
            "<div class=\"notice notice-error\"><strong>{label}</strong> {escaped}</div>"
        ))
        .into_response())
    } else {
        Err(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_oauth_code() {
        assert_eq!(
            extract_oauth_code(Some("direct_code_123"), None),
            Some("direct_code_123".to_string())
        );
        assert_eq!(
            extract_oauth_code(
                None,
                Some("pixiv://account/login?code=abcXYZ_99&via=login")
            ),
            Some("abcXYZ_99".to_string())
        );
        assert_eq!(extract_oauth_code(None, Some("https://example.com")), None);
    }

    #[test]
    fn test_escape_html_and_pixiv_defaults() {
        assert_eq!(PIXIV_DEFAULT_CLIENT_ID.len(), 28);
        assert_eq!(PIXIV_DEFAULT_CLIENT_SECRET.len(), 40);
        assert_eq!(
            escape_html("<script>\"a&b\"</script>"),
            "&lt;script&gt;&quot;a&amp;b&quot;&lt;/script&gt;"
        );
    }
}
