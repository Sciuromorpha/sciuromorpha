pub mod admin;
pub mod auth_routes;
pub mod backfill;
pub mod blobs;
pub mod clipper;
pub mod cold_storage;
pub mod immich;
pub mod ingest;
pub mod oauth;
pub mod ui;

use askama::Template;
use axum::extract::Request;
use axum::http::header::{self, HeaderValue};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::Router;
use thiserror::Error;
use tracing::error;

use crate::i18n::{extract_query_lang, Locale, LANG_COOKIE_NAME};
use crate::AppState;

const APP_CSS: &str = include_str!("../../assets/app.css");
const APP_JS: &str = include_str!("../../assets/app.js");
const APP_ICON_SVG: &str = include_str!("../../assets/icon.svg");
const APP_ICON_32_PNG: &[u8] = include_bytes!("../../assets/icons/icon-32.png");
const APP_ICON_180_PNG: &[u8] = include_bytes!("../../assets/icons/icon-180.png");
const HTMX_JS: &str = include_str!("../../assets/htmx.min.js");

const CORS_ALLOW_METHODS: &str = "GET, POST, DELETE, OPTIONS";
const CORS_ALLOW_HEADERS: &str = "Authorization, Content-Type, HX-Request, HX-Target, HX-Trigger, HX-Current-URL, HX-Boosted, HX-Trigger-Name";

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/", get(ui::index_page))
        .route("/items/{item_id}", get(ui::item_detail_page))
        .route("/authors", get(ui::authors_page))
        .route("/authors/merge", post(admin::merge_authors_form_handler))
        .route("/clipper/panel", get(clipper::clipper_panel_handler))
        .route("/storage/cold", get(cold_storage::cold_storage_page))
        .route("/settings/credentials", get(oauth::settings_credentials_page))
        .route("/auth/login", get(auth_routes::oidc_login_handler))
        .route("/auth/oidc/callback", get(auth_routes::oidc_callback_handler))
        .route("/auth/peer/{token}", get(auth_routes::peer_magic_login_handler))
        .route(
            "/auth/logout",
            get(auth_routes::logout_handler).post(auth_routes::logout_handler),
        )
        .route("/s/{share_token}", get(auth_routes::guest_share_entry_handler))
        .route("/api/ingest/url", post(ingest::ingest_url_handler))
        .route("/api/admin/backfill", post(backfill::backfill_handler))
        .route(
            "/api/admin/rules",
            get(admin::list_rules_handler).post(admin::create_rule_handler),
        )
        .route("/api/admin/rules/{id}", delete(admin::delete_rule_handler))
        .route(
            "/api/admin/items/{item_id}",
            delete(admin::delete_item_handler),
        )
        .route(
            "/api/admin/items/{item_id}/promote-immich",
            post(immich::promote_immich_handler),
        )
        .route(
            "/api/admin/items/{item_id}/blobs/{blob_id}",
            delete(admin::delete_item_blob_handler),
        )
        .route(
            "/api/admin/storage/cold/summary",
            get(cold_storage::cold_storage_summary_handler),
        )
        .route(
            "/api/admin/authors/merge",
            post(admin::merge_authors_api_handler),
        )
        .route(
            "/api/admin/peer-tokens",
            post(auth_routes::create_peer_token_handler),
        )
        .route(
            "/api/admin/share-links",
            post(auth_routes::create_share_link_handler),
        )
        .route(
            "/api/admin/api-tokens",
            get(auth_routes::list_api_tokens_handler).post(auth_routes::create_api_token_handler),
        )
        .route(
            "/api/admin/api-tokens/{id}",
            delete(auth_routes::revoke_api_token_handler),
        )
        .route("/api/admin/credentials", get(oauth::list_credentials_handler))
        .route(
            "/api/admin/credentials/cookies",
            post(oauth::upsert_cookie_credential_handler),
        )
        .route(
            "/api/admin/credentials/{id}",
            delete(oauth::delete_credential_handler),
        )
        .route(
            "/api/admin/oauth/pixiv/start",
            post(oauth::pixiv_oauth_start_handler),
        )
        .route(
            "/api/admin/oauth/pixiv/callback",
            post(oauth::pixiv_oauth_callback_handler),
        )
        .route(
            "/api/admin/oauth/{provider}/start",
            get(oauth::web_oauth_start_handler),
        )
        .route(
            "/api/admin/oauth/{provider}/callback",
            get(oauth::web_oauth_callback_handler),
        )
        .route(
            "/api/internal/credentials/resolve",
            post(oauth::resolve_internal_credentials_handler),
        )
        .route("/blobs/{item_id}/role/{role}", get(blobs::stream_blob_by_role))
        .route(
            "/blobs/{item_id}/sha256/{sha256}",
            get(blobs::stream_blob_by_sha256),
        )
        .route(
            "/api/blobs/{item_id}/sha256/{sha256}/stage-in",
            post(cold_storage::request_stage_in_handler),
        )
        .route("/favicon.ico", get(serve_favicon_png))
        .route("/assets/app.css", get(serve_app_css))
        .route("/assets/app.js", get(serve_app_js))
        .route("/assets/icon.svg", get(serve_icon_svg))
        .route("/assets/icon-180.png", get(serve_icon_180_png))
        .route("/assets/htmx.min.js", get(serve_htmx_js))
        .layer(middleware::from_fn(lang_cookie_middleware))
        .layer(middleware::from_fn(cors_middleware))
        .with_state(state)
}

fn is_allowed_cors_origin(origin: &str) -> bool {
    origin.starts_with("chrome-extension://")
        || origin.starts_with("moz-extension://")
        || origin == "http://localhost"
        || origin.starts_with("http://localhost:")
        || origin == "http://127.0.0.1"
        || origin.starts_with("http://127.0.0.1:")
}

fn apply_cors_headers(headers: &mut HeaderMap, origin: &HeaderValue) {
    headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone());
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static(CORS_ALLOW_METHODS),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static(CORS_ALLOW_HEADERS),
    );
}

async fn cors_middleware(req: Request, next: Next) -> Response {
    let matched_origin = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|val| val.to_str().ok().map(|s| (val.clone(), s.to_string())))
        .filter(|(_, s)| is_allowed_cors_origin(s))
        .map(|(val, _)| val);

    if req.method() == Method::OPTIONS {
        if let Some(origin) = matched_origin {
            let mut resp = StatusCode::NO_CONTENT.into_response();
            apply_cors_headers(resp.headers_mut(), &origin);
            resp.headers_mut().insert(
                header::ACCESS_CONTROL_MAX_AGE,
                HeaderValue::from_static("86400"),
            );
            return resp;
        }
    }

    let mut resp = next.run(req).await;
    if let Some(origin) = matched_origin {
        apply_cors_headers(resp.headers_mut(), &origin);
    }
    resp
}

/// Infers the public base URL from proxy/Host headers, falling back to `PUBLIC_BASE_URL`.
pub fn infer_base_url(headers: &HeaderMap, configured: Option<&str>) -> String {
    let host = headers
        .get("X-Forwarded-Host")
        .or_else(|| headers.get(header::HOST))
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty());

    if let Some(host) = host {
        let proto = headers
            .get("X-Forwarded-Proto")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(',').next())
            .map(str::trim)
            .filter(|s| matches!(*s, "http" | "https"))
            .unwrap_or("http");
        return format!("{proto}://{}", host.trim_end_matches('/'));
    }

    configured
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .unwrap_or_default()
}

async fn lang_cookie_middleware(req: Request, next: Next) -> Response {
    let explicit_locale = extract_query_lang(req.uri()).and_then(|raw| Locale::parse_tag(&raw));
    let is_extension = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|o| o.starts_with("chrome-extension://") || o.starts_with("moz-extension://"));
    let is_https = req
        .headers()
        .get("X-Forwarded-Proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|p| p.split(',').next().map(str::trim) == Some("https"));

    let mut resp = next.run(req).await;

    if let Some(locale) = explicit_locale {
        if !is_extension {
            let secure = if is_https { "; Secure" } else { "" };
            let cookie = format!(
                "{LANG_COOKIE_NAME}={}; Path=/; Max-Age=31536000; SameSite=Lax{secure}",
                locale.code()
            );
            if let Ok(val) = HeaderValue::from_str(&cookie) {
                resp.headers_mut().append(header::SET_COOKIE, val);
            }
        }
    }

    resp
}

async fn serve_app_css() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/css; charset=utf-8")], APP_CSS)
}

async fn serve_app_js() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
        APP_JS,
    )
}

async fn serve_icon_svg() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "image/svg+xml; charset=utf-8")],
        APP_ICON_SVG,
    )
}

async fn serve_favicon_png() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "image/png")], APP_ICON_32_PNG)
}

async fn serve_icon_180_png() -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "image/png")], APP_ICON_180_PNG)
}

async fn serve_htmx_js() -> impl IntoResponse {
    (
        [(header::CONTENT_TYPE, "application/javascript; charset=utf-8")],
        HTMX_JS,
    )
}

pub struct HtmlTemplate<T>(pub T);

impl<T: Template> IntoResponse for HtmlTemplate<T> {
    fn into_response(self) -> Response {
        match self.0.render() {
            Ok(html) => Html(html).into_response(),
            Err(err) => {
                error!(error = %err, "Askama template rendering error");
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Failed to render page template",
                )
                    .into_response()
            }
        }
    }
}

#[derive(Debug, Error)]
pub enum AppError {
    #[error("bad request: {0}")]
    BadRequest(String),

    #[error("unauthorized: {0}")]
    Unauthorized(String),

    #[error("forbidden: {0}")]
    Forbidden(String),

    #[error("not found: {0}")]
    NotFound(String),

    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),

    #[error("internal error: {0}")]
    Internal(#[from] anyhow::Error),
}

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        match &self {
            Self::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg.clone()).into_response(),
            Self::Unauthorized(msg) => (StatusCode::UNAUTHORIZED, msg.clone()).into_response(),
            Self::Forbidden(msg) => (StatusCode::FORBIDDEN, msg.clone()).into_response(),
            Self::NotFound(msg) => (StatusCode::NOT_FOUND, msg.clone()).into_response(),
            Self::Database(err) => {
                error!(error = %err, "SQLx database error in HTTP handler");
                (StatusCode::INTERNAL_SERVER_ERROR, "Database error").into_response()
            }
            Self::Internal(err) => {
                error!(error = %err, "Internal server error in HTTP handler");
                (StatusCode::INTERNAL_SERVER_ERROR, "Internal server error").into_response()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::HTMX_JS;

    #[test]
    fn embedded_htmx_is_real_bundle() {
        assert!(HTMX_JS.len() > 10_000, "htmx.min.js should not be a stub");
        assert!(HTMX_JS.contains("htmx"));
    }
}
