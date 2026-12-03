mod auth;
mod credentials;
mod i18n;
mod routes;
mod rules;
mod search;
mod state_machine;

use std::env;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use async_nats::jetstream::{self, stream};
use sciuromorpha_common::{
    GarageS3Config, LocalFsStagingStore, STREAM_VAULT_CMD, STREAM_VAULT_EVT, SUBJECT_CMD_WILDCARD,
    SUBJECT_EVT_WILDCARD,
};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::credentials::CredentialCipher;
use crate::search::SearchService;

#[derive(Clone)]
pub struct S3Backend {
    pub client: aws_sdk_s3::Client,
    pub bucket: String,
}

#[derive(Clone, Debug)]
pub struct OidcConfig {
    pub issuer_url: String,
    pub client_id: String,
    pub client_secret: String,
    pub allowed_groups: Vec<String>,
    pub allowed_users: Vec<String>,
}

impl OidcConfig {
    pub fn from_env() -> Option<Self> {
        let issuer_url = env::var("OIDC_ISSUER_URL")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())?;
        let client_id = env::var("OIDC_CLIENT_ID")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())?;
        let client_secret = env::var("OIDC_CLIENT_SECRET")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())?;

        let parse_csv = |key: &str| -> Vec<String> {
            env::var(key)
                .ok()
                .map(|raw| {
                    raw.split(',')
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                        .collect()
                })
                .unwrap_or_default()
        };

        Some(Self {
            issuer_url,
            client_id,
            client_secret,
            allowed_groups: parse_csv("OIDC_ALLOWED_GROUPS"),
            allowed_users: parse_csv("OIDC_ALLOWED_USERS"),
        })
    }
}

#[derive(Clone, Debug)]
pub struct ImmichConfig {
    pub api_url: String,
    pub api_key: String,
    pub public_url: String,
    pub promote_trash: bool,
}

impl ImmichConfig {
    pub fn from_env() -> Option<Self> {
        let api_url = env::var("IMMICH_API_URL")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())?;
        let api_key = env::var("IMMICH_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())?;
        let public_url = env::var("IMMICH_PUBLIC_URL")
            .ok()
            .map(|s| s.trim().trim_end_matches('/').to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| api_url.clone());
        let promote_trash = env::var("IMMICH_PROMOTE_TRASH")
            .map(|v| !matches!(v.trim(), "0" | "false" | "FALSE" | "no" | "NO"))
            .unwrap_or(true);

        Some(Self {
            api_url,
            api_key,
            public_url,
            promote_trash,
        })
    }
}

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub nats: async_nats::Client,
    pub jetstream: jetstream::Context,
    pub search: SearchService,
    pub staging: Arc<LocalFsStagingStore>,
    pub zfs_archive_dir: PathBuf,
    pub s3: Option<S3Backend>,
    pub immich: Option<ImmichConfig>,
    pub dev_owner_mode: bool,
    pub admin_bearer_token: Option<String>,
    pub worker_internal_token: Option<String>,
    pub public_base_url: Option<String>,
    pub oidc: Option<OidcConfig>,
    pub credentials_cipher: Arc<CredentialCipher>,
    pub http_client: reqwest::Client,
    pub search_default_limit: usize,
    pub search_max_limit: usize,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,sciuromorpha_core=debug")),
        )
        .init();

    let database_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;
    let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let meili_url = env::var("MEILI_URL").unwrap_or_else(|_| "http://127.0.0.1:7700".to_string());
    let meili_api_key = env::var("MEILI_API_KEY").ok().filter(|s| !s.is_empty());
    let staging_dir =
        PathBuf::from(env::var("STAGING_DIR").unwrap_or_else(|_| "./data/staging".to_string()));
    let zfs_archive_dir = PathBuf::from(
        env::var("ZFS_ARCHIVE_DIR").unwrap_or_else(|_| "./data/zfs-hot".to_string()),
    );
    let bind_addr =
        env::var("CORE_BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:3000".to_string());
    let dev_owner_mode = env::var("DEV_OWNER_MODE")
        .map(|v| matches!(v.as_str(), "1" | "true" | "TRUE" | "yes"))
        .unwrap_or(false);
    let admin_bearer_token = env::var("ADMIN_BEARER_TOKEN").ok().filter(|s| !s.is_empty());
    let worker_internal_token = env::var("WORKER_INTERNAL_TOKEN")
        .ok()
        .filter(|s| !s.is_empty());
    let public_base_url = env::var("PUBLIC_BASE_URL")
        .ok()
        .map(|s| s.trim().trim_end_matches('/').to_string())
        .filter(|s| !s.is_empty());
    let oidc = OidcConfig::from_env();
    if let Some(ref cfg) = oidc {
        info!(
            issuer = %cfg.issuer_url,
            client_id = %cfg.client_id,
            "OIDC SSO enabled for Owner authentication"
        );
    }
    let credentials_cipher = Arc::new(
        CredentialCipher::from_env(dev_owner_mode)
            .context("failed to initialize credentials master key cipher")?,
    );
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()
        .context("failed to construct outbound HTTP client")?;

    tokio::fs::create_dir_all(&staging_dir)
        .await
        .with_context(|| format!("failed to create STAGING_DIR {:?}", staging_dir))?;
    tokio::fs::create_dir_all(&zfs_archive_dir)
        .await
        .with_context(|| format!("failed to create ZFS_ARCHIVE_DIR {:?}", zfs_archive_dir))?;

    info!("Connecting to PostgreSQL and running migrations...");
    let db = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await
        .context("failed to connect to PostgreSQL")?;

    sqlx::migrate!("../../migrations")
        .run(&db)
        .await
        .context("failed to execute sqlx database migrations")?;
    info!("Database migrations are up to date.");

    info!(%nats_url, "Connecting to NATS and initializing JetStream streams...");
    let nats = async_nats::connect(&nats_url)
        .await
        .with_context(|| format!("failed to connect to NATS at {nats_url}"))?;
    let jetstream = jetstream::new(nats.clone());
    init_jetstream_streams(&jetstream).await?;

    info!(%meili_url, "Initializing Meilisearch vault_items index...");
    let search = SearchService::new(&meili_url, meili_api_key.as_deref())?;
    if let Err(err) = search.configure_index().await {
        warn!(error = %err, "Meilisearch index configuration deferred (verify Meilisearch connectivity)");
    }

    let staging = Arc::new(LocalFsStagingStore::new(staging_dir));
    let s3 = GarageS3Config::from_env().map(|cfg| {
        info!(
            endpoint = %cfg.endpoint,
            bucket = %cfg.bucket,
            region = %cfg.region,
            "Initialized Garage S3 backend for blob streaming"
        );
        let client = cfg.build_client();
        S3Backend {
            client,
            bucket: cfg.bucket,
        }
    });

    let immich = ImmichConfig::from_env();
    if let Some(ref cfg) = immich {
        info!(
            api_url = %cfg.api_url,
            public_url = %cfg.public_url,
            promote_trash = cfg.promote_trash,
            "Initialized Immich federation config"
        );
    }

    let search_max_limit = env::var("SEARCH_MAX_LIMIT")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(100)
        .clamp(1, 500);
    let search_default_limit = env::var("SEARCH_DEFAULT_LIMIT")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(40)
        .clamp(1, search_max_limit);

    let state = AppState {
        db,
        nats,
        jetstream,
        search,
        staging,
        zfs_archive_dir,
        s3,
        immich,
        dev_owner_mode,
        admin_bearer_token,
        worker_internal_token,
        public_base_url,
        oidc,
        credentials_cipher,
        http_client,
        search_default_limit,
        search_max_limit,
    };

    state_machine::spawn_event_loop(state.clone());

    let app = routes::build_router(state);
    let listener = tokio::net::TcpListener::bind(&bind_addr)
        .await
        .with_context(|| format!("failed to bind HTTP server on {bind_addr}"))?;
    info!(%bind_addr, "sciuromorpha-core listening");

    axum::serve(listener, app)
        .await
        .context("axum server terminated unexpectedly")?;

    Ok(())
}

async fn init_jetstream_streams(jetstream: &jetstream::Context) -> anyhow::Result<()> {
    let cmd_cfg = stream::Config {
        name: STREAM_VAULT_CMD.to_string(),
        subjects: vec![SUBJECT_CMD_WILDCARD.to_string()],
        retention: stream::RetentionPolicy::WorkQueue,
        storage: stream::StorageType::File,
        ..Default::default()
    };
    jetstream
        .get_or_create_stream(cmd_cfg)
        .await
        .context("failed to create or get JetStream stream VAULT_CMD")?;

    let evt_cfg = stream::Config {
        name: STREAM_VAULT_EVT.to_string(),
        subjects: vec![SUBJECT_EVT_WILDCARD.to_string()],
        retention: stream::RetentionPolicy::Limits,
        storage: stream::StorageType::File,
        ..Default::default()
    };
    jetstream
        .get_or_create_stream(evt_cfg)
        .await
        .context("failed to create or get JetStream stream VAULT_EVT")?;

    info!("JetStream streams VAULT_CMD (WorkQueue) and VAULT_EVT (Limits) ready.");
    Ok(())
}
