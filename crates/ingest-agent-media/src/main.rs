use std::env;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context};
use async_nats::jetstream::consumer::{pull, AckPolicy};
use async_nats::jetstream::{self, stream, AckKind};
use chrono::{DateTime, NaiveDate, NaiveDateTime, TimeZone, Utc};
use futures::StreamExt;
use sciuromorpha_common::{
    ephemeral_cookie_path, IngestCompletedEvt, IngestFailedEvt, IngestUrlCmd, IngestedAuthor,
    IngestedBlob, LocalFsStagingStore, StagingStore, STREAM_VAULT_CMD, STREAM_VAULT_EVT,
    SUBJECT_CMD_INGEST_URL, SUBJECT_CMD_WILDCARD, SUBJECT_EVT_INGEST_COMPLETED,
    SUBJECT_EVT_INGEST_FAILED, SUBJECT_EVT_WILDCARD,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::process::Command;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

const CONSUMER_NAME: &str = "worker-ingest-agent-media";

const GALLERY_DOMAINS: &[&str] = &[
    "pixiv.net",
    "twitter.com",
    "x.com",
    "danbooru.donmai.us",
    "gelbooru.com",
    "yande.re",
    "artstation.com",
    "deviantart.com",
    "bsky.app",
    "tumblr.com",
    "instagram.com",
];

const JOB_TEMP_FILE_PREFIX: &str = ".sciuromorpha_";

#[derive(Debug, Clone)]
struct CaptureConfig {
    yt_dlp_bin: String,
    yt_dlp_cookies: Option<String>,
    gallery_dl_bin: String,
    gallery_dl_config: Option<String>,
    core_internal_url: String,
    worker_internal_token: Option<String>,
    http_client: reqwest::Client,
}

#[derive(Debug, Default, Clone)]
struct JobCredentials {
    cookies_txt: Option<String>,
    pixiv_refresh_token: Option<String>,
}

#[derive(Debug, Serialize)]
struct ResolveCredentialsRequest<'a> {
    url: &'a str,
}

#[derive(Debug, Deserialize, Default)]
struct ResolveCredentialsResponse {
    #[serde(default)]
    cookies_txt: Option<String>,
    #[serde(default)]
    pixiv_refresh_token: Option<String>,
}

/// RAII guard that guarantees an ephemeral staging cookie file is removed even on error or panic.
struct EphemeralFileGuard(PathBuf);

impl Drop for EphemeralFileGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CaptureBackend {
    YtDlp,
    GalleryDl,
}

#[derive(Debug, Deserialize, Default)]
struct YtDlpInfoJson {
    id: Option<String>,
    title: Option<String>,
    description: Option<String>,
    uploader: Option<String>,
    uploader_id: Option<String>,
    channel: Option<String>,
    channel_id: Option<String>,
    uploader_url: Option<String>,
    channel_url: Option<String>,
    extractor_key: Option<String>,
    extractor: Option<String>,
    timestamp: Option<i64>,
    upload_date: Option<String>,
    duration: Option<f64>,
    #[serde(default)]
    tags: Vec<String>,
    webpage_url: Option<String>,
}

#[derive(Debug)]
struct YtDlpCapturedFiles {
    media: PathBuf,
    info_json: Option<PathBuf>,
    subtitles: Vec<PathBuf>,
}

#[derive(Debug, Default)]
struct ParsedGalleryMeta {
    title: String,
    description: Option<String>,
    source_external_id: Option<String>,
    original_created_at: Option<DateTime<Utc>>,
    tags: Vec<String>,
    category: Option<String>,
    subcategory: Option<String>,
    source_type: String,
    authors: Vec<IngestedAuthor>,
}

fn env_non_empty(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,ingest_agent_media=debug")),
        )
        .init();

    let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let staging_dir =
        PathBuf::from(env::var("STAGING_DIR").unwrap_or_else(|_| "./data/staging".to_string()));
    let http_client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .context("failed to build HTTP client for internal credential resolution")?;

    let capture_cfg = CaptureConfig {
        yt_dlp_bin: env_non_empty("YT_DLP_BIN").unwrap_or_else(|| "yt-dlp".to_string()),
        yt_dlp_cookies: env_non_empty("YT_DLP_COOKIES"),
        gallery_dl_bin: env_non_empty("GALLERY_DL_BIN").unwrap_or_else(|| "gallery-dl".to_string()),
        gallery_dl_config: env_non_empty("GALLERY_DL_CONFIG"),
        core_internal_url: env_non_empty("CORE_INTERNAL_URL")
            .unwrap_or_else(|| "http://127.0.0.1:3000".to_string())
            .trim_end_matches('/')
            .to_string(),
        worker_internal_token: env_non_empty("WORKER_INTERNAL_TOKEN")
            .or_else(|| env_non_empty("ADMIN_BEARER_TOKEN")),
        http_client,
    };

    tokio::fs::create_dir_all(&staging_dir)
        .await
        .with_context(|| format!("failed to create STAGING_DIR {:?}", staging_dir))?;
    let staging = LocalFsStagingStore::new(staging_dir);

    info!(%nats_url, "Connecting ingest-agent-media to NATS...");
    let nats = async_nats::connect(&nats_url)
        .await
        .with_context(|| format!("failed to connect to NATS at {nats_url}"))?;
    let jetstream = jetstream::new(nats);

    ensure_streams(&jetstream).await?;

    let cmd_stream = jetstream
        .get_stream(STREAM_VAULT_CMD)
        .await
        .context("failed to get VAULT_CMD stream")?;

    let consumer = cmd_stream
        .get_or_create_consumer(
            CONSUMER_NAME,
            pull::Config {
                durable_name: Some(CONSUMER_NAME.to_string()),
                filter_subject: SUBJECT_CMD_INGEST_URL.to_string(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_secs(60),
                ..Default::default()
            },
        )
        .await
        .context("failed to create pull consumer for ingest-agent-media")?;

    info!("ingest-agent-media ready; pulling from {SUBJECT_CMD_INGEST_URL}");

    loop {
        let mut batch = match consumer
            .fetch()
            .max_messages(1)
            .expires(Duration::from_secs(15))
            .messages()
            .await
        {
            Ok(b) => b,
            Err(err) => {
                warn!(error = %err, "pull fetch error; retrying in 2s");
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };

        while let Some(msg_res) = batch.next().await {
            let msg = match msg_res {
                Ok(m) => m,
                Err(err) => {
                    warn!(error = %err, "failed reading pulled message");
                    continue;
                }
            };

            let cmd: IngestUrlCmd = match serde_json::from_slice(&msg.payload) {
                Ok(c) => c,
                Err(err) => {
                    error!(error = %err, "malformed IngestUrlCmd JSON; terminating message");
                    let _ = msg.ack_with(AckKind::Term).await;
                    continue;
                }
            };

            let mut heartbeat = tokio::time::interval(Duration::from_secs(20));
            // Consume immediate first tick
            heartbeat.tick().await;

            let work_fut = process_ingest_command(&jetstream, &staging, &capture_cfg, &cmd);
            tokio::pin!(work_fut);

            let outcome = loop {
                tokio::select! {
                    res = &mut work_fut => break res,
                    _ = heartbeat.tick() => {
                        if let Err(err) = msg.ack_with(AckKind::Progress).await {
                            warn!(error = %err, item_id = %cmd.item_id, "failed sending InProgress heartbeat");
                        }
                    }
                }
            };

            match outcome {
                Ok(()) => {
                    if let Err(err) = msg.ack().await {
                        warn!(error = %err, item_id = %cmd.item_id, "failed to ack completed ingest message");
                    }
                }
                Err(err) => {
                    let delivered = msg.info().map(|i| i.delivered as u64).unwrap_or(1);
                    if delivered >= 3 {
                        error!(
                            error = %err,
                            item_id = %cmd.item_id,
                            url = %cmd.url,
                            attempts = delivered,
                            "media ingest permanently failed; terminating message"
                        );
                        let failed_evt = IngestFailedEvt {
                            item_id: cmd.item_id,
                            error: format!("{err:#}"),
                            attempts: delivered,
                        };
                        if let Ok(payload) = serde_json::to_vec(&failed_evt) {
                            if let Ok(ack_fut) = jetstream
                                .publish(SUBJECT_EVT_INGEST_FAILED, payload.into())
                                .await
                            {
                                let _ = ack_fut.await;
                            }
                        }
                        let _ = msg.ack_with(AckKind::Term).await;
                    } else {
                        error!(
                            error = %err,
                            item_id = %cmd.item_id,
                            url = %cmd.url,
                            attempt = delivered,
                            "media ingest failed; scheduling retry"
                        );
                        let _ = msg.ack_with(AckKind::Nak(Some(Duration::from_secs(15)))).await;
                    }
                }
            }
        }
    }
}

fn select_capture_order(url: &str) -> [CaptureBackend; 2] {
    if let Some(host) = extract_url_host(url) {
        if GALLERY_DOMAINS
            .iter()
            .any(|domain| host == *domain || host.ends_with(&format!(".{domain}")))
        {
            return [CaptureBackend::GalleryDl, CaptureBackend::YtDlp];
        }
    }
    [CaptureBackend::YtDlp, CaptureBackend::GalleryDl]
}

fn extract_url_host(url: &str) -> Option<String> {
    let trimmed = url.trim();
    let without_scheme = trimmed
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(trimmed);
    let authority = without_scheme.split(['/', '?', '#']).next()?;
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, rest)| rest)
        .unwrap_or(authority);
    let host = if let Some(rest) = host_port.strip_prefix('[') {
        rest.split(']').next()?
    } else {
        host_port.split(':').next()?
    };
    let normalized = host.trim_end_matches('.').to_ascii_lowercase();
    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

async fn resolve_job_credentials(
    staging: &LocalFsStagingStore,
    cfg: &CaptureConfig,
    cmd: &IngestUrlCmd,
) -> JobCredentials {
    if let Some(cookie_id) = cmd.ephemeral_cookie_id {
        let staging_path = ephemeral_cookie_path(staging.root(), cookie_id);
        let _guard = EphemeralFileGuard(staging_path.clone());
        let cookies_txt = match tokio::fs::read_to_string(&staging_path).await {
            Ok(content) => {
                let trimmed = content.trim().to_string();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed)
                }
            }
            Err(err) => {
                warn!(
                    error = %err,
                    item_id = %cmd.item_id,
                    %cookie_id,
                    "Failed reading ephemeral cookie file from staging; continuing without ephemeral cookies"
                );
                None
            }
        };
        let _ = tokio::fs::remove_file(&staging_path).await;
        return JobCredentials {
            cookies_txt,
            pixiv_refresh_token: None,
        };
    }

    let endpoint = format!("{}/api/internal/credentials/resolve", cfg.core_internal_url);
    let mut req = cfg
        .http_client
        .post(&endpoint)
        .json(&ResolveCredentialsRequest { url: &cmd.url });
    if let Some(ref token) = cfg.worker_internal_token {
        req = req.bearer_auth(token);
    }

    match req.send().await {
        Ok(resp) if resp.status().is_success() => match resp.json::<ResolveCredentialsResponse>().await {
            Ok(resolved) => JobCredentials {
                cookies_txt: resolved.cookies_txt.filter(|s| !s.trim().is_empty()),
                pixiv_refresh_token: resolved
                    .pixiv_refresh_token
                    .filter(|s| !s.trim().is_empty()),
            },
            Err(err) => {
                warn!(
                    error = %err,
                    item_id = %cmd.item_id,
                    "Failed parsing response from internal credential resolver; continuing without hosted credentials"
                );
                JobCredentials::default()
            }
        },
        Ok(resp) => {
            warn!(
                status = %resp.status(),
                item_id = %cmd.item_id,
                "Internal credential resolver returned non-2xx; continuing without hosted credentials"
            );
            JobCredentials::default()
        }
        Err(err) => {
            warn!(
                error = %err,
                item_id = %cmd.item_id,
                %endpoint,
                "Internal credential resolver unreachable; continuing without hosted credentials"
            );
            JobCredentials::default()
        }
    }
}

async fn write_restricted_file(path: &Path, content: &str) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        use tokio::io::AsyncWriteExt;

        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(path)
            .await
            .with_context(|| format!("failed to create restricted temp file {:?}", path))?;
        file.write_all(content.as_bytes()).await?;
        file.flush().await?;
    }

    #[cfg(not(unix))]
    {
        tokio::fs::write(path, content.as_bytes())
            .await
            .with_context(|| format!("failed to write temp file {:?}", path))?;
    }

    Ok(())
}

async fn process_ingest_command(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    cfg: &CaptureConfig,
    cmd: &IngestUrlCmd,
) -> anyhow::Result<()> {
    let job_creds = resolve_job_credentials(staging, cfg, cmd).await;
    let [primary, secondary] = select_capture_order(&cmd.url);
    info!(
        item_id = %cmd.item_id,
        url = %cmd.url,
        primary = ?primary,
        fallback = ?secondary,
        has_job_cookies = job_creds.cookies_txt.is_some(),
        has_pixiv_token = job_creds.pixiv_refresh_token.is_some(),
        "Starting media capture"
    );

    let evt = match run_capture_backend(primary, staging, cfg, cmd, &job_creds).await {
        Ok(evt) => evt,
        Err(primary_err) => {
            warn!(
                error = %primary_err,
                item_id = %cmd.item_id,
                url = %cmd.url,
                primary = ?primary,
                fallback = ?secondary,
                "Primary capture backend failed; falling back to secondary backend"
            );
            run_capture_backend(secondary, staging, cfg, cmd, &job_creds)
                .await
                .map_err(|secondary_err| {
                    anyhow::anyhow!(
                        "both capture backends failed: primary ({primary:?}): {primary_err:#}; fallback ({secondary:?}): {secondary_err:#}"
                    )
                })?
        }
    };

    let payload = serde_json::to_vec(&evt).context("failed to serialize IngestCompletedEvt")?;
    jetstream
        .publish(SUBJECT_EVT_INGEST_COMPLETED, payload.into())
        .await
        .context("failed publishing IngestCompletedEvt")?
        .await
        .context("failed awaiting ack for IngestCompletedEvt")?;

    info!(
        item_id = %cmd.item_id,
        item_type = %evt.item_type,
        blobs = evt.blobs.len(),
        "Published IngestCompletedEvt to {SUBJECT_EVT_INGEST_COMPLETED}"
    );
    Ok(())
}

async fn run_capture_backend(
    backend: CaptureBackend,
    staging: &LocalFsStagingStore,
    cfg: &CaptureConfig,
    cmd: &IngestUrlCmd,
    job_creds: &JobCredentials,
) -> anyhow::Result<IngestCompletedEvt> {
    match backend {
        CaptureBackend::YtDlp => capture_with_yt_dlp(staging, cfg, cmd, job_creds).await,
        CaptureBackend::GalleryDl => capture_with_gallery_dl(staging, cfg, cmd, job_creds).await,
    }
}

async fn capture_with_yt_dlp(
    staging: &LocalFsStagingStore,
    cfg: &CaptureConfig,
    cmd: &IngestUrlCmd,
    job_creds: &JobCredentials,
) -> anyhow::Result<IngestCompletedEvt> {
    let work_dir = tempfile::tempdir().context("failed to create temporary yt-dlp workspace")?;
    let output_template = work_dir.path().join("capture.%(ext)s");
    let output_template_str = output_template
        .to_str()
        .context("non-UTF8 temporary directory path")?;

    let mut command = Command::new(&cfg.yt_dlp_bin);
    command
        .arg("--no-playlist")
        .arg("--write-info-json")
        .arg("--write-subs")
        .arg("--write-auto-subs")
        .arg("--sub-langs")
        .arg("en,zh,ja")
        .arg("--sub-format")
        .arg("vtt/srt/best");

    if let Some(ref cookies_txt) = job_creds.cookies_txt {
        let cookie_file = work_dir.path().join(format!("{JOB_TEMP_FILE_PREFIX}cookies.txt"));
        write_restricted_file(&cookie_file, cookies_txt).await?;
        command.arg("--cookies").arg(&cookie_file);
    } else if let Some(ref cookies_path) = cfg.yt_dlp_cookies {
        command.arg("--cookies").arg(cookies_path);
    }

    let output = command
        .arg("-o")
        .arg(output_template_str)
        .arg("--")
        .arg(&cmd.url)
        .output()
        .await
        .with_context(|| format!("failed to spawn `{}`", cfg.yt_dlp_bin))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("yt-dlp exited with {}: {}", output.status, stderr.trim());
    }

    let captured = locate_captured_files(work_dir.path()).await?;

    let info: YtDlpInfoJson = if let Some(ref json_path) = captured.info_json {
        let bytes = tokio::fs::read(json_path)
            .await
            .context("failed reading yt-dlp .info.json")?;
        serde_json::from_slice(&bytes).context("failed parsing yt-dlp .info.json")?
    } else {
        YtDlpInfoJson::default()
    };

    let staged_media = staging
        .put_file(&captured.media)
        .await
        .context("failed staging captured media file")?;

    let mime_type = mime_guess::from_path(&captured.media)
        .first_or_octet_stream()
        .essence_str()
        .to_string();

    let is_audio_only_source = mime_type.starts_with("audio/");
    let primary_role = if is_audio_only_source {
        "derived_audio"
    } else if mime_type.starts_with("image/") {
        "primary_image"
    } else {
        "primary_video"
    };

    let item_type = if is_audio_only_source {
        "audio"
    } else if mime_type.starts_with("image/") {
        "photo"
    } else {
        "video"
    };

    let mut blobs = vec![IngestedBlob {
        sha256: staged_media.sha256,
        size_bytes: i64::try_from(staged_media.size_bytes).unwrap_or(i64::MAX),
        mime_type,
        role: primary_role.to_string(),
        display_order: 0,
        meta: serde_json::json!({
            "duration_sec": info.duration,
        }),
    }];

    for (idx, sub_path) in captured.subtitles.iter().enumerate() {
        let Some(sub_mime) = subtitle_mime_type(sub_path) else {
            continue;
        };
        let staged_sub = staging
            .put_file(sub_path)
            .await
            .with_context(|| format!("failed staging subtitle file {:?}", sub_path))?;
        let filename = sub_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        let lang = extract_subtitle_lang(filename);
        blobs.push(IngestedBlob {
            sha256: staged_sub.sha256,
            size_bytes: i64::try_from(staged_sub.size_bytes).unwrap_or(i64::MAX),
            mime_type: sub_mime.to_string(),
            role: "subtitle".to_string(),
            display_order: 10 + i32::try_from(idx).unwrap_or(0),
            meta: serde_json::json!({
                "filename": filename,
                "lang": lang,
                "generator": "yt-dlp",
            }),
        });
    }

    if let Some(ref json_path) = captured.info_json {
        let staged_meta = staging
            .put_file(json_path)
            .await
            .context("failed staging raw .info.json")?;
        blobs.push(IngestedBlob {
            sha256: staged_meta.sha256,
            size_bytes: i64::try_from(staged_meta.size_bytes).unwrap_or(i64::MAX),
            mime_type: "application/json".to_string(),
            role: "raw_meta".to_string(),
            display_order: 99,
            meta: serde_json::json!({"generator": "yt-dlp"}),
        });
    }

    let source_type = normalize_platform(
        info.extractor_key
            .as_deref()
            .or(info.extractor.as_deref()),
        &cmd.url,
    );

    let mut authors = Vec::new();
    let handle = info.uploader.clone().or_else(|| info.channel.clone());
    let platform_uid = info
        .uploader_id
        .clone()
        .or_else(|| info.channel_id.clone())
        .or_else(|| handle.clone());

    if let (Some(uid), Some(h)) = (platform_uid, handle) {
        authors.push(IngestedAuthor {
            platform: source_type.clone(),
            platform_uid: uid,
            display_name: Some(h.clone()),
            handle: h,
            profile_url: info.uploader_url.clone().or(info.channel_url.clone()),
            role: "creator".to_string(),
        });
    }

    let original_created_at = parse_original_timestamp(info.timestamp, info.upload_date.as_deref());
    let title = info
        .title
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| cmd.url.clone());

    Ok(IngestCompletedEvt {
        item_id: cmd.item_id,
        item_type: item_type.to_string(),
        title,
        description: info.description,
        extracted_text: None,
        source_type,
        source_url: info.webpage_url.unwrap_or_else(|| cmd.url.clone()),
        source_external_id: info.id,
        original_created_at,
        acl_tags: cmd.acl_tags.clone(),
        extra_meta: serde_json::json!({
            "tags": info.tags,
            "duration_sec": info.duration,
            "extractor": info.extractor_key,
        }),
        authors,
        blobs,
        extract_audio: cmd.extract_audio && !is_audio_only_source,
    })
}

async fn capture_with_gallery_dl(
    staging: &LocalFsStagingStore,
    cfg: &CaptureConfig,
    cmd: &IngestUrlCmd,
    job_creds: &JobCredentials,
) -> anyhow::Result<IngestCompletedEvt> {
    let work_dir =
        tempfile::tempdir().context("failed to create temporary gallery-dl workspace")?;

    let mut command = Command::new(&cfg.gallery_dl_bin);
    command
        .arg("--write-metadata")
        .arg("-D")
        .arg(work_dir.path());

    if let Some(ref config_path) = cfg.gallery_dl_config {
        command.arg("--config").arg(config_path);
    }

    if let Some(ref refresh_token) = job_creds.pixiv_refresh_token {
        let pixiv_cfg_path = work_dir
            .path()
            .join(format!("{JOB_TEMP_FILE_PREFIX}gallery_dl_pixiv.json"));
        let pixiv_cfg_json = serde_json::json!({
            "extractor": {
                "pixiv": {
                    "refresh-token": refresh_token
                }
            }
        });
        let serialized = serde_json::to_string(&pixiv_cfg_json)
            .context("failed serializing temporary gallery-dl Pixiv config")?;
        write_restricted_file(&pixiv_cfg_path, &serialized).await?;
        command.arg("--config").arg(&pixiv_cfg_path);
    }

    if let Some(ref cookies_txt) = job_creds.cookies_txt {
        let cookie_file = work_dir
            .path()
            .join(format!("{JOB_TEMP_FILE_PREFIX}cookies.txt"));
        write_restricted_file(&cookie_file, cookies_txt).await?;
        command.arg("--cookies").arg(&cookie_file);
    } else if let Some(ref cookies_path) = cfg.yt_dlp_cookies {
        command.arg("--cookies").arg(cookies_path);
    }

    let output = command
        .arg("--")
        .arg(&cmd.url)
        .output()
        .await
        .with_context(|| format!("failed to spawn `{}`", cfg.gallery_dl_bin))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let detail = if stderr.trim().is_empty() {
            String::from_utf8_lossy(&output.stdout).trim().to_string()
        } else {
            stderr.trim().to_string()
        };
        bail!("gallery-dl exited with {}: {}", output.status, detail);
    }

    let all_files = collect_files_recursive(work_dir.path()).await?;
    let mut json_files = Vec::new();
    let mut media_files = Vec::new();

    for path in all_files {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if is_temp_artifact(&name) {
            continue;
        }
        if name.ends_with(".json") {
            json_files.push(path);
        } else {
            media_files.push(path);
        }
    }

    if media_files.is_empty() {
        bail!("gallery-dl finished without producing any media files");
    }

    let mut blobs = Vec::with_capacity(media_files.len() + 1);
    let mut image_count: usize = 0;
    let mut video_count: usize = 0;
    let mut audio_count: usize = 0;

    for (idx, media_path) in media_files.iter().enumerate() {
        let staged = staging
            .put_file(media_path)
            .await
            .with_context(|| format!("failed staging gallery-dl media file {:?}", media_path))?;

        let mime_type = mime_guess::from_path(media_path)
            .first_or_octet_stream()
            .essence_str()
            .to_string();

        let role = if mime_type.starts_with("image/") {
            image_count += 1;
            "primary_image"
        } else if mime_type.starts_with("video/") {
            video_count += 1;
            "primary_video"
        } else if mime_type.starts_with("audio/") {
            audio_count += 1;
            "derived_audio"
        } else {
            image_count += 1;
            "primary_image"
        };

        let filename = media_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();

        blobs.push(IngestedBlob {
            sha256: staged.sha256,
            size_bytes: i64::try_from(staged.size_bytes).unwrap_or(i64::MAX),
            mime_type,
            role: role.to_string(),
            display_order: i32::try_from(idx).unwrap_or(i32::MAX),
            meta: serde_json::json!({
                "filename": filename,
                "generator": "gallery-dl",
            }),
        });
    }

    let item_type = if image_count > 1 {
        "image_set"
    } else if video_count > 0 {
        "video"
    } else if image_count == 1 {
        "photo"
    } else if audio_count > 0 {
        "audio"
    } else {
        "photo"
    };

    let parsed_meta = if let Some(first_json) = json_files.first() {
        let bytes = tokio::fs::read(first_json)
            .await
            .with_context(|| format!("failed reading gallery-dl metadata {:?}", first_json))?;
        let parsed_val: Value = serde_json::from_slice(&bytes)
            .with_context(|| format!("failed parsing gallery-dl metadata {:?}", first_json))?;

        let staged_meta = staging
            .put_file(first_json)
            .await
            .with_context(|| format!("failed staging gallery-dl metadata {:?}", first_json))?;
        blobs.push(IngestedBlob {
            sha256: staged_meta.sha256,
            size_bytes: i64::try_from(staged_meta.size_bytes).unwrap_or(i64::MAX),
            mime_type: "application/json".to_string(),
            role: "raw_meta".to_string(),
            display_order: 99,
            meta: serde_json::json!({"generator": "gallery-dl"}),
        });

        parse_gallery_metadata(&parsed_val, &cmd.url)
    } else {
        ParsedGalleryMeta {
            title: cmd.url.clone(),
            source_type: normalize_platform(None, &cmd.url),
            ..Default::default()
        }
    };

    let is_audio_only_source = item_type == "audio";

    Ok(IngestCompletedEvt {
        item_id: cmd.item_id,
        item_type: item_type.to_string(),
        title: parsed_meta.title,
        description: parsed_meta.description,
        extracted_text: None,
        source_type: parsed_meta.source_type,
        source_url: cmd.url.clone(),
        source_external_id: parsed_meta.source_external_id,
        original_created_at: parsed_meta.original_created_at,
        acl_tags: cmd.acl_tags.clone(),
        extra_meta: serde_json::json!({
            "tags": parsed_meta.tags,
            "category": parsed_meta.category,
            "subcategory": parsed_meta.subcategory,
            "generator": "gallery-dl",
            "media_count": media_files.len(),
        }),
        authors: parsed_meta.authors,
        blobs,
        extract_audio: cmd.extract_audio && video_count > 0 && !is_audio_only_source,
    })
}

async fn collect_files_recursive(root: &Path) -> anyhow::Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    let mut stack = vec![root.to_path_buf()];

    while let Some(dir) = stack.pop() {
        let mut entries = tokio::fs::read_dir(&dir)
            .await
            .with_context(|| format!("failed reading directory {:?}", dir))?;
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            let file_type = entry.file_type().await?;
            if file_type.is_dir() {
                stack.push(path);
            } else if file_type.is_file() {
                files.push(path);
            }
        }
    }

    files.sort();
    Ok(files)
}

fn is_temp_artifact(lowercase_name: &str) -> bool {
    lowercase_name.starts_with(JOB_TEMP_FILE_PREFIX)
        || lowercase_name.ends_with(".part")
        || lowercase_name.ends_with(".ytdl")
        || lowercase_name.ends_with(".tmp")
        || lowercase_name.ends_with(".temp")
}

fn subtitle_mime_type(path: &Path) -> Option<&'static str> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    match ext.as_str() {
        "vtt" => Some("text/vtt"),
        "srt" => Some("application/x-subrip"),
        _ => None,
    }
}

fn extract_subtitle_lang(filename: &str) -> Option<String> {
    let parts: Vec<&str> = filename.split('.').collect();
    if parts.len() >= 3 {
        let lang = parts[parts.len() - 2].trim();
        if !lang.is_empty() {
            return Some(lang.to_string());
        }
    }
    None
}

async fn locate_captured_files(dir: &Path) -> anyhow::Result<YtDlpCapturedFiles> {
    let mut entries = tokio::fs::read_dir(dir).await?;
    let mut media_candidate: Option<PathBuf> = None;
    let mut info_json: Option<PathBuf> = None;
    let mut subtitles: Vec<PathBuf> = Vec::new();

    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        if !entry.file_type().await?.is_file() {
            continue;
        }
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default();
        let lower = name.to_ascii_lowercase();
        if is_temp_artifact(&lower) {
            continue;
        }
        if lower.ends_with(".info.json") {
            info_json = Some(path);
        } else if subtitle_mime_type(&path).is_some() {
            subtitles.push(path);
        } else {
            media_candidate = Some(path);
        }
    }

    subtitles.sort();

    let media = media_candidate.context("yt-dlp finished without producing a media file")?;
    Ok(YtDlpCapturedFiles {
        media,
        info_json,
        subtitles,
    })
}

fn parse_gallery_metadata(meta: &Value, fallback_url: &str) -> ParsedGalleryMeta {
    let category = get_non_empty_string(meta, "category");
    let subcategory = get_non_empty_string(meta, "subcategory");
    let source_type = normalize_platform(
        category.as_deref().or(subcategory.as_deref()),
        fallback_url,
    );

    let title = ["title", "content", "description", "caption"]
        .iter()
        .find_map(|key| get_non_empty_string(meta, key))
        .unwrap_or_else(|| fallback_url.to_string());

    let description = ["description", "caption", "content"]
        .iter()
        .find_map(|key| get_non_empty_string(meta, key));

    let source_external_id = ["tweet_id", "id", "illust_id", "post_id"]
        .iter()
        .find_map(|key| meta.get(*key).and_then(value_as_id_string));

    let original_created_at = ["date", "timestamp"]
        .iter()
        .find_map(|key| meta.get(*key).and_then(parse_gallery_date));

    let tags = extract_gallery_tags(meta);
    let authors = extract_gallery_authors(meta, &source_type);

    ParsedGalleryMeta {
        title,
        description,
        source_external_id,
        original_created_at,
        tags,
        category,
        subcategory,
        source_type,
        authors,
    }
}

fn get_non_empty_string(obj: &Value, key: &str) -> Option<String> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
}

fn value_as_id_string(val: &Value) -> Option<String> {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn parse_gallery_date(val: &Value) -> Option<DateTime<Utc>> {
    match val {
        Value::Number(n) => {
            if let Some(secs) = n.as_i64() {
                Utc.timestamp_opt(secs, 0).single()
            } else if let Some(secs_f) = n.as_f64() {
                if secs_f.is_finite() {
                    Utc.timestamp_opt(secs_f as i64, 0).single()
                } else {
                    None
                }
            } else {
                None
            }
        }
        Value::String(raw) => {
            let s = raw.trim();
            if s.is_empty() {
                return None;
            }
            if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
                return Some(dt.with_timezone(&Utc));
            }
            for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"] {
                if let Ok(ndt) = NaiveDateTime::parse_from_str(s, fmt) {
                    return Some(Utc.from_utc_datetime(&ndt));
                }
            }
            if let Ok(secs) = s.parse::<i64>() {
                return Utc.timestamp_opt(secs, 0).single();
            }
            None
        }
        _ => None,
    }
}

fn extract_gallery_tags(meta: &Value) -> Vec<String> {
    let mut out = Vec::new();
    for key in ["tags", "hashtags"] {
        let Some(val) = meta.get(key) else {
            continue;
        };
        if let Some(arr) = val.as_array() {
            for item in arr {
                let maybe_tag = match item {
                    Value::String(s) => Some(s.trim().to_string()),
                    Value::Object(_) => get_non_empty_string(item, "name"),
                    _ => None,
                };
                if let Some(tag) = maybe_tag.filter(|t| !t.is_empty()) {
                    if !out.contains(&tag) {
                        out.push(tag);
                    }
                }
            }
        }
    }
    out
}

fn extract_gallery_authors(meta: &Value, platform: &str) -> Vec<IngestedAuthor> {
    for key in ["author", "user", "uploader", "artist"] {
        let Some(val) = meta.get(key) else {
            continue;
        };
        match val {
            Value::Object(_) => {
                let handle = ["account", "username", "name", "nick"]
                    .iter()
                    .find_map(|k| get_non_empty_string(val, k));
                let display_name = ["nick", "display_name", "name"]
                    .iter()
                    .find_map(|k| get_non_empty_string(val, k))
                    .or_else(|| handle.clone());
                let platform_uid = val
                    .get("id")
                    .and_then(value_as_id_string)
                    .or_else(|| handle.clone());
                let profile_url = ["profile_url", "url"]
                    .iter()
                    .find_map(|k| get_non_empty_string(val, k));

                if let (Some(uid), Some(h)) = (platform_uid, handle) {
                    return vec![IngestedAuthor {
                        platform: platform.to_string(),
                        platform_uid: uid,
                        handle: h,
                        display_name,
                        profile_url,
                        role: "creator".to_string(),
                    }];
                }
            }
            Value::String(s) => {
                let trimmed = s.trim();
                if !trimmed.is_empty() {
                    return vec![IngestedAuthor {
                        platform: platform.to_string(),
                        platform_uid: trimmed.to_string(),
                        handle: trimmed.to_string(),
                        display_name: Some(trimmed.to_string()),
                        profile_url: None,
                        role: "creator".to_string(),
                    }];
                }
            }
            Value::Array(arr) => {
                let mut authors = Vec::new();
                for item in arr {
                    if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                        authors.push(IngestedAuthor {
                            platform: platform.to_string(),
                            platform_uid: s.to_string(),
                            handle: s.to_string(),
                            display_name: Some(s.to_string()),
                            profile_url: None,
                            role: "creator".to_string(),
                        });
                    }
                }
                if !authors.is_empty() {
                    return authors;
                }
            }
            _ => {}
        }
    }
    Vec::new()
}

fn normalize_platform(extractor: Option<&str>, url: &str) -> String {
    let raw = extractor.unwrap_or_default().to_ascii_lowercase();
    if raw.contains("bilibili") || url.contains("bilibili.com") || url.contains("b23.tv") {
        "bilibili".to_string()
    } else if raw.contains("youtube") || url.contains("youtube.com") || url.contains("youtu.be") {
        "youtube".to_string()
    } else if raw.contains("twitter") || url.contains("twitter.com") || url.contains("x.com") {
        "twitter".to_string()
    } else if raw.contains("pixiv") || url.contains("pixiv.net") {
        "pixiv".to_string()
    } else if raw.contains("danbooru") || url.contains("danbooru.donmai.us") {
        "danbooru".to_string()
    } else if raw.contains("gelbooru") || url.contains("gelbooru.com") {
        "gelbooru".to_string()
    } else if raw.contains("yandere") || url.contains("yande.re") {
        "yandere".to_string()
    } else if raw.contains("artstation") || url.contains("artstation.com") {
        "artstation".to_string()
    } else if raw.contains("deviantart") || url.contains("deviantart.com") {
        "deviantart".to_string()
    } else if raw.contains("bluesky") || raw.contains("bsky") || url.contains("bsky.app") {
        "bluesky".to_string()
    } else if raw.contains("tumblr") || url.contains("tumblr.com") {
        "tumblr".to_string()
    } else if raw.contains("instagram") || url.contains("instagram.com") {
        "instagram".to_string()
    } else if !raw.is_empty() {
        raw
    } else {
        "manual".to_string()
    }
}

fn parse_original_timestamp(ts: Option<i64>, upload_date: Option<&str>) -> Option<DateTime<Utc>> {
    if let Some(secs) = ts {
        if let Some(dt) = Utc.timestamp_opt(secs, 0).single() {
            return Some(dt);
        }
    }
    if let Some(ymd) = upload_date {
        if let Ok(date) = NaiveDate::parse_from_str(ymd, "%Y%m%d") {
            if let Some(naive_dt) = date.and_hms_opt(0, 0, 0) {
                return Some(Utc.from_utc_datetime(&naive_dt));
            }
        }
    }
    None
}

async fn ensure_streams(jetstream: &jetstream::Context) -> anyhow::Result<()> {
    jetstream
        .get_or_create_stream(stream::Config {
            name: STREAM_VAULT_CMD.to_string(),
            subjects: vec![SUBJECT_CMD_WILDCARD.to_string()],
            retention: stream::RetentionPolicy::WorkQueue,
            storage: stream::StorageType::File,
            ..Default::default()
        })
        .await?;

    jetstream
        .get_or_create_stream(stream::Config {
            name: STREAM_VAULT_EVT.to_string(),
            subjects: vec![SUBJECT_EVT_WILDCARD.to_string()],
            retention: stream::RetentionPolicy::Limits,
            storage: stream::StorageType::File,
            ..Default::default()
        })
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_select_capture_order() {
        assert_eq!(
            select_capture_order("https://www.pixiv.net/artworks/12345678"),
            [CaptureBackend::GalleryDl, CaptureBackend::YtDlp]
        );
        assert_eq!(
            select_capture_order("https://twitter.com/artist/status/1234567890"),
            [CaptureBackend::GalleryDl, CaptureBackend::YtDlp]
        );
        assert_eq!(
            select_capture_order("https://x.com/artist/status/1234567890"),
            [CaptureBackend::GalleryDl, CaptureBackend::YtDlp]
        );
        assert_eq!(
            select_capture_order("https://danbooru.donmai.us/posts/9999"),
            [CaptureBackend::GalleryDl, CaptureBackend::YtDlp]
        );
        assert_eq!(
            select_capture_order("https://bsky.app/profile/handle.bsky.social/post/abc"),
            [CaptureBackend::GalleryDl, CaptureBackend::YtDlp]
        );
        assert_eq!(
            select_capture_order("https://www.youtube.com/watch?v=dQw4w9WgXcQ"),
            [CaptureBackend::YtDlp, CaptureBackend::GalleryDl]
        );
        assert_eq!(
            select_capture_order("https://youtu.be/dQw4w9WgXcQ"),
            [CaptureBackend::YtDlp, CaptureBackend::GalleryDl]
        );
        assert_eq!(
            select_capture_order("https://www.bilibili.com/video/BV1xx411c7mD"),
            [CaptureBackend::YtDlp, CaptureBackend::GalleryDl]
        );
        assert_eq!(
            select_capture_order("https://b23.tv/abc123"),
            [CaptureBackend::YtDlp, CaptureBackend::GalleryDl]
        );
        // Ensure suffix domain check does not false-match unrelated hosts like box.com
        assert_eq!(
            select_capture_order("https://box.com/file/123"),
            [CaptureBackend::YtDlp, CaptureBackend::GalleryDl]
        );
    }

    #[test]
    fn test_parse_gallery_metadata_pixiv() -> anyhow::Result<()> {
        let payload = json!({
            "category": "pixiv",
            "subcategory": "work",
            "id": 11223344,
            "title": "Sunset Over Harbor",
            "caption": "Painted in Clip Studio Paint",
            "date": "2024-06-15 12:30:45",
            "tags": [
                {"name": "風景", "translated_name": "scenery"},
                {"name": "sunset"}
            ],
            "user": {
                "id": 98765,
                "name": "Harbor Artist",
                "account": "harbor_art"
            }
        });

        let parsed =
            parse_gallery_metadata(&payload, "https://www.pixiv.net/artworks/11223344");
        assert_eq!(parsed.title, "Sunset Over Harbor");
        assert_eq!(
            parsed.description.as_deref(),
            Some("Painted in Clip Studio Paint")
        );
        assert_eq!(parsed.source_external_id.as_deref(), Some("11223344"));
        assert_eq!(parsed.source_type, "pixiv");
        assert_eq!(parsed.tags, vec!["風景", "sunset"]);
        let expected_dt = Utc
            .with_ymd_and_hms(2024, 6, 15, 12, 30, 45)
            .single()
            .context("valid test datetime")?;
        assert_eq!(parsed.original_created_at, Some(expected_dt));
        assert_eq!(parsed.authors.len(), 1);
        assert_eq!(parsed.authors[0].platform, "pixiv");
        assert_eq!(parsed.authors[0].platform_uid, "98765");
        assert_eq!(parsed.authors[0].handle, "harbor_art");
        assert_eq!(
            parsed.authors[0].display_name.as_deref(),
            Some("Harbor Artist")
        );
        Ok(())
    }

    #[test]
    fn test_parse_gallery_metadata_twitter() -> anyhow::Result<()> {
        let payload = json!({
            "category": "twitter",
            "subcategory": "tweet",
            "tweet_id": 1800000000000000001_u64,
            "content": "New illustration batch! #art #sketch",
            "date": "2024-08-01T09:15:00Z",
            "hashtags": ["art", "sketch"],
            "author": {
                "id": 424242,
                "name": "sketcher_dev",
                "nick": "Sketcher"
            }
        });

        let parsed =
            parse_gallery_metadata(&payload, "https://x.com/sketcher_dev/status/1800000000000000001");
        assert_eq!(parsed.title, "New illustration batch! #art #sketch");
        assert_eq!(
            parsed.description.as_deref(),
            Some("New illustration batch! #art #sketch")
        );
        assert_eq!(
            parsed.source_external_id.as_deref(),
            Some("1800000000000000001")
        );
        assert_eq!(parsed.source_type, "twitter");
        assert_eq!(parsed.tags, vec!["art", "sketch"]);
        let expected_dt = Utc
            .with_ymd_and_hms(2024, 8, 1, 9, 15, 0)
            .single()
            .context("valid test datetime")?;
        assert_eq!(parsed.original_created_at, Some(expected_dt));
        assert_eq!(parsed.authors.len(), 1);
        assert_eq!(parsed.authors[0].platform, "twitter");
        assert_eq!(parsed.authors[0].platform_uid, "424242");
        assert_eq!(parsed.authors[0].handle, "sketcher_dev");
        assert_eq!(parsed.authors[0].display_name.as_deref(), Some("Sketcher"));
        Ok(())
    }

    #[test]
    fn test_parse_gallery_date() -> anyhow::Result<()> {
        let expected = Utc
            .with_ymd_and_hms(2024, 1, 2, 3, 4, 5)
            .single()
            .context("valid test datetime")?;

        assert_eq!(
            parse_gallery_date(&json!("2024-01-02T03:04:05Z")),
            Some(expected)
        );
        assert_eq!(
            parse_gallery_date(&json!("2024-01-02 03:04:05")),
            Some(expected)
        );
        assert_eq!(
            parse_gallery_date(&json!(expected.timestamp())),
            Some(expected)
        );
        assert_eq!(parse_gallery_date(&json!("not-a-date")), None);
        assert_eq!(parse_gallery_date(&json!(null)), None);
        Ok(())
    }

    #[tokio::test]
    async fn test_subtitle_detection_and_locate_captured_files() -> anyhow::Result<()> {
        assert_eq!(
            subtitle_mime_type(Path::new("capture.en.vtt")),
            Some("text/vtt")
        );
        assert_eq!(
            subtitle_mime_type(Path::new("capture.zh.SRT")),
            Some("application/x-subrip")
        );
        assert_eq!(subtitle_mime_type(Path::new("capture.mp4")), None);
        assert_eq!(subtitle_mime_type(Path::new("capture.info.json")), None);
        assert_eq!(
            extract_subtitle_lang("capture.en.vtt").as_deref(),
            Some("en")
        );
        assert_eq!(extract_subtitle_lang("sub.srt"), None);

        let dir = tempfile::tempdir()?;
        tokio::fs::write(dir.path().join("capture.mp4"), b"video").await?;
        tokio::fs::write(dir.path().join("capture.info.json"), b"{}").await?;
        tokio::fs::write(dir.path().join("capture.en.vtt"), b"WEBVTT").await?;
        tokio::fs::write(dir.path().join("capture.ja.srt"), b"1\n00:00:00,000 --> 00:00:01,000\nHi")
            .await?;
        tokio::fs::write(dir.path().join("capture.mp4.part"), b"partial").await?;

        let located = locate_captured_files(dir.path()).await?;
        assert_eq!(
            located.media.file_name().and_then(|n| n.to_str()),
            Some("capture.mp4")
        );
        assert_eq!(
            located
                .info_json
                .as_ref()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str()),
            Some("capture.info.json")
        );
        let sub_names: Vec<&str> = located
            .subtitles
            .iter()
            .filter_map(|p| p.file_name().and_then(|n| n.to_str()))
            .collect();
        assert_eq!(sub_names, vec!["capture.en.vtt", "capture.ja.srt"]);
        Ok(())
    }
}
