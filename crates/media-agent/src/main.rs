mod pdq;

use std::env;
use std::ffi::OsString;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context};
use async_nats::jetstream::consumer::{pull, AckPolicy};
use async_nats::jetstream::{self, stream, AckKind};
use futures::StreamExt;
use sciuromorpha_common::{
    DerivativeReadyEvt, ExtractAudioCmd, ExtractSubtitleCmd, ItemMetaPatchEvt, LocalFsStagingStore,
    PhashCmd, StagingStore, ThumbnailCmd, STREAM_VAULT_CMD, STREAM_VAULT_EVT,
    SUBJECT_CMD_MEDIA_EXTRACT_AUDIO, SUBJECT_CMD_MEDIA_EXTRACT_SUBTITLE, SUBJECT_CMD_MEDIA_PHASH,
    SUBJECT_CMD_MEDIA_THUMBNAIL, SUBJECT_CMD_WILDCARD, SUBJECT_EVT_ITEM_META_PATCH,
    SUBJECT_EVT_MEDIA_DERIVATIVE_READY, SUBJECT_EVT_WILDCARD,
};
use serde::de::DeserializeOwned;
use serde::Deserialize;
use tokio::process::Command;
use tracing::{debug, error, info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const CONSUMER_AUDIO: &str = "worker-media-agent-audio";
const CONSUMER_THUMBNAIL: &str = "worker-media-agent-thumbnail";
const CONSUMER_SUBTITLE: &str = "worker-media-agent-subtitle";
const CONSUMER_PHASH: &str = "media-phash-workers";

const THUMB_MIN_WIDTH: u32 = 64;
const THUMB_MAX_WIDTH: u32 = 2048;

struct PhashConfig {
    zfs_archive_dir: Option<PathBuf>,
    immich_api_url: Option<String>,
    immich_api_key: Option<String>,
    http_client: reqwest::Client,
}

fn optional_env(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,media_agent=debug")),
        )
        .init();

    let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    let staging_dir =
        PathBuf::from(env::var("STAGING_DIR").unwrap_or_else(|_| "./data/staging".to_string()));
    let ffmpeg_bin = env::var("FFMPEG_BIN").unwrap_or_else(|_| "ffmpeg".to_string());
    let ffprobe_bin = env::var("FFPROBE_BIN").unwrap_or_else(|_| "ffprobe".to_string());
    let phash_cfg = PhashConfig {
        zfs_archive_dir: optional_env("ZFS_ARCHIVE_DIR").map(PathBuf::from),
        immich_api_url: optional_env("IMMICH_API_URL"),
        immich_api_key: optional_env("IMMICH_API_KEY"),
        http_client: reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .context("failed to build HTTP client for media-agent")?,
    };

    tokio::fs::create_dir_all(&staging_dir)
        .await
        .with_context(|| format!("failed to create STAGING_DIR {:?}", staging_dir))?;
    let staging = LocalFsStagingStore::new(staging_dir);

    info!(%nats_url, "Connecting media-agent to NATS...");
    let nats = async_nats::connect(&nats_url)
        .await
        .with_context(|| format!("failed to connect to NATS at {nats_url}"))?;
    let jetstream = jetstream::new(nats);

    ensure_streams(&jetstream).await?;

    let cmd_stream = jetstream
        .get_stream(STREAM_VAULT_CMD)
        .await
        .context("failed to get VAULT_CMD stream")?;

    let js_ref = &jetstream;
    let staging_ref = &staging;
    let ffmpeg_ref = ffmpeg_bin.as_str();
    let ffprobe_ref = ffprobe_bin.as_str();
    let phash_cfg_ref = &phash_cfg;

    let audio_loop = run_consumer_loop(
        &cmd_stream,
        CONSUMER_AUDIO,
        SUBJECT_CMD_MEDIA_EXTRACT_AUDIO,
        "ExtractAudioCmd",
        |c: &ExtractAudioCmd| c.item_id,
        |cmd| async move { process_extract_audio(js_ref, staging_ref, ffmpeg_ref, &cmd).await },
    );

    let thumb_loop = run_consumer_loop(
        &cmd_stream,
        CONSUMER_THUMBNAIL,
        SUBJECT_CMD_MEDIA_THUMBNAIL,
        "ThumbnailCmd",
        |c: &ThumbnailCmd| c.item_id,
        |cmd| async move { process_thumbnail(js_ref, staging_ref, ffmpeg_ref, &cmd).await },
    );

    let subtitle_loop = run_consumer_loop(
        &cmd_stream,
        CONSUMER_SUBTITLE,
        SUBJECT_CMD_MEDIA_EXTRACT_SUBTITLE,
        "ExtractSubtitleCmd",
        |c: &ExtractSubtitleCmd| c.item_id,
        |cmd| async move {
            process_extract_subtitle(js_ref, staging_ref, ffmpeg_ref, ffprobe_ref, &cmd).await
        },
    );

    let phash_loop = run_consumer_loop(
        &cmd_stream,
        CONSUMER_PHASH,
        SUBJECT_CMD_MEDIA_PHASH,
        "PhashCmd",
        |c: &PhashCmd| c.item_id,
        |cmd| async move {
            process_phash(js_ref, staging_ref, ffmpeg_ref, phash_cfg_ref, &cmd).await
        },
    );

    tokio::try_join!(audio_loop, thumb_loop, subtitle_loop, phash_loop)?;
    Ok(())
}

async fn run_consumer_loop<T, F, Fut>(
    cmd_stream: &jetstream::stream::Stream,
    consumer_name: &str,
    filter_subject: &str,
    cmd_label: &str,
    get_item_id: fn(&T) -> Uuid,
    handler: F,
) -> anyhow::Result<()>
where
    T: DeserializeOwned,
    F: Fn(T) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    let consumer = cmd_stream
        .get_or_create_consumer(
            consumer_name,
            pull::Config {
                durable_name: Some(consumer_name.to_string()),
                filter_subject: filter_subject.to_string(),
                ack_policy: AckPolicy::Explicit,
                ack_wait: Duration::from_secs(60),
                ..Default::default()
            },
        )
        .await
        .with_context(|| format!("failed to create pull consumer `{consumer_name}`"))?;

    info!(
        consumer = %consumer_name,
        subject = %filter_subject,
        "media-agent consumer ready"
    );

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
                warn!(error = %err, consumer = %consumer_name, "pull fetch error; retrying in 2s");
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };

        while let Some(msg_res) = batch.next().await {
            let msg = match msg_res {
                Ok(m) => m,
                Err(err) => {
                    warn!(error = %err, consumer = %consumer_name, "failed reading pulled message");
                    continue;
                }
            };

            let cmd: T = match serde_json::from_slice(&msg.payload) {
                Ok(c) => c,
                Err(err) => {
                    error!(
                        error = %err,
                        consumer = %consumer_name,
                        cmd = %cmd_label,
                        "malformed command JSON; terminating message"
                    );
                    let _ = msg.ack_with(AckKind::Term).await;
                    continue;
                }
            };

            let item_id = get_item_id(&cmd);
            let mut heartbeat = tokio::time::interval(Duration::from_secs(20));
            heartbeat.tick().await;

            let work_fut = handler(cmd);
            tokio::pin!(work_fut);

            let outcome = loop {
                tokio::select! {
                    res = &mut work_fut => break res,
                    _ = heartbeat.tick() => {
                        if let Err(err) = msg.ack_with(AckKind::Progress).await {
                            warn!(
                                error = %err,
                                consumer = %consumer_name,
                                %item_id,
                                "failed sending InProgress heartbeat"
                            );
                        }
                    }
                }
            };

            match outcome {
                Ok(()) => {
                    if let Err(err) = msg.ack().await {
                        warn!(
                            error = %err,
                            consumer = %consumer_name,
                            cmd = %cmd_label,
                            %item_id,
                            "failed to ack message"
                        );
                    }
                }
                Err(err) => {
                    error!(
                        error = %err,
                        consumer = %consumer_name,
                        cmd = %cmd_label,
                        %item_id,
                        "command processing failed; naking for 15s"
                    );
                    let _ = msg
                        .ack_with(AckKind::Nak(Some(Duration::from_secs(15))))
                        .await;
                }
            }
        }
    }
}

async fn resolve_staged_file(
    staging: &LocalFsStagingStore,
    sha256: &str,
) -> anyhow::Result<PathBuf> {
    let source_path = staging
        .local_path(sha256)
        .context("invalid source_blob_sha256")?
        .context("LocalFsStagingStore must provide local file path")?;

    if !tokio::fs::try_exists(&source_path).await? {
        bail!("source blob {sha256} does not exist in staging store");
    }

    Ok(source_path)
}

async fn process_extract_audio(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    ffmpeg_bin: &str,
    cmd: &ExtractAudioCmd,
) -> anyhow::Result<()> {
    let source_path = resolve_staged_file(staging, &cmd.source_blob_sha256).await?;

    let work_dir = tempfile::tempdir().context("failed to create temporary ffmpeg workspace")?;
    let out_mp3 = work_dir.path().join("derived.mp3");

    let bitrate_arg = format!("{}k", cmd.bitrate_kbps.clamp(64, 320));

    let mut command = Command::new(ffmpeg_bin);
    command
        .arg("-y")
        .arg("-nostdin")
        .arg("-i")
        .arg(&source_path)
        .arg("-vn")
        .arg("-acodec")
        .arg("libmp3lame")
        .arg("-b:a")
        .arg(&bitrate_arg)
        .arg("-id3v2_version")
        .arg("3");

    if let Some(ref title) = cmd.id3_title {
        command.arg("-metadata").arg(format!("title={title}"));
    }
    if let Some(ref artist) = cmd.id3_artist {
        command.arg("-metadata").arg(format!("artist={artist}"));
    }

    command.arg(&out_mp3);

    info!(
        item_id = %cmd.item_id,
        source_sha256 = %cmd.source_blob_sha256,
        bitrate = %bitrate_arg,
        "Running ffmpeg MP3 extraction"
    );

    let output = command
        .output()
        .await
        .with_context(|| format!("failed to spawn `{ffmpeg_bin}`"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("ffmpeg exited with {}: {}", output.status, stderr.trim());
    }

    let staged = staging
        .put_file(&out_mp3)
        .await
        .context("failed writing derived MP3 into staging store")?;

    let evt = DerivativeReadyEvt {
        item_id: cmd.item_id,
        derived_from_sha256: cmd.source_blob_sha256.clone(),
        blob_sha256: staged.sha256.clone(),
        size_bytes: i64::try_from(staged.size_bytes).unwrap_or(i64::MAX),
        mime_type: "audio/mpeg".to_string(),
        role: "derived_audio".to_string(),
        extracted_text: None,
        meta: serde_json::json!({
            "codec": "mp3",
            "bitrate_kbps": cmd.bitrate_kbps,
            "id3_title": cmd.id3_title,
            "id3_artist": cmd.id3_artist,
        }),
    };

    let payload = serde_json::to_vec(&evt).context("failed serializing DerivativeReadyEvt")?;
    jetstream
        .publish(SUBJECT_EVT_MEDIA_DERIVATIVE_READY, payload.into())
        .await
        .context("failed publishing DerivativeReadyEvt")?
        .await
        .context("failed awaiting ack for DerivativeReadyEvt")?;

    info!(
        item_id = %cmd.item_id,
        derived_sha256 = %staged.sha256,
        "Published DerivativeReadyEvt to {SUBJECT_EVT_MEDIA_DERIVATIVE_READY}"
    );
    Ok(())
}

fn clamp_thumbnail_width(max_width: u32) -> u32 {
    max_width.clamp(THUMB_MIN_WIDTH, THUMB_MAX_WIDTH)
}

fn is_image_mime(mime: Option<&str>) -> bool {
    mime.is_some_and(|m| m.trim().to_ascii_lowercase().starts_with("image/"))
}

fn thumbnail_scale_filter(max_width: u32, is_image: bool) -> String {
    let max_w = clamp_thumbnail_width(max_width);
    if is_image {
        format!("scale='min({max_w},iw)':-1")
    } else {
        format!("scale='min({max_w},iw)':-2")
    }
}

fn build_thumbnail_ffmpeg_args(
    source_path: &Path,
    out_path: &Path,
    max_width: u32,
    is_image: bool,
    seek_to_1s: bool,
) -> Vec<OsString> {
    let vf = thumbnail_scale_filter(max_width, is_image);
    let mut args: Vec<OsString> = Vec::with_capacity(16);
    args.push(OsString::from("-y"));
    args.push(OsString::from("-nostdin"));
    if seek_to_1s && !is_image {
        args.push(OsString::from("-ss"));
        args.push(OsString::from("00:00:01"));
    }
    args.push(OsString::from("-i"));
    args.push(source_path.as_os_str().to_os_string());
    args.push(OsString::from("-frames:v"));
    args.push(OsString::from("1"));
    args.push(OsString::from("-vf"));
    args.push(OsString::from(vf));
    args.push(OsString::from("-c:v"));
    args.push(OsString::from("libwebp"));
    args.push(OsString::from("-quality"));
    args.push(OsString::from("82"));
    args.push(out_path.as_os_str().to_os_string());
    args
}

async fn is_non_empty_file(path: &Path) -> bool {
    tokio::fs::metadata(path)
        .await
        .map(|meta| meta.len() > 0)
        .unwrap_or(false)
}

async fn process_thumbnail(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    ffmpeg_bin: &str,
    cmd: &ThumbnailCmd,
) -> anyhow::Result<()> {
    let source_path = resolve_staged_file(staging, &cmd.source_blob_sha256).await?;
    let max_w = clamp_thumbnail_width(cmd.max_width);
    let is_image = is_image_mime(cmd.source_mime_type.as_deref());

    let work_dir = tempfile::tempdir().context("failed to create temporary ffmpeg workspace")?;
    let out_webp = work_dir.path().join("thumb.webp");

    info!(
        item_id = %cmd.item_id,
        source_sha256 = %cmd.source_blob_sha256,
        max_width = max_w,
        is_image,
        "Running ffmpeg WebP thumbnail generation"
    );

    let first_args =
        build_thumbnail_ffmpeg_args(&source_path, &out_webp, max_w, is_image, !is_image);
    let mut output = Command::new(ffmpeg_bin)
        .args(&first_args)
        .output()
        .await
        .with_context(|| format!("failed to spawn `{ffmpeg_bin}`"))?;

    let mut produced = output.status.success() && is_non_empty_file(&out_webp).await;

    if !produced && !is_image {
        debug!(
            item_id = %cmd.item_id,
            source_sha256 = %cmd.source_blob_sha256,
            "Video thumbnail at 00:00:01 failed or produced empty file; retrying without -ss"
        );
        let _ = tokio::fs::remove_file(&out_webp).await;
        let retry_args = build_thumbnail_ffmpeg_args(&source_path, &out_webp, max_w, false, false);
        output = Command::new(ffmpeg_bin)
            .args(&retry_args)
            .output()
            .await
            .with_context(|| format!("failed to spawn `{ffmpeg_bin}` for thumbnail retry"))?;
        produced = output.status.success() && is_non_empty_file(&out_webp).await;
    }

    if !produced {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "ffmpeg thumbnail generation failed (status {}): {}",
            output.status,
            stderr.trim()
        );
    }

    let staged = staging
        .put_file(&out_webp)
        .await
        .context("failed writing derived WebP thumbnail into staging store")?;

    let evt = DerivativeReadyEvt {
        item_id: cmd.item_id,
        derived_from_sha256: cmd.source_blob_sha256.clone(),
        blob_sha256: staged.sha256.clone(),
        size_bytes: i64::try_from(staged.size_bytes).unwrap_or(i64::MAX),
        mime_type: "image/webp".to_string(),
        role: "derived_thumbnail".to_string(),
        extracted_text: None,
        meta: serde_json::json!({
            "format": "webp",
            "max_width": max_w,
        }),
    };

    let payload = serde_json::to_vec(&evt).context("failed serializing DerivativeReadyEvt")?;
    jetstream
        .publish(SUBJECT_EVT_MEDIA_DERIVATIVE_READY, payload.into())
        .await
        .context("failed publishing DerivativeReadyEvt")?
        .await
        .context("failed awaiting ack for DerivativeReadyEvt")?;

    info!(
        item_id = %cmd.item_id,
        derived_sha256 = %staged.sha256,
        "Published thumbnail DerivativeReadyEvt to {SUBJECT_EVT_MEDIA_DERIVATIVE_READY}"
    );
    Ok(())
}

#[derive(Debug, Deserialize)]
struct FfprobeStreamsOutput {
    #[serde(default)]
    streams: Vec<FfprobeStream>,
}

#[derive(Debug, Deserialize)]
struct FfprobeStream {
    #[allow(dead_code)]
    index: Option<u32>,
    codec_name: Option<String>,
}

fn is_direct_subtitle_mime(mime: Option<&str>) -> bool {
    let Some(raw) = mime else {
        return false;
    };
    let essence = raw
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    matches!(
        essence.as_str(),
        "text/vtt" | "application/x-subrip" | "text/srt" | "text/plain"
    )
}

fn is_image_subtitle_codec(codec_name: &str) -> bool {
    matches!(
        codec_name.trim().to_ascii_lowercase().as_str(),
        "hdmv_pgs_subtitle"
            | "dvd_subtitle"
            | "dvb_subtitle"
            | "xsub"
            | "pgssub"
            | "vobsub"
            | "dvbsub"
            | "dvdsub"
    )
}

fn find_text_subtitle_stream_index(streams: &[FfprobeStream]) -> Option<usize> {
    streams.iter().position(|s| {
        s.codec_name
            .as_deref()
            .is_none_or(|codec| !is_image_subtitle_codec(codec))
    })
}

async fn process_extract_subtitle(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    ffmpeg_bin: &str,
    ffprobe_bin: &str,
    cmd: &ExtractSubtitleCmd,
) -> anyhow::Result<()> {
    let source_path = resolve_staged_file(staging, &cmd.source_blob_sha256).await?;

    let cleaned = if is_direct_subtitle_mime(cmd.source_mime_type.as_deref()) {
        info!(
            item_id = %cmd.item_id,
            source_sha256 = %cmd.source_blob_sha256,
            mime = ?cmd.source_mime_type,
            "Reading direct subtitle blob from staging store"
        );
        let bytes = tokio::fs::read(&source_path)
            .await
            .with_context(|| format!("failed to read subtitle file {:?}", source_path))?;
        let raw = String::from_utf8_lossy(&bytes);
        clean_subtitle_text(&raw)
    } else {
        info!(
            item_id = %cmd.item_id,
            source_sha256 = %cmd.source_blob_sha256,
            "Probing video for embedded subtitle streams"
        );
        let probe_output = Command::new(ffprobe_bin)
            .arg("-v")
            .arg("error")
            .arg("-select_streams")
            .arg("s")
            .arg("-show_entries")
            .arg("stream=index,codec_name")
            .arg("-of")
            .arg("json")
            .arg(&source_path)
            .output()
            .await
            .with_context(|| format!("failed to spawn `{ffprobe_bin}`"))?;

        if !probe_output.status.success() {
            let stderr = String::from_utf8_lossy(&probe_output.stderr);
            bail!(
                "ffprobe exited with {}: {}",
                probe_output.status,
                stderr.trim()
            );
        }

        let probe: FfprobeStreamsOutput = serde_json::from_slice(&probe_output.stdout)
            .context("failed parsing ffprobe JSON output")?;

        let Some(sub_idx) = find_text_subtitle_stream_index(&probe.streams) else {
            info!(
                item_id = %cmd.item_id,
                source_sha256 = %cmd.source_blob_sha256,
                stream_count = probe.streams.len(),
                "No text-based subtitle stream found; skipping subtitle extraction"
            );
            return Ok(());
        };

        let map_spec = format!("0:s:{sub_idx}");
        let ffmpeg_output = Command::new(ffmpeg_bin)
            .arg("-y")
            .arg("-nostdin")
            .arg("-i")
            .arg(&source_path)
            .arg("-map")
            .arg(&map_spec)
            .arg("-f")
            .arg("srt")
            .arg("-")
            .output()
            .await
            .with_context(|| format!("failed to spawn `{ffmpeg_bin}` for subtitle extraction"))?;

        if !ffmpeg_output.status.success() {
            let stderr = String::from_utf8_lossy(&ffmpeg_output.stderr);
            bail!(
                "ffmpeg subtitle extraction exited with {}: {}",
                ffmpeg_output.status,
                stderr.trim()
            );
        }

        let raw = String::from_utf8_lossy(&ffmpeg_output.stdout);
        clean_subtitle_text(&raw)
    };

    if cleaned.is_empty() {
        info!(
            item_id = %cmd.item_id,
            source_sha256 = %cmd.source_blob_sha256,
            "Subtitle text is empty after cleaning; skipping ItemMetaPatchEvt"
        );
        return Ok(());
    }

    let evt = ItemMetaPatchEvt {
        item_id: cmd.item_id,
        patch: serde_json::json!({ "subtitle_extracted": true }),
        extracted_text: Some(cleaned),
        source_agent: Some("media-agent".to_string()),
    };

    let payload = serde_json::to_vec(&evt).context("failed serializing ItemMetaPatchEvt")?;
    jetstream
        .publish(SUBJECT_EVT_ITEM_META_PATCH, payload.into())
        .await
        .context("failed publishing ItemMetaPatchEvt")?
        .await
        .context("failed awaiting ack for ItemMetaPatchEvt")?;

    info!(
        item_id = %cmd.item_id,
        "Published subtitle ItemMetaPatchEvt to {SUBJECT_EVT_ITEM_META_PATCH}"
    );
    Ok(())
}

fn extract_immich_asset_id(source_blob_sha256: &str) -> anyhow::Result<&str> {
    let asset_id = source_blob_sha256
        .strip_prefix("immich:orig:")
        .or_else(|| source_blob_sha256.strip_prefix("immich:thumb:"))
        .context("unsupported immich synthetic blob key prefix")?;
    if asset_id.is_empty()
        || asset_id.contains('/')
        || asset_id.contains('\\')
        || asset_id.contains('?')
        || asset_id.contains('#')
    {
        bail!("invalid Immich asset id in source_blob_sha256: {source_blob_sha256}");
    }
    Ok(asset_id)
}

async fn resolve_phash_source(
    staging: &LocalFsStagingStore,
    phash_cfg: &PhashConfig,
    source_blob_sha256: &str,
) -> anyhow::Result<(PathBuf, Option<tempfile::TempDir>)> {
    if source_blob_sha256.starts_with("immich:") {
        let asset_id = extract_immich_asset_id(source_blob_sha256)?;
        let api_url = phash_cfg.immich_api_url.as_deref().context(
            "IMMICH_API_URL must be set to compute PDQ hash for Immich blobs",
        )?;
        let api_key = phash_cfg.immich_api_key.as_deref().context(
            "IMMICH_API_KEY must be set to compute PDQ hash for Immich blobs",
        )?;

        let url = format!(
            "{}/api/assets/{asset_id}/thumbnail?size=preview",
            api_url.trim_end_matches('/')
        );
        let resp = phash_cfg
            .http_client
            .get(&url)
            .header("x-api-key", api_key)
            .send()
            .await
            .with_context(|| format!("failed fetching Immich preview for asset {asset_id}"))?;

        if !resp.status().is_success() {
            bail!(
                "Immich preview fetch for asset {asset_id} returned HTTP {}",
                resp.status()
            );
        }

        let bytes = resp
            .bytes()
            .await
            .with_context(|| format!("failed reading Immich preview body for asset {asset_id}"))?;

        let temp_dir =
            tempfile::tempdir().context("failed to create temp dir for Immich preview")?;
        let temp_path = temp_dir.path().join("preview.bin");
        tokio::fs::write(&temp_path, &bytes)
            .await
            .context("failed writing Immich preview to temp file")?;
        return Ok((temp_path, Some(temp_dir)));
    }

    if let Ok(Some(staged_path)) = staging.local_path(source_blob_sha256) {
        if tokio::fs::try_exists(&staged_path).await? {
            return Ok((staged_path, None));
        }
    }

    if let Some(zfs_dir) = &phash_cfg.zfs_archive_dir {
        let is_valid_sha = source_blob_sha256.len() == 64
            && source_blob_sha256
                .bytes()
                .all(|b| b.is_ascii_hexdigit());
        if is_valid_sha {
            let zfs_path = zfs_dir
                .join(&source_blob_sha256[0..2])
                .join(&source_blob_sha256[2..4])
                .join(source_blob_sha256);
            if tokio::fs::try_exists(&zfs_path).await? {
                return Ok((zfs_path, None));
            }
        }
    }

    bail!(
        "source blob {source_blob_sha256} does not exist in staging store or ZFS_ARCHIVE_DIR"
    );
}

async fn process_phash(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    ffmpeg_bin: &str,
    phash_cfg: &PhashConfig,
    cmd: &PhashCmd,
) -> anyhow::Result<()> {
    let (input_path, _temp_dir) =
        resolve_phash_source(staging, phash_cfg, &cmd.source_blob_sha256).await?;

    let output = Command::new(ffmpeg_bin)
        .arg("-v")
        .arg("error")
        .arg("-nostdin")
        .arg("-i")
        .arg(&input_path)
        .arg("-frames:v")
        .arg("1")
        .arg("-vf")
        .arg("scale=256:256:flags=area")
        .arg("-f")
        .arg("rawvideo")
        .arg("-pix_fmt")
        .arg("gray")
        .arg("pipe:1")
        .output()
        .await
        .with_context(|| format!("failed to spawn `{ffmpeg_bin}` for PDQ grayscale decode"))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "ffmpeg PDQ decode exited with {}: {}",
            output.status,
            stderr.trim()
        );
    }

    let hash = pdq::compute_pdq_from_gray256(&output.stdout)
        .context("failed computing PDQ hash from ffmpeg 256x256 grayscale frame")?;
    let hash_hex = hash.to_hex();

    let evt = ItemMetaPatchEvt {
        item_id: cmd.item_id,
        patch: serde_json::json!({
            "pdq": {
                "hash_hex": hash_hex,
                "quality": hash.quality,
                "blob_sha256": cmd.source_blob_sha256,
            }
        }),
        extracted_text: None,
        source_agent: Some("media-agent-pdq".to_string()),
    };

    let payload = serde_json::to_vec(&evt).context("failed serializing PDQ ItemMetaPatchEvt")?;
    jetstream
        .publish(SUBJECT_EVT_ITEM_META_PATCH, payload.into())
        .await
        .context("failed publishing PDQ ItemMetaPatchEvt")?
        .await
        .context("failed awaiting ack for PDQ ItemMetaPatchEvt")?;

    info!(
        item_id = %cmd.item_id,
        quality = hash.quality,
        "Published PDQ ItemMetaPatchEvt to {SUBJECT_EVT_ITEM_META_PATCH}"
    );
    Ok(())
}

/// Strips paired delimiter blocks such as `<...>` (HTML/VTT tags) or `{...}` (ASS override tags).
/// Unclosed delimiters are preserved literally.
fn strip_delimited(input: &str, open: char, close: char) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;

    while let Some(open_idx) = rest.find(open) {
        out.push_str(&rest[..open_idx]);
        let after_open = &rest[open_idx + open.len_utf8()..];

        // Find matching closing delimiter before any nested opening delimiter.
        let next_close = after_open.find(close);
        let next_open = after_open.find(open);

        match (next_close, next_open) {
            (Some(c_idx), None) => {
                rest = &after_open[c_idx + close.len_utf8()..];
            }
            (Some(c_idx), Some(o_idx)) if c_idx < o_idx => {
                rest = &after_open[c_idx + close.len_utf8()..];
            }
            _ => {
                // Unclosed delimiter: keep literal open char and continue scanning.
                out.push(open);
                rest = after_open;
            }
        }
    }

    out.push_str(rest);
    out
}

fn decode_basic_html_entities(input: &str) -> String {
    input
        .replace("&nbsp;", " ")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
}

/// Cleans WebVTT / SRT / plain-text subtitle content into deduplicated plain text lines.
fn clean_subtitle_text(raw: &str) -> String {
    let stripped_bom = raw.strip_prefix('\u{FEFF}').unwrap_or(raw);

    let mut result: Vec<String> = Vec::new();
    let mut in_webvtt_header = false;
    let mut in_ignored_block = false;
    let mut seen_non_empty = false;

    for line in stripped_bom.lines() {
        let trimmed = line.trim();

        if trimmed.is_empty() {
            in_webvtt_header = false;
            in_ignored_block = false;
            continue;
        }

        if !seen_non_empty {
            seen_non_empty = true;
            if trimmed == "WEBVTT"
                || trimmed.starts_with("WEBVTT ")
                || trimmed.starts_with("WEBVTT\t")
            {
                in_webvtt_header = true;
                continue;
            }
        }

        if in_webvtt_header {
            if trimmed.contains("-->") {
                in_webvtt_header = false;
                continue;
            }
            continue;
        }

        if in_ignored_block {
            continue;
        }

        if trimmed == "NOTE"
            || trimmed.starts_with("NOTE ")
            || trimmed.starts_with("NOTE\t")
            || trimmed == "STYLE"
            || trimmed == "REGION"
        {
            in_ignored_block = true;
            continue;
        }

        if trimmed.starts_with("Kind:") || trimmed.starts_with("Language:") {
            continue;
        }

        if trimmed.contains("-->") {
            continue;
        }

        if trimmed.chars().all(|c| c.is_ascii_digit()) {
            continue;
        }

        let no_html = strip_delimited(trimmed, '<', '>');
        let no_ass = strip_delimited(&no_html, '{', '}');
        let decoded = decode_basic_html_entities(&no_ass);
        let cleaned_line = decoded.trim();

        if cleaned_line.is_empty() {
            continue;
        }

        if result.last().map(String::as_str) == Some(cleaned_line) {
            continue;
        }

        result.push(cleaned_line.to_string());
    }

    result.join("\n")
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

    #[test]
    fn clean_subtitle_webvtt_cjk_tags_and_duplicates() {
        let vtt = "\u{FEFF}WEBVTT - Auto Generated\n\
Kind: captions\n\
Language: ja\n\
\n\
NOTE\n\
This is a multi-line comment\n\
that should be completely ignored.\n\
\n\
NOTE single line comment\n\
\n\
00:00:00.000 --> 00:00:02.500 align:start position:0%\n\
<c>こんにちは</c><00:00:00.800><c>世界</c>\n\
\n\
00:00:02.500 --> 00:00:05.000\n\
こんにちは世界\n\
<i>テスト</i> &amp; {\\an8}字幕\n\
\n\
00:00:05.000 --> 00:00:07.000\n\
テスト & 字幕\n\
最后一句话\n";

        let cleaned = clean_subtitle_text(vtt);
        assert_eq!(cleaned, "こんにちは世界\nテスト & 字幕\n最后一句话");
    }

    #[test]
    fn clean_subtitle_srt_with_cues_timestamps_and_ass_tags() {
        let srt = "1\r\n\
00:00:01,000 --> 00:00:03,500\r\n\
{\\pos(100,200)}Hello, <b>world</b>!\r\n\
\r\n\
2\r\n\
00:00:04,000 --> 00:00:06,200\r\n\
Hello, world!\r\n\
Second line &nbsp; here\r\n\
\r\n\
3\r\n\
00:00:07,000 --> 00:00:09,000\r\n\
<font color=\"#ffffff\">3 &lt; 5</font>\r\n";

        let cleaned = clean_subtitle_text(srt);
        assert_eq!(cleaned, "Hello, world!\nSecond line   here\n3 < 5");
    }

    #[test]
    fn clean_subtitle_preserves_unclosed_delimiters_and_handles_empty() {
        assert_eq!(clean_subtitle_text(""), "");
        assert_eq!(clean_subtitle_text("\u{FEFF}WEBVTT\n\nNOTE only note\n"), "");
        assert_eq!(clean_subtitle_text("a < b and c { d"), "a < b and c { d");
    }

    #[test]
    fn thumbnail_width_clamping_and_scale_filters() {
        assert_eq!(clamp_thumbnail_width(16), 64);
        assert_eq!(clamp_thumbnail_width(64), 64);
        assert_eq!(clamp_thumbnail_width(640), 640);
        assert_eq!(clamp_thumbnail_width(2048), 2048);
        assert_eq!(clamp_thumbnail_width(8192), 2048);

        assert_eq!(thumbnail_scale_filter(640, false), "scale='min(640,iw)':-2");
        assert_eq!(thumbnail_scale_filter(640, true), "scale='min(640,iw)':-1");
        assert_eq!(thumbnail_scale_filter(32, false), "scale='min(64,iw)':-2");
        assert_eq!(
            thumbnail_scale_filter(4096, true),
            "scale='min(2048,iw)':-1"
        );
    }

    #[test]
    fn thumbnail_ffmpeg_args_for_video_and_image() {
        let src = Path::new("/tmp/in.mp4");
        let out = Path::new("/tmp/out.webp");

        let video_seek = build_thumbnail_ffmpeg_args(src, out, 640, false, true);
        let expected_video_seek: Vec<OsString> = [
            "-y",
            "-nostdin",
            "-ss",
            "00:00:01",
            "-i",
            "/tmp/in.mp4",
            "-frames:v",
            "1",
            "-vf",
            "scale='min(640,iw)':-2",
            "-c:v",
            "libwebp",
            "-quality",
            "82",
            "/tmp/out.webp",
        ]
        .into_iter()
        .map(OsString::from)
        .collect();
        assert_eq!(video_seek, expected_video_seek);

        let video_no_seek = build_thumbnail_ffmpeg_args(src, out, 640, false, false);
        assert!(!video_no_seek.iter().any(|a| a == "-ss"));
        assert!(video_no_seek.iter().any(|a| a == "scale='min(640,iw)':-2"));

        let image_args = build_thumbnail_ffmpeg_args(
            Path::new("/tmp/in.png"),
            out,
            800,
            true,
            true, // ignored for images
        );
        assert!(!image_args.iter().any(|a| a == "-ss"));
        assert!(image_args.iter().any(|a| a == "scale='min(800,iw)':-1"));
    }

    #[test]
    fn mime_and_subtitle_codec_helpers() {
        assert!(is_image_mime(Some("image/png")));
        assert!(is_image_mime(Some(" IMAGE/JPEG ")));
        assert!(!is_image_mime(Some("video/mp4")));
        assert!(!is_image_mime(None));

        assert!(is_direct_subtitle_mime(Some("text/vtt")));
        assert!(is_direct_subtitle_mime(Some("text/vtt; charset=utf-8")));
        assert!(is_direct_subtitle_mime(Some("application/x-subrip")));
        assert!(is_direct_subtitle_mime(Some("text/srt")));
        assert!(is_direct_subtitle_mime(Some("text/plain")));
        assert!(!is_direct_subtitle_mime(Some("video/mp4")));
        assert!(!is_direct_subtitle_mime(None));

        let only_bitmap = vec![
            FfprobeStream {
                index: Some(2),
                codec_name: Some("hdmv_pgs_subtitle".to_string()),
            },
            FfprobeStream {
                index: Some(3),
                codec_name: Some("dvd_subtitle".to_string()),
            },
        ];
        assert_eq!(find_text_subtitle_stream_index(&only_bitmap), None);
        assert_eq!(find_text_subtitle_stream_index(&[]), None);

        let mixed = vec![
            FfprobeStream {
                index: Some(2),
                codec_name: Some("hdmv_pgs_subtitle".to_string()),
            },
            FfprobeStream {
                index: Some(3),
                codec_name: Some("subrip".to_string()),
            },
        ];
        assert_eq!(find_text_subtitle_stream_index(&mixed), Some(1));
    }
}
