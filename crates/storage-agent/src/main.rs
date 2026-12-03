mod cold_disk;
mod ltoarc;
mod rclone;

use std::env;
use std::future::Future;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use async_nats::jetstream::consumer::{pull, AckPolicy};
use async_nats::jetstream::{self, stream, AckKind};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::Client as S3Client;
use chrono::Utc;
use futures::StreamExt;
use sciuromorpha_common::{
    s3_blob_key, sharded_relative_path, subject_storage_replicate, subject_storage_stage_in,
    validate_sha256, GarageS3Config, LocalFsStagingStore, ReplicateBlobCmd, StageInBlobCmd,
    StagingStore, StorageStageReadyEvt, StorageSyncedEvt, STREAM_VAULT_CMD, STREAM_VAULT_EVT,
    SUBJECT_CMD_STORAGE_GARAGE_S3_REPLICATE, SUBJECT_CMD_STORAGE_GARAGE_S3_STAGE_IN,
    SUBJECT_CMD_STORAGE_ZFS_HOT_REPLICATE, SUBJECT_CMD_STORAGE_ZFS_HOT_STAGE_IN,
    SUBJECT_CMD_WILDCARD, SUBJECT_EVT_STORAGE_STAGE_READY, SUBJECT_EVT_STORAGE_SYNCED,
    SUBJECT_EVT_WILDCARD,
};
use serde::de::DeserializeOwned;
use sha2::{Digest, Sha256};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinSet;
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

const CONSUMER_ZFS_HOT_REPLICATE: &str = "worker-storage-agent-zfs-hot";
const CONSUMER_ZFS_HOT_STAGE_IN: &str = "worker-storage-agent-zfs-hot-stage-in";
const CONSUMER_GARAGE_S3_REPLICATE: &str = "worker-storage-agent-garage-s3";
const CONSUMER_GARAGE_S3_STAGE_IN: &str = "worker-storage-agent-garage-s3-stage-in";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("info,storage_agent=debug")),
        )
        .init();

    let staging_dir =
        PathBuf::from(env::var("STAGING_DIR").unwrap_or_else(|_| "./data/staging".to_string()));
    let zfs_archive_dir = PathBuf::from(
        env::var("ZFS_ARCHIVE_DIR").unwrap_or_else(|_| "./data/zfs-hot".to_string()),
    );

    fs::create_dir_all(&staging_dir)
        .await
        .with_context(|| format!("failed to create STAGING_DIR {:?}", staging_dir))?;

    let args: Vec<String> = env::args().skip(1).collect();
    match args.first().map(String::as_str) {
        None | Some("daemon") => run_daemon(staging_dir, zfs_archive_dir).await,
        Some("cold-disk") => {
            let staging = LocalFsStagingStore::new(staging_dir);
            dispatch_cold_disk(&args[1..], &staging, &zfs_archive_dir).await
        }
        Some("lto") => {
            let staging = LocalFsStagingStore::new(staging_dir);
            dispatch_lto(&args[1..], &staging, &zfs_archive_dir).await
        }
        Some("--help" | "-h" | "help") => {
            print_usage();
            Ok(())
        }
        Some(other) => {
            print_usage();
            bail!("unknown subcommand '{other}'")
        }
    }
}

fn print_usage() {
    eprintln!(
        "\
Usage:
  storage-agent [daemon]
  storage-agent cold-disk sync --backend <id> --mount <path> [--limit N] [--source-zfs <path>]
  storage-agent cold-disk restore --backend <id> --mount <path> [--lease-days 7]
  storage-agent lto sync --backend <id> --tape <set> [--catalog <path>] [--config <path>] [--ltoarc-bin ltoarc] [--sim-dir <dir>] [--drive <name>] [--encrypt <keyfile>] [--limit N] [--dry-run] [--source-zfs <path>] [--hw-encrypted]
  storage-agent lto restore --backend <id> [--catalog <path>] [--config <path>] [--ltoarc-bin ltoarc] [--sim-dir <dir>] [--drive <name>] [--key <keyfile>] [--volume <barcode>] [--lease-days 7] [--dry-run]"
    );
}

fn next_flag_value(args: &[String], idx: &mut usize, flag: &str) -> anyhow::Result<String> {
    *idx += 1;
    args.get(*idx)
        .cloned()
        .with_context(|| format!("missing value for {flag}"))
}

async fn dispatch_cold_disk(
    args: &[String],
    staging: &LocalFsStagingStore,
    default_zfs_dir: &Path,
) -> anyhow::Result<()> {
    match args.first().map(String::as_str) {
        Some("sync") => {
            let mut backend_id = None;
            let mut mount_dir = None;
            let mut limit: i64 = 10_000;
            let mut source_zfs = None;

            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--backend" => backend_id = Some(next_flag_value(args, &mut i, "--backend")?),
                    "--mount" => {
                        mount_dir = Some(PathBuf::from(next_flag_value(args, &mut i, "--mount")?))
                    }
                    "--limit" => {
                        limit = next_flag_value(args, &mut i, "--limit")?
                            .parse()
                            .context("invalid --limit integer")?
                    }
                    "--source-zfs" => {
                        source_zfs = Some(PathBuf::from(next_flag_value(
                            args,
                            &mut i,
                            "--source-zfs",
                        )?))
                    }
                    other => bail!("unknown flag '{other}' for `cold-disk sync`"),
                }
                i += 1;
            }

            let parsed = cold_disk::ColdDiskSyncArgs {
                backend_id: backend_id.context("--backend is required for `cold-disk sync`")?,
                mount_dir: mount_dir.context("--mount is required for `cold-disk sync`")?,
                limit,
                source_zfs,
            };
            cold_disk::run_sync(parsed, staging, default_zfs_dir).await
        }
        Some("restore") => {
            let mut backend_id = None;
            let mut mount_dir = None;
            let mut lease_days: i32 = 7;

            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--backend" => backend_id = Some(next_flag_value(args, &mut i, "--backend")?),
                    "--mount" => {
                        mount_dir = Some(PathBuf::from(next_flag_value(args, &mut i, "--mount")?))
                    }
                    "--lease-days" => {
                        lease_days = next_flag_value(args, &mut i, "--lease-days")?
                            .parse()
                            .context("invalid --lease-days integer")?
                    }
                    other => bail!("unknown flag '{other}' for `cold-disk restore`"),
                }
                i += 1;
            }

            let parsed = cold_disk::ColdDiskRestoreArgs {
                backend_id: backend_id.context("--backend is required for `cold-disk restore`")?,
                mount_dir: mount_dir.context("--mount is required for `cold-disk restore`")?,
                lease_days,
            };
            cold_disk::run_restore(parsed, staging).await
        }
        other => bail!(
            "expected `cold-disk sync` or `cold-disk restore`, got {:?}",
            other
        ),
    }
}

async fn dispatch_lto(
    args: &[String],
    staging: &LocalFsStagingStore,
    default_zfs_dir: &Path,
) -> anyhow::Result<()> {
    let default_bin = env::var("LTOARC_BIN")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "ltoarc".to_string());
    let default_catalog = env::var("LTO_CATALOG_PATH")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let default_config = env::var("LTOARC_CONFIG")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let default_key = env::var("LTOARC_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from);
    let default_tape_set = env::var("LTO_TAPE_SET")
        .ok()
        .filter(|s| !s.trim().is_empty());

    match args.first().map(String::as_str) {
        Some("sync") => {
            let mut backend_id = None;
            let mut tape_set = default_tape_set;
            let mut catalog_path = default_catalog;
            let mut config_path = default_config;
            let mut ltoarc_bin = default_bin;
            let mut sim_dir = None;
            let mut drive = None;
            let mut encrypt_key = default_key;
            let mut limit: i64 = 10_000;
            let mut dry_run = false;
            let mut source_zfs = None;
            let mut hw_encrypted = false;

            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--backend" => backend_id = Some(next_flag_value(args, &mut i, "--backend")?),
                    "--tape" => tape_set = Some(next_flag_value(args, &mut i, "--tape")?),
                    "--catalog" => {
                        catalog_path =
                            Some(PathBuf::from(next_flag_value(args, &mut i, "--catalog")?))
                    }
                    "--config" => {
                        config_path =
                            Some(PathBuf::from(next_flag_value(args, &mut i, "--config")?))
                    }
                    "--ltoarc-bin" => {
                        ltoarc_bin = next_flag_value(args, &mut i, "--ltoarc-bin")?
                    }
                    "--sim-dir" => {
                        sim_dir = Some(PathBuf::from(next_flag_value(args, &mut i, "--sim-dir")?))
                    }
                    "--drive" => drive = Some(next_flag_value(args, &mut i, "--drive")?),
                    "--encrypt" => {
                        encrypt_key =
                            Some(PathBuf::from(next_flag_value(args, &mut i, "--encrypt")?))
                    }
                    "--dry-run" => dry_run = true,
                    "--hw-encrypted" => hw_encrypted = true,
                    "--limit" => {
                        limit = next_flag_value(args, &mut i, "--limit")?
                            .parse()
                            .context("invalid --limit integer")?
                    }
                    "--source-zfs" => {
                        source_zfs = Some(PathBuf::from(next_flag_value(
                            args,
                            &mut i,
                            "--source-zfs",
                        )?))
                    }
                    other => bail!("unknown flag '{other}' for `lto sync`"),
                }
                i += 1;
            }

            let parsed = ltoarc::LtoSyncArgs {
                backend_id: backend_id.context("--backend is required for `lto sync`")?,
                tape_set: tape_set
                    .context("--tape (or LTO_TAPE_SET) is required for `lto sync`")?,
                catalog_path,
                config_path,
                ltoarc_bin,
                sim_dir,
                drive,
                encrypt_key,
                limit,
                dry_run,
                source_zfs,
                hw_encrypted,
            };
            ltoarc::run_sync(parsed, staging, default_zfs_dir).await
        }
        Some("restore") => {
            let mut backend_id = None;
            let mut catalog_path = default_catalog;
            let mut config_path = default_config;
            let mut ltoarc_bin = default_bin;
            let mut sim_dir = None;
            let mut drive = None;
            let mut decrypt_key = default_key;
            let mut volume_filter = None;
            let mut lease_days: i32 = 7;
            let mut dry_run = false;

            let mut i = 1;
            while i < args.len() {
                match args[i].as_str() {
                    "--backend" => backend_id = Some(next_flag_value(args, &mut i, "--backend")?),
                    "--catalog" => {
                        catalog_path =
                            Some(PathBuf::from(next_flag_value(args, &mut i, "--catalog")?))
                    }
                    "--config" => {
                        config_path =
                            Some(PathBuf::from(next_flag_value(args, &mut i, "--config")?))
                    }
                    "--ltoarc-bin" => {
                        ltoarc_bin = next_flag_value(args, &mut i, "--ltoarc-bin")?
                    }
                    "--sim-dir" => {
                        sim_dir = Some(PathBuf::from(next_flag_value(args, &mut i, "--sim-dir")?))
                    }
                    "--drive" => drive = Some(next_flag_value(args, &mut i, "--drive")?),
                    "--key" => {
                        decrypt_key =
                            Some(PathBuf::from(next_flag_value(args, &mut i, "--key")?))
                    }
                    "--volume" => volume_filter = Some(next_flag_value(args, &mut i, "--volume")?),
                    "--dry-run" => dry_run = true,
                    "--lease-days" => {
                        lease_days = next_flag_value(args, &mut i, "--lease-days")?
                            .parse()
                            .context("invalid --lease-days integer")?
                    }
                    other => bail!("unknown flag '{other}' for `lto restore`"),
                }
                i += 1;
            }

            let parsed = ltoarc::LtoRestoreArgs {
                backend_id: backend_id.context("--backend is required for `lto restore`")?,
                catalog_path,
                config_path,
                ltoarc_bin,
                sim_dir,
                drive,
                decrypt_key,
                volume_filter,
                lease_days,
                dry_run,
            };
            ltoarc::run_restore(parsed, staging).await
        }
        other => bail!("expected `lto sync` or `lto restore`, got {:?}", other),
    }
}

async fn run_daemon(staging_dir: PathBuf, zfs_archive_dir: PathBuf) -> anyhow::Result<()> {
    let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());

    fs::create_dir_all(&zfs_archive_dir)
        .await
        .with_context(|| format!("failed to create ZFS_ARCHIVE_DIR {:?}", zfs_archive_dir))?;

    let staging = Arc::new(LocalFsStagingStore::new(staging_dir));
    let zfs_archive_dir = Arc::new(zfs_archive_dir);
    let s3_cfg = GarageS3Config::from_env();
    let rclone_cfg = rclone::RcloneConfig::from_env()?;

    if let Some(cfg) = &rclone_cfg {
        cfg.verify_crypt_remote().await?;
    }

    info!(
        %nats_url,
        ?zfs_archive_dir,
        garage_s3_enabled = s3_cfg.is_some(),
        rclone_enabled = rclone_cfg.is_some(),
        "Connecting storage-agent to NATS..."
    );
    let nats = async_nats::connect(&nats_url)
        .await
        .with_context(|| format!("failed to connect to NATS at {nats_url}"))?;
    let jetstream = jetstream::new(nats);

    ensure_streams(&jetstream).await?;

    let cmd_stream = jetstream
        .get_stream(STREAM_VAULT_CMD)
        .await
        .context("failed to get VAULT_CMD stream")?;

    let zfs_replicate_consumer = create_pull_consumer(
        &cmd_stream,
        CONSUMER_ZFS_HOT_REPLICATE,
        SUBJECT_CMD_STORAGE_ZFS_HOT_REPLICATE,
    )
    .await?;
    let zfs_stage_in_consumer = create_pull_consumer(
        &cmd_stream,
        CONSUMER_ZFS_HOT_STAGE_IN,
        SUBJECT_CMD_STORAGE_ZFS_HOT_STAGE_IN,
    )
    .await?;

    let mut tasks = JoinSet::new();

    {
        let js = jetstream.clone();
        let staging = Arc::clone(&staging);
        let zfs_dir = Arc::clone(&zfs_archive_dir);
        tasks.spawn(async move {
            run_consumer_loop(
                zfs_replicate_consumer,
                CONSUMER_ZFS_HOT_REPLICATE,
                SUBJECT_CMD_STORAGE_ZFS_HOT_REPLICATE,
                move |cmd: ReplicateBlobCmd| {
                    let js = js.clone();
                    let staging = Arc::clone(&staging);
                    let zfs_dir = Arc::clone(&zfs_dir);
                    async move { replicate_to_zfs(&js, &staging, &zfs_dir, &cmd).await }
                },
            )
            .await
        });
    }

    {
        let js = jetstream.clone();
        let staging = Arc::clone(&staging);
        let zfs_dir = Arc::clone(&zfs_archive_dir);
        tasks.spawn(async move {
            run_consumer_loop(
                zfs_stage_in_consumer,
                CONSUMER_ZFS_HOT_STAGE_IN,
                SUBJECT_CMD_STORAGE_ZFS_HOT_STAGE_IN,
                move |cmd: StageInBlobCmd| {
                    let js = js.clone();
                    let staging = Arc::clone(&staging);
                    let zfs_dir = Arc::clone(&zfs_dir);
                    async move { stage_in_from_zfs(&js, &staging, &zfs_dir, &cmd).await }
                },
            )
            .await
        });
    }

    if let Some(s3_cfg) = s3_cfg {
        let s3_client = Arc::new(s3_cfg.build_client());
        let bucket = Arc::new(s3_cfg.bucket.clone());

        let s3_replicate_consumer = create_pull_consumer(
            &cmd_stream,
            CONSUMER_GARAGE_S3_REPLICATE,
            SUBJECT_CMD_STORAGE_GARAGE_S3_REPLICATE,
        )
        .await?;
        let s3_stage_in_consumer = create_pull_consumer(
            &cmd_stream,
            CONSUMER_GARAGE_S3_STAGE_IN,
            SUBJECT_CMD_STORAGE_GARAGE_S3_STAGE_IN,
        )
        .await?;

        info!(
            endpoint = %s3_cfg.endpoint,
            region = %s3_cfg.region,
            bucket = %s3_cfg.bucket,
            "Garage S3 backend enabled"
        );

        {
            let js = jetstream.clone();
            let staging = Arc::clone(&staging);
            let s3_client = Arc::clone(&s3_client);
            let bucket = Arc::clone(&bucket);
            tasks.spawn(async move {
                run_consumer_loop(
                    s3_replicate_consumer,
                    CONSUMER_GARAGE_S3_REPLICATE,
                    SUBJECT_CMD_STORAGE_GARAGE_S3_REPLICATE,
                    move |cmd: ReplicateBlobCmd| {
                        let js = js.clone();
                        let staging = Arc::clone(&staging);
                        let s3_client = Arc::clone(&s3_client);
                        let bucket = Arc::clone(&bucket);
                        async move {
                            replicate_to_garage_s3(&js, &staging, &s3_client, &bucket, &cmd).await
                        }
                    },
                )
                .await
            });
        }

        {
            let js = jetstream.clone();
            let staging = Arc::clone(&staging);
            let s3_client = Arc::clone(&s3_client);
            let bucket = Arc::clone(&bucket);
            tasks.spawn(async move {
                run_consumer_loop(
                    s3_stage_in_consumer,
                    CONSUMER_GARAGE_S3_STAGE_IN,
                    SUBJECT_CMD_STORAGE_GARAGE_S3_STAGE_IN,
                    move |cmd: StageInBlobCmd| {
                        let js = js.clone();
                        let staging = Arc::clone(&staging);
                        let s3_client = Arc::clone(&s3_client);
                        let bucket = Arc::clone(&bucket);
                        async move {
                            stage_in_from_garage_s3(&js, &staging, &s3_client, &bucket, &cmd).await
                        }
                    },
                )
                .await
            });
        }
    } else {
        warn!(
            "Garage S3 environment variables (GARAGE_S3_ENDPOINT, GARAGE_S3_ACCESS_KEY_ID, GARAGE_S3_SECRET_ACCESS_KEY) are not configured; running zfs-hot consumers only"
        );
    }

    if let Some(rclone_cfg) = rclone_cfg {
        let rclone_cfg = Arc::new(rclone_cfg);
        let rep_consumer_name = format!("worker-storage-agent-{}", rclone_cfg.backend_id);
        let stage_consumer_name =
            format!("worker-storage-agent-{}-stage-in", rclone_cfg.backend_id);
        let rep_subject = subject_storage_replicate(&rclone_cfg.backend_id);
        let stage_subject = subject_storage_stage_in(&rclone_cfg.backend_id);

        let rclone_replicate_consumer =
            create_pull_consumer(&cmd_stream, &rep_consumer_name, &rep_subject).await?;
        let rclone_stage_in_consumer =
            create_pull_consumer(&cmd_stream, &stage_consumer_name, &stage_subject).await?;

        info!(
            backend = %rclone_cfg.backend_id,
            remote = %rclone_cfg.remote,
            "rclone crypt backend enabled"
        );

        {
            let js = jetstream.clone();
            let staging = Arc::clone(&staging);
            let cfg = Arc::clone(&rclone_cfg);
            tasks.spawn(async move {
                run_consumer_loop(
                    rclone_replicate_consumer,
                    rep_consumer_name,
                    rep_subject,
                    move |cmd: ReplicateBlobCmd| {
                        let js = js.clone();
                        let staging = Arc::clone(&staging);
                        let cfg = Arc::clone(&cfg);
                        async move { rclone::replicate_to_rclone(&js, &staging, &cfg, &cmd).await }
                    },
                )
                .await
            });
        }

        {
            let js = jetstream.clone();
            let staging = Arc::clone(&staging);
            let cfg = Arc::clone(&rclone_cfg);
            tasks.spawn(async move {
                run_consumer_loop(
                    rclone_stage_in_consumer,
                    stage_consumer_name,
                    stage_subject,
                    move |cmd: StageInBlobCmd| {
                        let js = js.clone();
                        let staging = Arc::clone(&staging);
                        let cfg = Arc::clone(&cfg);
                        async move { rclone::stage_in_from_rclone(&js, &staging, &cfg, &cmd).await }
                    },
                )
                .await
            });
        }
    }

    while let Some(res) = tasks.join_next().await {
        match res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err),
            Err(join_err) => return Err(anyhow::anyhow!("consumer task panicked: {join_err}")),
        }
    }

    Ok(())
}

async fn create_pull_consumer(
    cmd_stream: &stream::Stream,
    consumer_name: &str,
    filter_subject: &str,
) -> anyhow::Result<async_nats::jetstream::consumer::Consumer<pull::Config>> {
    cmd_stream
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
        .with_context(|| {
            format!("failed to create pull consumer '{consumer_name}' on '{filter_subject}'")
        })
}

async fn run_consumer_loop<T, F, Fut>(
    consumer: async_nats::jetstream::consumer::Consumer<pull::Config>,
    consumer_name: impl Into<String>,
    subject: impl Into<String>,
    handler: F,
) -> anyhow::Result<()>
where
    T: DeserializeOwned,
    F: Fn(T) -> Fut,
    Fut: Future<Output = anyhow::Result<()>>,
{
    let consumer_name = consumer_name.into();
    let consumer_name = consumer_name.as_str();
    let subject = subject.into();
    info!(consumer = consumer_name, %subject, "storage-agent consumer ready");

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
                warn!(consumer = consumer_name, error = %err, "pull fetch error; retrying in 2s");
                tokio::time::sleep(Duration::from_secs(2)).await;
                continue;
            }
        };

        while let Some(msg_res) = batch.next().await {
            let msg = match msg_res {
                Ok(m) => m,
                Err(err) => {
                    warn!(consumer = consumer_name, error = %err, "failed reading pulled message");
                    continue;
                }
            };

            let cmd: T = match serde_json::from_slice(&msg.payload) {
                Ok(c) => c,
                Err(err) => {
                    error!(
                        consumer = consumer_name,
                        error = %err,
                        "malformed command JSON; terminating message"
                    );
                    let _ = msg.ack_with(AckKind::Term).await;
                    continue;
                }
            };

            let mut heartbeat = tokio::time::interval(Duration::from_secs(20));
            heartbeat.tick().await;

            let work_fut = handler(cmd);
            tokio::pin!(work_fut);

            let outcome = loop {
                tokio::select! {
                    res = &mut work_fut => break res,
                    _ = heartbeat.tick() => {
                        if let Err(err) = msg.ack_with(AckKind::Progress).await {
                            warn!(consumer = consumer_name, error = %err, "failed sending InProgress heartbeat");
                        }
                    }
                }
            };

            match outcome {
                Ok(()) => {
                    if let Err(err) = msg.ack().await {
                        warn!(consumer = consumer_name, error = %err, "failed to ack message");
                    }
                }
                Err(err) => {
                    error!(consumer = consumer_name, error = %err, "command processing failed; naking with 15s delay");
                    let _ = msg
                        .ack_with(AckKind::Nak(Some(Duration::from_secs(15))))
                        .await;
                }
            }
        }
    }
}

async fn replicate_to_zfs(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    zfs_archive_dir: &Path,
    cmd: &ReplicateBlobCmd,
) -> anyhow::Result<()> {
    let expected_sha = validate_sha256(&cmd.blob_sha256)?;
    let locator = copy_blob_to_zfs_archive(staging, zfs_archive_dir, &expected_sha).await?;

    publish_storage_synced(jetstream, &expected_sha, &cmd.backend_id, &locator, false).await?;

    info!(
        sha256 = %expected_sha,
        backend = %cmd.backend_id,
        %locator,
        "Archived blob to ZFS and published StorageSyncedEvt"
    );
    Ok(())
}

async fn copy_blob_to_zfs_archive(
    staging: &LocalFsStagingStore,
    zfs_archive_dir: &Path,
    expected_sha: &str,
) -> anyhow::Result<String> {
    let expected_sha = validate_sha256(expected_sha)?;
    let rel_path = sharded_relative_path(&expected_sha)?;
    let dest_path = zfs_archive_dir.join(&rel_path);

    let locator = format!(
        "{}/{}/{}",
        &expected_sha[0..2],
        &expected_sha[2..4],
        expected_sha
    );

    if !fs::try_exists(&dest_path).await? {
        let tmp_dir = zfs_archive_dir.join(".tmp");
        fs::create_dir_all(&tmp_dir).await?;
        let tmp_path = tmp_dir.join(format!("rep-{}.part", Uuid::now_v7()));

        let linked = if let Some(source_path) = staging.local_path(&expected_sha)? {
            match fs::hard_link(&source_path, &tmp_path).await {
                Ok(()) => true,
                Err(err) => {
                    info!(
                        sha256 = %expected_sha,
                        error = %err,
                        mode = "stream_copy",
                        "hard_link to ZFS archive unavailable; falling back to verified stream copy"
                    );
                    false
                }
            }
        } else {
            false
        };

        if linked {
            if let Err(err) = verify_file_sha256(&tmp_path, &expected_sha).await {
                let _ = fs::remove_file(&tmp_path).await;
                return Err(err);
            }
        } else {
            let mut reader = staging
                .open_reader(&expected_sha)
                .await
                .with_context(|| format!("failed opening staged blob {expected_sha}"))?;

            let mut tmp_file = File::create(&tmp_path).await?;
            let mut hasher = Sha256::new();
            let mut buf = vec![0u8; 64 * 1024];

            let copy_res: anyhow::Result<String> = async {
                loop {
                    let n = reader.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    hasher.update(&buf[..n]);
                    tmp_file.write_all(&buf[..n]).await?;
                }
                tmp_file.flush().await?;
                tmp_file.sync_all().await?;
                Ok(hex::encode(hasher.finalize()))
            }
            .await;

            drop(tmp_file);

            let actual_sha = match copy_res {
                Ok(s) => s,
                Err(err) => {
                    let _ = fs::remove_file(&tmp_path).await;
                    return Err(err);
                }
            };

            if actual_sha != expected_sha {
                let _ = fs::remove_file(&tmp_path).await;
                bail!(
                    "SHA-256 integrity mismatch during replication: expected {expected_sha}, got {actual_sha}"
                );
            }
        }

        if let Some(parent) = dest_path.parent() {
            fs::create_dir_all(parent).await?;
        }

        if fs::try_exists(&dest_path).await? {
            let _ = fs::remove_file(&tmp_path).await;
        } else if let Err(err) = fs::rename(&tmp_path, &dest_path).await {
            if fs::try_exists(&dest_path).await.unwrap_or(false) {
                let _ = fs::remove_file(&tmp_path).await;
            } else {
                let _ = fs::remove_file(&tmp_path).await;
                return Err(err.into());
            }
        }

        if linked {
            info!(
                sha256 = %expected_sha,
                locator = %locator,
                mode = "hard_link",
                "Replicated blob to ZFS archive via zero-copy hard_link"
            );
        }
    }

    Ok(locator)
}

async fn stage_in_from_zfs(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    zfs_archive_dir: &Path,
    cmd: &StageInBlobCmd,
) -> anyhow::Result<()> {
    let expected_sha = validate_sha256(&cmd.blob_sha256)?;
    stage_in_blob_from_zfs(staging, zfs_archive_dir, &expected_sha, &cmd.locator).await?;

    publish_storage_stage_ready(jetstream, cmd.item_id, &expected_sha, &cmd.backend_id).await?;

    info!(
        sha256 = %expected_sha,
        backend = %cmd.backend_id,
        locator = %cmd.locator,
        "Staged blob in from ZFS and published StorageStageReadyEvt"
    );
    Ok(())
}

async fn stage_in_blob_from_zfs(
    staging: &LocalFsStagingStore,
    zfs_archive_dir: &Path,
    expected_sha: &str,
    locator: &str,
) -> anyhow::Result<()> {
    let expected_sha = validate_sha256(expected_sha)?;
    let source_path = resolve_zfs_locator_path(zfs_archive_dir, &expected_sha, locator)?;

    let staged = staging
        .put_file(&source_path)
        .await
        .with_context(|| format!("failed staging blob {expected_sha} from {:?}", source_path))?;

    if staged.sha256 != expected_sha {
        let _ = staging.remove(&staged.sha256).await;
        bail!(
            "SHA-256 integrity mismatch during ZFS stage-in: expected {expected_sha}, got {}",
            staged.sha256
        );
    }

    Ok(())
}

async fn replicate_to_garage_s3(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    s3_client: &S3Client,
    bucket: &str,
    cmd: &ReplicateBlobCmd,
) -> anyhow::Result<()> {
    let expected_sha = validate_sha256(&cmd.blob_sha256)?;
    let key = s3_blob_key(&expected_sha)?;

    let already_exists = s3_client
        .head_object()
        .bucket(bucket)
        .key(&key)
        .send()
        .await
        .is_ok();

    if already_exists {
        info!(
            sha256 = %expected_sha,
            %bucket,
            %key,
            "Blob already exists in Garage S3; skipping upload"
        );
    } else {
        let staged_path = staging
            .local_path(&expected_sha)?
            .context("staging store did not provide a local filesystem path")?;

        verify_file_sha256(&staged_path, &expected_sha).await?;

        let body = ByteStream::from_path(&staged_path)
            .await
            .with_context(|| format!("failed opening staged blob {:?} as S3 ByteStream", staged_path))?;

        let content_type = cmd
            .mime_type
            .as_deref()
            .map(str::trim)
            .filter(|m| !m.is_empty())
            .unwrap_or("application/octet-stream");

        s3_client
            .put_object()
            .bucket(bucket)
            .key(&key)
            .body(body)
            .content_type(content_type)
            .send()
            .await
            .with_context(|| format!("failed uploading blob {expected_sha} to s3://{bucket}/{key}"))?;
    }

    publish_storage_synced(jetstream, &expected_sha, &cmd.backend_id, &key, false).await?;

    info!(
        sha256 = %expected_sha,
        backend = %cmd.backend_id,
        %bucket,
        %key,
        "Replicated blob to Garage S3 and published StorageSyncedEvt"
    );
    Ok(())
}

async fn stage_in_from_garage_s3(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    s3_client: &S3Client,
    bucket: &str,
    cmd: &StageInBlobCmd,
) -> anyhow::Result<()> {
    let expected_sha = validate_sha256(&cmd.blob_sha256)?;
    let key = resolve_s3_locator(&expected_sha, &cmd.locator)?;

    let resp = s3_client
        .get_object()
        .bucket(bucket)
        .key(&key)
        .send()
        .await
        .with_context(|| format!("failed fetching s3://{bucket}/{key} for stage-in"))?;

    let mut reader = Box::pin(resp.body.into_async_read());
    let staged = staging
        .put_reader(&mut reader)
        .await
        .with_context(|| format!("failed streaming s3://{bucket}/{key} into staging store"))?;

    if staged.sha256 != expected_sha {
        let _ = staging.remove(&staged.sha256).await;
        bail!(
            "SHA-256 integrity mismatch during Garage S3 stage-in: expected {expected_sha}, got {}",
            staged.sha256
        );
    }

    publish_storage_stage_ready(jetstream, cmd.item_id, &expected_sha, &cmd.backend_id).await?;

    info!(
        sha256 = %expected_sha,
        backend = %cmd.backend_id,
        %bucket,
        %key,
        "Staged blob in from Garage S3 and published StorageStageReadyEvt"
    );
    Ok(())
}

pub(crate) async fn publish_storage_synced(
    jetstream: &jetstream::Context,
    expected_sha: &str,
    backend_id: &str,
    locator: &str,
    is_encrypted: bool,
) -> anyhow::Result<()> {
    let evt = StorageSyncedEvt {
        blob_sha256: expected_sha.to_string(),
        backend_id: backend_id.to_string(),
        locator: locator.to_string(),
        is_encrypted,
        verified_at: Utc::now(),
    };

    let payload = serde_json::to_vec(&evt).context("failed serializing StorageSyncedEvt")?;
    jetstream
        .publish(SUBJECT_EVT_STORAGE_SYNCED, payload.into())
        .await
        .context("failed publishing StorageSyncedEvt")?
        .await
        .context("failed awaiting ack for StorageSyncedEvt")?;
    Ok(())
}

pub(crate) async fn publish_storage_stage_ready(
    jetstream: &jetstream::Context,
    item_id: Option<Uuid>,
    expected_sha: &str,
    backend_id: &str,
) -> anyhow::Result<()> {
    let evt = StorageStageReadyEvt {
        item_id,
        blob_sha256: expected_sha.to_string(),
        backend_id: backend_id.to_string(),
    };

    let payload = serde_json::to_vec(&evt).context("failed serializing StorageStageReadyEvt")?;
    jetstream
        .publish(SUBJECT_EVT_STORAGE_STAGE_READY, payload.into())
        .await
        .context("failed publishing StorageStageReadyEvt")?
        .await
        .context("failed awaiting ack for StorageStageReadyEvt")?;
    Ok(())
}

fn resolve_s3_locator(expected_sha: &str, locator: &str) -> anyhow::Result<String> {
    let trimmed = locator.trim();
    if trimmed.is_empty() {
        Ok(s3_blob_key(expected_sha)?)
    } else {
        Ok(trimmed.to_string())
    }
}

pub(crate) fn sharded_locator(sha256: &str) -> anyhow::Result<String> {
    let normalized = validate_sha256(sha256)?;
    Ok(format!(
        "{}/{}/{}",
        &normalized[0..2],
        &normalized[2..4],
        normalized
    ))
}

pub(crate) fn resolve_safe_relative_path(
    root: &Path,
    expected_sha: &str,
    locator: &str,
) -> anyhow::Result<PathBuf> {
    let trimmed = locator.trim();
    if trimmed.is_empty() {
        let rel = sharded_relative_path(expected_sha)?;
        return Ok(root.join(rel));
    }

    let mut resolved = root.to_path_buf();
    let mut component_count = 0usize;
    for component in Path::new(trimmed).components() {
        match component {
            Component::Normal(part) => {
                resolved.push(part);
                component_count += 1;
            }
            _ => {
                bail!(
                    "invalid locator '{locator}': path traversal or absolute paths are not allowed"
                );
            }
        }
    }

    if component_count == 0 {
        let rel = sharded_relative_path(expected_sha)?;
        return Ok(root.join(rel));
    }

    Ok(resolved)
}

fn resolve_zfs_locator_path(
    zfs_archive_dir: &Path,
    expected_sha: &str,
    locator: &str,
) -> anyhow::Result<PathBuf> {
    resolve_safe_relative_path(zfs_archive_dir, expected_sha, locator)
}

pub(crate) async fn find_local_blob_source(
    staging: &LocalFsStagingStore,
    zfs_archive_dir: &Path,
    sha256: &str,
) -> anyhow::Result<Option<PathBuf>> {
    let normalized = validate_sha256(sha256)?;
    let staged_path = staging.resolve_path(&normalized)?;
    if fs::try_exists(&staged_path).await? {
        return Ok(Some(staged_path));
    }
    let zfs_path = zfs_archive_dir.join(sharded_relative_path(&normalized)?);
    if fs::try_exists(&zfs_path).await? {
        return Ok(Some(zfs_path));
    }
    Ok(None)
}

pub(crate) async fn connect_pg_from_env() -> anyhow::Result<PgPool> {
    let db_url = env::var("DATABASE_URL")
        .context("DATABASE_URL environment variable is required for batch storage CLI")?;
    PgPoolOptions::new()
        .max_connections(4)
        .connect(&db_url)
        .await
        .context("failed connecting to PostgreSQL")
}

pub(crate) async fn connect_nats_best_effort() -> Option<jetstream::Context> {
    let nats_url = env::var("NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_string());
    match tokio::time::timeout(Duration::from_secs(3), async_nats::connect(&nats_url)).await {
        Ok(Ok(client)) => Some(jetstream::new(client)),
        Ok(Err(err)) => {
            warn!(%nats_url, error = %err, "NATS unreachable; skipping StorageStageReadyEvt notifications");
            None
        }
        Err(_) => {
            warn!(%nats_url, "NATS connection timed out; skipping StorageStageReadyEvt notifications");
            None
        }
    }
}

pub(crate) async fn verify_file_sha256(path: &Path, expected_sha: &str) -> anyhow::Result<()> {
    let normalized = validate_sha256(expected_sha)?;
    let mut file = File::open(path)
        .await
        .with_context(|| format!("failed opening file {:?} for SHA-256 verification", path))?;

    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];

    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }

    let actual_sha = hex::encode(hasher.finalize());
    if actual_sha != normalized {
        bail!(
            "SHA-256 integrity mismatch for {:?}: expected {normalized}, got {actual_sha}",
            path
        );
    }

    Ok(())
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
    use std::io::Cursor;
    use tempfile::TempDir;

    fn sha256_hex(data: &[u8]) -> String {
        hex::encode(Sha256::digest(data))
    }

    #[test]
    fn test_resolve_s3_locator_explicit_and_fallback() -> anyhow::Result<()> {
        let sha = "ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

        let explicit = resolve_s3_locator(sha, "  custom/prefix/blob  ")?;
        assert_eq!(explicit, "custom/prefix/blob");

        let fallback_empty = resolve_s3_locator(sha, "")?;
        assert_eq!(
            fallback_empty,
            "ab/cd/abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        );

        let fallback_ws = resolve_s3_locator(sha, "   ")?;
        assert_eq!(fallback_ws, fallback_empty);
        Ok(())
    }

    #[test]
    fn test_resolve_zfs_locator_path_and_traversal_guard() -> anyhow::Result<()> {
        let archive_dir = Path::new("/vault/zfs-hot");
        let sha = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789";

        let explicit = resolve_zfs_locator_path(archive_dir, sha, "ab/cd/custom-key")?;
        assert_eq!(
            explicit,
            archive_dir.join("ab").join("cd").join("custom-key")
        );

        let fallback = resolve_zfs_locator_path(archive_dir, sha, "   ")?;
        assert_eq!(fallback, archive_dir.join("ab").join("cd").join(sha));

        assert!(resolve_zfs_locator_path(archive_dir, sha, "../escape").is_err());
        assert!(resolve_zfs_locator_path(archive_dir, sha, "ab/../escape").is_err());
        assert!(resolve_zfs_locator_path(archive_dir, sha, "/etc/passwd").is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_verify_file_sha256_valid_and_mismatch() -> anyhow::Result<()> {
        let dir = TempDir::new()?;
        let file_path = dir.path().join("sample.bin");
        let payload = b"garage-s3 streaming verification payload";
        fs::write(&file_path, payload).await?;

        let good_sha = sha256_hex(payload);
        verify_file_sha256(&file_path, &good_sha).await?;

        let wrong_sha = sha256_hex(b"different content");
        assert!(verify_file_sha256(&file_path, &wrong_sha).await.is_err());

        let missing_path = dir.path().join("missing.bin");
        assert!(verify_file_sha256(&missing_path, &good_sha).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn test_zfs_replicate_and_stage_in_roundtrip() -> anyhow::Result<()> {
        let staging_dir = TempDir::new()?;
        let zfs_dir = TempDir::new()?;
        let staging = LocalFsStagingStore::new(staging_dir.path());

        let payload = b"roundtrip blob payload for zfs-hot replication and stage-in";
        let mut cursor = Cursor::new(payload);
        let staged = staging.put_reader(&mut cursor).await?;
        let sha = staged.sha256.clone();

        // 1. Replicate staged blob to ZFS archive
        let locator = copy_blob_to_zfs_archive(&staging, zfs_dir.path(), &sha).await?;
        assert_eq!(locator, format!("{}/{}/{}", &sha[0..2], &sha[2..4], sha));

        let archived_path = resolve_zfs_locator_path(zfs_dir.path(), &sha, &locator)?;
        assert!(fs::try_exists(&archived_path).await?);
        assert_eq!(fs::read(&archived_path).await?, payload);

        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let staged_ino = fs::metadata(staging.resolve_path(&sha)?).await?.ino();
            let archived_ino = fs::metadata(&archived_path).await?.ino();
            assert_eq!(
                staged_ino, archived_ino,
                "same-FS ZFS replication should hard-link without copying"
            );
        }

        // Idempotent second replication succeeds even if staging copy is removed
        staging.remove(&sha).await?;
        assert!(!staging.exists(&sha).await?);
        let locator_again = copy_blob_to_zfs_archive(&staging, zfs_dir.path(), &sha).await?;
        assert_eq!(locator_again, locator);

        // 2. Stage-in from ZFS archive back into staging using explicit locator
        stage_in_blob_from_zfs(&staging, zfs_dir.path(), &sha, &locator).await?;
        assert!(staging.exists(&sha).await?);
        let mut reader = staging.open_reader(&sha).await?;
        let mut recovered = Vec::new();
        reader.read_to_end(&mut recovered).await?;
        assert_eq!(recovered, payload);

        // 3. Stage-in with empty locator falls back to sharded path
        staging.remove(&sha).await?;
        stage_in_blob_from_zfs(&staging, zfs_dir.path(), &sha, "").await?;
        assert!(staging.exists(&sha).await?);

        Ok(())
    }

    #[tokio::test]
    async fn test_zfs_replicate_and_stage_in_detect_corruption() -> anyhow::Result<()> {
        let staging_dir = TempDir::new()?;
        let zfs_dir = TempDir::new()?;
        let staging = LocalFsStagingStore::new(staging_dir.path());

        let original_payload = b"expected authentic payload";
        let expected_sha = sha256_hex(original_payload);
        let corrupted_payload = b"corrupted bytes on disk";
        let corrupted_sha = sha256_hex(corrupted_payload);

        // Write corrupted bytes directly at the expected staged path
        let staged_path = staging.resolve_path(&expected_sha)?;
        if let Some(parent) = staged_path.parent() {
            fs::create_dir_all(parent).await?;
        }
        fs::write(&staged_path, corrupted_payload).await?;

        assert!(copy_blob_to_zfs_archive(&staging, zfs_dir.path(), &expected_sha)
            .await
            .is_err());

        // Write corrupted bytes directly at the ZFS archive path and attempt stage-in
        staging.remove(&expected_sha).await?;
        let archive_path = resolve_zfs_locator_path(zfs_dir.path(), &expected_sha, "")?;
        if let Some(parent) = archive_path.parent() {
            fs::create_dir_all(parent).await?;
        }
        fs::write(&archive_path, corrupted_payload).await?;

        assert!(stage_in_blob_from_zfs(&staging, zfs_dir.path(), &expected_sha, "")
            .await
            .is_err());
        assert!(!staging.exists(&expected_sha).await?);
        assert!(!staging.exists(&corrupted_sha).await?);

        Ok(())
    }
}
