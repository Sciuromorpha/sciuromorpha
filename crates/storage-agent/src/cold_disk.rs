use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use anyhow::{bail, Context};
use sciuromorpha_common::{sharded_relative_path, validate_sha256, LocalFsStagingStore, StagingStore};
use sha2::{Digest, Sha256};
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::{
    connect_nats_best_effort, connect_pg_from_env, find_local_blob_source,
    publish_storage_stage_ready, resolve_safe_relative_path, sharded_locator, verify_file_sha256,
};

#[derive(Debug, Clone)]
pub struct ColdDiskSyncArgs {
    pub backend_id: String,
    pub mount_dir: PathBuf,
    pub limit: i64,
    pub source_zfs: Option<PathBuf>,
}

#[derive(Debug, Clone)]
pub struct ColdDiskRestoreArgs {
    pub backend_id: String,
    pub mount_dir: PathBuf,
    pub lease_days: i32,
}

#[derive(Debug, sqlx::FromRow)]
struct StageInRow {
    id: Uuid,
    item_id: Option<Uuid>,
    blob_sha256: String,
    locator: String,
}

async fn ensure_mount_accessible(mount_dir: &Path) -> anyhow::Result<()> {
    let meta = fs::metadata(mount_dir)
        .await
        .with_context(|| format!("cold-disk mount {:?} is not accessible", mount_dir))?;
    if !meta.is_dir() {
        bail!("cold-disk mount {:?} is not a directory", mount_dir);
    }
    Ok(())
}

/// Detects IO errors that indicate a removable drive was unplugged or ran out of space.
pub fn is_unplug_or_disk_full(err: &std::io::Error, mount_dir: &Path) -> bool {
    if !mount_dir.exists() {
        return true;
    }

    if matches!(
        err.kind(),
        ErrorKind::WriteZero | ErrorKind::BrokenPipe | ErrorKind::NotFound | ErrorKind::PermissionDenied
    ) {
        return true;
    }

    // Unix: EIO(5), ENXIO(6), ENODEV(19), ENOSPC(28), EROFS(30), ESTALE(116)
    // Windows: ERROR_BAD_UNIT(20), ERROR_NOT_READY(21), ERROR_DEV_NOT_EXIST(55),
    //          ERROR_DISK_FULL(112), ERROR_DEVICE_NOT_CONNECTED(1167)
    matches!(
        err.raw_os_error(),
        Some(5 | 6 | 19 | 20 | 21 | 28 | 30 | 55 | 112 | 116 | 1167)
    )
}

/// Atomically copies `source_path` to `<mount>/<ab>/<cd>/<sha256>` via `.part` + rename,
/// verifying SHA-256 both on the fly and on the written destination file.
pub async fn copy_blob_to_cold_disk(
    source_path: &Path,
    mount_dir: &Path,
    expected_sha: &str,
) -> anyhow::Result<String> {
    let expected_sha = validate_sha256(expected_sha)?;
    let locator = sharded_locator(&expected_sha)?;
    let dest_path = mount_dir.join(sharded_relative_path(&expected_sha)?);

    if fs::try_exists(&dest_path).await? {
        verify_file_sha256(&dest_path, &expected_sha).await?;
        return Ok(locator);
    }

    let tmp_dir = mount_dir.join(".tmp");
    fs::create_dir_all(&tmp_dir).await?;
    let tmp_path = tmp_dir.join(format!("cold-{}.part", Uuid::now_v7()));

    let mut src_file = File::open(source_path)
        .await
        .with_context(|| format!("failed opening source blob {:?}", source_path))?;
    let mut tmp_file = File::create(&tmp_path)
        .await
        .with_context(|| format!("failed creating temp file {:?}", tmp_path))?;

    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];

    let copy_res: anyhow::Result<String> = async {
        loop {
            let n = src_file.read(&mut buf).await?;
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
        Ok(sha) => sha,
        Err(err) => {
            let _ = fs::remove_file(&tmp_path).await;
            return Err(err);
        }
    };

    if actual_sha != expected_sha {
        let _ = fs::remove_file(&tmp_path).await;
        bail!(
            "SHA-256 mismatch while copying to cold disk: expected {expected_sha}, got {actual_sha}"
        );
    }

    if let Some(parent) = dest_path.parent() {
        fs::create_dir_all(parent).await?;
    }

    if fs::try_exists(&dest_path).await? {
        let _ = fs::remove_file(&tmp_path).await;
    } else if let Err(err) = fs::rename(&tmp_path, &dest_path).await {
        let _ = fs::remove_file(&tmp_path).await;
        return Err(err.into());
    }

    verify_file_sha256(&dest_path, &expected_sha).await?;
    Ok(locator)
}

/// Restores a blob from `<mount>/<locator>` into `StagingStore` with SHA-256 verification.
pub async fn restore_blob_from_cold_disk(
    staging: &LocalFsStagingStore,
    mount_dir: &Path,
    expected_sha: &str,
    locator: &str,
) -> anyhow::Result<()> {
    let expected_sha = validate_sha256(expected_sha)?;
    let source_path = resolve_safe_relative_path(mount_dir, &expected_sha, locator)?;

    let staged = staging
        .put_file(&source_path)
        .await
        .with_context(|| format!("failed reading cold-disk blob {:?}", source_path))?;

    if staged.sha256 != expected_sha {
        let _ = staging.remove(&staged.sha256).await;
        bail!(
            "SHA-256 mismatch during cold-disk restore: expected {expected_sha}, got {}",
            staged.sha256
        );
    }

    Ok(())
}

pub async fn run_sync(
    args: ColdDiskSyncArgs,
    staging: &LocalFsStagingStore,
    default_zfs_dir: &Path,
) -> anyhow::Result<()> {
    ensure_mount_accessible(&args.mount_dir).await?;
    let zfs_dir = args.source_zfs.as_deref().unwrap_or(default_zfs_dir);
    let pool = connect_pg_from_env().await?;

    let pending: Vec<String> = sqlx::query_scalar(
        "SELECT blob_sha256 FROM blob_replicas
         WHERE backend_id = $1 AND status = 'pending'
         ORDER BY updated_at ASC
         LIMIT $2",
    )
    .bind(&args.backend_id)
    .bind(args.limit)
    .fetch_all(&pool)
    .await
    .context("failed querying pending blob_replicas for cold-disk sync")?;

    info!(
        backend = %args.backend_id,
        mount = ?args.mount_dir,
        count = pending.len(),
        "Starting cold-disk batch sync"
    );

    let mut synced = 0usize;
    let mut skipped = 0usize;

    for (idx, sha) in pending.iter().enumerate() {
        let Some(source_path) = find_local_blob_source(staging, zfs_dir, sha).await? else {
            warn!(sha256 = %sha, "Blob not found in staging or ZFS archive; leaving pending");
            skipped += 1;
            continue;
        };

        match copy_blob_to_cold_disk(&source_path, &args.mount_dir, sha).await {
            Ok(locator) => {
                sqlx::query(
                    "UPDATE blob_replicas
                     SET status = 'synced', locator = $3, last_verified_at = NOW(), updated_at = NOW()
                     WHERE blob_sha256 = $1 AND backend_id = $2",
                )
                .bind(sha)
                .bind(&args.backend_id)
                .bind(&locator)
                .execute(&pool)
                .await
                .with_context(|| format!("failed updating blob_replicas for {sha}"))?;

                synced += 1;
            }
            Err(err) => {
                let unplug_or_full = err
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<std::io::Error>())
                    .is_some_and(|io_err| is_unplug_or_disk_full(io_err, &args.mount_dir));

                if unplug_or_full {
                    let remaining = pending.len().saturating_sub(idx);
                    warn!(
                        backend = %args.backend_id,
                        mount = ?args.mount_dir,
                        synced,
                        remaining,
                        error = %err,
                        "Cold disk unplugged or full; stopping cleanly so remaining blobs resume on next plug-in"
                    );
                    return Ok(());
                }

                error!(sha256 = %sha, error = %err, "Failed copying blob to cold disk; leaving pending");
                skipped += 1;
            }
        }
    }

    info!(
        backend = %args.backend_id,
        synced,
        skipped,
        "Completed cold-disk batch sync"
    );
    Ok(())
}

pub async fn run_restore(
    args: ColdDiskRestoreArgs,
    staging: &LocalFsStagingStore,
) -> anyhow::Result<()> {
    ensure_mount_accessible(&args.mount_dir).await?;
    let pool = connect_pg_from_env().await?;
    let jetstream = connect_nats_best_effort().await;

    let requests: Vec<StageInRow> = sqlx::query_as(
        "SELECT id, item_id, blob_sha256, locator
         FROM stage_in_requests
         WHERE backend_id = $1 AND status = 'queued'
         ORDER BY requested_at ASC",
    )
    .bind(&args.backend_id)
    .fetch_all(&pool)
    .await
    .context("failed querying queued stage_in_requests for cold-disk restore")?;

    info!(
        backend = %args.backend_id,
        mount = ?args.mount_dir,
        count = requests.len(),
        lease_days = args.lease_days,
        "Starting cold-disk batch restore"
    );

    let mut completed = 0usize;
    let mut failed = 0usize;

    for (idx, req) in requests.iter().enumerate() {
        sqlx::query(
            "UPDATE stage_in_requests SET status = 'in_progress', error_message = NULL WHERE id = $1",
        )
        .bind(req.id)
        .execute(&pool)
        .await?;

        match restore_blob_from_cold_disk(staging, &args.mount_dir, &req.blob_sha256, &req.locator)
            .await
        {
            Ok(()) => {
                sqlx::query(
                    "UPDATE blobs
                     SET staging_lease_until = GREATEST(
                         COALESCE(staging_lease_until, '-infinity'::timestamptz),
                         NOW() + make_interval(days => $2)
                     )
                     WHERE sha256 = $1",
                )
                .bind(&req.blob_sha256)
                .bind(args.lease_days)
                .execute(&pool)
                .await?;

                sqlx::query(
                    "UPDATE stage_in_requests
                     SET status = 'completed', completed_at = NOW(), error_message = NULL
                     WHERE id = $1",
                )
                .bind(req.id)
                .execute(&pool)
                .await?;

                if let Some(js) = &jetstream {
                    if let Err(err) = publish_storage_stage_ready(
                        js,
                        req.item_id,
                        &req.blob_sha256,
                        &args.backend_id,
                    )
                    .await
                    {
                        warn!(sha256 = %req.blob_sha256, error = %err, "failed publishing StorageStageReadyEvt");
                    }
                }

                completed += 1;
            }
            Err(err) => {
                let unplugged = err
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<std::io::Error>())
                    .is_some_and(|io_err| is_unplug_or_disk_full(io_err, &args.mount_dir));

                if unplugged {
                    // Revert current row to queued so the next plug-in retries it cleanly.
                    let _ = sqlx::query(
                        "UPDATE stage_in_requests SET status = 'queued' WHERE id = $1",
                    )
                    .bind(req.id)
                    .execute(&pool)
                    .await;
                    let remaining = requests.len().saturating_sub(idx);
                    warn!(
                        backend = %args.backend_id,
                        completed,
                        remaining,
                        error = %err,
                        "Cold disk unplugged during restore; exiting cleanly for resume"
                    );
                    return Ok(());
                }

                let err_msg = err.to_string();
                let _ = sqlx::query(
                    "UPDATE stage_in_requests SET status = 'failed', error_message = $2 WHERE id = $1",
                )
                .bind(req.id)
                .bind(&err_msg)
                .execute(&pool)
                .await;

                error!(request_id = %req.id, sha256 = %req.blob_sha256, error = %err_msg, "Cold-disk restore failed");
                failed += 1;
            }
        }
    }

    info!(
        backend = %args.backend_id,
        completed,
        failed,
        "Completed cold-disk batch restore"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_cold_disk_sync_restore_roundtrip_and_corruption() -> anyhow::Result<()> {
        let staging_dir = TempDir::new()?;
        let mount_dir = TempDir::new()?;
        let staging = LocalFsStagingStore::new(staging_dir.path());

        let payload = b"cold-disk immutable cas blob payload for offline archive";
        let mut cursor = Cursor::new(payload);
        let staged = staging.put_reader(&mut cursor).await?;
        let sha = staged.sha256.clone();

        let src_path = staging.resolve_path(&sha)?;
        let locator = copy_blob_to_cold_disk(&src_path, mount_dir.path(), &sha).await?;
        assert_eq!(locator, format!("{}/{}/{}", &sha[0..2], &sha[2..4], sha));

        let archived_path = mount_dir.path().join(sharded_relative_path(&sha)?);
        assert!(fs::try_exists(&archived_path).await?);
        assert_eq!(fs::read(&archived_path).await?, payload);

        // Idempotent re-sync succeeds
        let locator_again = copy_blob_to_cold_disk(&src_path, mount_dir.path(), &sha).await?;
        assert_eq!(locator_again, locator);

        // Remove from staging and restore from cold disk
        staging.remove(&sha).await?;
        assert!(!staging.exists(&sha).await?);

        restore_blob_from_cold_disk(&staging, mount_dir.path(), &sha, &locator).await?;
        assert!(staging.exists(&sha).await?);

        let mut reader = staging.open_reader(&sha).await?;
        let mut restored = Vec::new();
        reader.read_to_end(&mut restored).await?;
        assert_eq!(restored, payload);

        // Corrupt archived file on cold disk -> restore must reject and leave staging clean
        staging.remove(&sha).await?;
        fs::write(&archived_path, b"bit-rotted bytes on cold disk").await?;
        assert!(
            restore_blob_from_cold_disk(&staging, mount_dir.path(), &sha, &locator)
                .await
                .is_err()
        );
        assert!(!staging.exists(&sha).await?);

        // Sync must also detect corruption if existing destination file is corrupted
        assert!(copy_blob_to_cold_disk(&src_path, mount_dir.path(), &sha)
            .await
            .is_err());

        Ok(())
    }
}
