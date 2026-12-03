use std::collections::{BTreeMap, HashMap};
use std::env;
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context};
use sciuromorpha_common::{sharded_relative_path, validate_sha256, LocalFsStagingStore, StagingStore};
use serde::Deserialize;
use tokio::fs;
use tokio::process::Command;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::{
    connect_nats_best_effort, connect_pg_from_env, find_local_blob_source,
    publish_storage_stage_ready, sharded_locator, verify_file_sha256,
};

/// Virtual archived root inside `ltoarc` catalog via `--map <batch_dir>=/sciuromorpha/blobs`.
pub const ARCHIVE_ROOT_PREFIX: &str = "/sciuromorpha/blobs";

/// Default SQLite query against the real `ltoarc` v0.1.0+ catalog schema.
/// Expands the `paths` tree via recursive CTE, resolves `--dedup` references through
/// `COALESCE(o.data_from, o.id)`, and returns the first chunk placement (`seq = 0`, lowest copy).
/// Override with `LTOARC_CATALOG_QUERY` if needed.
const DEFAULT_CATALOG_QUERY: &str = "\
WITH RECURSIVE full_paths(id, path) AS (
    SELECT id, '' FROM paths WHERE id = 1
    UNION ALL
    SELECT p.id, fp.path || '/' || CAST(p.name AS TEXT)
    FROM paths p
    JOIN full_paths fp ON p.parent = fp.id
)
SELECT
    v.barcode AS volume_label,
    pl.block AS tape_offset,
    fp.path AS rel_path
FROM objects o
JOIN full_paths fp ON fp.id = o.path_id
JOIN chunks c ON c.object_id = COALESCE(o.data_from, o.id) AND c.seq = 0
JOIN placements pl ON pl.chunk_id = c.id
JOIN volumes v ON v.id = pl.volume_id
WHERE o.kind = 'file'
  AND o.status = 'ok'
  AND fp.path LIKE '/sciuromorpha/blobs/%'
  AND pl.copy = (
      SELECT MIN(p2.copy) FROM placements p2 WHERE p2.chunk_id = c.id
  )
ORDER BY o.id ASC";

#[derive(Debug, Clone)]
pub struct LtoSyncArgs {
    pub backend_id: String,
    pub tape_set: String,
    pub catalog_path: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
    pub ltoarc_bin: String,
    pub sim_dir: Option<PathBuf>,
    pub drive: Option<String>,
    pub encrypt_key: Option<PathBuf>,
    pub limit: i64,
    pub dry_run: bool,
    pub source_zfs: Option<PathBuf>,
    pub hw_encrypted: bool,
}

#[derive(Debug, Clone)]
pub struct LtoRestoreArgs {
    pub backend_id: String,
    pub catalog_path: Option<PathBuf>,
    pub config_path: Option<PathBuf>,
    pub ltoarc_bin: String,
    pub sim_dir: Option<PathBuf>,
    pub drive: Option<String>,
    pub decrypt_key: Option<PathBuf>,
    pub volume_filter: Option<String>,
    pub lease_days: i32,
    pub dry_run: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LtoLocator {
    pub volume: String,
    pub offset: u64,
    pub rel_path: String,
}

impl LtoLocator {
    pub fn to_uri(&self) -> String {
        format!("lto://{}/{}/{}", self.volume, self.offset, self.rel_path)
    }
}

/// Parses an LTO locator of the form `lto://<volume>/<offset>/<rel_path>`.
pub fn parse_lto_locator(locator: &str) -> anyhow::Result<LtoLocator> {
    let trimmed = locator.trim();
    let Some(rest) = trimmed.strip_prefix("lto://") else {
        bail!("invalid LTO locator '{locator}': must start with 'lto://'");
    };

    let mut parts = rest.splitn(3, '/');
    let volume = parts
        .next()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("invalid LTO locator '{locator}': missing volume label"))?;
    let offset_str = parts
        .next()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("invalid LTO locator '{locator}': missing tape offset"))?;
    let rel_path = parts
        .next()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("invalid LTO locator '{locator}': missing relative path"))?;

    let offset: u64 = offset_str.parse().with_context(|| {
        format!("invalid LTO locator '{locator}': tape offset '{offset_str}' is not an integer")
    })?;

    let normalized_rel = normalize_safe_rel_path(rel_path)?;

    Ok(LtoLocator {
        volume: volume.to_string(),
        offset,
        rel_path: normalized_rel,
    })
}

fn normalize_safe_rel_path(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim().replace('\\', "/");
    let trimmed = trimmed.trim_start_matches("./");
    let mut parts = Vec::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(p) => {
                let s = p.to_str().context("non-UTF-8 path component in LTO rel_path")?;
                parts.push(s);
            }
            Component::CurDir => {}
            _ => bail!("unsafe relative path '{raw}' in LTO locator/catalog"),
        }
    }
    if parts.is_empty() {
        bail!("empty relative path in LTO locator/catalog");
    }
    Ok(parts.join("/"))
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CatalogEntry {
    #[serde(alias = "volume")]
    pub volume_label: String,
    #[serde(alias = "offset", deserialize_with = "deserialize_u64_flexible")]
    pub tape_offset: u64,
    #[serde(alias = "path")]
    pub rel_path: String,
}

fn deserialize_u64_flexible<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum NumOrStr {
        Num(u64),
        Str(String),
    }

    match NumOrStr::deserialize(deserializer)? {
        NumOrStr::Num(n) => Ok(n),
        NumOrStr::Str(s) => s
            .trim()
            .parse::<u64>()
            .map_err(serde::de::Error::custom),
    }
}

fn normalize_catalog_rel_path(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim().replace('\\', "/");
    let stripped = trimmed
        .strip_prefix(&format!("{ARCHIVE_ROOT_PREFIX}/"))
        .unwrap_or(&trimmed);
    normalize_safe_rel_path(stripped)
}

/// Parses JSON array rows produced by `sqlite3 -json <catalog> <query>`.
pub fn parse_catalog_json(json_output: &str) -> anyhow::Result<Vec<CatalogEntry>> {
    let trimmed = json_output.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let mut entries: Vec<CatalogEntry> = serde_json::from_str(trimmed)
        .context("failed parsing ltoarc SQLite catalog JSON rows")?;
    for entry in &mut entries {
        entry.rel_path = normalize_catalog_rel_path(&entry.rel_path)?;
    }
    Ok(entries)
}

#[derive(Debug, Clone)]
pub struct StagedBatchEntry {
    pub sha256: String,
    pub rel_path: String,
    pub size_bytes: u64,
}

/// Stages a temporary CAS directory of hardlinks (falling back to regular file copies across
/// filesystems — never symlinks, because `ltoarc` uses `symlink_metadata` and would archive the
/// symlink itself instead of file content).
pub async fn stage_batch_links(
    batch_dir: &Path,
    items: &[(String, PathBuf)],
) -> anyhow::Result<Vec<StagedBatchEntry>> {
    let mut staged = Vec::with_capacity(items.len());
    for (sha, source_path) in items {
        let sha = validate_sha256(sha)?;
        let rel = sharded_relative_path(&sha)?;
        let locator = sharded_locator(&sha)?;
        let link_path = batch_dir.join(&rel);

        if let Some(parent) = link_path.parent() {
            fs::create_dir_all(parent).await?;
        }

        if !fs::try_exists(&link_path).await? {
            if let Err(hardlink_err) = fs::hard_link(source_path, &link_path).await {
                fs::copy(source_path, &link_path).await.with_context(|| {
                    format!(
                        "failed hardlinking ({hardlink_err}) and copying {:?} -> {:?}",
                        source_path, link_path
                    )
                })?;
            }
        }

        let size_bytes = fs::metadata(source_path).await?.len();
        staged.push(StagedBatchEntry {
            sha256: sha,
            rel_path: locator,
            size_bytes,
        });
    }
    Ok(staged)
}

fn push_global_ltoarc_args(
    args: &mut Vec<String>,
    catalog_path: Option<&Path>,
    config_path: Option<&Path>,
    sim_dir: Option<&Path>,
) {
    if let Some(catalog) = catalog_path {
        args.push("--catalog".to_string());
        args.push(catalog.to_string_lossy().into_owned());
    }
    if let Some(config) = config_path {
        args.push("--config".to_string());
        args.push(config.to_string_lossy().into_owned());
    }
    if let Some(sim) = sim_dir {
        args.push("--sim".to_string());
        args.push(sim.to_string_lossy().into_owned());
        args.push("--sim-only".to_string());
    }
}

/// Encapsulates `ltoarc backup` CLI arguments in one place.
fn build_ltoarc_sync_args(args: &LtoSyncArgs, batch_dir: &Path) -> Vec<String> {
    let mut cli = Vec::new();
    push_global_ltoarc_args(
        &mut cli,
        args.catalog_path.as_deref(),
        args.config_path.as_deref(),
        args.sim_dir.as_deref(),
    );
    cli.push("backup".to_string());
    cli.push("--tape".to_string());
    cli.push(args.tape_set.clone());
    cli.push("--map".to_string());
    cli.push(format!(
        "{}={ARCHIVE_ROOT_PREFIX}",
        batch_dir.to_string_lossy()
    ));
    cli.push("--hash".to_string());
    cli.push("sha256".to_string());
    cli.push("--dedup".to_string());
    cli.push("all".to_string());
    cli.push("--job".to_string());
    cli.push(args.backend_id.clone());
    if let Some(drive) = &args.drive {
        cli.push("--drive".to_string());
        cli.push(drive.clone());
    }
    if let Some(key) = &args.encrypt_key {
        cli.push("--encrypt".to_string());
        cli.push(key.to_string_lossy().into_owned());
    }
    cli.push(batch_dir.to_string_lossy().into_owned());
    cli
}

/// Encapsulates `ltoarc restore` CLI arguments in one place.
fn build_ltoarc_restore_args(
    args: &LtoRestoreArgs,
    rel_paths: &[String],
    dest_dir: &Path,
) -> Vec<String> {
    let mut cli = Vec::new();
    push_global_ltoarc_args(
        &mut cli,
        args.catalog_path.as_deref(),
        args.config_path.as_deref(),
        args.sim_dir.as_deref(),
    );
    if let Some(key) = &args.decrypt_key {
        cli.push("--key".to_string());
        cli.push(key.to_string_lossy().into_owned());
    }
    cli.push("restore".to_string());
    cli.push("--to".to_string());
    cli.push(dest_dir.to_string_lossy().into_owned());
    cli.push("--strip-prefix".to_string());
    cli.push(ARCHIVE_ROOT_PREFIX.to_string());
    cli.push("--overwrite".to_string());
    if let Some(drive) = &args.drive {
        cli.push("--drive".to_string());
        cli.push(drive.clone());
    }
    for rel in rel_paths {
        cli.push(format!("{ARCHIVE_ROOT_PREFIX}/{rel}"));
    }
    cli
}

async fn query_sqlite_catalog(catalog_path: &Path) -> anyhow::Result<Vec<CatalogEntry>> {
    let query = env::var("LTOARC_CATALOG_QUERY")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_CATALOG_QUERY.to_string());

    let sqlite_bin = env::var("SQLITE3_BIN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "sqlite3".to_string());

    let output = Command::new(&sqlite_bin)
        .arg("-json")
        .arg(catalog_path)
        .arg(&query)
        .output()
        .await
        .with_context(|| {
            format!(
                "failed executing '{} -json {:?}' to read ltoarc catalog",
                sqlite_bin, catalog_path
            )
        })?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "sqlite3 catalog query failed (status {}): {}",
            output.status,
            stderr.trim()
        );
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_catalog_json(&stdout)
}

#[derive(Debug, sqlx::FromRow)]
struct StageInRow {
    id: Uuid,
    item_id: Option<Uuid>,
    blob_sha256: String,
    locator: String,
}

#[derive(Debug, Clone)]
pub struct OrderedRestoreRequest {
    pub id: Uuid,
    pub item_id: Option<Uuid>,
    pub blob_sha256: String,
    pub parsed: LtoLocator,
}

/// Sorts restore requests by `(volume, offset)` so the tape drive reads strictly linearly.
pub fn sort_restore_requests_by_tape_order(requests: &mut [OrderedRestoreRequest]) {
    requests.sort_by(|a, b| {
        a.parsed
            .volume
            .cmp(&b.parsed.volume)
            .then(a.parsed.offset.cmp(&b.parsed.offset))
            .then(a.parsed.rel_path.cmp(&b.parsed.rel_path))
    });
}

pub async fn run_sync(
    args: LtoSyncArgs,
    staging: &LocalFsStagingStore,
    default_zfs_dir: &Path,
) -> anyhow::Result<()> {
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
    .context("failed querying pending blob_replicas for LTO sync")?;

    if pending.is_empty() {
        info!(backend = %args.backend_id, "No pending blobs to archive to LTO");
        return Ok(());
    }

    // Prefer ZFS archive first so hardlinks stay on the same ZFS dataset as `batch_dir`.
    let mut resolved_items = Vec::new();
    for sha in &pending {
        let zfs_candidate = zfs_dir.join(sharded_relative_path(sha)?);
        if fs::try_exists(&zfs_candidate).await? {
            resolved_items.push((sha.clone(), zfs_candidate));
            continue;
        }
        match find_local_blob_source(staging, zfs_dir, sha).await? {
            Some(path) => resolved_items.push((sha.clone(), path)),
            None => warn!(sha256 = %sha, "Blob not found in staging or ZFS archive; skipping from LTO batch"),
        }
    }

    if resolved_items.is_empty() {
        warn!(backend = %args.backend_id, "No locally available blobs for LTO batch");
        return Ok(());
    }

    let batch_root = if fs::try_exists(zfs_dir).await.unwrap_or(false) {
        zfs_dir.join(".tmp")
    } else {
        staging.root().join(".tmp")
    };
    let batch_dir = batch_root.join(format!("lto-batch-{}", Uuid::now_v7()));
    fs::create_dir_all(&batch_dir).await?;
    let canonical_batch_dir = fs::canonicalize(&batch_dir)
        .await
        .unwrap_or_else(|_| batch_dir.clone());

    let staged_res = stage_batch_links(&canonical_batch_dir, &resolved_items).await;
    let staged = match staged_res {
        Ok(s) => s,
        Err(err) => {
            let _ = fs::remove_dir_all(&canonical_batch_dir).await;
            return Err(err);
        }
    };

    let cli_args = build_ltoarc_sync_args(&args, &canonical_batch_dir);
    let total_bytes: u64 = staged.iter().map(|e| e.size_bytes).sum();

    if args.dry_run {
        println!(
            "[dry-run] LTO sync batch: {} blobs ({} bytes)",
            staged.len(),
            total_bytes
        );
        println!(
            "[dry-run] Planned command: {} {}",
            args.ltoarc_bin,
            cli_args.join(" ")
        );
        for entry in &staged {
            println!("  {} ({} bytes)", entry.rel_path, entry.size_bytes);
        }
        let _ = fs::remove_dir_all(&canonical_batch_dir).await;
        return Ok(());
    }

    info!(
        backend = %args.backend_id,
        tape_set = %args.tape_set,
        blobs = staged.len(),
        total_bytes,
        bin = %args.ltoarc_bin,
        sim = args.sim_dir.is_some(),
        "Invoking ltoarc backup for sequential tape archive batch"
    );

    let output = Command::new(&args.ltoarc_bin)
        .args(&cli_args)
        .output()
        .await
        .with_context(|| format!("failed executing '{}'", args.ltoarc_bin));

    let _ = fs::remove_dir_all(&canonical_batch_dir).await;
    let output = output?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "ltoarc backup failed (status {}): {}",
            output.status,
            stderr.trim()
        );
    }

    let catalog_path = args.catalog_path.as_deref().context(
        "LTO catalog path is required after ltoarc sync (pass --catalog or set LTO_CATALOG_PATH)",
    )?;
    let catalog_entries = query_sqlite_catalog(catalog_path).await?;
    let catalog_map: HashMap<String, &CatalogEntry> = catalog_entries
        .iter()
        .map(|e| (e.rel_path.clone(), e))
        .collect();

    let is_encrypted = args.hw_encrypted || args.encrypt_key.is_some();
    let mut updated = 0usize;
    let mut missing_in_catalog = 0usize;

    for entry in &staged {
        let Some(cat) = catalog_map.get(&entry.rel_path) else {
            warn!(sha256 = %entry.sha256, rel_path = %entry.rel_path, "Blob missing from ltoarc catalog after sync; leaving pending");
            missing_in_catalog += 1;
            continue;
        };

        let locator = LtoLocator {
            volume: cat.volume_label.clone(),
            offset: cat.tape_offset,
            rel_path: cat.rel_path.clone(),
        }
        .to_uri();

        sqlx::query(
            "UPDATE blob_replicas
             SET status = 'synced',
                 locator = $3,
                 is_encrypted = $4,
                 last_verified_at = NOW(),
                 updated_at = NOW()
             WHERE blob_sha256 = $1 AND backend_id = $2",
        )
        .bind(&entry.sha256)
        .bind(&args.backend_id)
        .bind(&locator)
        .bind(is_encrypted)
        .execute(&pool)
        .await
        .with_context(|| format!("failed updating blob_replicas for {}", entry.sha256))?;

        updated += 1;
    }

    info!(
        backend = %args.backend_id,
        updated,
        missing_in_catalog,
        "Completed LTO batch sync and catalog writeback"
    );
    Ok(())
}

pub async fn run_restore(
    args: LtoRestoreArgs,
    staging: &LocalFsStagingStore,
) -> anyhow::Result<()> {
    let pool = connect_pg_from_env().await?;

    let rows: Vec<StageInRow> = sqlx::query_as(
        "SELECT id, item_id, blob_sha256, locator
         FROM stage_in_requests
         WHERE backend_id = $1 AND status = 'queued'
         ORDER BY requested_at ASC",
    )
    .bind(&args.backend_id)
    .fetch_all(&pool)
    .await
    .context("failed querying queued stage_in_requests for LTO restore")?;

    if rows.is_empty() {
        info!(backend = %args.backend_id, "No queued LTO stage-in requests");
        return Ok(());
    }

    let mut ordered = Vec::with_capacity(rows.len());
    for row in rows {
        match parse_lto_locator(&row.locator) {
            Ok(parsed) => ordered.push(OrderedRestoreRequest {
                id: row.id,
                item_id: row.item_id,
                blob_sha256: row.blob_sha256,
                parsed,
            }),
            Err(err) => {
                let err_msg = err.to_string();
                error!(request_id = %row.id, locator = %row.locator, error = %err_msg, "Invalid LTO locator");
                if !args.dry_run {
                    let _ = sqlx::query(
                        "UPDATE stage_in_requests SET status = 'failed', error_message = $2 WHERE id = $1",
                    )
                    .bind(row.id)
                    .bind(&err_msg)
                    .execute(&pool)
                    .await;
                }
            }
        }
    }

    sort_restore_requests_by_tape_order(&mut ordered);

    let mut by_volume: BTreeMap<String, Vec<OrderedRestoreRequest>> = BTreeMap::new();
    for req in ordered {
        if let Some(filter) = &args.volume_filter {
            if !req.parsed.volume.eq_ignore_ascii_case(filter) {
                continue;
            }
        }
        by_volume
            .entry(req.parsed.volume.clone())
            .or_default()
            .push(req);
    }

    if by_volume.is_empty() {
        info!(backend = %args.backend_id, volume_filter = ?args.volume_filter, "No matching queued LTO stage-in requests");
        return Ok(());
    }

    let restore_dir = staging
        .root()
        .join(".tmp")
        .join(format!("lto-restore-{}", Uuid::now_v7()));

    if args.dry_run {
        for (volume, reqs) in &by_volume {
            let rel_paths: Vec<String> = reqs.iter().map(|r| r.parsed.rel_path.clone()).collect();
            let cli_args = build_ltoarc_restore_args(&args, &rel_paths, &restore_dir.join(volume));
            println!(
                "[dry-run] Volume '{}' ({} blobs, linear tape order):",
                volume,
                reqs.len()
            );
            println!(
                "[dry-run] Planned command: {} {}",
                args.ltoarc_bin,
                cli_args.join(" ")
            );
            for r in reqs {
                println!(
                    "  offset={} path={} sha256={}",
                    r.parsed.offset, r.parsed.rel_path, r.blob_sha256
                );
            }
        }
        return Ok(());
    }

    let jetstream = connect_nats_best_effort().await;
    fs::create_dir_all(&restore_dir).await?;

    let mut completed = 0usize;
    let mut failed = 0usize;

    for (volume, reqs) in &by_volume {
        for req in reqs {
            sqlx::query(
                "UPDATE stage_in_requests SET status = 'in_progress', error_message = NULL WHERE id = $1",
            )
            .bind(req.id)
            .execute(&pool)
            .await?;
        }

        let vol_dir = restore_dir.join(volume);
        fs::create_dir_all(&vol_dir).await?;
        let rel_paths: Vec<String> = reqs.iter().map(|r| r.parsed.rel_path.clone()).collect();
        let cli_args = build_ltoarc_restore_args(&args, &rel_paths, &vol_dir);

        info!(
            backend = %args.backend_id,
            %volume,
            count = reqs.len(),
            "Invoking ltoarc restore in linear tape order"
        );

        let output = Command::new(&args.ltoarc_bin)
            .args(&cli_args)
            .output()
            .await
            .with_context(|| format!("failed executing '{}' restore for volume '{volume}'", args.ltoarc_bin))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            let err_msg = format!(
                "ltoarc restore failed for volume '{volume}' (status {}): {}",
                output.status,
                stderr.trim()
            );
            error!(%volume, error = %err_msg);
            for req in reqs {
                let _ = sqlx::query(
                    "UPDATE stage_in_requests SET status = 'failed', error_message = $2 WHERE id = $1",
                )
                .bind(req.id)
                .bind(&err_msg)
                .execute(&pool)
                .await;
                failed += 1;
            }
            continue;
        }

        for req in reqs {
            let restored_path = vol_dir.join(&req.parsed.rel_path);
            let result: anyhow::Result<()> = async {
                let expected_sha = validate_sha256(&req.blob_sha256)?;
                verify_file_sha256(&restored_path, &expected_sha).await?;
                let staged = staging.put_file(&restored_path).await?;
                if staged.sha256 != expected_sha {
                    let _ = staging.remove(&staged.sha256).await;
                    bail!(
                        "SHA-256 mismatch after LTO restore commit: expected {expected_sha}, got {}",
                        staged.sha256
                    );
                }
                Ok(())
            }
            .await;

            match result {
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
                    let err_msg = err.to_string();
                    let _ = sqlx::query(
                        "UPDATE stage_in_requests SET status = 'failed', error_message = $2 WHERE id = $1",
                    )
                    .bind(req.id)
                    .bind(&err_msg)
                    .execute(&pool)
                    .await;
                    error!(request_id = %req.id, sha256 = %req.blob_sha256, error = %err_msg, "LTO restored file failed verification");
                    failed += 1;
                }
            }
        }
    }

    let _ = fs::remove_dir_all(&restore_dir).await;
    info!(
        backend = %args.backend_id,
        completed,
        failed,
        "Completed LTO batch restore"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use tempfile::TempDir;

    #[test]
    fn test_parse_lto_locator_and_tape_order_sort() -> anyhow::Result<()> {
        let loc = parse_lto_locator("lto://LTO6-0002/8192/ab/cd/deadbeef")?;
        assert_eq!(loc.volume, "LTO6-0002");
        assert_eq!(loc.offset, 8192);
        assert_eq!(loc.rel_path, "ab/cd/deadbeef");
        assert_eq!(loc.to_uri(), "lto://LTO6-0002/8192/ab/cd/deadbeef");

        assert!(parse_lto_locator("s3://bucket/key").is_err());
        assert!(parse_lto_locator("lto://VOL/notanint/ab/cd/x").is_err());
        assert!(parse_lto_locator("lto://VOL/100/../escape").is_err());

        let mut reqs = vec![
            OrderedRestoreRequest {
                id: Uuid::now_v7(),
                item_id: None,
                blob_sha256: "b".repeat(64),
                parsed: parse_lto_locator("lto://LTO6-0002/500/bb/bb/file2")?,
            },
            OrderedRestoreRequest {
                id: Uuid::now_v7(),
                item_id: None,
                blob_sha256: "a".repeat(64),
                parsed: parse_lto_locator("lto://LTO6-0001/9000/aa/aa/file3")?,
            },
            OrderedRestoreRequest {
                id: Uuid::now_v7(),
                item_id: None,
                blob_sha256: "c".repeat(64),
                parsed: parse_lto_locator("lto://LTO6-0001/1024/cc/cc/file1")?,
            },
        ];

        sort_restore_requests_by_tape_order(&mut reqs);
        assert_eq!(reqs[0].parsed.volume, "LTO6-0001");
        assert_eq!(reqs[0].parsed.offset, 1024);
        assert_eq!(reqs[1].parsed.volume, "LTO6-0001");
        assert_eq!(reqs[1].parsed.offset, 9000);
        assert_eq!(reqs[2].parsed.volume, "LTO6-0002");
        assert_eq!(reqs[2].parsed.offset, 500);
        Ok(())
    }

    #[test]
    fn test_parse_catalog_json_rows() -> anyhow::Result<()> {
        let json = r#"[
            {"volume_label": "DC8001L8", "tape_offset": 1024, "rel_path": "/sciuromorpha/blobs/ab/cd/0123"},
            {"volume": "DC8001L8", "offset": "4096", "path": "ef/01/4567"}
        ]"#;
        let rows = parse_catalog_json(json)?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].volume_label, "DC8001L8");
        assert_eq!(rows[0].tape_offset, 1024);
        assert_eq!(rows[0].rel_path, "ab/cd/0123");
        assert_eq!(rows[1].tape_offset, 4096);
        assert_eq!(rows[1].rel_path, "ef/01/4567");

        assert!(parse_catalog_json("   ")?.is_empty());
        Ok(())
    }

    #[test]
    fn test_build_ltoarc_cli_args() {
        let sync_args = LtoSyncArgs {
            backend_id: "lto-main".to_string(),
            tape_set: "DC8001L8..DC8008L8".to_string(),
            catalog_path: Some(PathBuf::from("/srv/cat.db")),
            config_path: Some(PathBuf::from("/etc/ltoarc.toml")),
            ltoarc_bin: "ltoarc".to_string(),
            sim_dir: Some(PathBuf::from("/tmp/sim-world")),
            drive: Some("lto8-1".to_string()),
            encrypt_key: Some(PathBuf::from("/root/ltoarc.key")),
            limit: 100,
            dry_run: false,
            source_zfs: None,
            hw_encrypted: false,
        };
        let sync_cli = build_ltoarc_sync_args(&sync_args, Path::new("/mnt/zfs-hot/.tmp/batch1"));
        assert_eq!(
            sync_cli,
            vec![
                "--catalog",
                "/srv/cat.db",
                "--config",
                "/etc/ltoarc.toml",
                "--sim",
                "/tmp/sim-world",
                "--sim-only",
                "backup",
                "--tape",
                "DC8001L8..DC8008L8",
                "--map",
                "/mnt/zfs-hot/.tmp/batch1=/sciuromorpha/blobs",
                "--hash",
                "sha256",
                "--dedup",
                "all",
                "--job",
                "lto-main",
                "--drive",
                "lto8-1",
                "--encrypt",
                "/root/ltoarc.key",
                "/mnt/zfs-hot/.tmp/batch1",
            ]
        );

        let restore_args = LtoRestoreArgs {
            backend_id: "lto-main".to_string(),
            catalog_path: Some(PathBuf::from("/srv/cat.db")),
            config_path: None,
            ltoarc_bin: "ltoarc".to_string(),
            sim_dir: Some(PathBuf::from("/tmp/sim-world")),
            drive: Some("lto8-1".to_string()),
            decrypt_key: Some(PathBuf::from("/root/ltoarc.key")),
            volume_filter: None,
            lease_days: 7,
            dry_run: false,
        };
        let restore_cli = build_ltoarc_restore_args(
            &restore_args,
            &["ab/cd/0123".to_string()],
            Path::new("/tmp/out"),
        );
        assert_eq!(
            restore_cli,
            vec![
                "--catalog",
                "/srv/cat.db",
                "--sim",
                "/tmp/sim-world",
                "--sim-only",
                "--key",
                "/root/ltoarc.key",
                "restore",
                "--to",
                "/tmp/out",
                "--strip-prefix",
                "/sciuromorpha/blobs",
                "--overwrite",
                "--drive",
                "lto8-1",
                "/sciuromorpha/blobs/ab/cd/0123",
            ]
        );
    }

    #[tokio::test]
    async fn test_stage_batch_links() -> anyhow::Result<()> {
        let staging_dir = TempDir::new()?;
        let batch_dir = TempDir::new()?;
        let staging = LocalFsStagingStore::new(staging_dir.path());

        let payload = b"lto sequential batch hardlink staging payload";
        let mut cursor = Cursor::new(payload);
        let staged_obj = staging.put_reader(&mut cursor).await?;
        let src_path = staging.resolve_path(&staged_obj.sha256)?;

        let entries = stage_batch_links(
            batch_dir.path(),
            &[(staged_obj.sha256.clone(), src_path)],
        )
        .await?;

        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].size_bytes, payload.len() as u64);

        let linked_path = batch_dir.path().join(&entries[0].rel_path);
        assert!(fs::try_exists(&linked_path).await?);
        assert!(!fs::symlink_metadata(&linked_path).await?.file_type().is_symlink());
        assert_eq!(fs::read(&linked_path).await?, payload);
        Ok(())
    }
}
