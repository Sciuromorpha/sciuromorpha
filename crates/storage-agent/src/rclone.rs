use std::env;
use std::path::{Component, Path, PathBuf};

use anyhow::{bail, Context};
use async_nats::jetstream;
use sciuromorpha_common::{
    LocalFsStagingStore, ReplicateBlobCmd, StageInBlobCmd, StagingStore,
};
use serde::Deserialize;
use tokio::fs;
use tokio::process::Command;
use tracing::info;
use uuid::Uuid;

use crate::{
    publish_storage_stage_ready, publish_storage_synced, sharded_locator, verify_file_sha256,
};

#[derive(Debug, Clone)]
pub struct RcloneConfig {
    pub remote: String,
    pub remote_name: String,
    pub backend_id: String,
    pub bin: String,
    pub config_path: Option<PathBuf>,
}

impl RcloneConfig {
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let Some(raw_remote) = env::var("RCLONE_REMOTE")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
        else {
            return Ok(None);
        };

        let remote = raw_remote.trim_end_matches('/').to_string();
        let Some((remote_name, _)) = remote.split_once(':') else {
            bail!(
                "invalid RCLONE_REMOTE '{raw_remote}': expected '<remote_name>:<path>' (e.g. 'crypt-cloud:sciuromorpha-vault')"
            );
        };
        let remote_name = remote_name.trim().to_string();
        if remote_name.is_empty() {
            bail!("invalid RCLONE_REMOTE '{raw_remote}': remote name before ':' cannot be empty");
        }

        let backend_id = env::var("RCLONE_BACKEND_ID")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "rclone-crypt".to_string());

        let bin = env::var("RCLONE_BIN")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "rclone".to_string());

        let config_path = env::var("RCLONE_CONFIG")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);

        Ok(Some(Self {
            remote,
            remote_name,
            backend_id,
            bin,
            config_path,
        }))
    }

    pub fn remote_object_path(&self, locator: &str) -> String {
        let clean = locator.trim_start_matches('/');
        if self.remote.ends_with(':') {
            format!("{}{}", self.remote, clean)
        } else {
            format!("{}/{}", self.remote, clean)
        }
    }

    fn base_command(&self) -> Command {
        let mut cmd = Command::new(&self.bin);
        if let Some(cfg) = &self.config_path {
            cmd.arg("--config").arg(cfg);
        }
        cmd
    }

    /// Verifies that the configured rclone remote is strictly of type `crypt`.
    /// External cloud storage is assumed untrusted; raw unencrypted blobs must never be uploaded.
    pub async fn verify_crypt_remote(&self) -> anyhow::Result<()> {
        let output = self
            .base_command()
            .args(["listremotes", "--long"])
            .output()
            .await
            .with_context(|| {
                format!(
                    "failed executing '{} listremotes --long' to verify rclone crypt remote",
                    self.bin
                )
            })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            bail!(
                "rclone listremotes --long failed (status {}): {}",
                output.status,
                stderr.trim()
            );
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        let remote_type = parse_rclone_remote_type(&stdout, &self.remote_name)?;
        if remote_type != "crypt" {
            bail!(
                "REFUSED: rclone remote '{}' has type '{}', but only 'crypt' remotes are allowed for untrusted external cloud backups; raw unencrypted blobs must never be uploaded",
                self.remote_name,
                remote_type
            );
        }

        Ok(())
    }
}

/// Parses `rclone listremotes --long` output and returns the backend type for `remote_name`.
pub fn parse_rclone_remote_type(output: &str, remote_name: &str) -> anyhow::Result<String> {
    let expected_prefix = format!("{}:", remote_name.trim().trim_end_matches(':'));
    for line in output.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(name_col) = parts.next() else {
            continue;
        };
        let Some(type_col) = parts.next() else {
            continue;
        };
        if name_col == expected_prefix {
            return Ok(type_col.to_ascii_lowercase());
        }
    }

    bail!(
        "rclone remote '{}' not found in `rclone listremotes --long` output",
        remote_name
    )
}

#[derive(Debug, Deserialize)]
struct RcloneSizeJson {
    count: u64,
    bytes: u64,
}

async fn query_remote_size(
    cfg: &RcloneConfig,
    remote_target: &str,
) -> anyhow::Result<Option<RcloneSizeJson>> {
    let output = cfg
        .base_command()
        .args(["size", "--json", remote_target])
        .output()
        .await
        .with_context(|| format!("failed executing rclone size --json for '{remote_target}'"))?;

    if !output.status.success() {
        return Ok(None);
    }

    let parsed: RcloneSizeJson = serde_json::from_slice(&output.stdout).with_context(|| {
        format!(
            "failed parsing rclone size --json output for '{remote_target}': {}",
            String::from_utf8_lossy(&output.stdout).trim()
        )
    })?;
    Ok(Some(parsed))
}

fn resolve_rclone_locator(expected_sha: &str, locator: &str) -> anyhow::Result<String> {
    let trimmed = locator.trim();
    if trimmed.is_empty() {
        return sharded_locator(expected_sha);
    }

    let mut clean_parts = Vec::new();
    for component in Path::new(trimmed).components() {
        match component {
            Component::Normal(part) => {
                let s = part
                    .to_str()
                    .context("non-UTF-8 component in rclone locator")?;
                clean_parts.push(s);
            }
            _ => {
                bail!(
                    "invalid rclone locator '{locator}': path traversal or absolute paths are not allowed"
                );
            }
        }
    }

    if clean_parts.is_empty() {
        return sharded_locator(expected_sha);
    }

    Ok(clean_parts.join("/"))
}

pub async fn replicate_to_rclone(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    cfg: &RcloneConfig,
    cmd: &ReplicateBlobCmd,
) -> anyhow::Result<()> {
    // Re-verify crypt remote before every upload so a modified rclone.conf can never leak plaintext.
    cfg.verify_crypt_remote().await?;

    let locator = sharded_locator(&cmd.blob_sha256)?;
    let expected_sha = &locator[6..];
    let remote_target = cfg.remote_object_path(&locator);

    let staged_path = staging
        .local_path(expected_sha)?
        .context("staging store did not provide a local filesystem path")?;
    verify_file_sha256(&staged_path, expected_sha).await?;
    let expected_size = fs::metadata(&staged_path)
        .await
        .with_context(|| format!("failed reading metadata for {:?}", staged_path))?
        .len();

    let already_synced = matches!(
        query_remote_size(cfg, &remote_target).await?,
        Some(sz) if sz.count == 1 && sz.bytes == expected_size
    );

    if already_synced {
        info!(
            sha256 = %expected_sha,
            backend = %cmd.backend_id,
            %remote_target,
            "Blob already exists in rclone crypt remote with matching size; skipping upload"
        );
    } else {
        let output = cfg
            .base_command()
            .arg("copyto")
            .arg(&staged_path)
            .arg(&remote_target)
            .output()
            .await
            .with_context(|| {
                format!("failed executing rclone copyto for blob {expected_sha} to {remote_target}")
            })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            bail!(
                "rclone copyto to '{remote_target}' failed (status {}): {}",
                output.status,
                stderr.trim()
            );
        }

        let verified = query_remote_size(cfg, &remote_target)
            .await?
            .with_context(|| format!("remote object '{remote_target}' not found after upload"))?;
        if verified.count < 1 || verified.bytes != expected_size {
            bail!(
                "rclone post-upload verification mismatch for '{remote_target}': expected 1 object of {expected_size} bytes, got count={} bytes={}",
                verified.count,
                verified.bytes
            );
        }
    }

    publish_storage_synced(jetstream, expected_sha, &cmd.backend_id, &locator, true).await?;

    info!(
        sha256 = %expected_sha,
        backend = %cmd.backend_id,
        %locator,
        "Replicated encrypted blob via rclone crypt and published StorageSyncedEvt"
    );
    Ok(())
}

pub async fn stage_in_from_rclone(
    jetstream: &jetstream::Context,
    staging: &LocalFsStagingStore,
    cfg: &RcloneConfig,
    cmd: &StageInBlobCmd,
) -> anyhow::Result<()> {
    cfg.verify_crypt_remote().await?;

    let expected_sha = sciuromorpha_common::validate_sha256(&cmd.blob_sha256)?;
    let locator = resolve_rclone_locator(&expected_sha, &cmd.locator)?;
    let remote_source = cfg.remote_object_path(&locator);

    let tmp_dir = staging.root().join(".tmp");
    fs::create_dir_all(&tmp_dir).await?;
    let tmp_path = tmp_dir.join(format!("rclone-stagein-{}.part", Uuid::now_v7()));

    let output = cfg
        .base_command()
        .arg("copyto")
        .arg(&remote_source)
        .arg(&tmp_path)
        .output()
        .await
        .with_context(|| {
            format!("failed executing rclone copyto from '{remote_source}' to {:?}", tmp_path)
        })?;

    if !output.status.success() {
        let _ = fs::remove_file(&tmp_path).await;
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!(
            "rclone copyto from '{remote_source}' failed (status {}): {}",
            output.status,
            stderr.trim()
        );
    }

    let put_res = staging.put_file(&tmp_path).await;
    let _ = fs::remove_file(&tmp_path).await;
    let staged = put_res
        .with_context(|| format!("failed committing downloaded rclone blob {expected_sha}"))?;

    if staged.sha256 != expected_sha {
        let _ = staging.remove(&staged.sha256).await;
        bail!(
            "SHA-256 integrity mismatch during rclone stage-in: expected {expected_sha}, got {}",
            staged.sha256
        );
    }

    publish_storage_stage_ready(jetstream, cmd.item_id, &expected_sha, &cmd.backend_id).await?;

    info!(
        sha256 = %expected_sha,
        backend = %cmd.backend_id,
        %locator,
        "Staged blob in from rclone crypt remote and published StorageStageReadyEvt"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_rclone_remote_type_accepts_crypt_and_rejects_unencrypted() -> anyhow::Result<()> {
        let sample = "\
crypt-cloud:  crypt
gdrive-raw:   drive
aws-bucket:   s3
b2-archive:   b2
";
        assert_eq!(parse_rclone_remote_type(sample, "crypt-cloud")?, "crypt");

        for unencrypted in [("gdrive-raw", "drive"), ("aws-bucket", "s3"), ("b2-archive", "b2")] {
            let detected = parse_rclone_remote_type(sample, unencrypted.0)?;
            assert_eq!(detected, unencrypted.1);
            assert_ne!(detected, "crypt");
        }

        assert!(parse_rclone_remote_type(sample, "nonexistent").is_err());
        Ok(())
    }

    #[test]
    fn test_remote_object_path_formatting() {
        let with_subdir = RcloneConfig {
            remote: "crypt-cloud:sciuromorpha-vault".to_string(),
            remote_name: "crypt-cloud".to_string(),
            backend_id: "rclone-crypt".to_string(),
            bin: "rclone".to_string(),
            config_path: None,
        };
        assert_eq!(
            with_subdir.remote_object_path("ab/cd/sha"),
            "crypt-cloud:sciuromorpha-vault/ab/cd/sha"
        );

        let root_only = RcloneConfig {
            remote: "crypt-cloud:".to_string(),
            ..with_subdir
        };
        assert_eq!(
            root_only.remote_object_path("ab/cd/sha"),
            "crypt-cloud:ab/cd/sha"
        );
    }
}
