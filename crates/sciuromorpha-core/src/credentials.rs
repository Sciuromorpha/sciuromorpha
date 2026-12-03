use std::env;
use std::path::{Path, PathBuf};

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use anyhow::{anyhow, bail, Context};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use chrono::{DateTime, Utc};
use rand::rngs::OsRng;
use rand::RngCore;
use sciuromorpha_common::ephemeral_cookie_path;
use serde::Serialize;
use sha2::{Digest, Sha256};
use sqlx::{PgPool, Row};
use tracing::warn;
use url::Url;
use uuid::Uuid;

const DEV_MASTER_KEY_SEED: &[u8] = b"sciuromorpha-dev-insecure-master-key-do-not-use-in-prod";
const AES_GCM_NONCE_LEN: usize = 12;

/// AES-256-GCM cipher for encrypting extractor credentials at rest in PostgreSQL.
#[derive(Clone)]
pub struct CredentialCipher {
    key: [u8; 32],
}

impl CredentialCipher {
    pub fn from_key(key: [u8; 32]) -> Self {
        Self { key }
    }

    /// Loads the 256-bit master key from `CREDENTIALS_MASTER_KEY`.
    /// - If 64 ASCII hex chars, decodes directly into 32 bytes.
    /// - Otherwise hashes the arbitrary string with SHA-256 into 32 bytes.
    /// - If unset and `dev_owner_mode` is true, derives a deterministic dev key with a warning.
    /// - If unset and `dev_owner_mode` is false, fails startup.
    pub fn from_env(dev_owner_mode: bool) -> anyhow::Result<Self> {
        let raw = env::var("CREDENTIALS_MASTER_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        match raw {
            Some(val) => Ok(Self::from_secret_str(&val)),
            None if dev_owner_mode => {
                warn!(
                    "CREDENTIALS_MASTER_KEY is not set; deriving deterministic dev key because DEV_OWNER_MODE=true"
                );
                let digest = Sha256::digest(DEV_MASTER_KEY_SEED);
                let mut key = [0u8; 32];
                key.copy_from_slice(&digest);
                Ok(Self { key })
            }
            None => bail!(
                "CREDENTIALS_MASTER_KEY must be set when DEV_OWNER_MODE=false"
            ),
        }
    }

    pub fn from_secret_str(secret: &str) -> Self {
        if secret.len() == 64 && secret.bytes().all(|b| b.is_ascii_hexdigit()) {
            if let Ok(decoded) = hex::decode(secret) {
                if decoded.len() == 32 {
                    let mut key = [0u8; 32];
                    key.copy_from_slice(&decoded);
                    return Self { key };
                }
            }
        }
        let digest = Sha256::digest(secret.as_bytes());
        let mut key = [0u8; 32];
        key.copy_from_slice(&digest);
        Self { key }
    }

    /// Encrypts plaintext using AES-256-GCM with a fresh 96-bit CSPRNG nonce.
    /// Returns `(ciphertext, nonce)`.
    pub fn encrypt(&self, plaintext: &[u8]) -> anyhow::Result<(Vec<u8>, Vec<u8>)> {
        let cipher = Aes256Gcm::new_from_slice(&self.key)
            .map_err(|_| anyhow!("invalid AES-256-GCM key length"))?;

        let mut nonce_bytes = [0u8; AES_GCM_NONCE_LEN];
        OsRng.fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);

        let ciphertext = cipher
            .encrypt(nonce, plaintext)
            .map_err(|_| anyhow!("AES-256-GCM encryption failed"))?;

        Ok((ciphertext, nonce_bytes.to_vec()))
    }

    /// Decrypts ciphertext using AES-256-GCM with the provided 96-bit nonce.
    pub fn decrypt(&self, ciphertext: &[u8], nonce: &[u8]) -> anyhow::Result<Vec<u8>> {
        if nonce.len() != AES_GCM_NONCE_LEN {
            bail!(
                "invalid AES-256-GCM nonce length: expected {AES_GCM_NONCE_LEN}, got {}",
                nonce.len()
            );
        }
        let cipher = Aes256Gcm::new_from_slice(&self.key)
            .map_err(|_| anyhow!("invalid AES-256-GCM key length"))?;
        let nonce = Nonce::from_slice(nonce);

        cipher
            .decrypt(nonce, ciphertext)
            .map_err(|_| anyhow!("AES-256-GCM decryption failed (wrong key or tampered payload)"))
    }
}

/// Generates a PKCE `(code_verifier, code_challenge)` pair using 32 random bytes + S256.
pub fn generate_pkce_pair() -> (String, String) {
    let mut verifier_bytes = [0u8; 32];
    OsRng.fill_bytes(&mut verifier_bytes);
    let code_verifier = URL_SAFE_NO_PAD.encode(verifier_bytes);
    let code_challenge = pkce_s256_challenge(&code_verifier);
    (code_verifier, code_challenge)
}

/// Computes the RFC 7636 S256 PKCE `code_challenge = BASE64URL(SHA256(verifier))`.
pub fn pkce_s256_challenge(code_verifier: &str) -> String {
    let digest = Sha256::digest(code_verifier.as_bytes());
    URL_SAFE_NO_PAD.encode(digest)
}

/// Generates a URL-safe random OAuth `state` nonce.
pub fn generate_oauth_state() -> String {
    let mut state_bytes = [0u8; 24];
    OsRng.fill_bytes(&mut state_bytes);
    URL_SAFE_NO_PAD.encode(state_bytes)
}

/// Normalizes a domain or URL into a lowercase hostname without leading dots or ports.
pub fn normalize_domain(input: &str) -> String {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Ok(parsed) = Url::parse(trimmed) {
        if let Some(host) = parsed.host_str() {
            return host.trim_matches('.').to_ascii_lowercase();
        }
    }
    let without_path = trimmed.split(['/', '?', '#']).next().unwrap_or(trimmed);
    let without_port = without_path
        .split(':')
        .next()
        .unwrap_or(without_path);
    without_port.trim_matches('.').to_ascii_lowercase()
}

/// Extracts the normalized lowercase hostname from a URL string.
pub fn extract_host_from_url(raw_url: &str) -> Option<String> {
    let parsed = Url::parse(raw_url.trim()).ok()?;
    let host = parsed.host_str()?.trim_matches('.').to_ascii_lowercase();
    if host.is_empty() {
        None
    } else {
        Some(host)
    }
}

/// Returns candidate domains from most specific to root domain (at least 2 labels).
/// E.g., `"www.bilibili.com"` -> `["www.bilibili.com", "bilibili.com"]`.
pub fn domain_candidates(host: &str) -> Vec<String> {
    let normalized = normalize_domain(host);
    if normalized.is_empty() {
        return Vec::new();
    }
    let labels: Vec<&str> = normalized.split('.').filter(|s| !s.is_empty()).collect();
    if labels.len() <= 1 {
        return vec![normalized];
    }
    let mut out = Vec::with_capacity(labels.len().saturating_sub(1));
    for start in 0..=(labels.len() - 2) {
        out.push(labels[start..].join("."));
    }
    out
}

/// Maps a URL hostname to a known OAuth provider name if applicable.
pub fn oauth_provider_for_host(host: &str) -> Option<&'static str> {
    let h = host.to_ascii_lowercase();
    if h == "pixiv.net" || h.ends_with(".pixiv.net") {
        Some("pixiv")
    } else if h == "reddit.com" || h.ends_with(".reddit.com") || h == "redd.it" {
        Some("reddit")
    } else if h == "flickr.com" || h.ends_with(".flickr.com") || h == "flic.kr" {
        Some("flickr")
    } else if h == "deviantart.com" || h.ends_with(".deviantart.com") {
        Some("deviantart")
    } else {
        None
    }
}

/// Safe public summary of a stored credential (never exposes secrets).
#[derive(Debug, Clone, Serialize)]
pub struct CredentialSummary {
    pub id: Uuid,
    pub provider: String,
    pub domain: String,
    pub credential_type: String,
    pub meta: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Encrypts `plaintext_payload` and upserts into `extractor_credentials` on `(provider, domain)`.
pub async fn upsert_credential(
    db: &PgPool,
    cipher: &CredentialCipher,
    provider: &str,
    domain: &str,
    credential_type: &str,
    plaintext_payload: &[u8],
    meta: &serde_json::Value,
) -> anyhow::Result<CredentialSummary> {
    let (encrypted_payload, nonce) = cipher.encrypt(plaintext_payload)?;
    let id = Uuid::now_v7();

    let row = sqlx::query(
        r#"
        INSERT INTO extractor_credentials (
            id, provider, domain, credential_type, encrypted_payload, nonce, meta
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        ON CONFLICT (provider, domain) DO UPDATE SET
            credential_type   = EXCLUDED.credential_type,
            encrypted_payload = EXCLUDED.encrypted_payload,
            nonce             = EXCLUDED.nonce,
            meta              = EXCLUDED.meta,
            updated_at        = NOW()
        RETURNING id, provider, domain, credential_type, meta, created_at, updated_at
        "#,
    )
    .bind(id)
    .bind(provider)
    .bind(domain)
    .bind(credential_type)
    .bind(&encrypted_payload)
    .bind(&nonce)
    .bind(meta)
    .fetch_one(db)
    .await
    .context("failed to upsert extractor credential")?;

    Ok(CredentialSummary {
        id: row.try_get("id")?,
        provider: row.try_get("provider")?,
        domain: row.try_get("domain")?,
        credential_type: row.try_get("credential_type")?,
        meta: row.try_get("meta")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

/// Lists all stored credentials without secret payloads.
pub async fn list_credentials(db: &PgPool) -> Result<Vec<CredentialSummary>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT id, provider, domain, credential_type, meta, created_at, updated_at
        FROM extractor_credentials
        ORDER BY updated_at DESC, provider ASC, domain ASC
        "#,
    )
    .fetch_all(db)
    .await?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(CredentialSummary {
            id: row.try_get("id")?,
            provider: row.try_get("provider")?,
            domain: row.try_get("domain")?,
            credential_type: row.try_get("credential_type")?,
            meta: row.try_get("meta")?,
            created_at: row.try_get("created_at")?,
            updated_at: row.try_get("updated_at")?,
        });
    }
    Ok(out)
}

/// Deletes a stored credential by ID. Returns `true` if a row was deleted.
pub async fn delete_credential(db: &PgPool, id: Uuid) -> Result<bool, sqlx::Error> {
    let res = sqlx::query("DELETE FROM extractor_credentials WHERE id = $1")
        .bind(id)
        .execute(db)
        .await?;
    Ok(res.rows_affected() > 0)
}

/// Fetches and decrypts a credential payload as UTF-8 string for `(provider, domain)`.
pub async fn get_decrypted_credential(
    db: &PgPool,
    cipher: &CredentialCipher,
    provider: &str,
    domain: &str,
) -> anyhow::Result<Option<String>> {
    let row = sqlx::query(
        r#"
        SELECT encrypted_payload, nonce
        FROM extractor_credentials
        WHERE provider = $1 AND domain = $2
        "#,
    )
    .bind(provider)
    .bind(domain)
    .fetch_optional(db)
    .await
    .context("failed querying extractor_credentials")?;

    let Some(row) = row else {
        return Ok(None);
    };

    let encrypted_payload: Vec<u8> = row.try_get("encrypted_payload")?;
    let nonce: Vec<u8> = row.try_get("nonce")?;
    let decrypted = cipher.decrypt(&encrypted_payload, &nonce)?;
    let text = String::from_utf8(decrypted)
        .context("decrypted credential payload is not valid UTF-8")?;
    Ok(Some(text))
}

/// Resolves the best-matching hosted Netscape cookie file for a target hostname
/// (exact host match first, then parent root domains).
pub async fn find_matching_cookie_credential(
    db: &PgPool,
    cipher: &CredentialCipher,
    host: &str,
) -> anyhow::Result<Option<String>> {
    for candidate in domain_candidates(host) {
        if let Some(cookies_txt) =
            get_decrypted_credential(db, cipher, "cookie", &candidate).await?
        {
            return Ok(Some(cookies_txt));
        }
    }
    Ok(None)
}

/// Checks whether a hosted credential (provider OAuth token or domain cookie) exists for `url`.
/// Returns a human-readable description if found.
pub async fn check_credential_status_for_url(
    db: &PgPool,
    raw_url: &str,
) -> Result<Option<String>, sqlx::Error> {
    let Some(host) = extract_host_from_url(raw_url) else {
        return Ok(None);
    };

    if let Some(provider) = oauth_provider_for_host(&host) {
        let exists: Option<Uuid> = sqlx::query_scalar(
            "SELECT id FROM extractor_credentials WHERE provider = $1 AND domain = '' LIMIT 1",
        )
        .bind(provider)
        .fetch_optional(db)
        .await?;
        if exists.is_some() {
            return Ok(Some(format!("OAuth ({provider})")));
        }
    }

    let candidates = domain_candidates(&host);
    if !candidates.is_empty() {
        let matched_domain: Option<String> = sqlx::query_scalar(
            r#"
            SELECT domain
            FROM extractor_credentials
            WHERE provider = 'cookie' AND domain = ANY($1)
            ORDER BY length(domain) DESC
            LIMIT 1
            "#,
        )
        .bind(&candidates)
        .fetch_optional(db)
        .await?;
        if let Some(domain) = matched_domain {
            return Ok(Some(format!("Cookie ({domain})")));
        }
    }

    Ok(None)
}

/// Writes an ephemeral Netscape cookie file into staging with restricted `0600` permissions on Unix.
pub async fn write_ephemeral_cookie(
    staging_dir: &Path,
    id: Uuid,
    cookies_txt: &str,
) -> anyhow::Result<PathBuf> {
    let path = ephemeral_cookie_path(staging_dir, id);
    if let Some(parent) = path.parent() {
        tokio::fs::create_dir_all(parent)
            .await
            .with_context(|| format!("failed to create ephemeral cookie directory {:?}", parent))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = tokio::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700)).await;
        }
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        use tokio::io::AsyncWriteExt;

        let mut file = tokio::fs::OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .await
            .with_context(|| format!("failed to create ephemeral cookie file {:?}", path))?;
        file.write_all(cookies_txt.as_bytes()).await?;
        file.flush().await?;
    }

    #[cfg(not(unix))]
    {
        tokio::fs::write(&path, cookies_txt.as_bytes())
            .await
            .with_context(|| format!("failed to write ephemeral cookie file {:?}", path))?;
    }

    Ok(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_aes_gcm_roundtrip() {
        let cipher = CredentialCipher::from_secret_str(
            "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        );
        let plaintext = b"pixiv_refresh_token_super_secret_value_12345";

        let (ciphertext, nonce) = cipher.encrypt(plaintext).expect("encrypt should succeed");
        assert_eq!(nonce.len(), 12);
        assert_ne!(ciphertext.as_slice(), plaintext);

        let decrypted = cipher
            .decrypt(&ciphertext, &nonce)
            .expect("decrypt should succeed");
        assert_eq!(decrypted.as_slice(), plaintext);
    }

    #[test]
    fn test_aes_gcm_wrong_key_fails() {
        let cipher_a = CredentialCipher::from_secret_str("master-key-alpha");
        let cipher_b = CredentialCipher::from_secret_str("master-key-beta");

        let (ciphertext, nonce) = cipher_a
            .encrypt(b"# Netscape HTTP Cookie File\n.bilibili.com\tTRUE\t/\tTRUE\t0\tSESSDATA\tabc")
            .expect("encrypt should succeed");

        let err = cipher_b.decrypt(&ciphertext, &nonce);
        assert!(err.is_err(), "decryption with a different key must fail");
    }

    #[test]
    fn test_pkce_s256_challenge() {
        // RFC 7636 Appendix B test vector
        let verifier = "dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk";
        let expected_challenge = "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM";
        assert_eq!(pkce_s256_challenge(verifier), expected_challenge);

        let (gen_verifier, gen_challenge) = generate_pkce_pair();
        assert_eq!(gen_verifier.len(), 43); // 32 bytes base64url no-pad
        assert_eq!(pkce_s256_challenge(&gen_verifier), gen_challenge);
    }

    #[test]
    fn test_domain_normalization_and_candidates() {
        assert_eq!(normalize_domain(" .WWW.Bilibili.COM "), "www.bilibili.com");
        assert_eq!(
            normalize_domain("https://www.youtube.com/watch?v=123"),
            "www.youtube.com"
        );
        assert_eq!(
            domain_candidates("sub.www.bilibili.com"),
            vec![
                "sub.www.bilibili.com".to_string(),
                "www.bilibili.com".to_string(),
                "bilibili.com".to_string()
            ]
        );
        assert_eq!(oauth_provider_for_host("www.pixiv.net"), Some("pixiv"));
        assert_eq!(oauth_provider_for_host("bilibili.com"), None);
    }
}
