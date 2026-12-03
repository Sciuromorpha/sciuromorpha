use std::env;

use aws_sdk_s3::config::{
    BehaviorVersion, Credentials, Region, RequestChecksumCalculation, ResponseChecksumValidation,
};
use aws_sdk_s3::Client;

use crate::staging::{validate_sha256, StagingError};

#[derive(Debug, Clone)]
pub struct GarageS3Config {
    pub endpoint: String,
    pub region: String,
    pub bucket: String,
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl GarageS3Config {
    /// Loads Garage S3 configuration from environment variables.
    /// Returns `None` if `GARAGE_S3_ENDPOINT`, `GARAGE_S3_ACCESS_KEY_ID`,
    /// or `GARAGE_S3_SECRET_ACCESS_KEY` is missing or empty.
    pub fn from_env() -> Option<Self> {
        let endpoint = env::var("GARAGE_S3_ENDPOINT").ok().filter(|s| !s.trim().is_empty())?;
        let access_key_id = env::var("GARAGE_S3_ACCESS_KEY_ID")
            .ok()
            .filter(|s| !s.trim().is_empty())?;
        let secret_access_key = env::var("GARAGE_S3_SECRET_ACCESS_KEY")
            .ok()
            .filter(|s| !s.trim().is_empty())?;
        let region = env::var("GARAGE_S3_REGION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "garage".to_string());
        let bucket = env::var("GARAGE_S3_BUCKET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "sciuromorpha-vault".to_string());

        Some(Self {
            endpoint,
            region,
            bucket,
            access_key_id,
            secret_access_key,
        })
    }

    pub fn build_client(&self) -> Client {
        let creds = Credentials::new(
            &self.access_key_id,
            &self.secret_access_key,
            None,
            None,
            "sciuromorpha-garage-s3",
        );

        let conf = aws_sdk_s3::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new(self.region.clone()))
            .endpoint_url(&self.endpoint)
            .credentials_provider(creds)
            .force_path_style(true)
            .request_checksum_calculation(RequestChecksumCalculation::WhenRequired)
            .response_checksum_validation(ResponseChecksumValidation::WhenRequired)
            .build();

        Client::from_conf(conf)
    }
}

/// Computes the canonical two-level sharded S3 object key `<sha[0..2]>/<sha[2..4]>/<sha>`.
pub fn s3_blob_key(sha256: &str) -> Result<String, StagingError> {
    let normalized = validate_sha256(sha256)?;
    Ok(format!(
        "{}/{}/{}",
        &normalized[0..2],
        &normalized[2..4],
        normalized
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_s3_blob_key_sharding() -> Result<(), StagingError> {
        let sha = "ABCDEF0123456789abcdef0123456789abcdef0123456789abcdef0123456789";
        let key = s3_blob_key(sha)?;
        assert_eq!(
            key,
            "ab/cd/abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
        );
        Ok(())
    }
}
