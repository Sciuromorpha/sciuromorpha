use anyhow::{bail, Context};
use chrono::{DateTime, Utc};
use reqwest::header::{HeaderMap, HeaderValue};
use serde::{Deserialize, Serialize};

/// Read-only HTTP client for the Immich REST API.
/// Never downloads photo or video binary files — metadata endpoints only.
#[derive(Clone)]
pub struct ImmichClient {
    http: reqwest::Client,
    base_url: String,
}

impl ImmichClient {
    pub fn new(api_url: &str, api_key: &str) -> anyhow::Result<Self> {
        let base_url = api_url.trim().trim_end_matches('/').to_string();
        if base_url.is_empty() {
            bail!("IMMICH_API_URL cannot be empty");
        }
        if api_key.trim().is_empty() {
            bail!("IMMICH_API_KEY cannot be empty");
        }

        let mut headers = HeaderMap::new();
        let key_val = HeaderValue::from_str(api_key.trim())
            .context("IMMICH_API_KEY contains invalid HTTP header characters")?;
        headers.insert("x-api-key", key_val);

        let http = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .context("failed to build Immich HTTP client")?;

        Ok(Self { http, base_url })
    }

    /// `GET /api/albums`
    pub async fn list_albums(&self) -> anyhow::Result<Vec<ImmichAlbumSummary>> {
        let url = format!("{}/api/albums", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {url} failed"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("GET {url} returned HTTP {status}: {body}");
        }
        resp.json::<Vec<ImmichAlbumSummary>>()
            .await
            .with_context(|| format!("failed to parse JSON from GET {url}"))
    }

    /// `GET /api/albums/{album_id}`
    pub async fn get_album(&self, album_id: &str) -> anyhow::Result<ImmichAlbumDetail> {
        let url = format!("{}/api/albums/{album_id}", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("GET {url} failed"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("GET {url} returned HTTP {status}: {body}");
        }
        resp.json::<ImmichAlbumDetail>()
            .await
            .with_context(|| format!("failed to parse JSON from GET {url}"))
    }

    /// `POST /api/search/metadata`
    pub async fn search_metadata(
        &self,
        req: &MetadataSearchRequest,
    ) -> anyhow::Result<MetadataSearchResponse> {
        let url = format!("{}/api/search/metadata", self.base_url);
        let resp = self
            .http
            .post(&url)
            .json(req)
            .send()
            .await
            .with_context(|| format!("POST {url} failed"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("POST {url} returned HTTP {status}: {body}");
        }
        resp.json::<MetadataSearchResponse>()
            .await
            .with_context(|| format!("failed to parse JSON from POST {url}"))
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichAlbumSummary {
    pub id: String,
    #[serde(default)]
    pub album_name: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichAlbumDetail {
    pub id: String,
    #[serde(default)]
    pub album_name: String,
    #[serde(default)]
    pub assets: Vec<ImmichAsset>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MetadataSearchRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_after: Option<DateTime<Utc>>,
    pub with_exif: bool,
    pub with_people: bool,
    pub page: u32,
    pub size: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct MetadataSearchResponse {
    pub assets: MetadataSearchAssets,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetadataSearchAssets {
    #[serde(default)]
    pub items: Vec<ImmichAsset>,
    #[serde(default)]
    pub next_page: Option<serde_json::Value>,
}

impl MetadataSearchAssets {
    /// Immich returns `nextPage` as `"2"` (string), `2` (integer), or `null`.
    pub fn parsed_next_page(&self) -> Option<u32> {
        match self.next_page.as_ref()? {
            serde_json::Value::Number(n) => n.as_u64().and_then(|v| u32::try_from(v).ok()),
            serde_json::Value::String(s) => s.trim().parse::<u32>().ok(),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichAsset {
    pub id: String,
    #[serde(rename = "type", default)]
    pub asset_type: String,
    #[serde(default)]
    pub original_file_name: Option<String>,
    #[serde(default)]
    pub original_mime_type: Option<String>,
    #[serde(default)]
    pub file_created_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub file_modified_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub updated_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub local_date_time: Option<DateTime<Utc>>,
    #[serde(default)]
    pub is_favorite: bool,
    #[serde(default)]
    pub is_trashed: bool,
    #[serde(default)]
    pub exif_info: Option<ImmichExifInfo>,
    #[serde(default)]
    pub people: Vec<ImmichPerson>,
    #[serde(default)]
    pub smart_info: Option<ImmichSmartInfo>,
    #[serde(default)]
    pub ocr_text: Option<String>,
}

impl ImmichAsset {
    /// Best available timestamp for incremental cursor advancement.
    pub fn sync_timestamp(&self) -> Option<DateTime<Utc>> {
        self.updated_at
            .or(self.file_modified_at)
            .or(self.file_created_at)
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichExifInfo {
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub date_time_original: Option<DateTime<Utc>>,
    #[serde(default)]
    pub file_size_in_byte: Option<i64>,
    #[serde(default)]
    pub make: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub latitude: Option<f64>,
    #[serde(default)]
    pub longitude: Option<f64>,
    #[serde(default)]
    pub country: Option<String>,
    #[serde(default)]
    pub state: Option<String>,
    #[serde(default)]
    pub city: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichPerson {
    pub id: String,
    #[serde(default)]
    pub name: String,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImmichSmartInfo {
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub objects: Vec<String>,
}
