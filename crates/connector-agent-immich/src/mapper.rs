use std::collections::{BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use crate::immich::{ImmichAlbumDetail, ImmichAsset};

const MAX_SHORT_TITLE_CHARS: usize = 120;

#[derive(Debug, Clone, Default)]
pub struct AssetAlbumMaps {
    pub album_names: HashMap<String, Vec<String>>,
    pub acl_tags: HashMap<String, Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedPerson {
    pub platform_uid: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MappedBlob {
    pub sha256: String,
    pub size_bytes: i64,
    pub mime_type: String,
    pub locator: String,
    pub role: String,
}

#[derive(Debug, Clone)]
pub struct MappedItem {
    pub source_external_id: String,
    pub source_url: String,
    pub item_type: String,
    pub title: String,
    pub description: Option<String>,
    pub extracted_text: Option<String>,
    pub original_created_at: Option<DateTime<Utc>>,
    pub acl_tags: Vec<String>,
    pub extra_meta: Value,
    pub people: Vec<MappedPerson>,
    pub orig_blob: MappedBlob,
    pub thumb_blob: MappedBlob,
}

/// Extracts a normalized ACL tag from an Immich album name matching `prefix`.
/// Example: `"Share:Friends"` with prefix `"Share:"` -> `Some("friends")`.
pub fn acl_tag_from_album_name(album_name: &str, prefix: &str) -> Option<String> {
    if prefix.is_empty() {
        return None;
    }
    let rest = album_name.strip_prefix(prefix)?;
    let normalized = rest.trim().to_lowercase();
    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

/// Builds per-asset album name lists and ACL tag sets from fetched album details.
pub fn build_album_maps(albums: &[ImmichAlbumDetail], acl_prefix: &str) -> AssetAlbumMaps {
    let mut name_sets: HashMap<String, BTreeSet<String>> = HashMap::new();
    let mut acl_sets: HashMap<String, BTreeSet<String>> = HashMap::new();

    for album in albums {
        let trimmed_name = album.album_name.trim();
        let acl_tag = acl_tag_from_album_name(trimmed_name, acl_prefix);

        for asset in &album.assets {
            if !trimmed_name.is_empty() {
                name_sets
                    .entry(asset.id.clone())
                    .or_default()
                    .insert(trimmed_name.to_string());
            }
            if let Some(tag) = &acl_tag {
                acl_sets
                    .entry(asset.id.clone())
                    .or_default()
                    .insert(tag.clone());
            }
        }
    }

    let album_names = name_sets
        .into_iter()
        .map(|(k, v)| (k, v.into_iter().collect()))
        .collect();
    let acl_tags = acl_sets
        .into_iter()
        .map(|(k, v)| {
            let mut tags = vec!["private".to_string()];
            for tag in v {
                if tag != "private" {
                    tags.push(tag);
                }
            }
            (k, tags)
        })
        .collect();

    AssetAlbumMaps {
        album_names,
        acl_tags,
    }
}

pub fn synthetic_orig_sha256(asset_id: &str) -> String {
    format!("immich:orig:{asset_id}")
}

pub fn synthetic_thumb_sha256(asset_id: &str) -> String {
    format!("immich:thumb:{asset_id}")
}

pub fn orig_locator(asset_id: &str) -> String {
    format!("{asset_id}:original")
}

pub fn thumb_locator(asset_id: &str) -> String {
    format!("{asset_id}:thumbnail")
}

/// Filters trashed assets, applies an optional `since` lower bound, and enforces `limit`.
pub fn filter_and_cap_assets(
    assets: Vec<ImmichAsset>,
    since: Option<DateTime<Utc>>,
    limit: usize,
) -> Vec<ImmichAsset> {
    if limit == 0 {
        return Vec::new();
    }
    assets
        .into_iter()
        .filter(|asset| !asset.is_trashed)
        .filter(|asset| match since {
            None => true,
            Some(cutoff) => asset.sync_timestamp().is_none_or(|ts| ts >= cutoff),
        })
        .take(limit)
        .collect()
}

pub fn map_asset(
    asset: &ImmichAsset,
    public_url: &str,
    album_maps: &AssetAlbumMaps,
) -> MappedItem {
    let is_video = asset.asset_type.eq_ignore_ascii_case("VIDEO");
    let item_type = if is_video { "video" } else { "photo" }.to_string();
    let source_url = format!("{}/photos/{}", public_url.trim_end_matches('/'), asset.id);

    let exif = asset.exif_info.as_ref();
    let description = exif
        .and_then(|e| e.description.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let title = pick_title(
        &asset.id,
        description.as_deref(),
        asset.original_file_name.as_deref(),
    );

    let extracted_text = build_extracted_text(asset, description.as_deref());

    let original_created_at = exif
        .and_then(|e| e.date_time_original)
        .or(asset.file_created_at)
        .or(asset.local_date_time);

    let acl_tags = album_maps
        .acl_tags
        .get(&asset.id)
        .cloned()
        .unwrap_or_else(|| vec!["private".to_string()]);

    let albums = album_maps
        .album_names
        .get(&asset.id)
        .cloned()
        .unwrap_or_default();

    let mut tag_set = BTreeSet::new();
    if let Some(e) = exif {
        for geo in [&e.country, &e.state, &e.city].into_iter().flatten() {
            let trimmed = geo.trim();
            if !trimmed.is_empty() {
                tag_set.insert(trimmed.to_string());
            }
        }
    }
    for album_name in &albums {
        let trimmed = album_name.trim();
        if !trimmed.is_empty() {
            tag_set.insert(trimmed.to_string());
        }
    }
    let tags: Vec<String> = tag_set.into_iter().collect();

    let extra_meta = json!({
        "tags": tags,
        "immich": {
            "asset_id": asset.id,
            "original_file_name": asset.original_file_name,
            "camera_make": exif.and_then(|e| e.make.as_deref()),
            "camera_model": exif.and_then(|e| e.model.as_deref()),
            "latitude": exif.and_then(|e| e.latitude),
            "longitude": exif.and_then(|e| e.longitude),
            "country": exif.and_then(|e| e.country.as_deref()),
            "state": exif.and_then(|e| e.state.as_deref()),
            "city": exif.and_then(|e| e.city.as_deref()),
            "is_favorite": asset.is_favorite,
            "albums": albums,
        }
    });

    let mut seen_people = BTreeSet::new();
    let people = asset
        .people
        .iter()
        .filter_map(|p| {
            let name = p.name.trim();
            if name.is_empty() || !seen_people.insert(p.id.clone()) {
                return None;
            }
            Some(MappedPerson {
                platform_uid: p.id.clone(),
                name: name.to_string(),
            })
        })
        .collect();

    let orig_mime = asset
        .original_mime_type
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(if is_video { "video/mp4" } else { "image/jpeg" })
        .to_string();
    let orig_size = exif
        .and_then(|e| e.file_size_in_byte)
        .unwrap_or(0)
        .max(0);

    let orig_blob = MappedBlob {
        sha256: synthetic_orig_sha256(&asset.id),
        size_bytes: orig_size,
        mime_type: orig_mime,
        locator: orig_locator(&asset.id),
        role: if is_video {
            "primary_video"
        } else {
            "primary_image"
        }
        .to_string(),
    };

    let thumb_blob = MappedBlob {
        sha256: synthetic_thumb_sha256(&asset.id),
        size_bytes: 0,
        mime_type: "image/webp".to_string(),
        locator: thumb_locator(&asset.id),
        role: "derived_thumbnail".to_string(),
    };

    MappedItem {
        source_external_id: asset.id.clone(),
        source_url,
        item_type,
        title,
        description,
        extracted_text,
        original_created_at,
        acl_tags,
        extra_meta,
        people,
        orig_blob,
        thumb_blob,
    }
}

fn pick_title(
    asset_id: &str,
    description: Option<&str>,
    original_file_name: Option<&str>,
) -> String {
    if let Some(desc) = description {
        if let Some(first_line) = desc.lines().map(str::trim).find(|l| !l.is_empty()) {
            if first_line.chars().count() <= MAX_SHORT_TITLE_CHARS {
                return first_line.to_string();
            }
        }
    }
    if let Some(fname) = original_file_name.map(str::trim).filter(|s| !s.is_empty()) {
        return fname.to_string();
    }
    format!("Immich {asset_id}")
}

fn build_extracted_text(asset: &ImmichAsset, description: Option<&str>) -> Option<String> {
    let mut parts: Vec<String> = Vec::new();
    let mut seen = BTreeSet::new();

    if let Some(desc) = description {
        if seen.insert(desc.to_lowercase()) {
            parts.push(desc.to_string());
        }
    }
    if let Some(ocr) = asset.ocr_text.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        if seen.insert(ocr.to_lowercase()) {
            parts.push(ocr.to_string());
        }
    }
    if let Some(smart) = &asset.smart_info {
        let mut smart_terms = Vec::new();
        for term in smart.tags.iter().chain(smart.objects.iter()) {
            let t = term.trim();
            if !t.is_empty() && seen.insert(t.to_lowercase()) {
                smart_terms.push(t.to_string());
            }
        }
        if !smart_terms.is_empty() {
            parts.push(smart_terms.join(" "));
        }
    }

    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}
