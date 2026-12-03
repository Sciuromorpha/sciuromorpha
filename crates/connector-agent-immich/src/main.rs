mod db;
mod immich;
mod mapper;

use std::env;
use std::time::Duration;

use anyhow::{bail, Context};
use async_nats::jetstream::{self, stream};
use chrono::{DateTime, Utc};
use sciuromorpha_common::{
    ItemMetaPatchEvt, PhashCmd, STREAM_VAULT_CMD, STREAM_VAULT_EVT, SUBJECT_CMD_MEDIA_PHASH,
    SUBJECT_CMD_WILDCARD, SUBJECT_EVT_ITEM_META_PATCH, SUBJECT_EVT_WILDCARD,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::immich::{ImmichAsset, ImmichClient, MetadataSearchRequest};
use crate::mapper::{build_album_maps, filter_and_cap_assets, map_asset};

const MAX_SEARCH_PAGE_SIZE: usize = 100;

#[derive(Debug, Clone)]
struct CliArgs {
    once: bool,
    dry_run: bool,
    limit: Option<usize>,
    album_id: Option<String>,
    since: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
struct Config {
    database_url: String,
    nats_url: Option<String>,
    immich_api_url: String,
    immich_public_url: String,
    immich_api_key: String,
    backend_id: String,
    acl_album_prefix: String,
    sync_limit: usize,
    sync_interval_secs: u64,
    album_id: Option<String>,
    since_override: Option<DateTime<Utc>>,
    once: bool,
    dry_run: bool,
}

impl Config {
    fn from_env_and_cli(cli: CliArgs) -> anyhow::Result<Self> {
        let database_url = required_env("DATABASE_URL")?;
        let nats_url = optional_env("NATS_URL");
        let immich_api_url = required_env("IMMICH_API_URL")?;
        let immich_public_url =
            optional_env("IMMICH_PUBLIC_URL").unwrap_or_else(|| immich_api_url.clone());
        let immich_api_key = required_env("IMMICH_API_KEY")?;
        let backend_id =
            optional_env("IMMICH_BACKEND_ID").unwrap_or_else(|| "immich-main".to_string());
        let acl_album_prefix =
            optional_env("IMMICH_ACL_ALBUM_PREFIX").unwrap_or_else(|| "Share:".to_string());

        let env_limit = match optional_env("IMMICH_SYNC_LIMIT") {
            Some(v) => v
                .parse::<usize>()
                .with_context(|| format!("invalid IMMICH_SYNC_LIMIT: {v}"))?,
            None => 50,
        };
        let sync_limit = cli.limit.unwrap_or(env_limit);

        let sync_interval_secs = match optional_env("IMMICH_SYNC_INTERVAL_SECS") {
            Some(v) => v
                .parse::<u64>()
                .with_context(|| format!("invalid IMMICH_SYNC_INTERVAL_SECS: {v}"))?,
            None => 300,
        };

        let album_id = cli.album_id.or_else(|| optional_env("IMMICH_SYNC_ALBUM_ID"));

        Ok(Self {
            database_url,
            nats_url,
            immich_api_url,
            immich_public_url,
            immich_api_key,
            backend_id,
            acl_album_prefix,
            sync_limit,
            sync_interval_secs,
            album_id,
            since_override: cli.since,
            once: cli.once,
            dry_run: cli.dry_run,
        })
    }
}

fn required_env(key: &str) -> anyhow::Result<String> {
    optional_env(key).with_context(|| format!("{key} must be set"))
}

fn optional_env(key: &str) -> Option<String> {
    env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn parse_cli_args<I>(args: I) -> anyhow::Result<CliArgs>
where
    I: IntoIterator<Item = String>,
{
    let mut once = false;
    let mut dry_run = false;
    let mut limit = None;
    let mut album_id = None;
    let mut since = None;

    let mut iter = args.into_iter();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "--once" => once = true,
            "--dry-run" => dry_run = true,
            "--limit" => {
                let raw = iter
                    .next()
                    .context("--limit requires a positive integer value")?;
                let parsed = raw
                    .parse::<usize>()
                    .with_context(|| format!("invalid --limit value: {raw}"))?;
                limit = Some(parsed);
            }
            "--album-id" => {
                let raw = iter.next().context("--album-id requires an album ID")?;
                if raw.trim().is_empty() {
                    bail!("--album-id cannot be empty");
                }
                album_id = Some(raw);
            }
            "--since" => {
                let raw = iter
                    .next()
                    .context("--since requires an RFC3339 timestamp")?;
                let parsed = DateTime::parse_from_rfc3339(&raw)
                    .with_context(|| format!("invalid --since RFC3339 timestamp: {raw}"))?
                    .with_timezone(&Utc);
                since = Some(parsed);
            }
            "-h" | "--help" => {
                println!(
                    "Usage: connector-agent-immich [--once] [--dry-run] [--limit N] [--album-id ID] [--since RFC3339]"
                );
                std::process::exit(0);
            }
            other => bail!("unknown CLI argument: {other}"),
        }
    }

    Ok(CliArgs {
        once,
        dry_run,
        limit,
        album_id,
        since,
    })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "connector_agent_immich=info".into()),
        )
        .init();

    let cli = parse_cli_args(env::args().skip(1))?;
    let cfg = Config::from_env_and_cli(cli)?;

    info!(
        api_url = %cfg.immich_api_url,
        backend_id = %cfg.backend_id,
        sync_limit = cfg.sync_limit,
        acl_prefix = %cfg.acl_album_prefix,
        album_id = ?cfg.album_id,
        once = cfg.once,
        dry_run = cfg.dry_run,
        "Starting connector-agent-immich (read-only metadata sync)"
    );

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&cfg.database_url)
        .await
        .context("failed to connect to PostgreSQL")?;

    let jetstream = match (&cfg.nats_url, cfg.dry_run) {
        (Some(url), false) => {
            let nats = async_nats::connect(url)
                .await
                .with_context(|| format!("failed to connect to NATS at {url}"))?;
            let js = jetstream::new(nats);
            ensure_evt_stream(&js).await?;
            info!(nats_url = %url, "Connected to NATS JetStream for Meilisearch sync events");
            Some(js)
        }
        _ => None,
    };

    let client = ImmichClient::new(&cfg.immich_api_url, &cfg.immich_api_key)?;

    if cfg.once {
        run_sync_cycle(&cfg, &client, &pool, jetstream.as_ref()).await?;
        return Ok(());
    }

    let interval = Duration::from_secs(cfg.sync_interval_secs.max(10));
    loop {
        if let Err(err) = run_sync_cycle(&cfg, &client, &pool, jetstream.as_ref()).await {
            error!(error = %err, "Immich sync cycle failed");
        }
        info!(sleep_secs = interval.as_secs(), "Waiting for next Immich sync cycle");
        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = tokio::signal::ctrl_c() => {
                info!("Received Ctrl-C, shutting down connector-agent-immich");
                break;
            }
        }
    }

    Ok(())
}

async fn run_sync_cycle(
    cfg: &Config,
    client: &ImmichClient,
    pool: &PgPool,
    jetstream: Option<&jetstream::Context>,
) -> anyhow::Result<()> {
    let effective_since = match cfg.since_override {
        Some(ts) => Some(ts),
        None => db::load_cursor(pool, &cfg.backend_id).await?,
    };

    info!(
        since = ?effective_since,
        limit = cfg.sync_limit,
        album_id = ?cfg.album_id,
        "Running Immich metadata sync cycle"
    );

    // 1. Fetch albums and load details for ACL-prefixed albums (e.g. "Share:Friends").
    let all_albums = client.list_albums().await?;
    let mut album_details = Vec::new();
    for summary in &all_albums {
        if !cfg.acl_album_prefix.is_empty() && summary.album_name.starts_with(&cfg.acl_album_prefix)
        {
            let detail = client.get_album(&summary.id).await?;
            album_details.push(detail);
        }
    }

    // 2. Fetch assets (either from a single album or paginated metadata search) under sync_limit.
    let assets = if let Some(target_album_id) = &cfg.album_id {
        let target_album = if let Some(existing) =
            album_details.iter().find(|a| a.id == *target_album_id)
        {
            existing.clone()
        } else {
            let fetched = client.get_album(target_album_id).await?;
            album_details.push(fetched.clone());
            fetched
        };
        filter_and_cap_assets(target_album.assets, effective_since, cfg.sync_limit)
    } else {
        fetch_assets_paginated(client, effective_since, cfg.sync_limit).await?
    };

    let album_maps = build_album_maps(&album_details, &cfg.acl_album_prefix);

    let mut max_updated_at = effective_since;
    let mut synced_count = 0usize;

    for asset in &assets {
        if let Some(ts) = asset.sync_timestamp() {
            max_updated_at = Some(match max_updated_at {
                Some(cur) if cur >= ts => cur,
                _ => ts,
            });
        }

        let mapped = map_asset(asset, &cfg.immich_public_url, &album_maps);
        if cfg.dry_run {
            info!(
                asset_id = %mapped.source_external_id,
                item_type = %mapped.item_type,
                title = %mapped.title,
                acl_tags = ?mapped.acl_tags,
                people = mapped.people.len(),
                orig_sha = %mapped.orig_blob.sha256,
                "[dry-run] Would upsert Immich item"
            );
            synced_count += 1;
            continue;
        }

        let item_id = db::upsert_mapped_item(pool, &cfg.backend_id, &mapped).await?;
        synced_count += 1;

        if let Some(js) = jetstream {
            if let Err(err) = publish_meta_patch(js, item_id).await {
                warn!(
                    error = %err,
                    item_id = %item_id,
                    asset_id = %mapped.source_external_id,
                    "Failed to publish ItemMetaPatchEvt to NATS"
                );
            }
            if let Err(err) = publish_phash_cmd(
                js,
                item_id,
                &mapped.thumb_blob.sha256,
                &mapped.thumb_blob.mime_type,
            )
            .await
            {
                warn!(
                    error = %err,
                    item_id = %item_id,
                    asset_id = %mapped.source_external_id,
                    "Failed to publish PhashCmd to NATS"
                );
            }
        }
    }

    if !cfg.dry_run {
        db::save_cursor_and_online(pool, &cfg.backend_id, max_updated_at).await?;
    }

    info!(
        synced_count,
        max_updated_at = ?max_updated_at,
        dry_run = cfg.dry_run,
        "Completed Immich metadata sync cycle"
    );
    Ok(())
}

async fn fetch_assets_paginated(
    client: &ImmichClient,
    since: Option<DateTime<Utc>>,
    limit: usize,
) -> anyhow::Result<Vec<ImmichAsset>> {
    if limit == 0 {
        return Ok(Vec::new());
    }

    let mut collected = Vec::with_capacity(limit.min(MAX_SEARCH_PAGE_SIZE));
    let mut page: u32 = 1;

    while collected.len() < limit {
        let remaining = limit - collected.len();
        let page_size = remaining.min(MAX_SEARCH_PAGE_SIZE);
        let size_u32 = u32::try_from(page_size).unwrap_or(MAX_SEARCH_PAGE_SIZE as u32);

        let req = MetadataSearchRequest {
            updated_after: since,
            with_exif: true,
            with_people: true,
            page,
            size: size_u32,
        };

        let resp = client.search_metadata(&req).await?;
        let next_page = resp.assets.parsed_next_page();
        if resp.assets.items.is_empty() {
            break;
        }

        for asset in resp.assets.items {
            if asset.is_trashed {
                continue;
            }
            collected.push(asset);
            if collected.len() >= limit {
                break;
            }
        }

        match next_page {
            Some(next) if next > page => page = next,
            _ => break,
        }
    }

    Ok(collected)
}

async fn ensure_evt_stream(jetstream: &jetstream::Context) -> anyhow::Result<()> {
    jetstream
        .get_or_create_stream(stream::Config {
            name: STREAM_VAULT_CMD.to_string(),
            subjects: vec![SUBJECT_CMD_WILDCARD.to_string()],
            retention: stream::RetentionPolicy::WorkQueue,
            storage: stream::StorageType::File,
            ..Default::default()
        })
        .await
        .context("failed to ensure VAULT_CMD JetStream stream")?;

    jetstream
        .get_or_create_stream(stream::Config {
            name: STREAM_VAULT_EVT.to_string(),
            subjects: vec![SUBJECT_EVT_WILDCARD.to_string()],
            retention: stream::RetentionPolicy::Limits,
            storage: stream::StorageType::File,
            ..Default::default()
        })
        .await
        .context("failed to ensure VAULT_EVT JetStream stream")?;
    Ok(())
}

async fn publish_meta_patch(jetstream: &jetstream::Context, item_id: Uuid) -> anyhow::Result<()> {
    let evt = ItemMetaPatchEvt {
        item_id,
        patch: json!({}),
        extracted_text: None,
        source_agent: Some("connector-agent-immich".to_string()),
    };
    let payload = serde_json::to_vec(&evt).context("failed serializing ItemMetaPatchEvt")?;
    jetstream
        .publish(SUBJECT_EVT_ITEM_META_PATCH, payload.into())
        .await
        .context("failed publishing ItemMetaPatchEvt")?
        .await
        .context("failed awaiting ack for ItemMetaPatchEvt")?;
    Ok(())
}

async fn publish_phash_cmd(
    jetstream: &jetstream::Context,
    item_id: Uuid,
    source_blob_sha256: &str,
    source_mime_type: &str,
) -> anyhow::Result<()> {
    let cmd = PhashCmd {
        item_id,
        source_blob_sha256: source_blob_sha256.to_string(),
        source_mime_type: Some(source_mime_type.to_string()),
    };
    let payload = serde_json::to_vec(&cmd).context("failed serializing PhashCmd")?;
    jetstream
        .publish(SUBJECT_CMD_MEDIA_PHASH, payload.into())
        .await
        .context("failed publishing PhashCmd")?
        .await
        .context("failed awaiting ack for PhashCmd")?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::immich::{ImmichAlbumDetail, MetadataSearchResponse};
    use crate::mapper::{
        acl_tag_from_album_name, orig_locator, synthetic_orig_sha256, synthetic_thumb_sha256,
        thumb_locator,
    };

    #[test]
    fn acl_album_prefix_mapping() {
        assert_eq!(
            acl_tag_from_album_name("Share:Friends", "Share:"),
            Some("friends".to_string())
        );
        assert_eq!(
            acl_tag_from_album_name("Share:  Family & Close ", "Share:"),
            Some("family & close".to_string())
        );
        assert_eq!(acl_tag_from_album_name("Share:   ", "Share:"), None);
        assert_eq!(acl_tag_from_album_name("Vacation 2025", "Share:"), None);

        let albums = vec![
            ImmichAlbumDetail {
                id: "alb-1".into(),
                album_name: "Share:Friends".into(),
                assets: vec![serde_json::from_value(json!({ "id": "asset-1" }))
                    .expect("valid minimal asset")],
            },
            ImmichAlbumDetail {
                id: "alb-2".into(),
                album_name: "Japan Trip".into(),
                assets: vec![serde_json::from_value(json!({ "id": "asset-1" }))
                    .expect("valid minimal asset")],
            },
        ];

        let maps = build_album_maps(&albums, "Share:");
        assert_eq!(
            maps.acl_tags.get("asset-1"),
            Some(&vec!["private".to_string(), "friends".to_string()])
        );
        assert_eq!(
            maps.album_names.get("asset-1"),
            Some(&vec!["Japan Trip".to_string(), "Share:Friends".to_string()])
        );
    }

    #[test]
    fn deserialize_and_map_immich_asset_with_exif_gps_people() {
        let raw = json!({
            "assets": {
                "items": [{
                    "id": "a1b2c3d4-0000-0000-0000-000000000001",
                    "type": "IMAGE",
                    "originalFileName": "DSC01234.JPG",
                    "originalMimeType": "image/jpeg",
                    "fileCreatedAt": "2025-05-01T10:00:00Z",
                    "updatedAt": "2025-05-02T12:00:00Z",
                    "isFavorite": true,
                    "exifInfo": {
                        "description": "Mount Fuji at sunrise\nSecond line details",
                        "dateTimeOriginal": "2025-05-01T05:30:00Z",
                        "fileSizeInByte": 4200000,
                        "make": "SONY",
                        "model": "ILCE-7M4",
                        "latitude": 35.3606,
                        "longitude": 138.7274,
                        "country": "Japan",
                        "state": "Yamanashi",
                        "city": "Fujiyoshida"
                    },
                    "people": [
                        { "id": "person-1", "name": "Alice" },
                        { "id": "person-2", "name": "   " },
                        { "id": "person-3", "name": "Bob" }
                    ],
                    "smartInfo": {
                        "tags": ["mountain", "sunrise"],
                        "objects": ["sky"]
                    }
                }],
                "nextPage": "2"
            }
        });

        let parsed: MetadataSearchResponse =
            serde_json::from_value(raw).expect("valid search response");
        assert_eq!(parsed.assets.parsed_next_page(), Some(2));
        assert_eq!(parsed.assets.items.len(), 1);

        let asset = &parsed.assets.items[0];
        let albums = vec![ImmichAlbumDetail {
            id: "alb-friends".into(),
            album_name: "Share:Friends".into(),
            assets: vec![asset.clone()],
        }];
        let maps = build_album_maps(&albums, "Share:");
        let mapped = map_asset(asset, "https://immich.example.com/", &maps);

        assert_eq!(mapped.item_type, "photo");
        assert_eq!(
            mapped.source_url,
            "https://immich.example.com/photos/a1b2c3d4-0000-0000-0000-000000000001"
        );
        assert_eq!(mapped.title, "Mount Fuji at sunrise");
        assert_eq!(
            mapped.description.as_deref(),
            Some("Mount Fuji at sunrise\nSecond line details")
        );
        assert!(mapped
            .extracted_text
            .as_deref()
            .is_some_and(|t| t.contains("mountain") && t.contains("sunrise") && t.contains("sky")));
        assert_eq!(mapped.acl_tags, vec!["private", "friends"]);

        // Unnamed person is filtered out.
        assert_eq!(mapped.people.len(), 2);
        assert_eq!(mapped.people[0].platform_uid, "person-1");
        assert_eq!(mapped.people[0].name, "Alice");
        assert_eq!(mapped.people[1].platform_uid, "person-3");
        assert_eq!(mapped.people[1].name, "Bob");

        // GPS tags + album name in extra_meta.tags.
        let tags = mapped
            .extra_meta
            .get("tags")
            .and_then(|v| v.as_array())
            .expect("tags array");
        let tag_strs: Vec<&str> = tags.iter().filter_map(|v| v.as_str()).collect();
        assert!(tag_strs.contains(&"Japan"));
        assert!(tag_strs.contains(&"Yamanashi"));
        assert!(tag_strs.contains(&"Fujiyoshida"));
        assert!(tag_strs.contains(&"Share:Friends"));

        assert_eq!(
            mapped.extra_meta["immich"]["camera_model"],
            json!("ILCE-7M4")
        );
        assert_eq!(mapped.extra_meta["immich"]["is_favorite"], json!(true));
    }

    #[test]
    fn synthetic_blob_keys_and_locators_for_video_and_photo() {
        let asset_id = "vid-999";
        assert_eq!(synthetic_orig_sha256(asset_id), "immich:orig:vid-999");
        assert_eq!(synthetic_thumb_sha256(asset_id), "immich:thumb:vid-999");
        assert_eq!(orig_locator(asset_id), "vid-999:original");
        assert_eq!(thumb_locator(asset_id), "vid-999:thumbnail");

        let video_asset: ImmichAsset = serde_json::from_value(json!({
            "id": asset_id,
            "type": "VIDEO",
            "originalFileName": "clip.mp4"
        }))
        .expect("valid video asset");
        let mapped = map_asset(&video_asset, "https://immich.example.com", &Default::default());
        assert_eq!(mapped.item_type, "video");
        assert_eq!(mapped.orig_blob.role, "primary_video");
        assert_eq!(mapped.orig_blob.sha256, "immich:orig:vid-999");
        assert_eq!(mapped.orig_blob.locator, "vid-999:original");
        assert_eq!(mapped.thumb_blob.role, "derived_thumbnail");
        assert_eq!(mapped.thumb_blob.sha256, "immich:thumb:vid-999");
        assert_eq!(mapped.thumb_blob.locator, "vid-999:thumbnail");
        assert_eq!(mapped.acl_tags, vec!["private"]);
    }

    #[test]
    fn limit_and_since_enforcement_filters_trashed_and_caps_count() {
        let assets: Vec<ImmichAsset> = (1..=10)
            .map(|i| {
                serde_json::from_value(json!({
                    "id": format!("asset-{i}"),
                    "type": "IMAGE",
                    "updatedAt": format!("2025-05-{i:02}T00:00:00Z"),
                    "isTrashed": i == 5
                }))
                .expect("valid asset")
            })
            .collect();

        let cutoff = DateTime::parse_from_rfc3339("2025-05-04T00:00:00Z")
            .expect("valid cutoff")
            .with_timezone(&Utc);
        let filtered = filter_and_cap_assets(assets, Some(cutoff), 3);
        let ids: Vec<&str> = filtered.iter().map(|a| a.id.as_str()).collect();
        // asset-4 (ok), asset-5 (trashed -> skipped), asset-6 (ok), asset-7 (ok), capped at 3.
        assert_eq!(ids, vec!["asset-4", "asset-6", "asset-7"]);
    }

    #[test]
    fn cli_args_parsing() {
        let args = parse_cli_args(vec![
            "--once".into(),
            "--dry-run".into(),
            "--limit".into(),
            "25".into(),
            "--album-id".into(),
            "alb-42".into(),
            "--since".into(),
            "2025-05-01T00:00:00Z".into(),
        ])
        .expect("valid cli args");

        assert!(args.once);
        assert!(args.dry_run);
        assert_eq!(args.limit, Some(25));
        assert_eq!(args.album_id.as_deref(), Some("alb-42"));
        assert!(args.since.is_some());
    }
}
