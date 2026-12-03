use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};
use uuid::Uuid;

pub const DEFAULT_REPLICA_BACKEND: &str = "zfs-hot";
pub const DEFAULT_AUDIO_BITRATE_KBPS: u32 = 192;
pub const DEFAULT_THUMBNAIL_MAX_WIDTH: u32 = 640;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProcessingRuleRow {
    pub id: Uuid,
    pub name: String,
    pub enabled: bool,
    pub match_condition: serde_json::Value,
    pub actions: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default)]
pub struct RuleMatchContext {
    pub source_type: String,
    pub item_type: String,
    pub acl_tags: Vec<String>,
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtractAudioAction {
    pub format: String,
    pub bitrate_kbps: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvaluatedActions {
    pub extract_audio: Option<ExtractAudioAction>,
    pub thumbnail_max_width: Option<u32>,
    pub extract_subtitle: bool,
    pub replica_backends: Vec<String>,
}

pub fn extract_tags_from_meta(extra_meta: &serde_json::Value) -> Vec<String> {
    let mut tags = Vec::new();
    if let Some(arr) = extra_meta.get("tags").and_then(|v| v.as_array()) {
        for val in arr {
            if let Some(s) = val.as_str() {
                if !s.is_empty() {
                    tags.push(s.to_string());
                }
            }
        }
    }
    tags
}

pub async fn load_enabled_rules(db: &PgPool) -> Result<Vec<ProcessingRuleRow>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT id, name, enabled, match_condition, actions, created_at
        FROM processing_rules
        WHERE enabled = TRUE
        ORDER BY created_at ASC
        "#,
    )
    .fetch_all(db)
    .await?;

    let mut rules = Vec::with_capacity(rows.len());
    for row in rows {
        rules.push(ProcessingRuleRow {
            id: row.try_get("id")?,
            name: row.try_get("name")?,
            enabled: row.try_get("enabled")?,
            match_condition: row.try_get("match_condition")?,
            actions: row.try_get("actions")?,
            created_at: row.try_get("created_at")?,
        });
    }
    Ok(rules)
}

fn value_matches_scalar(cond_val: &serde_json::Value, actual: &str) -> bool {
    match cond_val {
        serde_json::Value::String(s) => s == actual,
        serde_json::Value::Array(arr) => arr.iter().any(|v| v.as_str() == Some(actual)),
        _ => false,
    }
}

fn value_matches_any_in_slice(cond_val: &serde_json::Value, actual_values: &[String]) -> bool {
    match cond_val {
        serde_json::Value::String(s) => actual_values.iter().any(|a| a == s),
        serde_json::Value::Array(arr) => arr
            .iter()
            .filter_map(|v| v.as_str())
            .any(|expected| actual_values.iter().any(|a| a == expected)),
        _ => false,
    }
}

fn condition_matches(match_condition: &serde_json::Value, ctx: &RuleMatchContext) -> bool {
    let Some(obj) = match_condition.as_object() else {
        return false;
    };

    if let Some(val) = obj.get("source_type") {
        if !value_matches_scalar(val, &ctx.source_type) {
            return false;
        }
    }

    if let Some(val) = obj.get("item_type") {
        if !value_matches_scalar(val, &ctx.item_type) {
            return false;
        }
    }

    if let Some(val) = obj.get("acl_tags_any") {
        if !value_matches_any_in_slice(val, &ctx.acl_tags) {
            return false;
        }
    }

    if let Some(val) = obj.get("tags_any") {
        if !value_matches_any_in_slice(val, &ctx.tags) {
            return false;
        }
    }

    true
}

pub fn evaluate_rules(rules: &[ProcessingRuleRow], ctx: &RuleMatchContext) -> EvaluatedActions {
    let mut evaluated = EvaluatedActions::default();

    for rule in rules {
        if !rule.enabled || !condition_matches(&rule.match_condition, ctx) {
            continue;
        }

        let Some(actions) = rule.actions.as_object() else {
            continue;
        };

        if let Some(audio_val) = actions.get("extract_audio") {
            let parsed = match audio_val {
                serde_json::Value::Bool(true) => Some(ExtractAudioAction {
                    format: "mp3".to_string(),
                    bitrate_kbps: DEFAULT_AUDIO_BITRATE_KBPS,
                }),
                serde_json::Value::Object(map) => {
                    let format = map
                        .get("format")
                        .and_then(|v| v.as_str())
                        .filter(|s| !s.is_empty())
                        .unwrap_or("mp3")
                        .to_string();
                    let bitrate_kbps = map
                        .get("bitrate_kbps")
                        .and_then(|v| v.as_u64())
                        .and_then(|n| u32::try_from(n).ok())
                        .filter(|&n| n > 0)
                        .unwrap_or(DEFAULT_AUDIO_BITRATE_KBPS);
                    Some(ExtractAudioAction {
                        format,
                        bitrate_kbps,
                    })
                }
                _ => None,
            };
            if let Some(action) = parsed {
                evaluated.extract_audio = Some(match evaluated.extract_audio.take() {
                    Some(prev) if prev.bitrate_kbps > action.bitrate_kbps => prev,
                    _ => action,
                });
            }
        }

        if let Some(thumb_val) = actions.get("thumbnail") {
            let width = match thumb_val {
                serde_json::Value::Bool(true) => Some(DEFAULT_THUMBNAIL_MAX_WIDTH),
                serde_json::Value::Object(map) => {
                    let w = map
                        .get("max_width")
                        .and_then(|v| v.as_u64())
                        .and_then(|n| u32::try_from(n).ok())
                        .filter(|&n| n > 0)
                        .unwrap_or(DEFAULT_THUMBNAIL_MAX_WIDTH);
                    Some(w)
                }
                _ => None,
            };
            if let Some(w) = width {
                evaluated.thumbnail_max_width = Some(
                    evaluated
                        .thumbnail_max_width
                        .map_or(w, |prev| prev.max(w)),
                );
            }
        }

        if actions
            .get("extract_subtitle")
            .and_then(|v| v.as_bool())
            .unwrap_or(false)
        {
            evaluated.extract_subtitle = true;
        }

        if let Some(backends) = actions.get("replica_backends").and_then(|v| v.as_array()) {
            for b in backends {
                if let Some(backend_id) = b.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    if !evaluated.replica_backends.iter().any(|x| x == backend_id) {
                        evaluated.replica_backends.push(backend_id.to_string());
                    }
                }
            }
        }
    }

    if evaluated.replica_backends.is_empty() {
        evaluated
            .replica_backends
            .push(DEFAULT_REPLICA_BACKEND.to_string());
    }

    evaluated
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn make_rule(
        name: &str,
        enabled: bool,
        match_condition: serde_json::Value,
        actions: serde_json::Value,
    ) -> ProcessingRuleRow {
        ProcessingRuleRow {
            id: Uuid::new_v4(),
            name: name.to_string(),
            enabled,
            match_condition,
            actions,
            created_at: Utc::now(),
        }
    }

    #[test]
    fn test_empty_condition_matches_all_and_defaults_backend() {
        let rules = vec![make_rule(
            "thumb-only",
            true,
            json!({}),
            json!({ "thumbnail": { "max_width": 640 } }),
        )];
        let ctx = RuleMatchContext {
            source_type: "bilibili".to_string(),
            item_type: "video".to_string(),
            acl_tags: vec!["private".to_string()],
            tags: vec![],
        };
        let res = evaluate_rules(&rules, &ctx);
        assert_eq!(res.thumbnail_max_width, Some(640));
        assert_eq!(res.extract_audio, None);
        assert!(!res.extract_subtitle);
        assert_eq!(res.replica_backends, vec!["zfs-hot".to_string()]);
    }

    #[test]
    fn test_disabled_rule_is_skipped() {
        let rules = vec![make_rule(
            "disabled-audio",
            false,
            json!({}),
            json!({ "extract_audio": { "format": "mp3", "bitrate_kbps": 320 } }),
        )];
        let ctx = RuleMatchContext::default();
        let res = evaluate_rules(&rules, &ctx);
        assert_eq!(res.extract_audio, None);
        assert_eq!(res.replica_backends, vec!["zfs-hot".to_string()]);
    }

    #[test]
    fn test_source_type_and_item_type_matching() {
        let rules = vec![make_rule(
            "yt-video",
            true,
            json!({ "source_type": ["youtube", "bilibili"], "item_type": ["video"] }),
            json!({ "extract_subtitle": true }),
        )];

        let matching_ctx = RuleMatchContext {
            source_type: "youtube".to_string(),
            item_type: "video".to_string(),
            acl_tags: vec!["private".to_string()],
            tags: vec![],
        };
        assert!(evaluate_rules(&rules, &matching_ctx).extract_subtitle);

        let wrong_source = RuleMatchContext {
            source_type: "twitter".to_string(),
            item_type: "video".to_string(),
            acl_tags: vec!["private".to_string()],
            tags: vec![],
        };
        assert!(!evaluate_rules(&rules, &wrong_source).extract_subtitle);

        let wrong_type = RuleMatchContext {
            source_type: "youtube".to_string(),
            item_type: "image_set".to_string(),
            acl_tags: vec!["private".to_string()],
            tags: vec![],
        };
        assert!(!evaluate_rules(&rules, &wrong_type).extract_subtitle);
    }

    #[test]
    fn test_acl_tags_any_and_tags_any_matching() {
        let rules = vec![make_rule(
            "music-tag",
            true,
            json!({ "acl_tags_any": ["music", "public"], "tags_any": ["ost", "live"] }),
            json!({ "extract_audio": { "format": "mp3", "bitrate_kbps": 256 } }),
        )];

        let matching = RuleMatchContext {
            source_type: "bilibili".to_string(),
            item_type: "video".to_string(),
            acl_tags: vec!["private".to_string(), "music".to_string()],
            tags: vec!["anime".to_string(), "ost".to_string()],
        };
        let res = evaluate_rules(&rules, &matching);
        assert_eq!(
            res.extract_audio,
            Some(ExtractAudioAction {
                format: "mp3".to_string(),
                bitrate_kbps: 256,
            })
        );

        let missing_tag = RuleMatchContext {
            source_type: "bilibili".to_string(),
            item_type: "video".to_string(),
            acl_tags: vec!["music".to_string()],
            tags: vec!["vlog".to_string()],
        };
        assert_eq!(evaluate_rules(&rules, &missing_tag).extract_audio, None);
    }

    #[test]
    fn test_merging_multiple_rules_deduplicates_backends() {
        let rules = vec![
            make_rule(
                "baseline",
                true,
                json!({}),
                json!({
                    "thumbnail": { "max_width": 640 },
                    "extract_subtitle": true,
                    "replica_backends": ["zfs-hot", "garage-s3"]
                }),
            ),
            make_rule(
                "music-rule",
                true,
                json!({ "item_type": ["video"], "acl_tags_any": ["music"] }),
                json!({
                    "extract_audio": { "format": "mp3", "bitrate_kbps": 192 },
                    "thumbnail": { "max_width": 1280 },
                    "replica_backends": ["garage-s3", "rclone-gd"]
                }),
            ),
        ];

        let ctx = RuleMatchContext {
            source_type: "youtube".to_string(),
            item_type: "video".to_string(),
            acl_tags: vec!["music".to_string()],
            tags: vec![],
        };

        let res = evaluate_rules(&rules, &ctx);
        assert_eq!(
            res.extract_audio,
            Some(ExtractAudioAction {
                format: "mp3".to_string(),
                bitrate_kbps: 192,
            })
        );
        assert_eq!(res.thumbnail_max_width, Some(1280));
        assert!(res.extract_subtitle);
        assert_eq!(
            res.replica_backends,
            vec![
                "zfs-hot".to_string(),
                "garage-s3".to_string(),
                "rclone-gd".to_string(),
            ]
        );
    }
}
