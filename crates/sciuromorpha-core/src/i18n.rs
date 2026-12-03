use std::collections::HashMap;
use std::convert::Infallible;
use std::sync::OnceLock;

use axum::extract::FromRequestParts;
use axum::http::header::{ACCEPT_LANGUAGE, COOKIE};
use axum::http::request::Parts;
use axum::http::{HeaderMap, Uri};

pub const LANG_COOKIE_NAME: &str = "sciuromorpha_lang";

const EN_JSON: &str = include_str!("../locales/en.json");
const ZH_CN_JSON: &str = include_str!("../locales/zh-CN.json");
const ZH_TW_JSON: &str = include_str!("../locales/zh-TW.json");
const JA_JSON: &str = include_str!("../locales/ja.json");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Locale {
    #[default]
    En,
    ZhCn,
    ZhTw,
    Ja,
}

impl Locale {
    pub const ALL: [Locale; 4] = [Locale::En, Locale::ZhCn, Locale::ZhTw, Locale::Ja];

    pub fn code(self) -> &'static str {
        match self {
            Self::En => "en",
            Self::ZhCn => "zh-CN",
            Self::ZhTw => "zh-TW",
            Self::Ja => "ja",
        }
    }

    pub fn native_name(self) -> &'static str {
        match self {
            Self::En => "English",
            Self::ZhCn => "简体中文",
            Self::ZhTw => "繁體中文",
            Self::Ja => "日本語",
        }
    }

    pub fn parse_tag(raw: &str) -> Option<Self> {
        let normalized = raw.trim().replace('_', "-").to_ascii_lowercase();
        if normalized.is_empty() {
            return None;
        }
        if normalized == "zh-tw"
            || normalized == "zh-hk"
            || normalized == "zh-mo"
            || normalized == "zh-hant"
            || normalized.starts_with("zh-hant-")
            || normalized.starts_with("zh-tw-")
            || normalized.starts_with("zh-hk-")
        {
            return Some(Self::ZhTw);
        }
        if normalized == "zh"
            || normalized == "zh-cn"
            || normalized == "zh-sg"
            || normalized == "zh-hans"
            || normalized.starts_with("zh-hans-")
            || normalized.starts_with("zh-cn-")
            || normalized.starts_with("zh-")
        {
            return Some(Self::ZhCn);
        }
        if normalized == "ja" || normalized.starts_with("ja-") {
            return Some(Self::Ja);
        }
        if normalized == "en" || normalized.starts_with("en-") {
            return Some(Self::En);
        }
        None
    }
}

fn catalog_for(locale: Locale) -> &'static HashMap<String, String> {
    static EN: OnceLock<HashMap<String, String>> = OnceLock::new();
    static ZH_CN: OnceLock<HashMap<String, String>> = OnceLock::new();
    static ZH_TW: OnceLock<HashMap<String, String>> = OnceLock::new();
    static JA: OnceLock<HashMap<String, String>> = OnceLock::new();

    match locale {
        Locale::En => EN.get_or_init(|| parse_catalog(EN_JSON, "en.json")),
        Locale::ZhCn => ZH_CN.get_or_init(|| parse_catalog(ZH_CN_JSON, "zh-CN.json")),
        Locale::ZhTw => ZH_TW.get_or_init(|| parse_catalog(ZH_TW_JSON, "zh-TW.json")),
        Locale::Ja => JA.get_or_init(|| parse_catalog(JA_JSON, "ja.json")),
    }
}

fn parse_catalog(raw: &str, file_name: &str) -> HashMap<String, String> {
    serde_json::from_str(raw).unwrap_or_else(|err| panic!("invalid locale file {file_name}: {err}"))
}

#[derive(Debug, Clone, Copy, Default)]
pub struct I18n {
    locale: Locale,
}

impl I18n {
    pub fn new(locale: Locale) -> Self {
        Self { locale }
    }

    pub fn lang_code(self) -> &'static str {
        self.locale.code()
    }

    pub fn locales(self) -> &'static [Locale] {
        &Locale::ALL
    }

    pub fn is_locale(self, other: &Locale) -> bool {
        self.locale == *other
    }

    pub fn t<'a>(self, key: &'a str) -> &'a str {
        if let Some(val) = catalog_for(self.locale).get(key) {
            return val.as_str();
        }
        if let Some(val) = catalog_for(Locale::En).get(key) {
            return val.as_str();
        }
        key
    }

    pub fn fmt(self, key: &str, args: &[(&str, &str)]) -> String {
        let mut out = self.t(key).to_string();
        for (name, value) in args {
            out = out.replace(&format!("{{{name}}}"), value);
        }
        out
    }

    pub fn from_headers_and_uri(headers: &HeaderMap, uri: &Uri) -> Self {
        let query_lang = extract_query_lang(uri);
        let cookie_header = headers.get(COOKIE).and_then(|v| v.to_str().ok());
        let accept_lang = headers.get(ACCEPT_LANGUAGE).and_then(|v| v.to_str().ok());
        Self::new(negotiate_locale(
            query_lang.as_deref(),
            cookie_header,
            accept_lang,
        ))
    }
}

pub fn extract_query_lang(uri: &Uri) -> Option<String> {
    let query = uri.query()?;
    for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
        if k == "lang" {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

fn extract_cookie_lang(cookie_header: &str) -> Option<Locale> {
    for part in cookie_header.split(';') {
        if let Some((name, value)) = part.trim().split_once('=') {
            if name.trim() == LANG_COOKIE_NAME {
                if let Some(loc) = Locale::parse_tag(value) {
                    return Some(loc);
                }
            }
        }
    }
    None
}

fn parse_accept_language(header: &str) -> Option<Locale> {
    let mut candidates: Vec<(f32, usize, Locale)> = Vec::new();
    for (idx, part) in header.split(',').enumerate() {
        let mut segments = part.trim().split(';');
        let Some(tag) = segments.next().map(str::trim) else {
            continue;
        };
        let Some(locale) = Locale::parse_tag(tag) else {
            continue;
        };
        let mut weight = 1.0_f32;
        for param in segments {
            if let Some((k, v)) = param.trim().split_once('=') {
                if k.trim().eq_ignore_ascii_case("q") {
                    if let Ok(parsed) = v.trim().parse::<f32>() {
                        weight = parsed.clamp(0.0, 1.0);
                    }
                }
            }
        }
        if weight > 0.0 {
            candidates.push((weight, idx, locale));
        }
    }
    candidates.sort_by(|a, b| {
        b.0.partial_cmp(&a.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.1.cmp(&b.1))
    });
    candidates.first().map(|(_, _, loc)| *loc)
}

pub fn negotiate_locale(
    query_lang: Option<&str>,
    cookie_header: Option<&str>,
    accept_language: Option<&str>,
) -> Locale {
    if let Some(loc) = query_lang.and_then(Locale::parse_tag) {
        return loc;
    }
    if let Some(loc) = cookie_header.and_then(extract_cookie_lang) {
        return loc;
    }
    if let Some(loc) = accept_language.and_then(parse_accept_language) {
        return loc;
    }
    Locale::En
}

impl<S> FromRequestParts<S> for I18n
where
    S: Send + Sync,
{
    type Rejection = Infallible;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        Ok(Self::from_headers_and_uri(&parts.headers, &parts.uri))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_locale_files_match_english_keys() {
        let en = catalog_for(Locale::En);
        assert!(!en.is_empty());
        for loc in [Locale::ZhCn, Locale::ZhTw, Locale::Ja] {
            let cat = catalog_for(loc);
            for key in en.keys() {
                assert!(
                    cat.contains_key(key),
                    "locale {} missing key '{key}'",
                    loc.code()
                );
            }
            for key in cat.keys() {
                assert!(
                    en.contains_key(key),
                    "locale {} has unknown key '{key}' not in en.json",
                    loc.code()
                );
            }
        }
    }

    #[test]
    fn negotiates_query_cookie_accept_language_in_priority_order() {
        assert_eq!(
            negotiate_locale(Some("ja"), Some("sciuromorpha_lang=zh-CN"), Some("en-US")),
            Locale::Ja
        );
        assert_eq!(
            negotiate_locale(None, Some("foo=1; sciuromorpha_lang=zh-TW"), Some("ja,en;q=0.8")),
            Locale::ZhTw
        );
        assert_eq!(
            negotiate_locale(None, None, Some("fr-FR,zh-Hans-CN;q=0.9,ja;q=0.8")),
            Locale::ZhCn
        );
        assert_eq!(
            negotiate_locale(None, None, Some("zh-Hant-HK;q=0.9,zh-CN;q=0.5")),
            Locale::ZhTw
        );
        assert_eq!(
            negotiate_locale(None, None, Some("de-DE,fr;q=0.5")),
            Locale::En
        );
    }

    #[test]
    fn formats_placeholders() {
        let i18n = I18n::new(Locale::En);
        let msg = i18n.fmt("credentials.flash_oauth_ok", &[("provider", "pixiv")]);
        assert!(msg.contains("pixiv"));
    }
}
