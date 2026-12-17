//! Wire schema, Semver comparison, and strict validation for release/announcement feeds.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;

pub const MAX_ANNOUNCEMENTS: usize = 20;
pub const MAX_TITLE_CHARS: usize = 120;
pub const MAX_BODY_CHARS: usize = 1500;
pub const MAX_STATUS_RESPONSE_BYTES: usize = 128 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum AnnouncementType {
    Info,
    Maintenance,
    Update,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Announcement {
    pub id: String,
    pub revision: u64,
    #[serde(rename = "type")]
    pub r#type: AnnouncementType,
    pub title: String,
    pub body: String,
    #[serde(default)]
    pub starts_at_ms: Option<u64>,
    pub ends_at_ms: u64,
    #[serde(default)]
    pub platforms: Vec<String>,
    #[serde(default)]
    pub target_version: Option<String>,
}

impl Announcement {
    pub fn dedup_key(&self) -> String {
        format!("{}:{}", self.id, self.revision)
    }

    pub fn is_active(&self, now_ms: u64, current_version: &str, platform: &str) -> bool {
        if let Some(starts) = self.starts_at_ms {
            if starts > now_ms {
                return false;
            }
        }
        if self.ends_at_ms <= now_ms {
            return false;
        }
        if !self.platforms.is_empty()
            && !self
                .platforms
                .iter()
                .any(|p| p.eq_ignore_ascii_case(platform))
        {
            return false;
        }
        if self.r#type == AnnouncementType::Update {
            if let Some(target) = self.target_version.as_deref() {
                if compare_versions(target, current_version) <= 0 {
                    return false;
                }
            }
        }
        true
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReleaseArtifact {
    pub platform: String,
    pub arch: String,
    #[serde(default = "default_channel")]
    pub channel: String,
    pub filename: String,
    pub size: u64,
    pub sha256: String,
    pub url: String,
}

fn default_channel() -> String {
    "stable".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReleaseInfo {
    pub version: String,
    #[serde(default)]
    pub notes: Vec<String>,
    #[serde(default)]
    pub published_at: Option<String>,
    #[serde(default)]
    pub mandatory: bool,
    #[serde(default)]
    pub min_version: Option<String>,
    #[serde(default)]
    pub artifact: Option<ReleaseArtifact>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClientStatusPayload {
    pub schema_version: u8,
    #[serde(default)]
    pub release: Option<ReleaseInfo>,
    #[serde(default)]
    pub announcements: Vec<Announcement>,
    #[serde(default = "default_poll_secs")]
    pub poll_interval_seconds: u64,
}

fn default_poll_secs() -> u64 {
    1800
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum PushSignal {
    Announcements { items: Vec<Announcement> },
    UpdateAvailable { target_version: Option<String>, #[serde(default)] force: bool },
    TriggerUpdate { target_version: Option<String>, #[serde(default)] force: bool },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UpdatePhase {
    Idle,
    Checking,
    Latest,
    Available,
    Downloading,
    Ready,
    Installing,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UpdateState {
    pub phase: UpdatePhase,
    pub current_version: String,
    #[serde(default)]
    pub latest_version: Option<String>,
    #[serde(default)]
    pub notes: Vec<String>,
    #[serde(default)]
    pub downloaded_bytes: u64,
    #[serde(default)]
    pub total_bytes: u64,
    #[serde(default)]
    pub staged_path: Option<String>,
    #[serde(default)]
    pub waiting_busy: bool,
    #[serde(default)]
    pub last_checked_ms: u64,
    #[serde(default)]
    pub error: Option<String>,
}

impl UpdateState {
    pub fn idle(current_version: impl Into<String>) -> Self {
        Self {
            phase: UpdatePhase::Idle,
            current_version: current_version.into(),
            latest_version: None,
            notes: Vec::new(),
            downloaded_bytes: 0,
            total_bytes: 0,
            staged_path: None,
            waiting_busy: false,
            last_checked_ms: 0,
            error: None,
        }
    }
}

pub fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Numeric Semver comparison (`x.y.z[-pre]`); stable releases sort after pre-releases.
pub fn compare_versions(a: &str, b: &str) -> i8 {
    let parse = |raw: &str| -> ([u64; 3], String) {
        let trimmed = raw.trim().trim_start_matches('v');
        let (core, pre) = match trimmed.split_once('-') {
            Some((c, p)) => (c, p.to_string()),
            None => (trimmed, String::new()),
        };
        let mut parts = [0u64; 3];
        for (i, seg) in core.split('.').take(3).enumerate() {
            parts[i] = seg.parse::<u64>().unwrap_or(0);
        }
        (parts, pre)
    };
    let (pa, prea) = parse(a);
    let (pb, preb) = parse(b);
    for i in 0..3 {
        if pa[i] != pb[i] {
            return if pa[i] > pb[i] { 1 } else { -1 };
        }
    }
    if prea == preb {
        return 0;
    }
    if prea.is_empty() {
        1
    } else if preb.is_empty() {
        -1
    } else if prea > preb {
        1
    } else {
        -1
    }
}

pub fn is_valid_version(v: &str) -> bool {
    let trimmed = v.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return false;
    }
    let core = trimmed.split('-').next().unwrap_or("");
    let segs: Vec<&str> = core.split('.').collect();
    segs.len() == 3 && segs.iter().all(|s| !s.is_empty() && s.chars().all(|c| c.is_ascii_digit()))
}

pub fn is_valid_sha256(hex: &str) -> bool {
    hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_hexdigit())
}

pub fn validate_download_url(raw: &str) -> Result<Url, String> {
    let url = Url::parse(raw).map_err(|e| format!("invalid download URL: {e}"))?;
    match url.scheme() {
        "https" => Ok(url),
        "http" if matches!(url.host_str(), Some("127.0.0.1" | "localhost" | "::1")) => Ok(url),
        other => Err(format!("download URL must use https (got {other})")),
    }
}

pub fn validate_announcement(a: &Announcement) -> Result<(), String> {
    if a.id.is_empty()
        || a.id.len() > 80
        || !a
            .id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
    {
        return Err(format!("invalid announcement id: {}", a.id));
    }
    if a.revision == 0 {
        return Err("announcement revision must be >= 1".into());
    }
    if a.title.trim().is_empty() || a.title.chars().count() > MAX_TITLE_CHARS {
        return Err("invalid announcement title".into());
    }
    if a.body.chars().count() > MAX_BODY_CHARS {
        return Err("announcement body exceeds limit".into());
    }
    if let Some(starts) = a.starts_at_ms {
        if starts >= a.ends_at_ms {
            return Err("announcement starts_at must precede ends_at".into());
        }
    }
    if a.r#type == AnnouncementType::Update {
        let Some(tv) = a.target_version.as_deref() else {
            return Err("update announcement requires target_version".into());
        };
        if !is_valid_version(tv) {
            return Err(format!("invalid target_version: {tv}"));
        }
    }
    Ok(())
}

pub fn validate_status_payload(payload: &ClientStatusPayload) -> Result<(), String> {
    if payload.schema_version != 1 {
        return Err(format!("unsupported schema_version: {}", payload.schema_version));
    }
    if payload.announcements.len() > MAX_ANNOUNCEMENTS {
        return Err("too many announcements".into());
    }
    if let Some(rel) = &payload.release {
        if !is_valid_version(&rel.version) {
            return Err(format!("invalid release version: {}", rel.version));
        }
        if let Some(art) = &rel.artifact {
            validate_download_url(&art.url)?;
            if !is_valid_sha256(&art.sha256) || art.size == 0 {
                return Err("invalid release artifact sha256 or size".into());
            }
        }
    }
    let mut seen = HashSet::new();
    for a in &payload.announcements {
        if !seen.insert(a.id.as_str()) {
            return Err(format!("duplicate announcement id: {}", a.id));
        }
        validate_announcement(a)?;
    }
    Ok(())
}
