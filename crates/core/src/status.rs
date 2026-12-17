//! ETag-cached status client with persistent exponential backoff, Retry-After support,
//! announcement deduplication/dismissal, and real-time push injection.

use crate::schema::{
    now_millis, validate_announcement, validate_status_payload, Announcement, AnnouncementType,
    ClientStatusPayload, ReleaseInfo, MAX_STATUS_RESPONSE_BYTES,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

pub const DEFAULT_POLL_MS: u64 = 1_800_000; // 30m
pub const MAX_CACHE_AGE_MS: u64 = 86_400_000; // 24h
pub const MIN_MANUAL_GAP_MS: u64 = 60_000; // 1m

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AnnouncementRecord {
    #[serde(default)]
    pub seen: bool,
    #[serde(default)]
    pub dismissed: bool,
    pub expires_at_ms: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedStatus {
    pub endpoint: String,
    pub platform: String,
    pub arch: String,
    #[serde(default)]
    pub cached: Option<ClientStatusPayload>,
    #[serde(default)]
    pub etag: Option<String>,
    #[serde(default)]
    pub fetched_at_ms: u64,
    #[serde(default)]
    pub checked_at_ms: u64,
    #[serde(default)]
    pub failures: u32,
    #[serde(default)]
    pub next_allowed_ms: u64,
    #[serde(default)]
    pub records: HashMap<String, AnnouncementRecord>,
}

#[derive(Debug, Clone)]
pub struct StatusClientConfig {
    pub status_url: String,
    pub current_version: String,
    pub platform: String,
    pub arch: String,
    pub channel: String,
    pub state_file: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusSnapshot {
    pub release: Option<ReleaseInfo>,
    pub active_announcements: Vec<Announcement>,
    pub has_update_announcement: bool,
    pub poll_interval_ms: u64,
    pub from_cache: bool,
}

pub struct StatusClient {
    cfg: StatusClientConfig,
    http: reqwest::Client,
    state: PersistedStatus,
}

impl StatusClient {
    pub fn new(cfg: StatusClientConfig) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        let state = load_persisted(&cfg.state_file, &cfg.status_url, &cfg.platform, &cfg.arch);
        Self { cfg, http, state }
    }

    pub fn current_version(&self) -> &str {
        &self.cfg.current_version
    }

    pub fn platform_key(&self) -> String {
        format!("{}-{}", self.cfg.platform, self.cfg.arch)
    }

    pub fn active_announcements(&self, now_ms: u64) -> Vec<Announcement> {
        let Some(cached) = &self.state.cached else {
            return Vec::new();
        };
        if self.state.fetched_at_ms > 0
            && now_ms.saturating_sub(self.state.fetched_at_ms) >= MAX_CACHE_AGE_MS
        {
            return Vec::new();
        }
        let pkey = self.platform_key();
        cached
            .announcements
            .iter()
            .filter(|a| {
                a.is_active(now_ms, &self.cfg.current_version, &pkey)
                    && !self
                        .state
                        .records
                        .get(&a.dedup_key())
                        .map(|r| r.dismissed)
                        .unwrap_or(false)
            })
            .cloned()
            .collect()
    }

    pub fn unseen_announcements(&mut self, now_ms: u64) -> Vec<Announcement> {
        let active = self.active_announcements(now_ms);
        let mut unseen = Vec::new();
        let mut dirty = false;
        for a in active {
            let key = a.dedup_key();
            let rec = self.state.records.entry(key).or_insert(AnnouncementRecord {
                seen: false,
                dismissed: false,
                expires_at_ms: a.ends_at_ms,
            });
            if !rec.seen && !rec.dismissed {
                rec.seen = true;
                rec.expires_at_ms = a.ends_at_ms;
                unseen.push(a);
                dirty = true;
            }
        }
        if dirty {
            self.prune_records(now_ms);
            let _ = self.save();
        }
        unseen
    }

    pub fn dismiss(&mut self, id: &str, revision: u64, now_ms: u64) -> Vec<Announcement> {
        let key = format!("{id}:{revision}");
        let ends = self
            .state
            .cached
            .as_ref()
            .and_then(|c| {
                c.announcements
                    .iter()
                    .find(|a| a.id == id && a.revision == revision)
                    .map(|a| a.ends_at_ms)
            })
            .unwrap_or(now_ms + MAX_CACHE_AGE_MS);
        self.state.records.insert(
            key,
            AnnouncementRecord {
                seen: true,
                dismissed: true,
                expires_at_ms: ends,
            },
        );
        self.prune_records(now_ms);
        let _ = self.save();
        self.active_announcements(now_ms)
    }

    /// Injects announcements received over a real-time push channel (WSS/SSE) without waiting for polling.
    pub fn ingest_push_announcements(
        &mut self,
        items: Vec<Announcement>,
        now_ms: u64,
    ) -> Result<Vec<Announcement>, String> {
        let mut valid = Vec::new();
        for item in items {
            if validate_announcement(&item).is_ok() {
                valid.push(item);
            }
        }
        let mut payload = self.state.cached.clone().unwrap_or(ClientStatusPayload {
            schema_version: 1,
            release: None,
            announcements: Vec::new(),
            poll_interval_seconds: DEFAULT_POLL_MS / 1000,
        });
        payload.announcements = valid;
        self.state.cached = Some(payload);
        self.state.fetched_at_ms = now_ms;
        self.prune_records(now_ms);
        let _ = self.save();
        Ok(self.active_announcements(now_ms))
    }

    pub fn snapshot(&self, now_ms: u64, from_cache: bool) -> StatusSnapshot {
        let active = self.active_announcements(now_ms);
        let has_update_announcement = active
            .iter()
            .any(|a| a.r#type == AnnouncementType::Update);
        let release = self.state.cached.as_ref().and_then(|c| c.release.clone());
        let poll_interval_ms = self
            .state
            .cached
            .as_ref()
            .map(|c| {
                let raw = c.poll_interval_seconds.saturating_mul(1000);
                raw.clamp(DEFAULT_POLL_MS, MAX_CACHE_AGE_MS)
            })
            .unwrap_or(DEFAULT_POLL_MS);
        StatusSnapshot {
            release,
            active_announcements: active,
            has_update_announcement,
            poll_interval_ms,
            from_cache,
        }
    }

    /// Queries the status endpoint with ETag caching and persistent backoff.
    /// `bypass_gap = true` is intended for real-time server push triggers (still respects outage backoff).
    pub async fn check(&mut self, bypass_gap: bool) -> Result<StatusSnapshot, String> {
        let now = now_millis();
        if self.state.failures > 0 && now < self.state.next_allowed_ms {
            return Err("CLIENT_STATUS_BACKOFF: waiting for retry backoff window".into());
        }
        if !bypass_gap
            && self.state.cached.is_some()
            && now.saturating_sub(self.state.fetched_at_ms) < MAX_CACHE_AGE_MS
            && now.saturating_sub(self.state.checked_at_ms) < MIN_MANUAL_GAP_MS
        {
            return Ok(self.snapshot(now, true));
        }

        let mut req = self.http.get(&self.cfg.status_url).query(&[
            ("platform", self.cfg.platform.as_str()),
            ("arch", self.cfg.arch.as_str()),
            ("current_version", self.cfg.current_version.as_str()),
            ("channel", self.cfg.channel.as_str()),
        ]);
        if let Some(etag) = &self.state.etag {
            if self.state.cached.is_some()
                && now.saturating_sub(self.state.fetched_at_ms) < MAX_CACHE_AGE_MS
            {
                req = req.header("If-None-Match", etag);
            }
        }

        let resp = match req.send().await {
            Ok(r) => r,
            Err(e) => {
                self.record_failure(now, None);
                return Err(format!("status request failed: {e}"));
            }
        };

        let status = resp.status().as_u16();
        let retry_after_ms = resp
            .headers()
            .get("retry-after")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<u64>().ok())
            .map(|secs| secs.saturating_mul(1000).min(MAX_CACHE_AGE_MS));
        let new_etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .filter(|s| s.len() <= 200)
            .map(|s| s.to_string());

        if status == 304 {
            if self.state.cached.is_none() {
                self.record_failure(now, None);
                return Err("received 304 without local cache".into());
            }
            self.state.checked_at_ms = now;
            self.state.fetched_at_ms = now;
            self.state.failures = 0;
            self.state.next_allowed_ms = now + DEFAULT_POLL_MS;
            let _ = self.save();
            return Ok(self.snapshot(now, true));
        }

        if status != 200 {
            self.record_failure(now, retry_after_ms);
            return Err(format!("status endpoint returned HTTP {status}"));
        }

        let bytes = resp
            .bytes()
            .await
            .map_err(|e| format!("failed to read status body: {e}"))?;
        if bytes.len() > MAX_STATUS_RESPONSE_BYTES {
            self.record_failure(now, None);
            return Err("status response exceeds 128 KiB limit".into());
        }

        let payload: ClientStatusPayload = match serde_json::from_slice(&bytes) {
            Ok(p) => p,
            Err(e) => {
                self.record_failure(now, None);
                return Err(format!("invalid status JSON: {e}"));
            }
        };
        if let Err(e) = validate_status_payload(&payload) {
            self.record_failure(now, None);
            return Err(e);
        }

        self.state.cached = Some(payload);
        self.state.etag = new_etag;
        self.state.checked_at_ms = now;
        self.state.fetched_at_ms = now;
        self.state.failures = 0;
        let snap = self.snapshot(now, false);
        self.state.next_allowed_ms = now + snap.poll_interval_ms;
        self.prune_records(now);
        let _ = self.save();
        Ok(snap)
    }

    fn record_failure(&mut self, now_ms: u64, retry_after_ms: Option<u64>) {
        self.state.failures = (self.state.failures + 1).min(20);
        let exp = 1u64 << (self.state.failures.saturating_sub(1)).min(5);
        let backoff = (MIN_MANUAL_GAP_MS.saturating_mul(exp)).min(DEFAULT_POLL_MS);
        let delay = retry_after_ms.map(|ra| ra.max(backoff)).unwrap_or(backoff);
        self.state.next_allowed_ms = now_ms + delay;
        let _ = self.save();
    }

    fn prune_records(&mut self, now_ms: u64) {
        self.state.records.retain(|_, r| r.expires_at_ms > now_ms);
    }

    fn save(&self) -> Result<(), String> {
        if let Some(parent) = self.cfg.state_file.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let tmp = self.cfg.state_file.with_extension("json.tmp");
        let raw = serde_json::to_string(&self.state).map_err(|e| e.to_string())?;
        std::fs::write(&tmp, raw).map_err(|e| e.to_string())?;
        std::fs::rename(&tmp, &self.cfg.state_file).map_err(|e| e.to_string())
    }
}

fn load_persisted(path: &Path, endpoint: &str, platform: &str, arch: &str) -> PersistedStatus {
    let default = PersistedStatus {
        endpoint: endpoint.to_string(),
        platform: platform.to_string(),
        arch: arch.to_string(),
        ..Default::default()
    };
    let Ok(meta) = std::fs::metadata(path) else {
        return default;
    };
    if meta.len() > 256 * 1024 {
        return default;
    }
    let Ok(raw) = std::fs::read_to_string(path) else {
        return default;
    };
    let Ok(parsed) = serde_json::from_str::<PersistedStatus>(&raw) else {
        return default;
    };
    if parsed.endpoint != endpoint || parsed.platform != platform || parsed.arch != arch {
        return default;
    }
    parsed
}
