//! Verified staged download, SHA-256 verification, and idle-window install scheduler.

use crate::schema::{
    compare_versions, now_millis, validate_download_url, ReleaseInfo, UpdatePhase, UpdateState,
};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

pub struct ReleaseUpdater {
    cache_dir: PathBuf,
    http: reqwest::Client,
    state: UpdateState,
    staged: Option<(String, PathBuf)>,
}

impl ReleaseUpdater {
    pub fn new(current_version: impl Into<String>, cache_dir: PathBuf) -> Self {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(300))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            cache_dir,
            http,
            state: UpdateState::idle(current_version),
            staged: None,
        }
    }

    pub fn state(&self) -> &UpdateState {
        &self.state
    }

    pub fn staged_version(&self) -> Option<&str> {
        self.staged.as_ref().map(|(v, _)| v.as_str())
    }

    pub fn set_checking(&mut self) {
        self.state.phase = UpdatePhase::Checking;
        self.state.error = None;
    }

    pub fn set_error(&mut self, msg: impl Into<String>) {
        self.state.phase = UpdatePhase::Error;
        self.state.error = Some(msg.into());
    }

    pub fn evaluate_release(&mut self, release: Option<&ReleaseInfo>) -> bool {
        self.state.last_checked_ms = now_millis();
        let Some(rel) = release else {
            self.state.phase = UpdatePhase::Latest;
            self.state.latest_version = None;
            return false;
        };
        self.state.latest_version = Some(rel.version.clone());
        self.state.notes = rel.notes.clone();
        let has_update = rel.artifact.is_some()
            && compare_versions(&rel.version, &self.state.current_version) > 0;
        if has_update {
            if self.staged_version() == Some(rel.version.as_str()) {
                self.state.phase = UpdatePhase::Ready;
            } else {
                self.state.phase = UpdatePhase::Available;
            }
        } else {
            self.state.phase = UpdatePhase::Latest;
        }
        has_update
    }

    /// Streams and verifies the release artifact, reusing an already-verified cached file if present.
    pub async fn stage_download<F>(
        &mut self,
        release: &ReleaseInfo,
        mut on_progress: F,
    ) -> Result<PathBuf, String>
    where
        F: FnMut(u64, u64),
    {
        let art = release
            .artifact
            .as_ref()
            .ok_or_else(|| "no artifact available for current platform".to_string())?;
        let url = validate_download_url(&art.url)?;
        let safe_name = Path::new(&art.filename)
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .unwrap_or("update-installer.bin");
        let version_dir = self.cache_dir.join(&release.version);
        tokio::fs::create_dir_all(&version_dir)
            .await
            .map_err(|e| format!("failed to create update cache dir: {e}"))?;
        let target = version_dir.join(safe_name);

        if is_verified_cached(&target, art.size, &art.sha256) {
            self.staged = Some((release.version.clone(), target.clone()));
            self.state.phase = UpdatePhase::Ready;
            self.state.downloaded_bytes = art.size;
            self.state.total_bytes = art.size;
            self.state.staged_path = Some(target.to_string_lossy().to_string());
            self.state.error = None;
            on_progress(art.size, art.size);
            return Ok(target);
        }

        self.state.phase = UpdatePhase::Downloading;
        self.state.downloaded_bytes = 0;
        self.state.total_bytes = art.size;
        self.state.error = None;

        let resp = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| format!("download failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("download returned HTTP {}", resp.status()));
        }

        let partial = version_dir.join(format!("{safe_name}.partial"));
        let mut file = tokio::fs::File::create(&partial)
            .await
            .map_err(|e| format!("failed to create temp file: {e}"))?;
        let mut hasher = Sha256::new();
        let mut received: u64 = 0;
        let mut stream = resp.bytes_stream();

        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res.map_err(|e| format!("download stream error: {e}"))?;
            received = received.saturating_add(chunk.len() as u64);
            if received > art.size {
                drop(file);
                let _ = tokio::fs::remove_file(&partial).await;
                return Err("downloaded payload exceeded manifest size".into());
            }
            hasher.update(&chunk);
            file.write_all(&chunk)
                .await
                .map_err(|e| format!("failed writing download chunk: {e}"))?;
            self.state.downloaded_bytes = received;
            on_progress(received, art.size);
        }
        file.flush()
            .await
            .map_err(|e| format!("failed flushing download file: {e}"))?;
        drop(file);

        let actual_sha = hex_lower(&hasher.finalize());
        if received != art.size || !actual_sha.eq_ignore_ascii_case(&art.sha256) {
            let _ = tokio::fs::remove_file(&partial).await;
            return Err(format!(
                "installer verification failed (size={received}/{}, sha256 mismatch)",
                art.size
            ));
        }

        tokio::fs::rename(&partial, &target)
            .await
            .map_err(|e| format!("failed finalizing verified installer: {e}"))?;
        self.staged = Some((release.version.clone(), target.clone()));
        self.state.phase = UpdatePhase::Ready;
        self.state.staged_path = Some(target.to_string_lossy().to_string());
        Ok(target)
    }

    /// Applies the staged update only when `is_busy()` returns false; otherwise marks `waiting_busy = true`.
    pub fn try_apply_when_idle<B, I>(&mut self, is_busy: B, installer: I) -> Result<bool, String>
    where
        B: FnOnce() -> bool,
        I: FnOnce(&Path, &str) -> Result<(), String>,
    {
        let Some((version, path)) = self.staged.clone() else {
            return Ok(false);
        };
        if is_busy() {
            self.state.phase = UpdatePhase::Ready;
            self.state.waiting_busy = true;
            return Ok(false);
        }
        self.state.phase = UpdatePhase::Installing;
        self.state.waiting_busy = false;
        if let Err(e) = installer(&path, &version) {
            self.state.phase = UpdatePhase::Error;
            self.state.error = Some(e.clone());
            return Err(e);
        }
        Ok(true)
    }
}

pub fn compute_sha256_file(path: &Path) -> Result<String, String> {
    let mut file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    let mut hasher = Sha256::new();
    std::io::copy(&mut file, &mut hasher).map_err(|e| e.to_string())?;
    Ok(hex_lower(&hasher.finalize()))
}

fn is_verified_cached(path: &Path, expected_size: u64, expected_sha256: &str) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if meta.len() != expected_size {
        return false;
    }
    compute_sha256_file(path)
        .map(|actual| actual.eq_ignore_ascii_case(expected_sha256))
        .unwrap_or(false)
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}
