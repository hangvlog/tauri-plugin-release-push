//! Tauri 2 plugin for server-pushed updates, ETag-cached announcements, and verified staged downloads.

pub use release_push_core::{
    compare_versions, now_millis, Announcement, AnnouncementType, ClientStatusPayload, PushSignal,
    ReleaseArtifact, ReleaseInfo, ReleaseUpdater, StatusClient, StatusClientConfig, StatusSnapshot,
    UpdatePhase, UpdateState,
};

use std::path::PathBuf;
use std::sync::Arc;
use tauri::{
    plugin::{Builder, TauriPlugin},
    AppHandle, Emitter, Manager, Runtime, State,
};
use tokio::sync::Mutex;

pub const EVENT_ANNOUNCEMENTS: &str = "release-push://announcements";
pub const EVENT_UPDATE_STATE: &str = "release-push://update";

#[derive(Debug, Clone)]
pub struct PluginConfig {
    pub status_url: String,
    pub current_version: String,
    pub platform: String,
    pub arch: String,
    pub channel: String,
    pub data_dir: PathBuf,
}

pub struct ReleasePushState {
    status: Mutex<StatusClient>,
    updater: Mutex<ReleaseUpdater>,
}

impl ReleasePushState {
    fn new(cfg: PluginConfig) -> Self {
        let state_file = cfg.data_dir.join("client-status.json");
        let cache_dir = cfg.data_dir.join("updates");
        let status = StatusClient::new(StatusClientConfig {
            status_url: cfg.status_url,
            current_version: cfg.current_version.clone(),
            platform: cfg.platform,
            arch: cfg.arch,
            channel: cfg.channel,
            state_file,
        });
        let updater = ReleaseUpdater::new(cfg.current_version, cache_dir);
        Self {
            status: Mutex::new(status),
            updater: Mutex::new(updater),
        }
    }
}

#[tauri::command]
async fn get_status(state: State<'_, Arc<ReleasePushState>>) -> Result<StatusSnapshot, String> {
    let status = state.status.lock().await;
    Ok(status.snapshot(now_millis(), true))
}

#[tauri::command]
async fn check_now<R: Runtime>(
    app: AppHandle<R>,
    state: State<'_, Arc<ReleasePushState>>,
    force: Option<bool>,
) -> Result<StatusSnapshot, String> {
    let snap = {
        let mut status = state.status.lock().await;
        status.check(force.unwrap_or(false)).await?
    };
    {
        let mut upd = state.updater.lock().await;
        upd.evaluate_release(snap.release.as_ref());
        let _ = app.emit(EVENT_UPDATE_STATE, upd.state());
    }
    let _ = app.emit(EVENT_ANNOUNCEMENTS, &snap.active_announcements);
    Ok(snap)
}

#[tauri::command]
async fn get_announcements(
    state: State<'_, Arc<ReleasePushState>>,
) -> Result<Vec<Announcement>, String> {
    let status = state.status.lock().await;
    Ok(status.active_announcements(now_millis()))
}

#[tauri::command]
async fn dismiss_announcement<R: Runtime>(
    app: AppHandle<R>,
    state: State<'_, Arc<ReleasePushState>>,
    id: String,
    revision: u64,
) -> Result<Vec<Announcement>, String> {
    let remaining = {
        let mut status = state.status.lock().await;
        status.dismiss(&id, revision, now_millis())
    };
    let _ = app.emit(EVENT_ANNOUNCEMENTS, &remaining);
    Ok(remaining)
}

#[tauri::command]
async fn ingest_push_signal<R: Runtime>(
    app: AppHandle<R>,
    state: State<'_, Arc<ReleasePushState>>,
    signal: PushSignal,
) -> Result<StatusSnapshot, String> {
    match signal {
        PushSignal::Announcements { items } => {
            let snap = {
                let mut status = state.status.lock().await;
                let now = now_millis();
                status.ingest_push_announcements(items, now)?;
                status.snapshot(now, true)
            };
            let _ = app.emit(EVENT_ANNOUNCEMENTS, &snap.active_announcements);
            Ok(snap)
        }
        PushSignal::UpdateAvailable { .. } | PushSignal::TriggerUpdate { .. } => {
            check_now(app, state, Some(true)).await
        }
    }
}

#[tauri::command]
async fn stage_update<R: Runtime>(
    app: AppHandle<R>,
    state: State<'_, Arc<ReleasePushState>>,
) -> Result<UpdateState, String> {
    let release = {
        let status = state.status.lock().await;
        status
            .snapshot(now_millis(), true)
            .release
            .ok_or_else(|| "no release metadata available".to_string())?
    };
    let mut upd = state.updater.lock().await;
    let app_clone = app.clone();
    upd.stage_download(&release, |received, total| {
        let _ = app_clone.emit(
            "release-push://download-progress",
            serde_json::json!({ "received": received, "total": total }),
        );
    })
    .await?;
    let snapshot = upd.state().clone();
    let _ = app.emit(EVENT_UPDATE_STATE, &snapshot);
    Ok(snapshot)
}

pub fn init<R: Runtime>(config: PluginConfig) -> TauriPlugin<R> {
    Builder::new("release-push")
        .invoke_handler(tauri::generate_handler![
            get_status,
            check_now,
            get_announcements,
            dismiss_announcement,
            ingest_push_signal,
            stage_update,
        ])
        .setup(move |app, _api| {
            let shared = Arc::new(ReleasePushState::new(config.clone()));
            app.manage(shared);
            Ok(())
        })
        .build()
}
