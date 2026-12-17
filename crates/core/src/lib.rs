//! Pure Rust core for server-pushed updates, ETag-cached announcements,
//! SHA-256 verified staging, and idle-window installation.

pub mod schema;
pub mod status;
pub mod updater;

pub use schema::{
    compare_versions, is_valid_sha256, is_valid_version, now_millis, validate_announcement,
    validate_download_url, validate_status_payload, Announcement, AnnouncementType,
    ClientStatusPayload, PushSignal, ReleaseArtifact, ReleaseInfo, UpdatePhase, UpdateState,
};
pub use status::{StatusClient, StatusClientConfig, StatusSnapshot};
pub use updater::{compute_sha256_file, ReleaseUpdater};

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn semver_ordering_handles_prerelease() {
        assert_eq!(compare_versions("0.1.6", "0.1.5"), 1);
        assert_eq!(compare_versions("0.1.5", "0.1.5"), 0);
        assert_eq!(compare_versions("0.1.5-rc.1", "0.1.5"), -1);
        assert_eq!(compare_versions("1.0.0", "0.9.9"), 1);
    }

    #[test]
    fn push_announcements_dedup_dismiss_and_auto_hide_when_updated() {
        let dir = tempdir().unwrap();
        let mut client = StatusClient::new(StatusClientConfig {
            status_url: "https://example.com/status".into(),
            current_version: "0.1.5".into(),
            platform: "macos".into(),
            arch: "arm64".into(),
            channel: "stable".into(),
            state_file: dir.path().join("client-status.json"),
        });
        let now = now_millis();
        let items = vec![
            Announcement {
                id: "maint-1".into(),
                revision: 1,
                r#type: AnnouncementType::Maintenance,
                title: "Maintenance Window".into(),
                body: "Upgrade tonight".into(),
                starts_at_ms: None,
                ends_at_ms: now + 3_600_000,
                platforms: vec![],
                target_version: None,
            },
            Announcement {
                id: "upd-old".into(),
                revision: 1,
                r#type: AnnouncementType::Update,
                title: "Old Version".into(),
                body: "Already installed".into(),
                starts_at_ms: None,
                ends_at_ms: now + 3_600_000,
                platforms: vec!["macos-arm64".into()],
                target_version: Some("0.1.5".into()),
            },
            Announcement {
                id: "upd-new".into(),
                revision: 1,
                r#type: AnnouncementType::Update,
                title: "New Version 0.1.6".into(),
                body: "Includes push update".into(),
                starts_at_ms: None,
                ends_at_ms: now + 3_600_000,
                platforms: vec!["macos-arm64".into()],
                target_version: Some("0.1.6".into()),
            },
        ];

        let active = client.ingest_push_announcements(items, now).unwrap();
        assert_eq!(active.len(), 2);
        assert!(active.iter().any(|a| a.id == "maint-1"));
        assert!(active.iter().any(|a| a.id == "upd-new"));

        let unseen = client.unseen_announcements(now);
        assert_eq!(unseen.len(), 2);
        assert!(client.unseen_announcements(now).is_empty());

        let after_dismiss = client.dismiss("maint-1", 1, now);
        assert_eq!(after_dismiss.len(), 1);
        assert_eq!(after_dismiss[0].id, "upd-new");

        // Persistence across restart keeps dismissed record.
        let reloaded = StatusClient::new(StatusClientConfig {
            status_url: "https://example.com/status".into(),
            current_version: "0.1.5".into(),
            platform: "macos".into(),
            arch: "arm64".into(),
            channel: "stable".into(),
            state_file: dir.path().join("client-status.json"),
        });
        assert_eq!(reloaded.active_announcements(now).len(), 1);
    }

    #[test]
    fn updater_waits_when_busy_and_installs_when_idle() {
        let dir = tempdir().unwrap();
        let ver_dir = dir.path().join("0.1.6");
        std::fs::create_dir_all(&ver_dir).unwrap();
        let staged_file = ver_dir.join("app.dmg");
        std::fs::write(&staged_file, b"installer-payload").unwrap();
        let sha = compute_sha256_file(&staged_file).unwrap();

        let rel = ReleaseInfo {
            version: "0.1.6".into(),
            notes: vec!["Push updates".into()],
            published_at: None,
            mandatory: false,
            min_version: None,
            artifact: Some(ReleaseArtifact {
                platform: "macos".into(),
                arch: "universal".into(),
                channel: "stable".into(),
                filename: "app.dmg".into(),
                size: 17,
                sha256: sha,
                url: "https://example.com/app.dmg".into(),
            }),
        };

        let rt = tokio::runtime::Runtime::new().unwrap();
        let mut updater = ReleaseUpdater::new("0.1.5", dir.path().to_path_buf());
        assert!(updater.evaluate_release(Some(&rel)));
        let path = rt
            .block_on(updater.stage_download(&rel, |_, _| {}))
            .unwrap();
        assert_eq!(path, staged_file);
        assert_eq!(updater.state().phase, UpdatePhase::Ready);

        // Busy host defers installation.
        let applied_busy = updater
            .try_apply_when_idle(|| true, |_, _| panic!("should not run while busy"))
            .unwrap();
        assert!(!applied_busy);
        assert!(updater.state().waiting_busy);

        // Idle host runs installer.
        let mut installed_ver = String::new();
        let applied_idle = updater
            .try_apply_when_idle(
                || false,
                |_p, v| {
                    installed_ver = v.to_string();
                    Ok(())
                },
            )
            .unwrap();
        assert!(applied_idle);
        assert_eq!(installed_ver, "0.1.6");
        assert_eq!(updater.state().phase, UpdatePhase::Installing);
    }
}
