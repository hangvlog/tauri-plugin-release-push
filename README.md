# tauri-plugin-release-push

Self-hosted server-pushed update, ETag-cached announcement feed, SHA-256 verified pre-download, and idle-window installation state machine, available as both:

- **`release-push-core`**: zero-Tauri pure Rust core for privileged system daemons and CLIs;
- **`tauri-plugin-release-push`**: standard Tauri 2 plugin with commands and WebView events (`release-push://announcements`, `release-push://update`, `release-push://download-progress`).

## Highlights

- **Single unified status feed**: fetches `release` + `announcements` (`info` / `maintenance` / `update`) in one HTTP request with `ETag` / `304 Not Modified` caching.
- **Persistent failure backoff**: exponential retry backoff (1/2/4/8/16/30m) and `Retry-After` saved to disk so restarts or repeated manual clicks cannot hammer an outage.
- **Real-time push injection**: `ingest_push_announcements` / `PushSignal` allow existing WSS/SSE channels to trigger updates or push announcements immediately without waiting for poll intervals.
- **Announcement deduplication**: tracks `seen` and `dismissed` per `id:revision`, auto-hides `update` announcements once the client reaches `target_version`, and prunes expired records.
- **Verified staging & idle-window apply**: streams installers with strict size cap + SHA-256 verification, reuses verified cached files across restarts, and defers installation (`waiting_busy = true`) while active sessions/jobs are running.
