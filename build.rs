fn main() {
    tauri_plugin::Builder::new(&[
        "get_status",
        "check_now",
        "get_announcements",
        "dismiss_announcement",
        "ingest_push_signal",
        "stage_update",
    ])
    .build();
}
