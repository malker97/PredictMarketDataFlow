use pm_core::types::recording::{
    RecordingKind, RecordingLine, RecordingVersionError, RECORDING_SCHEMA_VERSION,
};
use serde_json::json;

#[test]
fn version_one_line_has_the_stable_json_shape() {
    let line = RecordingLine::new(
        1_725_000_000_123_456,
        RecordingKind::WsEvent,
        json!({"event_type": "book", "asset_id": "asset-a"}),
    );

    assert_eq!(
        serde_json::to_value(&line).unwrap(),
        json!({
            "recv_ts_us": 1_725_000_000_123_456_u64,
            "kind": "ws_event",
            "payload": {"event_type": "book", "asset_id": "asset-a"},
            "v": 1
        })
    );
    assert_eq!(line.v, RECORDING_SCHEMA_VERSION);
    assert_eq!(line.validate_version(), Ok(()));
}

#[test]
fn unknown_recording_version_is_preserved_then_rejected() {
    let line: RecordingLine = serde_json::from_value(json!({
        "recv_ts_us": 42,
        "kind": "rest_book",
        "payload": {},
        "v": 2
    }))
    .unwrap();

    assert_eq!(
        line.validate_version(),
        Err(RecordingVersionError { found: 2 })
    );
}
