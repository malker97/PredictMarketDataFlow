use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

use pm_marketdata::{RecordingEpoch, RetentionReport};

#[test]
fn dry_run_cli_reports_plan_without_touching_active_or_legacy_files() {
    let root = TestRoot::new();
    let closed = RecordingEpoch::begin(&root.path, "crypto-hourly", "run-1").unwrap();
    write_epoch_files(&closed);
    closed.close().unwrap();
    let active = RecordingEpoch::begin(&root.path, "crypto-hourly", "run-2").unwrap();
    write_epoch_files(&active);
    let legacy = root.path.join("crypto-hourly.jsonl");
    fs::write(&legacy, b"{}\n").unwrap();
    let status = root.status.join("retention.json");

    let output = Command::new(env!("CARGO_BIN_EXE_pm-recording-retention"))
        .args([
            "--root",
            root.path.to_str().unwrap(),
            "--source",
            "crypto-hourly",
            "--max-age-secs",
            "1",
            "--max-managed-bytes",
            "1",
            "--dry-run",
            "--status-file",
            status.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: RetentionReport = serde_json::from_slice(&output.stdout).unwrap();
    let persisted: RetentionReport = serde_json::from_slice(&fs::read(status).unwrap()).unwrap();
    assert_eq!(report, persisted);
    assert_eq!(report.mode, "dry_run");
    assert_eq!(report.planned_epochs, 1);
    assert_eq!(report.deleted_epochs, 0);
    assert_eq!(report.protected_active_epochs, 1);
    assert_eq!(report.protected_legacy_files, 1);
    assert!(closed.recording_path().exists());
    assert!(active.recording_path().exists());
    assert!(legacy.exists());
}

#[test]
fn cli_rejects_status_target_inside_evidence_root_before_scanning() {
    let root = TestRoot::new();
    let active = RecordingEpoch::begin(&root.path, "crypto-hourly", "run-1").unwrap();
    write_epoch_files(&active);
    let marker = root.path.join(".pm-recording-root-v1.json");
    let before = fs::read(&marker).unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_pm-recording-retention"))
        .args([
            "--root",
            root.path.to_str().unwrap(),
            "--source",
            "crypto-hourly",
            "--dry-run",
            "--status-file",
            marker.to_str().unwrap(),
        ])
        .output()
        .unwrap();

    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unsafe status target"));
    assert_eq!(fs::read(marker).unwrap(), before);
}

fn write_epoch_files(epoch: &RecordingEpoch) {
    fs::write(epoch.recording_path(), b"{}\n").unwrap();
    let raw = epoch.recording_path();
    fs::write(
        raw.with_file_name(format!(
            "{}.index.jsonl",
            raw.file_name().unwrap().to_string_lossy()
        )),
        b"{}\n",
    )
    .unwrap();
    fs::write(epoch.reference_journal_path(), b"{}\n").unwrap();
}

struct TestRoot {
    base: PathBuf,
    path: PathBuf,
    status: PathBuf,
}

impl TestRoot {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("retention-cli-tests")
            .join(format!("{}-{nonce}", std::process::id()));
        let path = base.join("evidence");
        let status = base.join("status");
        fs::create_dir_all(&path).unwrap();
        fs::create_dir(&status).unwrap();
        Self { base, path, status }
    }
}

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.base);
    }
}
