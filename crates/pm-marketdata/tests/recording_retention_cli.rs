#[cfg(unix)]
use std::collections::BTreeMap;
use std::fs;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use pm_marketdata::RecordingEpoch;
#[cfg(unix)]
use pm_marketdata::RetentionReport;

#[cfg(unix)]
#[test]
fn dry_run_cli_reports_plan_without_touching_active_or_legacy_files() {
    let report = assert_dry_run_preserves_evidence(20, true);
    assert!(!report.disk_pressure_triggered);
    assert!(!report.hard_threshold_breached);
}

#[cfg(unix)]
#[test]
fn dry_run_cli_reports_hard_watermark_failure_without_touching_evidence() {
    let report = assert_dry_run_preserves_evidence(95, false);
    assert!(report.disk_pressure_triggered);
    assert!(report.hard_threshold_breached);
    assert!(!report.disk_pressure_target_reached);
}

#[cfg(unix)]
fn assert_dry_run_preserves_evidence(used_percent: u8, expect_success: bool) -> RetentionReport {
    let root = TestRoot::new();
    let closed = RecordingEpoch::begin(&root.path, "crypto-hourly", "run-1").unwrap();
    write_epoch_files(&closed);
    closed.close().unwrap();
    let active = RecordingEpoch::begin(&root.path, "crypto-hourly", "run-2").unwrap();
    write_epoch_files(&active);
    let legacy = root.path.join("crypto-hourly.jsonl");
    fs::write(&legacy, b"{}\n").unwrap();
    let status = root.status.join("retention.json");
    let before = evidence_files(&root.path);

    let output = root
        .command_with_usage(used_percent)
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
    assert_eq!(
        output.status.success(),
        expect_success,
        "{}",
        diagnostics(&output)
    );
    let report: RetentionReport = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{error}\n{}", diagnostics(&output)));
    let persisted: RetentionReport = serde_json::from_slice(&fs::read(status).unwrap()).unwrap();
    assert_eq!(report, persisted);
    assert_eq!(report.mode, "dry_run");
    assert_eq!(report.filesystem_used_percent, used_percent);
    assert_eq!(report.planned_epochs, 1);
    assert_eq!(report.deleted_epochs, 0);
    assert_eq!(report.protected_active_epochs, 1);
    assert_eq!(report.protected_legacy_files, 1);
    assert!(closed.recording_path().exists());
    assert!(active.recording_path().exists());
    assert!(legacy.exists());
    assert_eq!(evidence_files(&root.path), before);
    report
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

    assert!(!output.status.success(), "{}", diagnostics(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("unsafe status target"),
        "{}",
        diagnostics(&output)
    );
    assert_eq!(fs::read(marker).unwrap(), before);
}

#[cfg(unix)]
#[test]
fn cli_apply_reports_unmet_pressure_and_protects_the_minimum_closed_age() {
    let root = TestRoot::new();
    let recent = RecordingEpoch::begin(&root.path, "crypto-hourly", "recent").unwrap();
    write_epoch_files(&recent);
    recent.close().unwrap();
    let output = root
        .command_with_usage(75)
        .args([
            "--root",
            root.path.to_str().unwrap(),
            "--source",
            "crypto-hourly",
            "--min-closed-age-secs",
            "86400",
            "--apply",
        ])
        .output()
        .unwrap();
    assert!(!output.status.success(), "{}", diagnostics(&output));
    let report: RetentionReport = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{error}\n{}", diagnostics(&output)));
    assert!(report.disk_pressure_triggered);
    assert!(!report.disk_pressure_target_reached);
    assert!(!report.disk_pressure_no_progress);
    assert_eq!(report.filesystem_used_percent, 75);
    assert_eq!(report.protected_recent_epochs, 1);
    assert_eq!(report.eligible_closed_epochs_remaining, 0);
    assert_eq!(report.deleted_epochs, 0);
    assert!(recent.recording_path().exists());
}

fn diagnostics(output: &Output) -> String {
    format!(
        "status: {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[cfg(unix)]
fn evidence_files(root: &Path) -> BTreeMap<PathBuf, (u64, Vec<u8>)> {
    use std::os::unix::fs::MetadataExt;

    let mut files = BTreeMap::new();
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        let metadata = fs::symlink_metadata(&path).unwrap();
        if metadata.is_dir() {
            files.extend(evidence_files(&path));
        } else {
            assert!(metadata.is_file());
            files.insert(path.clone(), (metadata.ino(), fs::read(path).unwrap()));
        }
    }
    files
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
    #[cfg(unix)]
    fn command_with_usage(&self, used_percent: u8) -> Command {
        use std::os::unix::fs::PermissionsExt;

        assert!(used_percent <= 100);
        let bin = self.base.join("bin");
        fs::create_dir(&bin).unwrap();
        let df = bin.join("df");
        let used = u16::from(used_percent) * 10;
        fs::write(
            &df,
            format!("#!/bin/sh\nprintf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\n/dev/test 1000 {used} {} {used_percent}%% /test\\n'\n", 1000 - used),
        )
        .unwrap();
        fs::set_permissions(&df, fs::Permissions::from_mode(0o755)).unwrap();
        let mut paths = vec![bin];
        paths.extend(std::env::split_paths(
            &std::env::var_os("PATH").unwrap_or_default(),
        ));
        let mut command = Command::new(env!("CARGO_BIN_EXE_pm-recording-retention"));
        command.env("PATH", std::env::join_paths(paths).unwrap());
        command
    }

    fn new() -> Self {
        static NEXT_PATH: AtomicU64 = AtomicU64::new(0);
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let base = std::env::current_dir()
            .unwrap()
            .join("target")
            .join("retention-cli-tests")
            .join(format!(
                "{}-{nonce}-{}",
                std::process::id(),
                NEXT_PATH.fetch_add(1, Ordering::Relaxed),
            ));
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
