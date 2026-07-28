//! Restart-safe recording epochs and an auditable closed-epoch retention worker.
//!
//! The live recorder never deletes files. Each daemon invocation writes into a fresh epoch
//! directory and publishes immutable `started`/`closed` lifecycle manifests. The standalone
//! retention worker may then remove only a validated prefix of closed epochs. Active, incomplete,
//! legacy, unknown, and symlinked paths are always protected fail closed.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// On-disk schema shared by epoch lifecycle and retention decision records.
pub const RECORDING_EPOCH_SCHEMA_VERSION: u8 = 1;

const LAYOUT_DIRECTORY: &str = ".pm-recording-v1";
const ROOT_MARKER: &str = ".pm-recording-root-v1.json";

/// One file captured by a closed epoch manifest.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EpochFileManifest {
    pub kind: EpochFileKind,
    pub relative_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment: Option<u64>,
    pub bytes: u64,
}

/// Stable file roles within an evidence epoch.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EpochFileKind {
    RawSegment,
    RawIndex,
    ReferenceJournal,
}

/// Immutable proof that a daemon invocation allocated an epoch before opening its writers.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EpochStartedManifest {
    pub schema_version: u8,
    pub kind: String,
    pub source: String,
    pub epoch: u64,
    pub run_id: String,
    pub started_at_ms: u64,
    pub epoch_dir: String,
}

/// Immutable proof that every writer flushed before an epoch became retention-eligible.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EpochClosedManifest {
    pub schema_version: u8,
    pub kind: String,
    pub source: String,
    pub epoch: u64,
    pub run_id: String,
    pub started_at_ms: u64,
    pub closed_at_ms: u64,
    pub epoch_dir: String,
    pub total_bytes: u64,
    pub files: Vec<EpochFileManifest>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct RootMarker {
    schema_version: u8,
    kind: String,
    canonical_root: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct DeleteIntentManifest {
    schema_version: u8,
    kind: String,
    source: String,
    epoch: u64,
    run_id: String,
    decided_at_ms: u64,
    reason: String,
    epoch_dir: String,
    expected_bytes: u64,
    files: Vec<EpochFileManifest>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct DeletedManifest {
    schema_version: u8,
    kind: String,
    source: String,
    epoch: u64,
    run_id: String,
    deleted_at_ms: u64,
    reason: String,
    epoch_dir: String,
    deleted_bytes: u64,
}

/// One active invocation's immutable storage identity and paths.
#[derive(Clone, Debug)]
pub struct RecordingEpoch {
    root: PathBuf,
    source_root: PathBuf,
    epoch_dir: PathBuf,
    started: EpochStartedManifest,
}

impl RecordingEpoch {
    /// Allocates a monotonically increasing source-scoped epoch and writes its start manifest.
    pub fn begin(
        root: impl AsRef<Path>,
        source: &str,
        run_id: &str,
    ) -> Result<Self, RetentionError> {
        validate_source(source)?;
        validate_run_id(run_id)?;
        let root = validate_root(root.as_ref())?;
        ensure_root_marker(&root)?;

        let layout_root = root.join(LAYOUT_DIRECTORY);
        ensure_directory(&layout_root)?;
        let source_root = layout_root.join(source);
        ensure_directory(&source_root)?;
        let manifests = source_root.join("manifests");
        let epochs = source_root.join("epochs");
        let trash = source_root.join("trash");
        ensure_directory(&manifests)?;
        ensure_directory(&epochs)?;
        ensure_directory(&trash)?;
        reject_symlink_components(&source_root)?;

        let epoch = next_epoch_number(&manifests, &epochs)?;
        let directory_name = epoch_directory_name(epoch, run_id);
        let epoch_dir = epochs.join(&directory_name);
        let started = EpochStartedManifest {
            schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
            kind: "epoch_started".to_owned(),
            source: source.to_owned(),
            epoch,
            run_id: run_id.to_owned(),
            started_at_ms: unix_time_ms()?,
            epoch_dir: format!("epochs/{directory_name}"),
        };
        let start_path = manifests.join(start_manifest_name(epoch));
        write_immutable_json(&start_path, &started)?;
        if let Err(error) = fs::create_dir(&epoch_dir) {
            // The immutable start record intentionally survives. A crash or create failure cannot
            // leave an unmanifested directory that a later invocation might adopt by guessing.
            return Err(path_error(&epoch_dir, error));
        }
        Ok(Self {
            root,
            source_root,
            epoch_dir,
            started,
        })
    }

    /// Source-specific raw base path. Numeric raw segments remain local to this epoch.
    #[must_use]
    pub fn recording_path(&self) -> PathBuf {
        self.epoch_dir
            .join(format!("{}.jsonl", self.started.source))
    }

    /// Source-specific causal journal paired with this epoch's raw stream.
    #[must_use]
    pub fn reference_journal_path(&self) -> PathBuf {
        self.epoch_dir.join(format!(
            "{}.reference-journal-v1.jsonl",
            self.started.source
        ))
    }

    /// Canonical recording root used by this epoch.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Finalizes a clean epoch after the raw and journal writers have both flushed successfully.
    pub fn close(&self) -> Result<EpochClosedManifest, RetentionError> {
        let files = inspect_closed_epoch_files(&self.epoch_dir, &self.started.source)?;
        let total_bytes = sum_file_bytes(&files)?;
        let path = self
            .source_root
            .join("manifests")
            .join(close_manifest_name(self.started.epoch));
        if path.exists() {
            let existing: EpochClosedManifest = read_json(&path)?;
            validate_closed_manifest(&self.started, &existing, &self.source_root)?;
            if existing.files != files || existing.total_bytes != total_bytes {
                return Err(RetentionError::Safety(format!(
                    "closed epoch {} changed after its close manifest was published",
                    self.started.epoch
                )));
            }
            return Ok(existing);
        }
        let closed = EpochClosedManifest {
            schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
            kind: "epoch_closed".to_owned(),
            source: self.started.source.clone(),
            epoch: self.started.epoch,
            run_id: self.started.run_id.clone(),
            started_at_ms: self.started.started_at_ms,
            closed_at_ms: unix_time_ms()?,
            epoch_dir: self.started.epoch_dir.clone(),
            total_bytes,
            files,
        };
        write_immutable_json(&path, &closed)?;
        Ok(closed)
    }
}

/// Whether the retention worker may mutate validated closed epochs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionMode {
    DryRun,
    Apply,
}

/// Filesystem watermarks used only for explicit storage health reporting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DiskWatermarks {
    pub low_percent: u8,
    pub high_percent: u8,
    pub hard_percent: u8,
}

impl Default for DiskWatermarks {
    fn default() -> Self {
        Self {
            low_percent: 70,
            high_percent: 80,
            hard_percent: 90,
        }
    }
}

/// One explicit retention invocation.
#[derive(Clone, Debug)]
pub struct RetentionConfig {
    pub root: PathBuf,
    pub source: String,
    pub max_age: Duration,
    pub max_bytes: u64,
    pub watermarks: DiskWatermarks,
    pub mode: RetentionMode,
}

/// Coarse filesystem health state exported by the worker.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DiskWatermarkState {
    Normal,
    Low,
    High,
    Hard,
}

/// Machine-readable retention/disk-guard metrics for journal or independent alert consumption.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
pub struct RetentionReport {
    pub schema_version: u8,
    pub source: String,
    pub root: String,
    pub checked_at_ms: u64,
    pub mode: String,
    pub filesystem_total_bytes: u64,
    pub filesystem_available_bytes: u64,
    pub filesystem_used_percent: u8,
    pub watermark_state: DiskWatermarkState,
    pub hard_threshold_breached: bool,
    pub managed_closed_bytes_before: u64,
    pub managed_closed_bytes_after: u64,
    pub protected_active_epochs: u64,
    pub protected_incomplete_epochs: u64,
    pub protected_legacy_files: u64,
    pub protected_legacy_bytes: u64,
    pub planned_epochs: u64,
    pub planned_bytes: u64,
    pub deleted_epochs: u64,
    pub deleted_bytes: u64,
    pub resumed_delete_intents: u64,
    pub retention_failures: u64,
    pub recording_storage_complete: bool,
}

/// Disk totals obtained from the mounted filesystem containing the canonical root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilesystemCapacity {
    pub total_bytes: u64,
    pub available_bytes: u64,
}

/// Safety/configuration or filesystem failure. No guessed deletion is attempted after an error.
#[derive(Debug, Error)]
pub enum RetentionError {
    #[error("retention safety check failed: {0}")]
    Safety(String),
    #[error("retention I/O failed: {0}")]
    Io(String),
    #[error("retention manifest failed: {0}")]
    Manifest(String),
}

/// Runs the worker against the real filesystem capacity reported by POSIX `df -Pk`.
pub fn run_retention(config: &RetentionConfig) -> Result<RetentionReport, RetentionError> {
    let root = validate_root(&config.root)?;
    let capacity = filesystem_capacity(&root)?;
    run_retention_with_capacity(config, capacity)
}

/// Deterministic worker entry used by tests and callers with an independently sampled capacity.
pub fn run_retention_with_capacity(
    config: &RetentionConfig,
    capacity: FilesystemCapacity,
) -> Result<RetentionReport, RetentionError> {
    validate_policy(config, capacity)?;
    validate_source(&config.source)?;
    let root = validate_root(&config.root)?;
    validate_root_marker(&root)?;
    let source_root = root.join(LAYOUT_DIRECTORY).join(&config.source);
    let manifests = source_root.join("manifests");
    let epochs = source_root.join("epochs");
    let trash = source_root.join("trash");
    for path in [&source_root, &manifests, &epochs, &trash] {
        let metadata = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
        if metadata.file_type().is_symlink() || !metadata.is_dir() {
            return Err(RetentionError::Safety(format!(
                "expected a regular directory without symlinks: {}",
                path.display()
            )));
        }
    }
    reject_symlink_components(&source_root)?;

    let mut lifecycles = load_lifecycles(&manifests, &config.source)?;
    for lifecycle in lifecycles.values() {
        validate_started_manifest(
            lifecycle
                .started
                .as_ref()
                .expect("load_lifecycles requires a start manifest"),
            &source_root,
        )?;
    }
    validate_epoch_directories(&epochs, &lifecycles)?;
    validate_trash_directories(&trash, &lifecycles)?;
    let (legacy_files, legacy_bytes) = protected_legacy_files(&root, &config.source)?;
    let now_ms = unix_time_ms()?;
    let cutoff_ms = now_ms.saturating_sub(duration_ms(config.max_age));

    let mut protected_active = 0_u64;
    let mut protected_incomplete = 0_u64;
    let mut closed_total = 0_u64;
    let newest_epoch = lifecycles.keys().next_back().copied();
    for lifecycle in lifecycles.values_mut() {
        if lifecycle.deleted.is_some() {
            validate_deleted_lifecycle(lifecycle, &source_root)?;
            continue;
        }
        let Some(started) = lifecycle.started.as_ref() else {
            return Err(RetentionError::Safety(format!(
                "epoch {} has lifecycle records without a start manifest",
                lifecycle.epoch
            )));
        };
        if let Some(closed) = lifecycle.closed.as_ref() {
            validate_closed_manifest(started, closed, &source_root)?;
            if let Some(intent) = lifecycle.intent.as_ref() {
                validate_delete_intent(started, closed, intent)?;
                validate_interrupted_delete(started, intent, &source_root, &trash)?;
            } else {
                validate_closed_directory(closed, &source_root)?;
            }
            closed_total = closed_total
                .checked_add(closed.total_bytes)
                .ok_or_else(|| {
                    RetentionError::Safety("managed closed byte total overflowed".to_owned())
                })?;
        } else {
            let epoch_dir = resolve_relative(&source_root, &started.epoch_dir)?;
            if epoch_dir.is_dir() {
                validate_active_directory(&epoch_dir, &config.source)?;
                if Some(lifecycle.epoch) == newest_epoch {
                    protected_active = protected_active.saturating_add(1);
                } else {
                    protected_incomplete = protected_incomplete.saturating_add(1);
                }
            } else {
                protected_incomplete = protected_incomplete.saturating_add(1);
            }
        }
    }

    let mut remaining = closed_total;
    let mut planned = Vec::<(u64, String)>::new();
    for lifecycle in lifecycles.values() {
        if lifecycle.deleted.is_some() {
            continue;
        }
        let Some(closed) = lifecycle.closed.as_ref() else {
            // A crashed epoch is never deleted, but independent later epochs remain bounded.
            // Ordering is a prefix over closed epochs, not over protected lifecycle gaps.
            continue;
        };
        let expired = closed.closed_at_ms <= cutoff_ms;
        let over_bytes = remaining > config.max_bytes;
        let pending_intent = lifecycle.intent.is_some();
        if !(expired || over_bytes || pending_intent) {
            break;
        }
        let reason = if pending_intent {
            lifecycle
                .intent
                .as_ref()
                .expect("checked intent")
                .reason
                .clone()
        } else if expired {
            "max_age".to_owned()
        } else {
            "max_bytes".to_owned()
        };
        planned.push((lifecycle.epoch, reason));
        remaining = remaining.saturating_sub(closed.total_bytes);
    }

    let planned_bytes = planned.iter().try_fold(0_u64, |total, (epoch, _)| {
        lifecycles
            .get(epoch)
            .and_then(|lifecycle| lifecycle.closed.as_ref())
            .map(|closed| total.saturating_add(closed.total_bytes))
            .ok_or_else(|| RetentionError::Safety(format!("planned epoch {epoch} is not closed")))
    })?;
    let mut deleted_epochs = 0_u64;
    let mut deleted_bytes = 0_u64;
    let mut resumed = 0_u64;
    if config.mode == RetentionMode::Apply {
        for (epoch, reason) in &planned {
            let lifecycle = lifecycles.get_mut(epoch).expect("planned lifecycle exists");
            if lifecycle.intent.is_some() {
                resumed = resumed.saturating_add(1);
            }
            let deleted =
                delete_closed_epoch(lifecycle, &manifests, &source_root, &trash, reason, now_ms)?;
            deleted_epochs = deleted_epochs.saturating_add(1);
            deleted_bytes = deleted_bytes.saturating_add(deleted);
        }
    }

    let used_percent = used_percent(capacity)?;
    let watermark_state = classify_watermark(used_percent, config.watermarks);
    let hard = watermark_state == DiskWatermarkState::Hard;
    Ok(RetentionReport {
        schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
        source: config.source.clone(),
        root: root.display().to_string(),
        checked_at_ms: now_ms,
        mode: match config.mode {
            RetentionMode::DryRun => "dry_run",
            RetentionMode::Apply => "apply",
        }
        .to_owned(),
        filesystem_total_bytes: capacity.total_bytes,
        filesystem_available_bytes: capacity.available_bytes,
        filesystem_used_percent: used_percent,
        watermark_state,
        hard_threshold_breached: hard,
        managed_closed_bytes_before: closed_total,
        managed_closed_bytes_after: closed_total.saturating_sub(deleted_bytes),
        protected_active_epochs: protected_active,
        protected_incomplete_epochs: protected_incomplete,
        protected_legacy_files: legacy_files,
        protected_legacy_bytes: legacy_bytes,
        planned_epochs: u64::try_from(planned.len()).unwrap_or(u64::MAX),
        planned_bytes,
        deleted_epochs,
        deleted_bytes,
        resumed_delete_intents: resumed,
        retention_failures: 0,
        recording_storage_complete: !hard,
    })
}

/// Atomically replaces a machine-readable status file outside the evidence root.
pub fn write_status_file(path: &Path, report: &RetentionReport) -> Result<(), RetentionError> {
    let parent = path.parent().ok_or_else(|| {
        RetentionError::Safety("status file must have a parent directory".to_owned())
    })?;
    ensure_directory(parent)?;
    let temporary = parent.join(format!(
        ".{}.tmp-{}-{}",
        path.file_name()
            .and_then(OsStr::to_str)
            .unwrap_or("retention-status"),
        std::process::id(),
        unix_time_ms()?
    ));
    let bytes =
        serde_json::to_vec(report).map_err(|error| RetentionError::Manifest(error.to_string()))?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| path_error(&temporary, error))?;
    file.write_all(&bytes)
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| file.sync_all())
        .map_err(|error| path_error(&temporary, error))?;
    fs::rename(&temporary, path).map_err(|error| path_error(path, error))?;
    sync_directory(parent)?;
    Ok(())
}

fn validate_policy(
    config: &RetentionConfig,
    capacity: FilesystemCapacity,
) -> Result<(), RetentionError> {
    if config.max_age.is_zero() || config.max_bytes == 0 {
        return Err(RetentionError::Safety(
            "max_age and max_bytes must be greater than zero".to_owned(),
        ));
    }
    let watermarks = config.watermarks;
    if watermarks.low_percent == 0
        || watermarks.low_percent >= watermarks.high_percent
        || watermarks.high_percent >= watermarks.hard_percent
        || watermarks.hard_percent > 100
    {
        return Err(RetentionError::Safety(
            "watermarks must satisfy 0 < low < high < hard <= 100".to_owned(),
        ));
    }
    if capacity.total_bytes == 0 || capacity.available_bytes > capacity.total_bytes {
        return Err(RetentionError::Safety(
            "filesystem capacity is invalid".to_owned(),
        ));
    }
    Ok(())
}

fn filesystem_capacity(root: &Path) -> Result<FilesystemCapacity, RetentionError> {
    let output = Command::new("df")
        .arg("-Pk")
        .arg("--")
        .arg(root)
        .output()
        .map_err(|error| RetentionError::Io(format!("failed to execute df: {error}")))?;
    if !output.status.success() {
        return Err(RetentionError::Io(format!(
            "df failed with status {}: {}",
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    parse_df_capacity(&String::from_utf8_lossy(&output.stdout))
}

fn parse_df_capacity(output: &str) -> Result<FilesystemCapacity, RetentionError> {
    let line = output
        .lines()
        .rfind(|line| !line.trim().is_empty())
        .ok_or_else(|| RetentionError::Io("df returned no filesystem row".to_owned()))?;
    let fields = line.split_whitespace().collect::<Vec<_>>();
    if fields.len() < 4 {
        return Err(RetentionError::Io(format!(
            "df row had fewer than four fields: {line}"
        )));
    }
    let blocks = fields[1]
        .parse::<u64>()
        .map_err(|error| RetentionError::Io(format!("df total blocks were invalid: {error}")))?;
    let available = fields[3].parse::<u64>().map_err(|error| {
        RetentionError::Io(format!("df available blocks were invalid: {error}"))
    })?;
    Ok(FilesystemCapacity {
        total_bytes: blocks.saturating_mul(1024),
        available_bytes: available.saturating_mul(1024),
    })
}

fn used_percent(capacity: FilesystemCapacity) -> Result<u8, RetentionError> {
    if capacity.total_bytes == 0 || capacity.available_bytes > capacity.total_bytes {
        return Err(RetentionError::Safety(
            "filesystem capacity is invalid".to_owned(),
        ));
    }
    let used = capacity.total_bytes - capacity.available_bytes;
    let percent = used
        .saturating_mul(100)
        .saturating_add(capacity.total_bytes.saturating_sub(1))
        / capacity.total_bytes;
    Ok(u8::try_from(percent).unwrap_or(100).min(100))
}

fn classify_watermark(used: u8, watermarks: DiskWatermarks) -> DiskWatermarkState {
    if used >= watermarks.hard_percent {
        DiskWatermarkState::Hard
    } else if used >= watermarks.high_percent {
        DiskWatermarkState::High
    } else if used >= watermarks.low_percent {
        DiskWatermarkState::Low
    } else {
        DiskWatermarkState::Normal
    }
}

#[derive(Default)]
struct EpochLifecycle {
    epoch: u64,
    started: Option<EpochStartedManifest>,
    closed: Option<EpochClosedManifest>,
    intent: Option<DeleteIntentManifest>,
    deleted: Option<DeletedManifest>,
}

fn load_lifecycles(
    manifests: &Path,
    source: &str,
) -> Result<BTreeMap<u64, EpochLifecycle>, RetentionError> {
    let mut result = BTreeMap::<u64, EpochLifecycle>::new();
    for entry in fs::read_dir(manifests).map_err(|error| path_error(manifests, error))? {
        let entry = entry.map_err(|error| path_error(manifests, error))?;
        let metadata = entry
            .file_type()
            .map_err(|error| path_error(&entry.path(), error))?;
        if metadata.is_symlink() || !metadata.is_file() {
            return Err(RetentionError::Safety(format!(
                "unknown manifest entry {}",
                entry.path().display()
            )));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| RetentionError::Safety("manifest name was not valid UTF-8".to_owned()))?;
        if is_manifest_temporary(&name) {
            continue;
        }
        let (epoch, kind) = parse_manifest_name(&name)
            .ok_or_else(|| RetentionError::Safety(format!("unknown manifest file {name:?}")))?;
        let lifecycle = result.entry(epoch).or_insert_with(|| EpochLifecycle {
            epoch,
            ..EpochLifecycle::default()
        });
        match kind {
            ManifestKind::Started => {
                insert_once(&mut lifecycle.started, read_json(&entry.path())?, &name)?
            }
            ManifestKind::Closed => {
                insert_once(&mut lifecycle.closed, read_json(&entry.path())?, &name)?
            }
            ManifestKind::DeleteIntent => {
                insert_once(&mut lifecycle.intent, read_json(&entry.path())?, &name)?
            }
            ManifestKind::Deleted => {
                insert_once(&mut lifecycle.deleted, read_json(&entry.path())?, &name)?
            }
        }
    }
    let mut expected = 1_u64;
    for (epoch, lifecycle) in &result {
        if *epoch != expected {
            return Err(RetentionError::Safety(format!(
                "epoch manifest sequence has a gap: expected {expected}, found {epoch}"
            )));
        }
        let started = lifecycle.started.as_ref().ok_or_else(|| {
            RetentionError::Safety(format!("epoch {epoch} is missing its start manifest"))
        })?;
        validate_lifecycle_common(
            started.schema_version,
            &started.kind,
            "epoch_started",
            &started.source,
            started.epoch,
            source,
            *epoch,
        )?;
        expected = expected.saturating_add(1);
    }
    Ok(result)
}

fn insert_once<T>(slot: &mut Option<T>, value: T, name: &str) -> Result<(), RetentionError> {
    if slot.replace(value).is_some() {
        return Err(RetentionError::Safety(format!(
            "duplicate lifecycle manifest {name}"
        )));
    }
    Ok(())
}

fn validate_lifecycle_common(
    schema_version: u8,
    kind: &str,
    expected_kind: &str,
    source: &str,
    epoch: u64,
    expected_source: &str,
    expected_epoch: u64,
) -> Result<(), RetentionError> {
    if schema_version != RECORDING_EPOCH_SCHEMA_VERSION
        || kind != expected_kind
        || source != expected_source
        || epoch != expected_epoch
    {
        return Err(RetentionError::Manifest(format!(
            "invalid {expected_kind} manifest for epoch {expected_epoch}"
        )));
    }
    Ok(())
}

fn validate_closed_manifest(
    started: &EpochStartedManifest,
    closed: &EpochClosedManifest,
    source_root: &Path,
) -> Result<(), RetentionError> {
    validate_started_manifest(started, source_root)?;
    let declared_total = sum_file_bytes(&closed.files)?;
    validate_lifecycle_common(
        closed.schema_version,
        &closed.kind,
        "epoch_closed",
        &closed.source,
        closed.epoch,
        &started.source,
        started.epoch,
    )?;
    if closed.run_id != started.run_id
        || closed.epoch_dir != started.epoch_dir
        || closed.started_at_ms != started.started_at_ms
        || closed.closed_at_ms < closed.started_at_ms
        || closed.files.is_empty()
        || closed.total_bytes != declared_total
    {
        return Err(RetentionError::Manifest(format!(
            "close manifest did not match epoch {} start",
            started.epoch
        )));
    }
    Ok(())
}

fn sum_file_bytes(files: &[EpochFileManifest]) -> Result<u64, RetentionError> {
    files.iter().try_fold(0_u64, |total, file| {
        total
            .checked_add(file.bytes)
            .ok_or_else(|| RetentionError::Safety("epoch file byte total overflowed".to_owned()))
    })
}

fn validate_started_manifest(
    started: &EpochStartedManifest,
    source_root: &Path,
) -> Result<(), RetentionError> {
    validate_run_id(&started.run_id)?;
    let expected_relative = format!(
        "epochs/{}",
        epoch_directory_name(started.epoch, &started.run_id)
    );
    if started.epoch == 0 || started.epoch_dir != expected_relative {
        return Err(RetentionError::Safety(format!(
            "epoch {} used an unexpected directory",
            started.epoch
        )));
    }
    let _ = resolve_relative(source_root, &started.epoch_dir)?;
    Ok(())
}

fn validate_deleted_lifecycle(
    lifecycle: &EpochLifecycle,
    source_root: &Path,
) -> Result<(), RetentionError> {
    let started = lifecycle.started.as_ref().ok_or_else(|| {
        RetentionError::Safety(format!("deleted epoch {} had no start", lifecycle.epoch))
    })?;
    let closed = lifecycle.closed.as_ref().ok_or_else(|| {
        RetentionError::Safety(format!("deleted epoch {} had no close", lifecycle.epoch))
    })?;
    validate_closed_manifest(started, closed, source_root)?;
    let intent = lifecycle.intent.as_ref().ok_or_else(|| {
        RetentionError::Safety(format!(
            "deleted epoch {} had no delete intent",
            lifecycle.epoch
        ))
    })?;
    validate_delete_intent(started, closed, intent)?;
    let deleted = lifecycle.deleted.as_ref().expect("checked deleted");
    validate_lifecycle_common(
        deleted.schema_version,
        &deleted.kind,
        "epoch_deleted",
        &deleted.source,
        deleted.epoch,
        &started.source,
        started.epoch,
    )?;
    if deleted.run_id != started.run_id
        || deleted.epoch_dir != started.epoch_dir
        || deleted.deleted_bytes != closed.total_bytes
        || deleted.reason != intent.reason
        || deleted.deleted_at_ms < intent.decided_at_ms
    {
        return Err(RetentionError::Manifest(format!(
            "deleted manifest did not match epoch {}",
            lifecycle.epoch
        )));
    }
    let epoch_dir = resolve_relative(source_root, &started.epoch_dir)?;
    let trash_dir = source_root
        .join("trash")
        .join(epoch_dir.file_name().expect("epoch directory has a name"));
    if epoch_dir.exists() || trash_dir.exists() {
        return Err(RetentionError::Safety(format!(
            "deleted epoch {} still has data on disk",
            lifecycle.epoch
        )));
    }
    Ok(())
}

fn validate_epoch_directories(
    epochs: &Path,
    lifecycles: &BTreeMap<u64, EpochLifecycle>,
) -> Result<(), RetentionError> {
    let expected = lifecycles
        .values()
        .filter_map(|lifecycle| lifecycle.started.as_ref())
        .map(|started| {
            Path::new(&started.epoch_dir)
                .file_name()
                .expect("validated relative epoch path")
                .to_os_string()
        })
        .collect::<BTreeSet<_>>();
    for entry in fs::read_dir(epochs).map_err(|error| path_error(epochs, error))? {
        let entry = entry.map_err(|error| path_error(epochs, error))?;
        if !expected.contains(&entry.file_name()) {
            return Err(RetentionError::Safety(format!(
                "unmanifested epoch directory {}",
                entry.path().display()
            )));
        }
        let file_type = entry
            .file_type()
            .map_err(|error| path_error(&entry.path(), error))?;
        if file_type.is_symlink() || !file_type.is_dir() {
            return Err(RetentionError::Safety(format!(
                "epoch entry is not a regular directory: {}",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn validate_trash_directories(
    trash: &Path,
    lifecycles: &BTreeMap<u64, EpochLifecycle>,
) -> Result<(), RetentionError> {
    let expected = lifecycles
        .values()
        .filter(|lifecycle| lifecycle.intent.is_some() && lifecycle.deleted.is_none())
        .filter_map(|lifecycle| lifecycle.started.as_ref())
        .map(|started| {
            Path::new(&started.epoch_dir)
                .file_name()
                .expect("validated relative epoch path")
                .to_os_string()
        })
        .collect::<BTreeSet<_>>();
    for entry in fs::read_dir(trash).map_err(|error| path_error(trash, error))? {
        let entry = entry.map_err(|error| path_error(trash, error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| path_error(&entry.path(), error))?;
        if file_type.is_symlink() || !file_type.is_dir() || !expected.contains(&entry.file_name()) {
            return Err(RetentionError::Safety(format!(
                "unexpected retention trash entry {}",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn validate_delete_intent(
    started: &EpochStartedManifest,
    closed: &EpochClosedManifest,
    intent: &DeleteIntentManifest,
) -> Result<(), RetentionError> {
    validate_lifecycle_common(
        intent.schema_version,
        &intent.kind,
        "epoch_delete_intent",
        &intent.source,
        intent.epoch,
        &started.source,
        started.epoch,
    )?;
    if intent.run_id != started.run_id
        || intent.epoch_dir != started.epoch_dir
        || intent.expected_bytes != closed.total_bytes
        || intent.files != closed.files
        || !matches!(intent.reason.as_str(), "max_age" | "max_bytes")
    {
        return Err(RetentionError::Manifest(format!(
            "delete intent did not match epoch {}",
            started.epoch
        )));
    }
    Ok(())
}

fn validate_interrupted_delete(
    started: &EpochStartedManifest,
    intent: &DeleteIntentManifest,
    source_root: &Path,
    trash: &Path,
) -> Result<(), RetentionError> {
    let epoch_dir = resolve_relative(source_root, &started.epoch_dir)?;
    let trash_dir = trash.join(
        epoch_dir
            .file_name()
            .expect("validated epoch directory has a name"),
    );
    if epoch_dir.exists() && trash_dir.exists() {
        return Err(RetentionError::Safety(format!(
            "both live and trash paths exist for epoch {}",
            started.epoch
        )));
    }
    if epoch_dir.exists() {
        let actual = inspect_closed_epoch_files(&epoch_dir, &started.source)?;
        if actual != intent.files {
            return Err(RetentionError::Safety(format!(
                "closed epoch {} changed after delete intent",
                started.epoch
            )));
        }
        return Ok(());
    }
    if !trash_dir.exists() {
        return Ok(());
    }
    let expected = intent
        .files
        .iter()
        .map(|file| safe_relative_file_name(&file.relative_path).map(|name| name.to_os_string()))
        .collect::<Result<BTreeSet<_>, _>>()?;
    for entry in fs::read_dir(&trash_dir).map_err(|error| path_error(&trash_dir, error))? {
        let entry = entry.map_err(|error| path_error(&trash_dir, error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| path_error(&entry.path(), error))?;
        if file_type.is_symlink() || !file_type.is_file() || !expected.contains(&entry.file_name())
        {
            return Err(RetentionError::Safety(format!(
                "unexpected file appeared in deletion trash: {}",
                entry.path().display()
            )));
        }
        let expected_file = intent
            .files
            .iter()
            .find(|file| OsStr::new(&file.relative_path) == entry.file_name())
            .expect("file name was in expected set");
        if entry
            .metadata()
            .map_err(|error| path_error(&entry.path(), error))?
            .len()
            != expected_file.bytes
        {
            return Err(RetentionError::Safety(format!(
                "deletion target changed: {}",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn validate_closed_directory(
    closed: &EpochClosedManifest,
    source_root: &Path,
) -> Result<(), RetentionError> {
    let epoch_dir = resolve_relative(source_root, &closed.epoch_dir)?;
    let actual = inspect_closed_epoch_files(&epoch_dir, &closed.source)?;
    if actual != closed.files {
        return Err(RetentionError::Safety(format!(
            "closed epoch {} files changed after close",
            closed.epoch
        )));
    }
    Ok(())
}

fn validate_active_directory(epoch_dir: &Path, source: &str) -> Result<(), RetentionError> {
    for entry in fs::read_dir(epoch_dir).map_err(|error| path_error(epoch_dir, error))? {
        let entry = entry.map_err(|error| path_error(epoch_dir, error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| path_error(&entry.path(), error))?;
        let name = entry.file_name().into_string().map_err(|_| {
            RetentionError::Safety("active epoch file name was not UTF-8".to_owned())
        })?;
        if file_type.is_symlink()
            || !file_type.is_file()
            || classify_epoch_file_name(&name, source).is_none()
        {
            return Err(RetentionError::Safety(format!(
                "unknown or unsafe active epoch entry {}",
                entry.path().display()
            )));
        }
    }
    Ok(())
}

fn delete_closed_epoch(
    lifecycle: &mut EpochLifecycle,
    manifests: &Path,
    source_root: &Path,
    trash: &Path,
    reason: &str,
    now_ms: u64,
) -> Result<u64, RetentionError> {
    let started = lifecycle.started.as_ref().expect("closed epoch has start");
    let closed = lifecycle.closed.as_ref().expect("planned epoch is closed");
    let intent = if let Some(intent) = lifecycle.intent.clone() {
        if intent.source != started.source
            || intent.epoch != started.epoch
            || intent.run_id != started.run_id
            || intent.epoch_dir != started.epoch_dir
            || intent.expected_bytes != closed.total_bytes
            || intent.files != closed.files
        {
            return Err(RetentionError::Manifest(format!(
                "delete intent did not match epoch {}",
                started.epoch
            )));
        }
        intent
    } else {
        let intent = DeleteIntentManifest {
            schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
            kind: "epoch_delete_intent".to_owned(),
            source: started.source.clone(),
            epoch: started.epoch,
            run_id: started.run_id.clone(),
            decided_at_ms: now_ms,
            reason: reason.to_owned(),
            epoch_dir: started.epoch_dir.clone(),
            expected_bytes: closed.total_bytes,
            files: closed.files.clone(),
        };
        write_immutable_json(
            &manifests.join(intent_manifest_name(started.epoch)),
            &intent,
        )?;
        lifecycle.intent = Some(intent.clone());
        intent
    };

    let epoch_dir = resolve_relative(source_root, &started.epoch_dir)?;
    let directory_name = epoch_dir
        .file_name()
        .ok_or_else(|| RetentionError::Safety("epoch directory had no name".to_owned()))?;
    let trash_dir = trash.join(directory_name);
    if epoch_dir.exists() {
        if trash_dir.exists() {
            return Err(RetentionError::Safety(format!(
                "both live and trash paths exist for epoch {}",
                started.epoch
            )));
        }
        fs::rename(&epoch_dir, &trash_dir).map_err(|error| path_error(&epoch_dir, error))?;
        sync_directory(epoch_dir.parent().expect("epoch path has parent"))?;
        sync_directory(trash)?;
    } else if !trash_dir.exists() {
        // A previous apply may have removed the directory before it could publish `deleted`.
        for file in &intent.files {
            let name = safe_relative_file_name(&file.relative_path)?;
            if trash_dir.join(name).exists() {
                return Err(RetentionError::Safety(format!(
                    "epoch {} has an inconsistent partial trash directory",
                    started.epoch
                )));
            }
        }
    }

    if trash_dir.exists() {
        let expected = intent
            .files
            .iter()
            .map(|file| safe_relative_file_name(&file.relative_path).map(ToOwned::to_owned))
            .collect::<Result<BTreeSet<_>, _>>()?;
        for entry in fs::read_dir(&trash_dir).map_err(|error| path_error(&trash_dir, error))? {
            let entry = entry.map_err(|error| path_error(&trash_dir, error))?;
            if !expected.contains(&entry.file_name()) {
                return Err(RetentionError::Safety(format!(
                    "unexpected file appeared in deletion trash: {}",
                    entry.path().display()
                )));
            }
            let file_type = entry
                .file_type()
                .map_err(|error| path_error(&entry.path(), error))?;
            if file_type.is_symlink() || !file_type.is_file() {
                return Err(RetentionError::Safety(format!(
                    "unsafe deletion target {}",
                    entry.path().display()
                )));
            }
        }
        for file in &intent.files {
            let path = trash_dir.join(safe_relative_file_name(&file.relative_path)?);
            match fs::symlink_metadata(&path) {
                Ok(metadata) => {
                    if metadata.file_type().is_symlink()
                        || !metadata.is_file()
                        || metadata.len() != file.bytes
                    {
                        return Err(RetentionError::Safety(format!(
                            "deletion target changed: {}",
                            path.display()
                        )));
                    }
                    fs::remove_file(&path).map_err(|error| path_error(&path, error))?;
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(path_error(&path, error)),
            }
        }
        fs::remove_dir(&trash_dir).map_err(|error| path_error(&trash_dir, error))?;
        sync_directory(trash)?;
    }

    let deleted = DeletedManifest {
        schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
        kind: "epoch_deleted".to_owned(),
        source: started.source.clone(),
        epoch: started.epoch,
        run_id: started.run_id.clone(),
        deleted_at_ms: unix_time_ms()?,
        reason: intent.reason,
        epoch_dir: started.epoch_dir.clone(),
        deleted_bytes: closed.total_bytes,
    };
    let deleted_path = manifests.join(deleted_manifest_name(started.epoch));
    if deleted_path.exists() {
        let existing: DeletedManifest = read_json(&deleted_path)?;
        if existing != deleted {
            return Err(RetentionError::Safety(format!(
                "existing deleted manifest changed for epoch {}",
                started.epoch
            )));
        }
    } else {
        write_immutable_json(&deleted_path, &deleted)?;
    }
    lifecycle.deleted = Some(deleted);
    Ok(closed.total_bytes)
}

fn inspect_closed_epoch_files(
    epoch_dir: &Path,
    source: &str,
) -> Result<Vec<EpochFileManifest>, RetentionError> {
    let mut raw = BTreeMap::<u64, EpochFileManifest>::new();
    let mut index = None;
    let mut journal = None;
    for entry in fs::read_dir(epoch_dir).map_err(|error| path_error(epoch_dir, error))? {
        let entry = entry.map_err(|error| path_error(epoch_dir, error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| path_error(&entry.path(), error))?;
        if file_type.is_symlink() || !file_type.is_file() {
            return Err(RetentionError::Safety(format!(
                "epoch contains a non-regular file: {}",
                entry.path().display()
            )));
        }
        ensure_jsonl_boundary(&entry.path())?;
        let name = entry.file_name().into_string().map_err(|_| {
            RetentionError::Safety("epoch file name was not valid UTF-8".to_owned())
        })?;
        let (kind, segment) = classify_epoch_file_name(&name, source)
            .ok_or_else(|| RetentionError::Safety(format!("unknown epoch file {name:?}")))?;
        let manifest = EpochFileManifest {
            kind,
            relative_path: name,
            segment,
            bytes: entry
                .metadata()
                .map_err(|error| path_error(&entry.path(), error))?
                .len(),
        };
        match kind {
            EpochFileKind::RawSegment => {
                let segment = segment.expect("raw segment has a number");
                if raw.insert(segment, manifest).is_some() {
                    return Err(RetentionError::Safety(format!(
                        "duplicate raw segment {segment}"
                    )));
                }
            }
            EpochFileKind::RawIndex => insert_once(&mut index, manifest, "raw index")?,
            EpochFileKind::ReferenceJournal => {
                insert_once(&mut journal, manifest, "reference journal")?
            }
        }
    }
    if raw.is_empty() || index.is_none() || journal.is_none() {
        return Err(RetentionError::Safety(
            "closed epoch omitted raw, index, or journal evidence".to_owned(),
        ));
    }
    for (expected, actual) in (0_u64..).zip(raw.keys().copied()) {
        if expected != actual {
            return Err(RetentionError::Safety(format!(
                "raw segment sequence has a gap: expected {expected}, found {actual}"
            )));
        }
    }
    let mut files = raw.into_values().collect::<Vec<_>>();
    files.push(index.expect("checked index"));
    files.push(journal.expect("checked journal"));
    Ok(files)
}

fn classify_epoch_file_name(name: &str, source: &str) -> Option<(EpochFileKind, Option<u64>)> {
    let raw = format!("{source}.jsonl");
    if name == raw {
        return Some((EpochFileKind::RawSegment, Some(0)));
    }
    if name == format!("{raw}.index.jsonl") {
        return Some((EpochFileKind::RawIndex, None));
    }
    if name == format!("{source}.reference-journal-v1.jsonl") {
        return Some((EpochFileKind::ReferenceJournal, None));
    }
    let suffix = name.strip_prefix(&format!("{raw}."))?;
    if suffix.len() == 6 && suffix.bytes().all(|byte| byte.is_ascii_digit()) {
        let segment = suffix.parse::<u64>().ok()?;
        if segment > 0 {
            return Some((EpochFileKind::RawSegment, Some(segment)));
        }
    }
    None
}

fn protected_legacy_files(root: &Path, source: &str) -> Result<(u64, u64), RetentionError> {
    let raw = format!("{source}.jsonl");
    let mut count = 0_u64;
    let mut bytes = 0_u64;
    for entry in fs::read_dir(root).map_err(|error| path_error(root, error))? {
        let entry = entry.map_err(|error| path_error(root, error))?;
        let name = entry.file_name().into_string().unwrap_or_default();
        let is_legacy = name == raw
            || name == format!("{raw}.index.jsonl")
            || name == format!("{source}.reference-journal-v1.jsonl")
            || name.strip_prefix(&format!("{raw}.")).is_some_and(|suffix| {
                suffix.len() == 6 && suffix.bytes().all(|byte| byte.is_ascii_digit())
            });
        if is_legacy {
            let metadata = fs::symlink_metadata(entry.path())
                .map_err(|error| path_error(&entry.path(), error))?;
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err(RetentionError::Safety(format!(
                    "legacy evidence is not a regular file: {}",
                    entry.path().display()
                )));
            }
            count = count.saturating_add(1);
            bytes = bytes.saturating_add(metadata.len());
        }
    }
    Ok((count, bytes))
}

fn ensure_jsonl_boundary(path: &Path) -> Result<(), RetentionError> {
    let mut file = File::open(path).map_err(|error| path_error(path, error))?;
    let length = file
        .metadata()
        .map_err(|error| path_error(path, error))?
        .len();
    if length == 0 {
        return Ok(());
    }
    file.seek(SeekFrom::End(-1))
        .map_err(|error| path_error(path, error))?;
    let mut tail = [0_u8; 1];
    file.read_exact(&mut tail)
        .map_err(|error| path_error(path, error))?;
    if tail != [b'\n'] {
        return Err(RetentionError::Safety(format!(
            "JSONL file has a truncated final record: {}",
            path.display()
        )));
    }
    Ok(())
}

fn next_epoch_number(manifests: &Path, epochs: &Path) -> Result<u64, RetentionError> {
    let mut numbers = BTreeSet::new();
    for entry in fs::read_dir(manifests).map_err(|error| path_error(manifests, error))? {
        let entry = entry.map_err(|error| path_error(manifests, error))?;
        let file_type = entry
            .file_type()
            .map_err(|error| path_error(&entry.path(), error))?;
        if file_type.is_symlink() || !file_type.is_file() {
            return Err(RetentionError::Safety(format!(
                "unknown manifest entry {}",
                entry.path().display()
            )));
        }
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| RetentionError::Safety("manifest name was not valid UTF-8".to_owned()))?;
        if is_manifest_temporary(&name) {
            continue;
        }
        let (epoch, _) = parse_manifest_name(&name)
            .ok_or_else(|| RetentionError::Safety(format!("unknown manifest file {name:?}")))?;
        numbers.insert(epoch);
    }
    for entry in fs::read_dir(epochs).map_err(|error| path_error(epochs, error))? {
        let entry = entry.map_err(|error| path_error(epochs, error))?;
        let name = entry.file_name().into_string().map_err(|_| {
            RetentionError::Safety("epoch directory name was not valid UTF-8".to_owned())
        })?;
        let epoch = parse_epoch_directory_number(&name)
            .ok_or_else(|| RetentionError::Safety(format!("unknown epoch directory {name:?}")))?;
        numbers.insert(epoch);
    }
    numbers
        .last()
        .copied()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| RetentionError::Safety("epoch number overflowed".to_owned()))
}

fn validate_root(path: &Path) -> Result<PathBuf, RetentionError> {
    if path.as_os_str().is_empty() {
        return Err(RetentionError::Safety(
            "recording root must not be empty".to_owned(),
        ));
    }
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        env::current_dir()
            .map_err(|error| RetentionError::Io(error.to_string()))?
            .join(path)
    };
    if absolute
        .components()
        .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(RetentionError::Safety(
            "recording root must be normalized".to_owned(),
        ));
    }
    reject_symlink_components(&absolute)?;
    let canonical = absolute
        .canonicalize()
        .map_err(|error| path_error(&absolute, error))?;
    if canonical != absolute {
        return Err(RetentionError::Safety(format!(
            "recording root is not canonical: {}",
            absolute.display()
        )));
    }
    let normal_components = canonical
        .components()
        .filter(|component| matches!(component, Component::Normal(_)))
        .count();
    if canonical == Path::new("/") || normal_components < 2 {
        return Err(RetentionError::Safety(format!(
            "recording root is too broad: {}",
            canonical.display()
        )));
    }
    if let Some(home) = env::var_os("HOME") {
        let home = PathBuf::from(home);
        if home.exists() && home.canonicalize().ok().as_ref() == Some(&canonical) {
            return Err(RetentionError::Safety(
                "recording root must not be HOME".to_owned(),
            ));
        }
    }
    let metadata = fs::metadata(&canonical).map_err(|error| path_error(&canonical, error))?;
    if !metadata.is_dir() {
        return Err(RetentionError::Safety(format!(
            "recording root is not a directory: {}",
            canonical.display()
        )));
    }
    Ok(canonical)
}

fn reject_symlink_components(path: &Path) -> Result<(), RetentionError> {
    let mut current = PathBuf::new();
    for component in path.components() {
        current.push(component.as_os_str());
        if matches!(component, Component::RootDir | Component::Prefix(_)) {
            continue;
        }
        let metadata =
            fs::symlink_metadata(&current).map_err(|error| path_error(&current, error))?;
        if metadata.file_type().is_symlink() {
            return Err(RetentionError::Safety(format!(
                "symlink component rejected: {}",
                current.display()
            )));
        }
    }
    Ok(())
}

fn ensure_directory(path: &Path) -> Result<(), RetentionError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(RetentionError::Safety(format!(
                    "expected a regular directory without symlinks: {}",
                    path.display()
                )));
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            fs::create_dir(path).map_err(|error| path_error(path, error))?;
            if let Some(parent) = path.parent() {
                sync_directory(parent)?;
            }
        }
        Err(error) => return Err(path_error(path, error)),
    }
    Ok(())
}

fn ensure_root_marker(root: &Path) -> Result<(), RetentionError> {
    let path = root.join(ROOT_MARKER);
    let expected = RootMarker {
        schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
        kind: "pm_recording_root".to_owned(),
        canonical_root: root.display().to_string(),
    };
    if path.exists() {
        let actual: RootMarker = read_json(&path)?;
        if actual != expected {
            return Err(RetentionError::Safety(format!(
                "recording root marker did not match {}",
                root.display()
            )));
        }
        return Ok(());
    }
    write_immutable_json(&path, &expected)
}

fn validate_root_marker(root: &Path) -> Result<(), RetentionError> {
    let path = root.join(ROOT_MARKER);
    let marker: RootMarker = read_json(&path)?;
    let expected = RootMarker {
        schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
        kind: "pm_recording_root".to_owned(),
        canonical_root: root.display().to_string(),
    };
    if marker != expected {
        return Err(RetentionError::Safety(format!(
            "recording root marker did not match {}",
            root.display()
        )));
    }
    Ok(())
}

fn validate_source(source: &str) -> Result<(), RetentionError> {
    if source.is_empty()
        || source.len() > 64
        || !source
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(RetentionError::Safety(
            "source must contain only 1-64 ASCII alphanumeric, '-' or '_' bytes".to_owned(),
        ));
    }
    Ok(())
}

fn validate_run_id(run_id: &str) -> Result<(), RetentionError> {
    if run_id.is_empty()
        || run_id.len() > 64
        || !run_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(RetentionError::Safety(
            "run_id must contain only 1-64 ASCII alphanumeric, '-' or '_' bytes".to_owned(),
        ));
    }
    Ok(())
}

fn resolve_relative(root: &Path, relative: &str) -> Result<PathBuf, RetentionError> {
    let relative = Path::new(relative);
    if relative.is_absolute()
        || relative.components().any(|component| {
            matches!(
                component,
                Component::CurDir
                    | Component::ParentDir
                    | Component::RootDir
                    | Component::Prefix(_)
            )
        })
    {
        return Err(RetentionError::Safety(format!(
            "unsafe relative evidence path {relative:?}"
        )));
    }
    let resolved = root.join(relative);
    if !resolved.starts_with(root) {
        return Err(RetentionError::Safety(format!(
            "evidence path escaped root: {}",
            resolved.display()
        )));
    }
    Ok(resolved)
}

fn safe_relative_file_name(relative: &str) -> Result<&OsStr, RetentionError> {
    let path = Path::new(relative);
    let mut components = path.components();
    let Some(Component::Normal(name)) = components.next() else {
        return Err(RetentionError::Safety(format!(
            "unsafe evidence file name {relative:?}"
        )));
    };
    if components.next().is_some() {
        return Err(RetentionError::Safety(format!(
            "nested evidence file name rejected {relative:?}"
        )));
    }
    Ok(name)
}

fn write_immutable_json<T: Serialize>(path: &Path, value: &T) -> Result<(), RetentionError> {
    let parent = path.parent().ok_or_else(|| {
        RetentionError::Safety("immutable manifest must have a parent".to_owned())
    })?;
    let temporary = parent.join(format!(
        ".manifest.tmp-{}-{}",
        std::process::id(),
        unix_time_ms()?
    ));
    let encoded =
        serde_json::to_vec(value).map_err(|error| RetentionError::Manifest(error.to_string()))?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| path_error(&temporary, error))?;
    if let Err(error) = file
        .write_all(&encoded)
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| file.sync_all())
    {
        drop(file);
        let _ = fs::remove_file(&temporary);
        return Err(path_error(&temporary, error));
    }
    drop(file);
    if let Err(error) = fs::hard_link(&temporary, path) {
        let _ = fs::remove_file(&temporary);
        return Err(path_error(path, error));
    }
    fs::remove_file(&temporary).map_err(|error| path_error(&temporary, error))?;
    sync_directory(parent)
}

fn is_manifest_temporary(name: &str) -> bool {
    let Some(suffix) = name.strip_prefix(".manifest.tmp-") else {
        return false;
    };
    let Some((process, timestamp)) = suffix.split_once('-') else {
        return false;
    };
    !process.is_empty()
        && !timestamp.is_empty()
        && process.bytes().all(|byte| byte.is_ascii_digit())
        && timestamp.bytes().all(|byte| byte.is_ascii_digit())
}

fn read_json<T: for<'de> Deserialize<'de>>(path: &Path) -> Result<T, RetentionError> {
    let metadata = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(RetentionError::Safety(format!(
            "manifest is not a regular file: {}",
            path.display()
        )));
    }
    let bytes = fs::read(path).map_err(|error| path_error(path, error))?;
    serde_json::from_slice(&bytes)
        .map_err(|error| RetentionError::Manifest(format!("{}: {error}", path.display())))
}

fn sync_directory(path: &Path) -> Result<(), RetentionError> {
    File::open(path)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| path_error(path, error))
}

fn unix_time_ms() -> Result<u64, RetentionError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .map_err(|error| RetentionError::Io(error.to_string()))
}

fn duration_ms(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn path_error(path: &Path, error: io::Error) -> RetentionError {
    RetentionError::Io(format!("{}: {error}", path.display()))
}

fn epoch_directory_name(epoch: u64, run_id: &str) -> String {
    format!("epoch-{epoch:020}-{run_id}")
}

fn parse_epoch_directory_number(name: &str) -> Option<u64> {
    let tail = name.strip_prefix("epoch-")?;
    let (number, run_id) = tail.split_once('-')?;
    if number.len() != 20 || run_id.is_empty() || !number.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    number.parse().ok()
}

#[derive(Clone, Copy)]
enum ManifestKind {
    Started,
    Closed,
    DeleteIntent,
    Deleted,
}

fn parse_manifest_name(name: &str) -> Option<(u64, ManifestKind)> {
    let tail = name.strip_prefix("epoch-")?;
    let (number, suffix) = tail.split_once('.')?;
    if number.len() != 20 || !number.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let kind = match suffix {
        "started.json" => ManifestKind::Started,
        "closed.json" => ManifestKind::Closed,
        "delete-intent.json" => ManifestKind::DeleteIntent,
        "deleted.json" => ManifestKind::Deleted,
        _ => return None,
    };
    Some((number.parse().ok()?, kind))
}

fn start_manifest_name(epoch: u64) -> String {
    format!("epoch-{epoch:020}.started.json")
}

fn close_manifest_name(epoch: u64) -> String {
    format!("epoch-{epoch:020}.closed.json")
}

fn intent_manifest_name(epoch: u64) -> String {
    format!("epoch-{epoch:020}.delete-intent.json")
}

fn deleted_manifest_name(epoch: u64) -> String {
    format!("epoch-{epoch:020}.deleted.json")
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestRoot(PathBuf);

    impl TestRoot {
        fn new(label: &str) -> Self {
            let unique = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = env::temp_dir().canonicalize().unwrap().join(format!(
                "pm-retention-{label}-{}-{unique}",
                std::process::id()
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn write_epoch_files(epoch: &RecordingEpoch, segments: usize) {
        for segment in 0..segments {
            let path = if segment == 0 {
                epoch.recording_path()
            } else {
                let mut name = epoch.recording_path().file_name().unwrap().to_os_string();
                name.push(format!(".{segment:06}"));
                epoch.recording_path().with_file_name(name)
            };
            fs::write(path, format!("{{\"segment\":{segment}}}\n")).unwrap();
        }
        let raw = epoch.recording_path();
        fs::write(
            raw.with_file_name(format!(
                "{}.index.jsonl",
                raw.file_name().unwrap().to_string_lossy()
            )),
            b"{\"schema_version\":1}\n",
        )
        .unwrap();
        fs::write(epoch.reference_journal_path(), b"{\"schema_version\":1}\n").unwrap();
    }

    fn config(root: &Path, mode: RetentionMode) -> RetentionConfig {
        RetentionConfig {
            root: root.to_path_buf(),
            source: "crypto-hourly".to_owned(),
            max_age: Duration::from_millis(1),
            max_bytes: 1,
            watermarks: DiskWatermarks::default(),
            mode,
        }
    }

    fn capacity(used_percent: u64) -> FilesystemCapacity {
        FilesystemCapacity {
            total_bytes: 1000,
            available_bytes: 1000 - used_percent * 10,
        }
    }

    #[test]
    fn epoch_rotation_manifest_and_restart_are_monotonic() {
        let root = TestRoot::new("rotation");
        let first = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&first, 3);
        let closed = first.close().unwrap();
        assert_eq!(
            closed
                .files
                .iter()
                .filter(|file| file.kind == EpochFileKind::RawSegment)
                .map(|file| file.segment.unwrap())
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        for file in &closed.files {
            let contents = fs::read_to_string(first.epoch_dir.join(&file.relative_path)).unwrap();
            for line in contents.lines() {
                serde_json::from_str::<serde_json::Value>(line).unwrap();
            }
        }

        let second = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap();
        assert_eq!(second.started.epoch, 2);
        assert_ne!(first.epoch_dir, second.epoch_dir);
    }

    #[test]
    fn crash_after_start_manifest_never_reuses_epoch_or_adopts_temp_file() {
        let root = TestRoot::new("allocation-crash");
        let first = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        fs::remove_dir(&first.epoch_dir).unwrap();
        fs::write(
            first.source_root.join("manifests/.manifest.tmp-123-456"),
            b"partial",
        )
        .unwrap();

        let second = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap();
        assert_eq!(second.started.epoch, 2);
        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap();
        assert_eq!(report.protected_incomplete_epochs, 1);
        assert_eq!(report.protected_active_epochs, 1);
    }

    #[test]
    fn dry_run_protects_active_legacy_and_closed_files() {
        let root = TestRoot::new("dry-run");
        let closed = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&closed, 2);
        closed.close().unwrap();
        let active = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap();
        write_epoch_files(&active, 1);
        fs::write(root.path().join("crypto-hourly.jsonl"), b"{}\n").unwrap();

        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap();
        assert_eq!(report.planned_epochs, 1);
        assert_eq!(report.deleted_epochs, 0);
        assert_eq!(report.protected_active_epochs, 1);
        assert_eq!(report.protected_legacy_files, 1);
        assert!(closed.epoch_dir.exists());
        assert!(active.epoch_dir.exists());
        assert!(root.path().join("crypto-hourly.jsonl").exists());
    }

    #[test]
    fn apply_deletes_only_closed_prefix_and_restart_skips_deleted_epoch() {
        let root = TestRoot::new("apply");
        let first = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&first, 2);
        let first_bytes = first.close().unwrap().total_bytes;
        let second = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap();
        write_epoch_files(&second, 1);

        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
                .unwrap();
        assert_eq!(report.deleted_epochs, 1);
        assert_eq!(report.deleted_bytes, first_bytes);
        assert!(!first.epoch_dir.exists());
        assert!(second.epoch_dir.exists());

        let third = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-c").unwrap();
        assert_eq!(third.started.epoch, 3);
    }

    #[test]
    fn interrupted_delete_intent_is_resumed_idempotently() {
        let root = TestRoot::new("resume");
        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&epoch, 1);
        let closed = epoch.close().unwrap();
        let source_root = root.path().join(LAYOUT_DIRECTORY).join("crypto-hourly");
        let manifests = source_root.join("manifests");
        let intent = DeleteIntentManifest {
            schema_version: 1,
            kind: "epoch_delete_intent".to_owned(),
            source: "crypto-hourly".to_owned(),
            epoch: 1,
            run_id: "run-a".to_owned(),
            decided_at_ms: unix_time_ms().unwrap(),
            reason: "max_bytes".to_owned(),
            epoch_dir: closed.epoch_dir.clone(),
            expected_bytes: closed.total_bytes,
            files: closed.files.clone(),
        };
        write_immutable_json(&manifests.join(intent_manifest_name(1)), &intent).unwrap();
        let trash_dir = source_root
            .join("trash")
            .join(epoch.epoch_dir.file_name().unwrap());
        fs::rename(&epoch.epoch_dir, &trash_dir).unwrap();
        fs::remove_file(trash_dir.join(&closed.files[0].relative_path)).unwrap();

        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
                .unwrap();
        assert_eq!(report.resumed_delete_intents, 1);
        assert_eq!(report.deleted_epochs, 1);
        assert!(!trash_dir.exists());

        let again =
            run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
                .unwrap();
        assert_eq!(again.deleted_epochs, 0);
    }

    #[test]
    fn incomplete_epoch_is_protected_without_leaking_later_closed_epochs() {
        let root = TestRoot::new("incomplete");
        let incomplete = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&incomplete, 1);
        let closed = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap();
        write_epoch_files(&closed, 1);
        closed.close().unwrap();

        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
                .unwrap();
        assert_eq!(report.planned_epochs, 1);
        assert_eq!(report.deleted_epochs, 1);
        assert_eq!(report.protected_incomplete_epochs, 1);
        assert!(incomplete.epoch_dir.exists());
        assert!(!closed.epoch_dir.exists());
    }

    #[test]
    fn source_isolation_never_touches_other_catalog() {
        let root = TestRoot::new("sources");
        let crypto = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&crypto, 1);
        crypto.close().unwrap();
        let temperature = RecordingEpoch::begin(root.path(), "daily-temperature", "run-b").unwrap();
        write_epoch_files(&temperature, 1);
        temperature.close().unwrap();

        run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
            .unwrap();
        assert!(!crypto.epoch_dir.exists());
        assert!(temperature.epoch_dir.exists());
    }

    #[cfg(unix)]
    #[test]
    fn symlink_root_and_epoch_entries_fail_closed() {
        use std::os::unix::fs::symlink;

        let root = TestRoot::new("symlink");
        let alias = root.path().with_extension("alias");
        symlink(root.path(), &alias).unwrap();
        let error = RecordingEpoch::begin(&alias, "crypto-hourly", "run-a").unwrap_err();
        assert!(error.to_string().contains("symlink"));
        fs::remove_file(alias).unwrap();

        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&epoch, 1);
        symlink(
            "crypto-hourly.jsonl",
            epoch.epoch_dir.join("unexpected-link"),
        )
        .unwrap();
        let error = epoch.close().unwrap_err();
        assert!(error.to_string().contains("non-regular"));
    }

    #[test]
    fn manifest_gap_and_unknown_epoch_files_fail_closed() {
        let root = TestRoot::new("gap");
        let first = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&first, 1);
        first.close().unwrap();
        let manifests = root
            .path()
            .join(LAYOUT_DIRECTORY)
            .join("crypto-hourly/manifests");
        fs::rename(
            manifests.join(start_manifest_name(1)),
            manifests.join(start_manifest_name(2)),
        )
        .unwrap();
        let error =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap_err();
        assert!(error.to_string().contains("gap") || error.to_string().contains("start"));
    }

    #[test]
    fn watermarks_and_policy_are_integer_and_fail_closed() {
        let root = TestRoot::new("watermarks");
        let active = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&active, 1);
        for (used, expected) in [
            (69, DiskWatermarkState::Normal),
            (70, DiskWatermarkState::Low),
            (80, DiskWatermarkState::High),
            (90, DiskWatermarkState::Hard),
        ] {
            let report = run_retention_with_capacity(
                &config(root.path(), RetentionMode::DryRun),
                capacity(used),
            )
            .unwrap();
            assert_eq!(report.watermark_state, expected);
            assert_eq!(
                report.recording_storage_complete,
                expected != DiskWatermarkState::Hard
            );
        }
    }

    #[test]
    fn df_parser_uses_posix_1024_byte_blocks() {
        let parsed = parse_df_capacity(
            "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/x 1000 250 750 25% /data\n",
        )
        .unwrap();
        assert_eq!(parsed.total_bytes, 1_024_000);
        assert_eq!(parsed.available_bytes, 768_000);
    }
}
