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
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use tokio::io::AsyncWriteExt;

/// On-disk schema shared by epoch lifecycle and retention decision records.
pub const RECORDING_EPOCH_SCHEMA_VERSION: u8 = 1;

const LAYOUT_DIRECTORY: &str = ".pm-recording-v1";
const ROOT_MARKER: &str = ".pm-recording-root-v1.json";

/// Opaque completion evidence returned only after every writer file flushed and synced.
/// Reopened streams deliberately have no incremental evidence: their prefix requires a full read.
#[derive(Debug, Default)]
pub struct RecordingWriterReport {
    files: Option<Vec<FinishedRecordingFile>>,
}

#[derive(Debug)]
struct FinishedRecordingFile {
    path: PathBuf,
    bytes: u64,
    sha256: String,
    metadata: fs::Metadata,
}

/// One existing asynchronous writer's file, with a digest only for exclusive create-new streams.
pub(crate) struct RecordingFileWriter {
    file: tokio::fs::File,
    path: PathBuf,
    digest: Option<Sha256>,
    bytes: u64,
}

impl RecordingFileWriter {
    pub(crate) async fn open(path: &Path, create_new: bool) -> io::Result<Self> {
        let mut options = tokio::fs::OpenOptions::new();
        options.append(true);
        if create_new {
            options.create_new(true);
        } else {
            options.create(true);
        }
        let file = options.open(path).await?;
        let bytes = file.metadata().await?.len();
        Ok(Self {
            file,
            path: path.to_path_buf(),
            digest: create_new.then(Sha256::new),
            bytes,
        })
    }

    pub(crate) fn bytes(&self) -> u64 {
        self.bytes
    }

    pub(crate) async fn write_jsonl(&mut self, encoded: &[u8]) -> io::Result<()> {
        self.file.write_all(encoded).await?;
        self.file.write_all(b"\n").await?;
        self.bytes = self
            .bytes
            .checked_add(u64::try_from(encoded.len()).map_err(io::Error::other)?)
            .and_then(|bytes| bytes.checked_add(1))
            .ok_or_else(|| io::Error::other("recording byte count overflowed"))?;
        if let Some(digest) = &mut self.digest {
            digest.update(encoded);
            digest.update(b"\n");
        }
        Ok(())
    }

    pub(crate) async fn flush(&mut self) -> io::Result<()> {
        self.file.flush().await
    }

    pub(crate) async fn finish(mut self, report: &mut RecordingWriterReport) -> io::Result<()> {
        self.file.flush().await?;
        self.file.sync_all().await?;
        if let Some(digest) = self.digest {
            let metadata = self.file.metadata().await?;
            let path_metadata = tokio::fs::symlink_metadata(&self.path).await?;
            if !metadata.is_file()
                || metadata.len() != self.bytes
                || !same_recording_file(&metadata, &path_metadata)
            {
                return Err(io::Error::other(
                    "recording file changed before writer completion",
                ));
            }
            report
                .files
                .get_or_insert_with(Vec::new)
                .push(FinishedRecordingFile {
                    path: self.path,
                    bytes: self.bytes,
                    sha256: hex::encode(digest.finalize()),
                    metadata,
                });
        }
        Ok(())
    }
}

fn same_recording_file(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    left.is_file() && right.is_file() && same_recording_metadata(left, right)
}

fn same_recording_metadata(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        same_file_identity(left, right)
            && left.len() == right.len()
            && left.mtime() == right.mtime()
            && left.mtime_nsec() == right.mtime_nsec()
            && left.ctime() == right.ctime()
            && left.ctime_nsec() == right.ctime_nsec()
    }
    #[cfg(not(unix))]
    {
        let _ = (left, right);
        false // No trustworthy identity witness: keep the legacy full-read path on these hosts.
    }
}

/// One file captured by a closed epoch manifest.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EpochFileManifest {
    pub kind: EpochFileKind,
    pub relative_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segment: Option<u64>,
    pub bytes: u64,
    pub sha256: String,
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
#[derive(Debug)]
pub struct RecordingEpoch {
    root: PathBuf,
    source_root: PathBuf,
    epoch_dir: PathBuf,
    started: EpochStartedManifest,
    directory_identity: fs::Metadata,
    start_lease: Mutex<Option<File>>,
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
        reject_active_producer(&manifests)?;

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
        let start_lease = write_immutable_json_with_lease(&start_path, &started)?;
        if let Err(error) = fs::create_dir(&epoch_dir) {
            // The immutable start record intentionally survives. A crash or create failure cannot
            // leave an unmanifested directory that a later invocation might adopt by guessing.
            return Err(path_error(&epoch_dir, error));
        }
        sync_directory(&epochs)?;
        let directory_identity =
            fs::symlink_metadata(&epoch_dir).map_err(|error| path_error(&epoch_dir, error))?;
        Ok(Self {
            root,
            source_root,
            epoch_dir,
            started,
            directory_identity,
            start_lease: Mutex::new(Some(start_lease)),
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
        self.close_impl(None)
    }

    /// Closes an exclusively created epoch using the writers' durable digests, without rereading
    /// all data. Reopened/legacy writer reports retain the full-read seal path. Reports are opaque
    /// and consumed; they cannot be reused as an unchecked on-disk digest cache.
    pub fn close_with_writer_reports(
        &self,
        raw: RecordingWriterReport,
        journal: RecordingWriterReport,
    ) -> Result<EpochClosedManifest, RetentionError> {
        let (Some(raw), Some(journal)) = (raw.files, journal.files) else {
            return self.close();
        };
        let mut files = BTreeMap::new();
        for file in raw.into_iter().chain(journal) {
            if file.path.parent() != Some(self.epoch_dir.as_path())
                || files.insert(file.path.clone(), file).is_some()
            {
                return Err(RetentionError::Safety(
                    "writer completion has a duplicate or foreign epoch path".to_owned(),
                ));
            }
        }
        reject_symlink_components(&self.epoch_dir)?;
        let directory = fs::symlink_metadata(&self.epoch_dir)
            .map_err(|error| path_error(&self.epoch_dir, error))?;
        if !directory.is_dir() || !same_file_identity(&directory, &self.directory_identity) {
            return Err(RetentionError::Safety(
                "epoch directory identity changed".to_owned(),
            ));
        }
        self.close_impl(Some(files))
    }

    fn close_impl(
        &self,
        completed: Option<BTreeMap<PathBuf, FinishedRecordingFile>>,
    ) -> Result<EpochClosedManifest, RetentionError> {
        let path = self
            .source_root
            .join("manifests")
            .join(close_manifest_name(self.started.epoch));
        if path.exists() {
            let files = inspect_closed_epoch_files(&self.epoch_dir, &self.started.source)?;
            let total_bytes = sum_file_bytes(&files)?;
            let existing: EpochClosedManifest = read_json(&path)?;
            validate_closed_manifest(&self.started, &existing, &self.source_root)?;
            if existing.files != files || existing.total_bytes != total_bytes {
                return Err(RetentionError::Safety(format!(
                    "closed epoch {} changed after its close manifest was published",
                    self.started.epoch
                )));
            }
            self.release_start_lease()?;
            return Ok(existing);
        }
        let files = seal_closed_epoch_files(&self.epoch_dir, &self.started.source, completed)?;
        let total_bytes = sum_file_bytes(&files)?;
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
        self.release_start_lease()?;
        Ok(closed)
    }

    fn release_start_lease(&self) -> Result<(), RetentionError> {
        let mut lease = self
            .start_lease
            .lock()
            .map_err(|_| RetentionError::Safety("recording epoch lease was poisoned".to_owned()))?;
        if let Some(file) = lease.take() {
            unlock_file(&file).map_err(|error| {
                RetentionError::Io(format!("failed to release recording epoch lease: {error}"))
            })?;
        }
        Ok(())
    }
}

/// Whether the retention worker may mutate validated closed epochs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionMode {
    DryRun,
    Apply,
}

/// Filesystem thresholds: high starts pressure cleanup, low is its target, hard reports failure.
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
            high_percent: 75,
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
    /// Minimum age since close before any new age/bytes/pressure deletion decision.
    pub min_closed_age: Duration,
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
    #[serde(default)]
    pub filesystem_used_bytes: u64,
    pub filesystem_used_percent: u8,
    #[serde(default)]
    pub filesystem_used_percent_before: u8,
    #[serde(default)]
    pub filesystem_available_bytes_before: u64,
    #[serde(default)]
    pub disk_pressure_triggered: bool,
    #[serde(default)]
    pub disk_pressure_target_percent: u8,
    #[serde(default)]
    pub disk_pressure_target_reached: bool,
    #[serde(default)]
    pub disk_pressure_no_progress: bool,
    #[serde(default)]
    pub eligible_closed_epochs_remaining: u64,
    pub watermark_state: DiskWatermarkState,
    pub hard_threshold_breached: bool,
    pub managed_closed_bytes_before: u64,
    pub managed_closed_bytes_after: u64,
    pub protected_active_epochs: u64,
    pub protected_incomplete_epochs: u64,
    #[serde(default)]
    pub protected_recent_epochs: u64,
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

#[derive(Deserialize)]
struct ExistingStatusIdentity {
    schema_version: u8,
    source: String,
    root: String,
    retention_failures: u64,
    recording_storage_complete: bool,
}

/// Disk totals obtained from the mounted filesystem containing the canonical root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FilesystemCapacity {
    pub total_bytes: u64,
    /// Used blocks reported by df, excluding filesystem-reserved free blocks.
    pub used_bytes: u64,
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
    run_retention_with_capacity_reader(config, || filesystem_capacity(&root))
}

/// Uses a fixed, independently sampled capacity for deterministic callers.
///
/// Deletion does not manufacture free-space credit: an unchanged high-pressure sample reports
/// no progress. Production callers should use [`run_retention`] for fresh filesystem readings.
pub fn run_retention_with_capacity(
    config: &RetentionConfig,
    capacity: FilesystemCapacity,
) -> Result<RetentionReport, RetentionError> {
    run_retention_with_capacity_reader(config, || Ok(capacity))
}

fn run_retention_with_capacity_reader(
    config: &RetentionConfig,
    mut read_capacity: impl FnMut() -> Result<FilesystemCapacity, RetentionError>,
) -> Result<RetentionReport, RetentionError> {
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
    let _retention_lock = lock_retention_source(&source_root)?;
    let before_capacity = read_capacity()?;
    validate_policy(config, before_capacity)?;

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
    let eligible_before_ms = now_ms.saturating_sub(duration_ms(config.min_closed_age));

    let mut protected_active = 0_u64;
    let mut protected_incomplete = 0_u64;
    let mut protected_recent = 0_u64;
    let mut closed_total = 0_u64;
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
                validate_closed_directory_metadata(closed, &source_root)?;
                if closed.closed_at_ms > eligible_before_ms {
                    protected_recent += 1;
                }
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
                let start_path = manifests.join(start_manifest_name(lifecycle.epoch));
                if start_manifest_lease_is_active(&start_path)? {
                    protected_active = protected_active.saturating_add(1);
                } else {
                    protected_incomplete = protected_incomplete.saturating_add(1);
                }
            } else {
                protected_incomplete = protected_incomplete.saturating_add(1);
            }
        }
    }
    if protected_active > 1 {
        return Err(RetentionError::Safety(
            "multiple active recording epoch leases were observed for one source".to_owned(),
        ));
    }

    let before_percent = used_percent(before_capacity)?;
    let mut pressure_triggered = before_percent >= config.watermarks.high_percent
        || lifecycles.values().any(|lifecycle| {
            lifecycle.deleted.is_none()
                && lifecycle
                    .intent
                    .as_ref()
                    .is_some_and(|intent| intent.reason == "disk_pressure")
        });
    let mut selection_capacity = before_capacity;
    let mut remaining = closed_total;
    let mut planned_epochs = 0_u64;
    let mut planned_bytes = 0_u64;
    let mut deleted_epochs = 0_u64;
    let mut deleted_bytes = 0_u64;
    let mut resumed = 0_u64;
    let mut pressure_no_progress = false;
    for lifecycle in lifecycles.values_mut() {
        if lifecycle.deleted.is_some() {
            continue;
        }
        let Some(closed) = lifecycle.closed.as_ref() else {
            // A crashed epoch is never deleted, but independent later epochs remain bounded.
            // Ordering is a prefix over closed epochs, not over protected lifecycle gaps.
            continue;
        };
        let pending_intent = lifecycle.intent.is_some();
        // A durable intent completes its already-authorized operation even after policy changes.
        // The minimum age protects every new decision, including max-age and max-byte pressure.
        if !pending_intent && closed.closed_at_ms > eligible_before_ms {
            continue;
        }
        let expired = closed.closed_at_ms <= cutoff_ms;
        let over_bytes = remaining > config.max_bytes;
        let over_target =
            pressure_triggered && used_percent(selection_capacity)? > config.watermarks.low_percent;
        if !(expired || over_bytes || pending_intent || over_target) {
            continue;
        }
        let epoch_bytes = closed.total_bytes;
        let reason = if pending_intent {
            lifecycle
                .intent
                .as_ref()
                .expect("checked intent")
                .reason
                .clone()
        } else if expired {
            "max_age".to_owned()
        } else if over_bytes {
            "max_bytes".to_owned()
        } else {
            "disk_pressure".to_owned()
        };
        // Verify and retire one epoch before hashing the next. Do not delay the first reclaimed
        // byte behind a full digest pass over every candidate; retain both existing SHA guards.
        if !pending_intent {
            validate_closed_directory_digest(closed, &source_root)?;
        }
        if config.mode == RetentionMode::Apply && !pending_intent && reason == "disk_pressure" {
            // Digest validation may take minutes. Another cleanup can satisfy the target while
            // it runs; refresh before committing a new pressure-only deletion obligation.
            selection_capacity = read_capacity()?;
            validate_policy(config, selection_capacity)?;
            if used_percent(selection_capacity)? <= config.watermarks.low_percent {
                continue;
            }
        }
        planned_epochs += 1;
        planned_bytes = planned_bytes.saturating_add(epoch_bytes);
        remaining = remaining.saturating_sub(epoch_bytes);
        match config.mode {
            RetentionMode::DryRun => {
                // Only the plan uses logical-byte estimates. Reported filesystem state below
                // always comes from a real sample, never from this hypothetical free-space gain.
                let estimated_reclaim = epoch_bytes.min(selection_capacity.used_bytes);
                selection_capacity.used_bytes -= estimated_reclaim;
                selection_capacity.available_bytes += estimated_reclaim;
            }
            RetentionMode::Apply => {
                if pending_intent {
                    resumed += 1;
                }
                let deleted = delete_closed_epoch(
                    lifecycle,
                    &manifests,
                    &source_root,
                    &trash,
                    &reason,
                    now_ms,
                )?;
                deleted_epochs += 1;
                deleted_bytes = deleted_bytes.saturating_add(deleted);
                let after = read_capacity()?;
                validate_policy(config, after)?;
                pressure_triggered |= used_percent(after)? >= config.watermarks.high_percent;
                pressure_no_progress = pressure_triggered
                    && used_percent(after)? > config.watermarks.low_percent
                    && after.available_bytes <= selection_capacity.available_bytes;
                selection_capacity = after;
                if pressure_no_progress {
                    break;
                }
            }
        }
    }

    let capacity = read_capacity()?;
    validate_policy(config, capacity)?;
    let after_percent = used_percent(capacity)?;
    pressure_triggered |= after_percent >= config.watermarks.high_percent;
    let pressure_target_reached = after_percent <= config.watermarks.low_percent;
    let eligible_remaining = lifecycles
        .values()
        .filter(|lifecycle| {
            lifecycle.deleted.is_none()
                && lifecycle.closed.as_ref().is_some_and(|closed| {
                    lifecycle.intent.is_some() || closed.closed_at_ms <= eligible_before_ms
                })
        })
        .count() as u64;
    let watermark_state = classify_watermark(after_percent, config.watermarks);
    let hard = watermark_state == DiskWatermarkState::Hard;
    let pressure_unresolved = pressure_triggered && !pressure_target_reached;
    Ok(RetentionReport {
        schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
        source: config.source.clone(),
        root: root.display().to_string(),
        checked_at_ms: unix_time_ms()?,
        mode: match config.mode {
            RetentionMode::DryRun => "dry_run",
            RetentionMode::Apply => "apply",
        }
        .to_owned(),
        filesystem_total_bytes: capacity.total_bytes,
        filesystem_available_bytes: capacity.available_bytes,
        filesystem_used_bytes: capacity.used_bytes,
        filesystem_used_percent: after_percent,
        filesystem_used_percent_before: before_percent,
        filesystem_available_bytes_before: before_capacity.available_bytes,
        disk_pressure_triggered: pressure_triggered,
        disk_pressure_target_percent: config.watermarks.low_percent,
        disk_pressure_target_reached: pressure_target_reached,
        disk_pressure_no_progress: pressure_no_progress,
        eligible_closed_epochs_remaining: eligible_remaining,
        watermark_state,
        hard_threshold_breached: hard,
        managed_closed_bytes_before: closed_total,
        managed_closed_bytes_after: closed_total.saturating_sub(deleted_bytes),
        protected_active_epochs: protected_active,
        protected_incomplete_epochs: protected_incomplete,
        protected_recent_epochs: protected_recent,
        protected_legacy_files: legacy_files,
        protected_legacy_bytes: legacy_bytes,
        planned_epochs,
        planned_bytes,
        deleted_epochs,
        deleted_bytes,
        resumed_delete_intents: resumed,
        retention_failures: 0,
        recording_storage_complete: !hard && !pressure_unresolved && protected_incomplete == 0,
    })
}

/// Resolves and validates a dedicated status target outside the evidence root.
pub fn validate_retention_status_path(
    root: &Path,
    source: &str,
    path: &Path,
) -> Result<PathBuf, RetentionError> {
    let root = validate_root(root)?;
    validate_source(source)?;
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::CurDir | Component::ParentDir))
    {
        return Err(RetentionError::Safety(
            "status path must be absolute and normalized".to_owned(),
        ));
    }
    let file_name = path
        .file_name()
        .filter(|name| !name.is_empty())
        .ok_or_else(|| RetentionError::Safety("status path must name a file".to_owned()))?;
    let parent = path
        .parent()
        .ok_or_else(|| RetentionError::Safety("status path must have a parent".to_owned()))?;
    let parent_metadata = fs::metadata(parent).map_err(|error| path_error(parent, error))?;
    if !parent_metadata.is_dir() {
        return Err(RetentionError::Safety(format!(
            "status parent is not a directory: {}",
            parent.display()
        )));
    }
    let canonical_parent = parent
        .canonicalize()
        .map_err(|error| path_error(parent, error))?;
    if canonical_parent == root || canonical_parent.starts_with(&root) {
        return Err(RetentionError::Safety(format!(
            "status target must remain outside the recording root: {}",
            path.display()
        )));
    }
    let resolved = canonical_parent.join(file_name);
    match fs::symlink_metadata(&resolved) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err(RetentionError::Safety(format!(
                    "existing status target is not a regular file: {}",
                    resolved.display()
                )));
            }
            if metadata.len() > 1024 * 1024 {
                return Err(RetentionError::Safety(format!(
                    "existing status target is too large to be a retention status: {}",
                    resolved.display()
                )));
            }
            let identity: ExistingStatusIdentity = read_json(&resolved)?;
            if identity.schema_version != RECORDING_EPOCH_SCHEMA_VERSION
                || identity.source != source
                || identity.root != root.display().to_string()
                || identity.retention_failures > 1
            {
                return Err(RetentionError::Safety(format!(
                    "existing status target belongs to different content: {}",
                    resolved.display()
                )));
            }
            let _ = identity.recording_storage_complete;
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(path_error(&resolved, error)),
    }
    Ok(resolved)
}

/// Atomically replaces a validated machine-readable status file outside the evidence root.
pub fn write_status_file(path: &Path, report: &RetentionReport) -> Result<(), RetentionError> {
    let path = validate_retention_status_path(Path::new(&report.root), &report.source, path)?;
    let parent = path.parent().ok_or_else(|| {
        RetentionError::Safety("status file must have a parent directory".to_owned())
    })?;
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
    fs::rename(&temporary, &path).map_err(|error| path_error(&path, error))?;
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
    used_percent(capacity)?;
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
    let used = fields[2]
        .parse::<u64>()
        .map_err(|error| RetentionError::Io(format!("df used blocks were invalid: {error}")))?;
    let bytes = |blocks: u64| {
        blocks.checked_mul(1024).ok_or_else(|| {
            RetentionError::Io("df block count overflowed its byte representation".to_owned())
        })
    };
    Ok(FilesystemCapacity {
        total_bytes: bytes(blocks)?,
        used_bytes: bytes(used)?,
        available_bytes: bytes(available)?,
    })
}

fn used_percent(capacity: FilesystemCapacity) -> Result<u8, RetentionError> {
    // df's Use% excludes reserved free blocks from the denominator. u128 keeps multiplication
    // and the round-up exact even near the u64 byte limit.
    let used = u128::from(capacity.used_bytes);
    let usable = used + u128::from(capacity.available_bytes);
    if capacity.total_bytes == 0 || usable == 0 || usable > u128::from(capacity.total_bytes) {
        return Err(RetentionError::Safety(
            "filesystem capacity is invalid".to_owned(),
        ));
    }
    Ok((used * 100).div_ceil(usable) as u8)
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
        || closed.files.iter().any(|file| !valid_sha256(&file.sha256))
    {
        return Err(RetentionError::Manifest(format!(
            "close manifest did not match epoch {} start",
            started.epoch
        )));
    }
    Ok(())
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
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
    if epoch_dir.exists() {
        return Err(RetentionError::Safety(format!(
            "deleted epoch {} still has live data on disk",
            lifecycle.epoch
        )));
    }
    if trash_dir.exists() {
        let trash = source_root.join("trash");
        validate_epoch_child_directory(&trash_dir, &trash)?;
        if fs::read_dir(&trash_dir)
            .map_err(|error| path_error(&trash_dir, error))?
            .next()
            .is_some()
        {
            return Err(RetentionError::Safety(format!(
                "deleted epoch {} retained non-empty trash",
                lifecycle.epoch
            )));
        }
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
        .filter(|lifecycle| lifecycle.intent.is_some())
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
        || !matches!(
            intent.reason.as_str(),
            "max_age" | "max_bytes" | "disk_pressure"
        )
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
        return Err(RetentionError::Safety(format!(
            "epoch {} data disappeared after delete intent without a durable tombstone",
            started.epoch
        )));
    }
    validate_epoch_child_directory(&trash_dir, trash)?;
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
        let actual = inspect_epoch_file(
            &entry.path(),
            expected_file.relative_path.clone(),
            expected_file.kind,
            expected_file.segment,
            false,
        )?;
        if &actual != expected_file {
            return Err(RetentionError::Safety(format!(
                "deletion target changed: {}",
                entry.path().display()
            )));
        }
    }
    validate_epoch_child_directory(&trash_dir, trash)?;
    Ok(())
}

fn validate_closed_directory_metadata(
    closed: &EpochClosedManifest,
    source_root: &Path,
) -> Result<(), RetentionError> {
    let epoch_dir = resolve_relative(source_root, &closed.epoch_dir)?;
    let epochs = source_root.join("epochs");
    validate_epoch_child_directory(&epoch_dir, &epochs)?;
    let mut expected = closed
        .files
        .iter()
        .map(|file| (file.relative_path.as_str(), file))
        .collect::<BTreeMap<_, _>>();
    for entry in fs::read_dir(&epoch_dir).map_err(|error| path_error(&epoch_dir, error))? {
        let entry = entry.map_err(|error| path_error(&epoch_dir, error))?;
        let name = entry.file_name().into_string().map_err(|_| {
            RetentionError::Safety("epoch file name was not valid UTF-8".to_owned())
        })?;
        let expected_file = expected.remove(name.as_str()).ok_or_else(|| {
            RetentionError::Safety(format!("unmanifested closed epoch file {name:?}"))
        })?;
        let metadata =
            fs::symlink_metadata(entry.path()).map_err(|error| path_error(&entry.path(), error))?;
        let classified = classify_epoch_file_name(&name, &closed.source);
        if metadata.file_type().is_symlink()
            || !metadata.is_file()
            || metadata.len() != expected_file.bytes
            || classified != Some((expected_file.kind, expected_file.segment))
        {
            return Err(RetentionError::Safety(format!(
                "closed epoch metadata changed: {}",
                entry.path().display()
            )));
        }
    }
    if !expected.is_empty() {
        return Err(RetentionError::Safety(format!(
            "closed epoch {} omitted manifest files on disk",
            closed.epoch
        )));
    }
    validate_epoch_child_directory(&epoch_dir, &epochs)
}

fn validate_closed_directory_digest(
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
        return Err(RetentionError::Safety(format!(
            "epoch {} data disappeared after delete intent without a durable tombstone",
            started.epoch
        )));
    }

    if trash_dir.exists() {
        validate_epoch_child_directory(&trash_dir, trash)?;
        let trash_handle = open_directory_nofollow(&trash_dir)?;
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
        validate_directory_handle(&trash_dir, &trash_handle)?;
        for file in &intent.files {
            let path = trash_dir.join(safe_relative_file_name(&file.relative_path)?);
            verify_and_unlink_epoch_file_at(&trash_handle, file, &path)?;
        }
        trash_handle
            .sync_all()
            .map_err(|error| path_error(&trash_dir, error))?;
        validate_directory_handle(&trash_dir, &trash_handle)?;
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
    if trash_dir.exists() {
        validate_epoch_child_directory(&trash_dir, trash)?;
        let trash_parent = open_directory_nofollow(trash)?;
        let trash_handle = open_directory_nofollow(&trash_dir)?;
        if fs::read_dir(&trash_dir)
            .map_err(|error| path_error(&trash_dir, error))?
            .next()
            .is_some()
        {
            return Err(RetentionError::Safety(format!(
                "epoch {} trash was not empty after deletion",
                started.epoch
            )));
        }
        validate_directory_handle(&trash_dir, &trash_handle)?;
        drop(trash_handle);
        remove_directory_at(&trash_parent, directory_name, &trash_dir)?;
        trash_parent
            .sync_all()
            .map_err(|error| path_error(trash, error))?;
    }
    Ok(closed.total_bytes)
}

fn validate_epoch_child_directory(path: &Path, parent: &Path) -> Result<(), RetentionError> {
    let metadata = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(RetentionError::Safety(format!(
            "retention target is not a regular directory: {}",
            path.display()
        )));
    }
    reject_symlink_components(path)?;
    let canonical_parent = parent
        .canonicalize()
        .map_err(|error| path_error(parent, error))?;
    let canonical = path
        .canonicalize()
        .map_err(|error| path_error(path, error))?;
    if canonical != path || canonical.parent() != Some(canonical_parent.as_path()) {
        return Err(RetentionError::Safety(format!(
            "retention target escaped its source trash directory: {}",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn open_directory_nofollow(path: &Path) -> Result<File, RetentionError> {
    use std::os::unix::fs::OpenOptionsExt;

    let path_metadata = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    if path_metadata.file_type().is_symlink() || !path_metadata.is_dir() {
        return Err(RetentionError::Safety(format!(
            "retention directory is unsafe: {}",
            path.display()
        )));
    }
    let directory = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .map_err(|error| path_error(path, error))?;
    let opened = directory
        .metadata()
        .map_err(|error| path_error(path, error))?;
    if !opened.is_dir() || !same_file_identity(&path_metadata, &opened) {
        return Err(RetentionError::Safety(format!(
            "retention directory changed while opening: {}",
            path.display()
        )));
    }
    Ok(directory)
}

#[cfg(not(unix))]
fn open_directory_nofollow(path: &Path) -> Result<File, RetentionError> {
    Err(RetentionError::Safety(format!(
        "safe retention deletion requires Unix dirfd operations: {}",
        path.display()
    )))
}

fn validate_directory_handle(path: &Path, directory: &File) -> Result<(), RetentionError> {
    let path_metadata = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    let opened = directory
        .metadata()
        .map_err(|error| path_error(path, error))?;
    if path_metadata.file_type().is_symlink()
        || !path_metadata.is_dir()
        || !opened.is_dir()
        || !same_file_identity(&path_metadata, &opened)
    {
        return Err(RetentionError::Safety(format!(
            "retention directory changed after opening: {}",
            path.display()
        )));
    }
    Ok(())
}

#[cfg(unix)]
fn verify_and_unlink_epoch_file_at(
    directory: &File,
    expected: &EpochFileManifest,
    display_path: &Path,
) -> Result<(), RetentionError> {
    use std::os::unix::fs::OpenOptionsExt;

    let name = safe_relative_file_name(&expected.relative_path)?;
    let anchored_path = directory_entry_path(directory, name, display_path);
    let path_before = match fs::symlink_metadata(&anchored_path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(path_error(display_path, error)),
    };
    if path_before.file_type().is_symlink() || !path_before.is_file() {
        return Err(RetentionError::Safety(format!(
            "retention target is not a regular file: {}",
            display_path.display()
        )));
    }
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(&anchored_path)
        .map_err(|error| path_error(display_path, error))?;
    let metadata = file
        .metadata()
        .map_err(|error| path_error(display_path, error))?;
    if !metadata.is_file() || !same_file_identity(&path_before, &metadata) {
        return Err(RetentionError::Safety(format!(
            "retention target changed while opening: {}",
            display_path.display()
        )));
    }
    let (bytes, sha256) = hash_open_jsonl_file(&mut file, display_path)?;
    if bytes != expected.bytes || sha256 != expected.sha256 {
        return Err(RetentionError::Safety(format!(
            "retention target digest changed: {}",
            display_path.display()
        )));
    }
    let path_after =
        fs::symlink_metadata(&anchored_path).map_err(|error| path_error(display_path, error))?;
    let opened_after = file
        .metadata()
        .map_err(|error| path_error(display_path, error))?;
    if !same_file_identity(&path_before, &path_after)
        || !same_file_identity(&metadata, &opened_after)
    {
        return Err(RetentionError::Safety(format!(
            "retention target changed before unlink: {}",
            display_path.display()
        )));
    }
    fs::remove_file(&anchored_path).map_err(|error| path_error(display_path, error))
}

#[cfg(not(unix))]
fn verify_and_unlink_epoch_file_at(
    _directory: &File,
    _expected: &EpochFileManifest,
    display_path: &Path,
) -> Result<(), RetentionError> {
    Err(RetentionError::Safety(format!(
        "safe retention deletion requires Unix dirfd operations: {}",
        display_path.display()
    )))
}

#[cfg(unix)]
fn remove_directory_at(
    parent: &File,
    name: &OsStr,
    display_path: &Path,
) -> Result<(), RetentionError> {
    let anchored_path = directory_entry_path(parent, name, display_path);
    fs::remove_dir(&anchored_path).map_err(|error| path_error(display_path, error))
}

#[cfg(target_os = "linux")]
fn directory_entry_path(directory: &File, name: &OsStr, _fallback: &Path) -> PathBuf {
    use std::os::fd::AsRawFd;

    PathBuf::from(format!("/proc/self/fd/{}", directory.as_raw_fd())).join(name)
}

#[cfg(all(unix, not(target_os = "linux")))]
fn directory_entry_path(_directory: &File, _name: &OsStr, fallback: &Path) -> PathBuf {
    // Production targets are Linux, where /proc/self/fd gives an operation anchored to the
    // already-open directory. Other Unix test hosts retain the same identity checks around the
    // path operation because fdescfs does not expose traversable directory descriptors.
    fallback.to_path_buf()
}

#[cfg(not(unix))]
fn remove_directory_at(
    _parent: &File,
    _name: &OsStr,
    display_path: &Path,
) -> Result<(), RetentionError> {
    Err(RetentionError::Safety(format!(
        "safe retention deletion requires Unix dirfd operations: {}",
        display_path.display()
    )))
}

fn inspect_closed_epoch_files(
    epoch_dir: &Path,
    source: &str,
) -> Result<Vec<EpochFileManifest>, RetentionError> {
    inspect_epoch_files(epoch_dir, source, false, None)
}

fn seal_closed_epoch_files(
    epoch_dir: &Path,
    source: &str,
    completed: Option<BTreeMap<PathBuf, FinishedRecordingFile>>,
) -> Result<Vec<EpochFileManifest>, RetentionError> {
    let files = inspect_epoch_files(epoch_dir, source, true, completed)?;
    sync_directory(epoch_dir)?;
    sync_directory(
        epoch_dir
            .parent()
            .ok_or_else(|| RetentionError::Safety("epoch directory has no parent".to_owned()))?,
    )?;
    Ok(files)
}

fn inspect_epoch_files(
    epoch_dir: &Path,
    source: &str,
    seal: bool,
    mut completed: Option<BTreeMap<PathBuf, FinishedRecordingFile>>,
) -> Result<Vec<EpochFileManifest>, RetentionError> {
    let directory_before =
        fs::symlink_metadata(epoch_dir).map_err(|error| path_error(epoch_dir, error))?;
    if directory_before.file_type().is_symlink() || !directory_before.is_dir() {
        return Err(RetentionError::Safety(format!(
            "epoch path is not a regular directory: {}",
            epoch_dir.display()
        )));
    }
    let mut raw = BTreeMap::<u64, EpochFileManifest>::new();
    let mut index = None;
    let mut journal = None;
    let mut sealed_witnesses = Vec::new();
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
        let name = entry.file_name().into_string().map_err(|_| {
            RetentionError::Safety("epoch file name was not valid UTF-8".to_owned())
        })?;
        let (kind, segment) = classify_epoch_file_name(&name, source)
            .ok_or_else(|| RetentionError::Safety(format!("unknown epoch file {name:?}")))?;
        let manifest = if let Some(completed) = &mut completed {
            let finished = completed.remove(&entry.path()).ok_or_else(|| {
                RetentionError::Safety(format!("epoch file has no writer completion: {name:?}"))
            })?;
            let (manifest, witness) = seal_finished_epoch_file(finished, name, kind, segment)?;
            sealed_witnesses.push((entry.path(), witness));
            manifest
        } else {
            inspect_epoch_file(&entry.path(), name, kind, segment, seal)?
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
    if completed.as_ref().is_some_and(|files| !files.is_empty()) {
        return Err(RetentionError::Safety(
            "completed epoch file is missing".to_owned(),
        ));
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
    let directory_after =
        fs::symlink_metadata(epoch_dir).map_err(|error| path_error(epoch_dir, error))?;
    if !same_file_identity(&directory_before, &directory_after)
        || (completed.is_some() && !same_recording_metadata(&directory_before, &directory_after))
    {
        return Err(RetentionError::Safety(format!(
            "epoch directory changed while it was inspected: {}",
            epoch_dir.display()
        )));
    }
    for (path, witness) in sealed_witnesses {
        let current = fs::symlink_metadata(&path).map_err(|error| path_error(&path, error))?;
        if !same_recording_file(&witness, &current) {
            return Err(RetentionError::Safety(format!(
                "completed epoch file changed while sealing: {}",
                path.display()
            )));
        }
    }
    Ok(files)
}

fn seal_finished_epoch_file(
    finished: FinishedRecordingFile,
    relative_path: String,
    kind: EpochFileKind,
    segment: Option<u64>,
) -> Result<(EpochFileManifest, fs::Metadata), RetentionError> {
    let path = &finished.path;
    let path_before = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    if !same_recording_file(&finished.metadata, &path_before) {
        return Err(RetentionError::Safety(format!(
            "epoch file changed after writer completion: {}",
            path.display()
        )));
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
    }
    let file = options
        .open(path)
        .map_err(|error| path_error(path, error))?;
    let opened = file.metadata().map_err(|error| path_error(path, error))?;
    if !same_recording_file(&finished.metadata, &opened) || opened.len() != finished.bytes {
        return Err(RetentionError::Safety(format!(
            "completed file changed while opening: {}",
            path.display()
        )));
    }
    set_immutable_shared_permissions(&file).map_err(|error| path_error(path, error))?;
    file.sync_all().map_err(|error| path_error(path, error))?;
    let after = file.metadata().map_err(|error| path_error(path, error))?;
    let path_after = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    // chmod changes ctime itself; data length/mtime must remain unchanged and the final path must
    // still identify this exact opened object, including its new ctime.
    if !same_file_identity(&opened, &after)
        || opened.len() != after.len()
        || opened.modified().ok() != after.modified().ok()
        || !same_recording_file(&after, &path_after)
    {
        return Err(RetentionError::Safety(format!(
            "completed file changed during seal: {}",
            path.display()
        )));
    }
    Ok((
        EpochFileManifest {
            kind,
            relative_path,
            segment,
            bytes: finished.bytes,
            sha256: finished.sha256,
        },
        after,
    ))
}

fn inspect_epoch_file(
    path: &Path,
    relative_path: String,
    kind: EpochFileKind,
    segment: Option<u64>,
    seal: bool,
) -> Result<EpochFileManifest, RetentionError> {
    let path_before = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    if path_before.file_type().is_symlink() || !path_before.is_file() {
        return Err(RetentionError::Safety(format!(
            "epoch contains a non-regular file: {}",
            path.display()
        )));
    }
    let mut options = OpenOptions::new();
    options.read(true).write(seal);
    let mut file = options
        .open(path)
        .map_err(|error| path_error(path, error))?;
    let opened = file.metadata().map_err(|error| path_error(path, error))?;
    if !same_file_identity(&path_before, &opened) {
        return Err(RetentionError::Safety(format!(
            "epoch file changed while it was opened: {}",
            path.display()
        )));
    }
    if seal {
        file.sync_all().map_err(|error| path_error(path, error))?;
        set_immutable_shared_permissions(&file).map_err(|error| path_error(path, error))?;
        file.sync_all().map_err(|error| path_error(path, error))?;
    }
    let (bytes, sha256) = hash_open_jsonl_file(&mut file, path)?;
    if bytes != opened.len() {
        return Err(RetentionError::Safety(format!(
            "epoch file size changed while it was hashed: {}",
            path.display()
        )));
    }
    let path_after = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    let opened_after = file.metadata().map_err(|error| path_error(path, error))?;
    if !same_file_identity(&path_before, &path_after)
        || !same_file_identity(&opened, &opened_after)
        || opened_after.len() != bytes
    {
        return Err(RetentionError::Safety(format!(
            "epoch file changed while it was sealed: {}",
            path.display()
        )));
    }
    Ok(EpochFileManifest {
        kind,
        relative_path,
        segment,
        bytes,
        sha256,
    })
}

fn hash_open_jsonl_file(file: &mut File, path: &Path) -> Result<(u64, String), RetentionError> {
    let length = file
        .metadata()
        .map_err(|error| path_error(path, error))?
        .len();
    if length > 0 {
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
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|error| path_error(path, error))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    let mut bytes = 0_u64;
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| path_error(path, error))?;
        if read == 0 {
            break;
        }
        bytes = bytes
            .checked_add(u64::try_from(read).unwrap_or(u64::MAX))
            .ok_or_else(|| RetentionError::Safety("epoch file byte count overflowed".to_owned()))?;
        hasher.update(&buffer[..read]);
    }
    if bytes != length {
        return Err(RetentionError::Safety(format!(
            "epoch file size changed while it was hashed: {}",
            path.display()
        )));
    }
    Ok((bytes, hex::encode(hasher.finalize())))
}

#[cfg(unix)]
fn same_file_identity(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    use std::os::unix::fs::MetadataExt;

    left.dev() == right.dev() && left.ino() == right.ino()
}

#[cfg(not(unix))]
fn same_file_identity(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    left.len() == right.len()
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

fn reject_active_producer(manifests: &Path) -> Result<(), RetentionError> {
    for entry in fs::read_dir(manifests).map_err(|error| path_error(manifests, error))? {
        let entry = entry.map_err(|error| path_error(manifests, error))?;
        let name = entry
            .file_name()
            .into_string()
            .map_err(|_| RetentionError::Safety("manifest name was not valid UTF-8".to_owned()))?;
        let Some((epoch, ManifestKind::Started)) = parse_manifest_name(&name) else {
            continue;
        };
        if start_manifest_lease_is_active(&entry.path())? {
            return Err(RetentionError::Safety(format!(
                "recording epoch {epoch} is already active for this source"
            )));
        }
    }
    Ok(())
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
    let _ = write_immutable_json_file(path, value, false)?;
    Ok(())
}

fn write_immutable_json_with_lease<T: Serialize>(
    path: &Path,
    value: &T,
) -> Result<File, RetentionError> {
    write_immutable_json_file(path, value, true)
}

fn write_immutable_json_file<T: Serialize>(
    path: &Path,
    value: &T,
    lease: bool,
) -> Result<File, RetentionError> {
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
    let write_result = file
        .write_all(&encoded)
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| set_immutable_shared_permissions(&file))
        .and_then(|()| file.sync_all());
    if let Err(error) = write_result {
        drop(file);
        let _ = fs::remove_file(&temporary);
        return Err(path_error(&temporary, error));
    }
    if lease {
        if let Err(error) = lock_file_exclusive(&file) {
            drop(file);
            let _ = fs::remove_file(&temporary);
            return Err(path_error(&temporary, error));
        }
    }
    if let Err(error) = fs::hard_link(&temporary, path) {
        let _ = fs::remove_file(&temporary);
        return Err(path_error(path, error));
    }
    fs::remove_file(&temporary).map_err(|error| path_error(&temporary, error))?;
    sync_directory(parent)?;
    Ok(file)
}

#[cfg(unix)]
fn lock_file_exclusive(file: &File) -> io::Result<()> {
    file.lock()
}

#[cfg(unix)]
fn try_lock_file_exclusive(file: &File) -> io::Result<bool> {
    match file.try_lock() {
        Ok(()) => Ok(true),
        Err(fs::TryLockError::WouldBlock) => Ok(false),
        Err(fs::TryLockError::Error(error)) => Err(error),
    }
}

#[cfg(not(unix))]
fn try_lock_file_exclusive(_file: &File) -> io::Result<bool> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "recording retention locks require Unix file locks",
    ))
}

#[cfg(not(unix))]
fn lock_file_exclusive(_file: &File) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "recording epoch leases require Unix file locks",
    ))
}

#[cfg(unix)]
fn try_lock_file_shared(file: &File) -> io::Result<bool> {
    match file.try_lock_shared() {
        Ok(()) => Ok(true),
        Err(fs::TryLockError::WouldBlock) => Ok(false),
        Err(fs::TryLockError::Error(error)) => Err(error),
    }
}

#[cfg(not(unix))]
fn try_lock_file_shared(_file: &File) -> io::Result<bool> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "recording epoch leases require Unix file locks",
    ))
}

#[cfg(unix)]
fn unlock_file(file: &File) -> io::Result<()> {
    file.unlock()
}

#[cfg(not(unix))]
fn unlock_file(_file: &File) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "recording epoch leases require Unix file locks",
    ))
}

fn lock_retention_source(source_root: &Path) -> Result<File, RetentionError> {
    let directory = File::open(source_root).map_err(|error| path_error(source_root, error))?;
    match try_lock_file_exclusive(&directory).map_err(|error| path_error(source_root, error))? {
        true => Ok(directory),
        false => Err(RetentionError::Safety(format!(
            "another retention worker is active for {}",
            source_root.display()
        ))),
    }
}

fn start_manifest_lease_is_active(path: &Path) -> Result<bool, RetentionError> {
    let path_metadata = fs::symlink_metadata(path).map_err(|error| path_error(path, error))?;
    if path_metadata.file_type().is_symlink() || !path_metadata.is_file() {
        return Err(RetentionError::Safety(format!(
            "recording epoch lease is not a regular file: {}",
            path.display()
        )));
    }
    let file = File::open(path).map_err(|error| path_error(path, error))?;
    let opened = file.metadata().map_err(|error| path_error(path, error))?;
    if !same_file_identity(&path_metadata, &opened) {
        return Err(RetentionError::Safety(format!(
            "recording epoch lease changed while opening: {}",
            path.display()
        )));
    }
    match try_lock_file_shared(&file).map_err(|error| path_error(path, error))? {
        true => {
            unlock_file(&file).map_err(|error| path_error(path, error))?;
            Ok(false)
        }
        false => Ok(true),
    }
}

#[cfg(unix)]
fn set_immutable_shared_permissions(file: &File) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    file.set_permissions(fs::Permissions::from_mode(0o440))
}

#[cfg(not(unix))]
fn set_immutable_shared_permissions(_file: &File) -> io::Result<()> {
    Ok(())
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
            min_closed_age: Duration::ZERO,
            watermarks: DiskWatermarks::default(),
            mode,
        }
    }

    fn capacity(used_percent: u64) -> FilesystemCapacity {
        FilesystemCapacity {
            total_bytes: 1000,
            used_bytes: used_percent * 10,
            available_bytes: 1000 - used_percent * 10,
        }
    }

    fn pressure_config(root: &Path, mode: RetentionMode) -> RetentionConfig {
        RetentionConfig {
            max_age: Duration::from_secs(u64::MAX),
            max_bytes: u64::MAX,
            ..config(root, mode)
        }
    }

    fn closed_epoch(root: &Path, run: &str) -> RecordingEpoch {
        let epoch = RecordingEpoch::begin(root, "crypto-hourly", run).unwrap();
        write_epoch_files(&epoch, 1);
        epoch.close().unwrap();
        epoch
    }

    async fn write_completed_epoch(
        epoch: &RecordingEpoch,
    ) -> (RecordingWriterReport, RecordingWriterReport) {
        use crate::{
            AsyncJsonlRecorder, RecordingHook, ReferenceBookState, ReferenceDisposition,
            ReferenceJournalHandle, ReferenceJournalRecord, ReferenceMutationSource,
        };
        use pm_core::types::recording::{RecordingKind, RecordingLine};
        let (mut recorder, raw_writer) = AsyncJsonlRecorder::create_epoch(
            epoch.recording_path(),
            64,
            100,
            &epoch.started.run_id,
        )
        .await
        .unwrap();
        let (journal, journal_writer) = ReferenceJournalHandle::create_epoch(
            epoch.reference_journal_path(),
            64,
            recorder.status(),
        )
        .await
        .unwrap();
        let state = ReferenceBookState::capture(&pm_orderbook::OrderBook::default());
        for sequence in 1..=8 {
            recorder
                .try_record(RecordingLine::new(
                    sequence,
                    RecordingKind::WsEvent,
                    serde_json::json!({"sequence":sequence, "payload":"x".repeat(128)}),
                ))
                .unwrap();
            journal
                .try_record(ReferenceJournalRecord {
                    replay_actions: None,
                    bootstrap_origin: None,
                    mutation_started_at_ms: None,
                    schema_version: 1,
                    run_id: epoch.started.run_id.clone(),
                    causal_seq: sequence,
                    asset_id: "asset".into(),
                    condition_id: "market".into(),
                    source: ReferenceMutationSource::WsContinuityBarrier,
                    disposition: ReferenceDisposition::Barrier,
                    connection_generation: Some(1),
                    context: None,
                    before: state.clone(),
                    after: state.clone(),
                    barrier_reason: Some("test".into()),
                })
                .unwrap();
        }
        journal.shutdown().await.unwrap();
        let journal = journal_writer.await.unwrap().unwrap();
        drop(recorder);
        (raw_writer.await.unwrap().unwrap(), journal)
    }

    #[tokio::test]
    async fn writer_digests_match_independent_multisegment_index_and_journal_hashes() {
        let root = TestRoot::new("writer-digests");
        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "new-run").unwrap();
        let (raw, journal) = write_completed_epoch(&epoch).await;
        let closed = epoch.close_with_writer_reports(raw, journal).unwrap();
        assert_eq!(closed.schema_version, 1);
        assert_eq!(closed.files.len(), 10);
        let mut total = 0;
        for file in &closed.files {
            let bytes = fs::read(epoch.epoch_dir.join(&file.relative_path)).unwrap();
            assert_eq!(file.sha256, hex::encode(Sha256::digest(&bytes)));
            assert_eq!(file.bytes, bytes.len() as u64);
            total += file.bytes;
        }
        assert_eq!(closed.total_bytes, total);
        assert_eq!(
            epoch.close().unwrap(),
            closed,
            "independent full-read seal agrees"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn writer_completion_rejects_mutation_replacement_and_inventory_changes() {
        use std::os::unix::fs::symlink;
        for alteration in [
            "same-size",
            "replace",
            "extra",
            "extra-segment",
            "missing",
            "gap",
            "symlink",
            "directory",
        ] {
            let root = TestRoot::new(alteration);
            let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "new-run").unwrap();
            let (raw, journal) = write_completed_epoch(&epoch).await;
            let path = epoch.recording_path();
            match alteration {
                "same-size" => {
                    let old = fs::metadata(&path).unwrap();
                    let file = OpenOptions::new().write(true).open(&path).unwrap();
                    (&file).write_all(b"[").unwrap();
                    file.sync_all().unwrap();
                    // Even restoring mtime cannot restore the kernel ctime witness.
                    file.set_times(fs::FileTimes::new().set_modified(old.modified().unwrap()))
                        .unwrap();
                }
                "replace" => {
                    let bytes = fs::read(&path).unwrap();
                    fs::rename(&path, root.path().join("original")).unwrap();
                    fs::write(&path, bytes).unwrap();
                }
                "extra" => fs::write(epoch.epoch_dir.join("unknown.jsonl"), b"{}\n").unwrap(),
                "extra-segment" => {
                    fs::write(epoch.epoch_dir.join("crypto-hourly.jsonl.000008"), b"{}\n").unwrap()
                }
                "missing" => fs::remove_file(epoch.reference_journal_path()).unwrap(),
                "gap" => {
                    fs::remove_file(path.with_file_name("crypto-hourly.jsonl.000003")).unwrap()
                }
                "symlink" => {
                    fs::rename(&path, root.path().join("original")).unwrap();
                    symlink(root.path().join("original"), &path).unwrap();
                }
                "directory" => {
                    fs::rename(&epoch.epoch_dir, root.path().join("original-directory")).unwrap();
                    fs::create_dir(&epoch.epoch_dir).unwrap();
                }
                _ => unreachable!(),
            }
            assert!(
                epoch.close_with_writer_reports(raw, journal).is_err(),
                "{alteration}"
            );
            assert!(!epoch
                .source_root
                .join("manifests")
                .join(close_manifest_name(epoch.started.epoch))
                .exists());
        }
    }

    #[tokio::test]
    async fn legacy_reopen_hashes_complete_prefix_and_new_files_require_exclusive_creation() {
        use crate::{AsyncJsonlRecorder, RecordingHook, ReferenceJournalHandle};
        use pm_core::types::recording::{RecordingKind, RecordingLine};
        let root = TestRoot::new("legacy-prefix");
        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "new-run").unwrap();
        write_epoch_files(&epoch, 2);
        assert!(
            AsyncJsonlRecorder::create_epoch(epoch.recording_path(), 8, 4096, "new-run")
                .await
                .is_err()
        );
        let (mut raw, writer) = AsyncJsonlRecorder::create_rotating_with_run_id(
            epoch.recording_path(),
            8,
            4096,
            "new-run",
        )
        .await
        .unwrap();
        assert!(ReferenceJournalHandle::create_epoch(
            epoch.reference_journal_path(),
            8,
            raw.status()
        )
        .await
        .is_err());
        let (journal, journal_writer) =
            ReferenceJournalHandle::create(epoch.reference_journal_path(), 8, raw.status())
                .await
                .unwrap();
        raw.try_record(RecordingLine::new(
            1,
            RecordingKind::WsEvent,
            serde_json::json!({"suffix":true}),
        ))
        .unwrap();
        journal.shutdown().await.unwrap();
        let journal = journal_writer.await.unwrap().unwrap();
        drop(raw);
        let raw = writer.await.unwrap().unwrap();
        assert!(raw.files.is_none());
        assert!(journal.files.is_none());
        let closed = epoch.close_with_writer_reports(raw, journal).unwrap();
        for file in &closed.files {
            let bytes = fs::read(epoch.epoch_dir.join(&file.relative_path)).unwrap();
            assert_eq!(file.sha256, hex::encode(Sha256::digest(&bytes)));
        }
        assert!(fs::read_to_string(
            epoch
                .recording_path()
                .with_file_name("crypto-hourly.jsonl.000001")
        )
        .unwrap()
        .starts_with("{\"segment\":1}\n"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn writer_write_flush_and_sync_failures_never_produce_completion_or_close() {
        use std::os::fd::OwnedFd;
        use std::os::unix::net::UnixStream;
        for stage in ["write", "flush", "sync"] {
            let root = TestRoot::new(stage);
            let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "new-run").unwrap();
            let mut file = RecordingFileWriter::open(&epoch.recording_path(), true)
                .await
                .unwrap();
            let mut report = RecordingWriterReport::default();
            if stage == "sync" {
                let (socket, _peer) = UnixStream::pair().unwrap();
                let fd: OwnedFd = socket.into();
                file.file = tokio::fs::File::from_std(File::from(fd));
                assert!(file.finish(&mut report).await.is_err());
            } else {
                // Real OS write failure: the asynchronous File owns a read-only descriptor.
                file.file = tokio::fs::File::from_std(File::open(epoch.recording_path()).unwrap());
                if stage == "write" {
                    assert!(file.write_jsonl(b"{}").await.is_err());
                } else {
                    // tokio queues this write; finish.flush must surface the deferred EBADF.
                    file.file.write_all(b"{}\n").await.unwrap();
                    assert!(file.finish(&mut report).await.is_err());
                }
            }
            assert!(report.files.is_none());
            assert!(!epoch
                .source_root
                .join("manifests")
                .join(close_manifest_name(epoch.started.epoch))
                .exists());
        }
    }

    #[test]
    fn pressure_cleanup_uses_real_samples_and_stops_at_low_watermark() {
        for initial in [75, 95] {
            let root = TestRoot::new("pressure-stop");
            let epochs = ["one", "two", "three"].map(|run| closed_epoch(root.path(), run));
            let mut readings = [initial, initial, 72, 72, 70, 70].into_iter();
            let mut calls = 0;
            let report = run_retention_with_capacity_reader(
                &pressure_config(root.path(), RetentionMode::Apply),
                || {
                    if calls == 2 {
                        assert!(!epochs[0].epoch_dir.exists());
                        assert!(epochs[1].epoch_dir.exists());
                    }
                    calls += 1;
                    Ok(capacity(readings.next().unwrap()))
                },
            )
            .unwrap();
            assert_eq!(calls, 6);
            assert_eq!(report.deleted_epochs, 2);
            assert_eq!(report.filesystem_used_percent_before, initial as u8);
            assert_eq!(report.filesystem_used_percent, 70);
            assert_eq!(report.filesystem_used_bytes, 700);
            assert_eq!(report.filesystem_available_bytes, 300);
            assert!(report.disk_pressure_triggered);
            assert!(report.disk_pressure_target_reached);
            assert!(!report.disk_pressure_no_progress);
            assert!(report.recording_storage_complete);
            assert!(!report.hard_threshold_breached);
            assert_eq!(report.eligible_closed_epochs_remaining, 1);
            assert!(epochs[2].epoch_dir.exists());
            let intent: DeleteIntentManifest = read_json(
                &epochs[0]
                    .source_root
                    .join("manifests")
                    .join(intent_manifest_name(1)),
            )
            .unwrap();
            assert_eq!(intent.reason, "disk_pressure");
        }
    }

    #[test]
    fn pressure_recheck_skips_deletion_when_other_cleanup_already_reached_target() {
        let root = TestRoot::new("pressure-recheck");
        let epoch = closed_epoch(root.path(), "one");
        let mut readings = [75, 65, 65].into_iter();
        let report = run_retention_with_capacity_reader(
            &pressure_config(root.path(), RetentionMode::Apply),
            || Ok(capacity(readings.next().unwrap())),
        )
        .unwrap();
        assert_eq!(report.planned_epochs, 0);
        assert_eq!(report.deleted_epochs, 0);
        assert_eq!(report.filesystem_used_percent, 65);
        assert!(report.disk_pressure_target_reached);
        assert!(epoch.epoch_dir.exists());
        assert!(!epoch
            .source_root
            .join("manifests")
            .join(intent_manifest_name(1))
            .exists());
    }

    #[test]
    fn pressure_recheck_failure_leaves_the_epoch_without_a_delete_intent() {
        let root = TestRoot::new("pressure-recheck-error");
        let epoch = closed_epoch(root.path(), "one");
        let mut calls = 0;
        let error = run_retention_with_capacity_reader(
            &pressure_config(root.path(), RetentionMode::Apply),
            || {
                calls += 1;
                if calls == 1 {
                    Ok(capacity(75))
                } else {
                    Err(RetentionError::Io("df recheck failed".to_owned()))
                }
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("df recheck failed"));
        assert!(epoch.epoch_dir.exists());
        assert!(!epoch
            .source_root
            .join("manifests")
            .join(intent_manifest_name(1))
            .exists());
    }

    #[test]
    fn pressure_below_high_does_not_delete_and_dry_run_never_fakes_free_space() {
        let root = TestRoot::new("pressure-dry");
        let first = closed_epoch(root.path(), "one");
        let second = closed_epoch(root.path(), "two");
        let cfg = pressure_config(root.path(), RetentionMode::Apply);
        let report = run_retention_with_capacity(&cfg, capacity(74)).unwrap();
        assert_eq!(report.deleted_epochs, 0);
        assert!(!report.disk_pressure_triggered);

        let bytes = first.close().unwrap().total_bytes;
        let capacity = FilesystemCapacity {
            total_bytes: bytes * 20,
            used_bytes: bytes * 15,
            available_bytes: bytes * 5,
        };
        let report = run_retention_with_capacity(
            &pressure_config(root.path(), RetentionMode::DryRun),
            capacity,
        )
        .unwrap();
        assert_eq!(report.planned_epochs, 1);
        assert_eq!(report.deleted_epochs, 0);
        assert_eq!(report.filesystem_used_percent, 75);
        assert_eq!(report.filesystem_available_bytes, capacity.available_bytes);
        assert!(!report.disk_pressure_target_reached);
        assert!(first.epoch_dir.exists() && second.epoch_dir.exists());
    }

    #[test]
    fn unchanged_space_stops_pressure_cleanup_without_deleting_the_next_epoch() {
        let root = TestRoot::new("pressure-no-progress");
        let first = closed_epoch(root.path(), "one");
        let second = closed_epoch(root.path(), "two");
        let report = run_retention_with_capacity(
            &pressure_config(root.path(), RetentionMode::Apply),
            capacity(80),
        )
        .unwrap();
        assert_eq!(report.deleted_epochs, 1);
        assert_eq!(report.filesystem_used_percent, 80);
        assert!(report.disk_pressure_no_progress);
        assert!(!report.disk_pressure_target_reached);
        assert!(!report.recording_storage_complete);
        assert_eq!(report.eligible_closed_epochs_remaining, 1);
        assert!(!first.epoch_dir.exists() && second.epoch_dir.exists());
    }

    #[test]
    fn minimum_closed_age_protects_every_new_deletion_reason() {
        for reason in ["age", "bytes", "pressure"] {
            let root = TestRoot::new(reason);
            let recent = closed_epoch(root.path(), "recent");
            let mut cfg = pressure_config(root.path(), RetentionMode::Apply);
            cfg.min_closed_age = Duration::from_secs(86_400);
            let used = match reason {
                "age" => {
                    cfg.max_age = Duration::from_nanos(1);
                    20
                }
                "bytes" => {
                    cfg.max_bytes = 1;
                    20
                }
                "pressure" => 75,
                _ => unreachable!(),
            };
            let report = run_retention_with_capacity(&cfg, capacity(used)).unwrap();
            assert_eq!(report.deleted_epochs, 0, "{reason}");
            assert_eq!(report.planned_epochs, 0, "{reason}");
            assert_eq!(report.protected_recent_epochs, 1);
            assert_eq!(report.eligible_closed_epochs_remaining, 0);
            assert!(recent.epoch_dir.exists());
            if reason == "pressure" {
                assert!(!report.disk_pressure_target_reached);
                assert!(!report.recording_storage_complete);
            }
        }
    }

    #[test]
    fn pressure_with_only_protected_files_reports_unmet_target() {
        let root = TestRoot::new("protected-pressure");
        let incomplete = RecordingEpoch::begin(root.path(), "crypto-hourly", "incomplete").unwrap();
        write_epoch_files(&incomplete, 1);
        drop(incomplete);
        let active = RecordingEpoch::begin(root.path(), "crypto-hourly", "active").unwrap();
        write_epoch_files(&active, 1);
        let legacy = root.path().join("crypto-hourly.jsonl");
        fs::write(&legacy, b"{}\n").unwrap();
        let report = run_retention_with_capacity(
            &pressure_config(root.path(), RetentionMode::Apply),
            capacity(95),
        )
        .unwrap();
        assert_eq!(report.deleted_epochs, 0);
        assert_eq!(report.protected_active_epochs, 1);
        assert_eq!(report.protected_incomplete_epochs, 1);
        assert_eq!(report.protected_legacy_files, 1);
        assert!(report.hard_threshold_breached);
        assert!(!report.disk_pressure_target_reached);
        assert_eq!(report.eligible_closed_epochs_remaining, 0);
        assert!(active.recording_path().exists() && legacy.exists());
    }

    #[test]
    fn capacity_failure_after_deletion_does_not_continue_with_estimated_free_space() {
        let root = TestRoot::new("capacity-error");
        let first = closed_epoch(root.path(), "one");
        let second = closed_epoch(root.path(), "two");
        let mut calls = 0;
        let error = run_retention_with_capacity_reader(
            &pressure_config(root.path(), RetentionMode::Apply),
            || {
                calls += 1;
                if calls <= 2 {
                    Ok(capacity(90))
                } else {
                    Err(RetentionError::Io("df failed".to_owned()))
                }
            },
        )
        .unwrap_err();
        assert!(error.to_string().contains("df failed"));
        assert!(!first.epoch_dir.exists() && second.epoch_dir.exists());
    }

    #[cfg(unix)]
    #[test]
    fn one_epoch_is_reclaimed_before_the_next_full_digest_pass() {
        use std::os::unix::fs::PermissionsExt;
        let root = TestRoot::new("incremental-digest");
        let first = closed_epoch(root.path(), "one");
        let second = closed_epoch(root.path(), "two");
        let path = second.recording_path();
        let mut bytes = fs::read(&path).unwrap();
        *bytes.iter_mut().find(|byte| **byte == b'0').unwrap() = b'1';
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        fs::write(&path, bytes).unwrap();
        let error =
            run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
                .unwrap_err();
        assert!(error.to_string().contains("changed after close"));
        assert!(!first.epoch_dir.exists());
        assert!(second.epoch_dir.exists());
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
        let first_epoch_dir = first.epoch_dir.clone();
        fs::remove_dir(&first.epoch_dir).unwrap();
        fs::write(
            first.source_root.join("manifests/.manifest.tmp-123-456"),
            b"partial",
        )
        .unwrap();
        drop(first);

        let second = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap();
        assert_eq!(second.started.epoch, 2);
        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap();
        assert_eq!(report.protected_incomplete_epochs, 1);
        assert_eq!(report.protected_active_epochs, 1);
        assert!(!first_epoch_dir.exists());
        assert!(!report.recording_storage_complete);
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

        drop(second);
        let third = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-c").unwrap();
        assert_eq!(third.started.epoch, 3);
    }

    #[cfg(unix)]
    #[test]
    fn lifecycle_manifests_are_group_readable_across_dynamic_user_runs() {
        use std::os::unix::fs::PermissionsExt;

        let root = TestRoot::new("manifest-permissions");
        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&epoch, 1);
        epoch.close().unwrap();
        run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
            .unwrap();

        let source_root = root.path().join(LAYOUT_DIRECTORY).join("crypto-hourly");
        let mut manifests = vec![root.path().join(ROOT_MARKER)];
        manifests.extend(
            fs::read_dir(source_root.join("manifests"))
                .unwrap()
                .map(|entry| entry.unwrap().path()),
        );
        for path in manifests {
            let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o440, "{} mode was {mode:o}", path.display());
        }
    }

    #[cfg(unix)]
    #[test]
    fn same_size_closed_epoch_mutation_fails_closed() {
        use std::os::unix::fs::PermissionsExt;

        let root = TestRoot::new("same-size-mutation");
        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&epoch, 1);
        epoch.close().unwrap();
        let path = epoch.recording_path();
        let mut bytes = fs::read(&path).unwrap();
        let digit = bytes.iter_mut().find(|byte| **byte == b'0').unwrap();
        *digit = b'1';
        fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        fs::write(&path, bytes).unwrap();

        let error =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap_err();
        assert!(error.to_string().contains("changed after close"));
    }

    #[test]
    fn status_target_inside_evidence_root_is_rejected_without_overwrite() {
        let root = TestRoot::new("status-inside-root");
        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&epoch, 1);
        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap();
        let marker = root.path().join(ROOT_MARKER);
        let before = fs::read(&marker).unwrap();
        let error = write_status_file(&marker, &report).unwrap_err();
        assert!(error.to_string().contains("outside the recording root"));
        assert_eq!(fs::read(marker).unwrap(), before);
    }

    #[test]
    fn interrupted_delete_intent_is_resumed_idempotently() {
        for reason in ["max_bytes", "disk_pressure"] {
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
                reason: reason.to_owned(),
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

            let mut cfg = config(root.path(), RetentionMode::Apply);
            cfg.min_closed_age = Duration::from_secs(86_400);
            let report = run_retention_with_capacity(&cfg, capacity(20)).unwrap();
            assert_eq!(report.resumed_delete_intents, 1);
            assert_eq!(report.deleted_epochs, 1);
            assert!(!trash_dir.exists());

            let again = run_retention_with_capacity(
                &config(root.path(), RetentionMode::Apply),
                capacity(20),
            )
            .unwrap();
            assert_eq!(again.deleted_epochs, 0);
        }
    }

    #[test]
    fn missing_live_and_trash_after_delete_intent_fails_closed() {
        let root = TestRoot::new("missing-after-intent");
        let epoch = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&epoch, 1);
        let closed = epoch.close().unwrap();
        let source_root = root.path().join(LAYOUT_DIRECTORY).join("crypto-hourly");
        let intent = DeleteIntentManifest {
            schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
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
        write_immutable_json(
            &source_root.join("manifests").join(intent_manifest_name(1)),
            &intent,
        )
        .unwrap();
        fs::remove_dir_all(&epoch.epoch_dir).unwrap();

        let error =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap_err();
        assert!(error.to_string().contains("without a durable tombstone"));
    }

    #[test]
    fn source_lock_rejects_parallel_retention_worker() {
        let root = TestRoot::new("parallel-retention");
        let active = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&active, 1);
        let source_root = root.path().join(LAYOUT_DIRECTORY).join("crypto-hourly");
        let lock = File::open(&source_root).unwrap();
        lock.lock().unwrap();

        let mut sampled = false;
        let error =
            run_retention_with_capacity_reader(&config(root.path(), RetentionMode::DryRun), || {
                sampled = true;
                Ok(capacity(20))
            })
            .unwrap_err();
        assert!(error.to_string().contains("another retention worker"));
        assert!(
            !sampled,
            "the capacity sample must be taken under the source lock"
        );
    }

    #[test]
    fn incomplete_epoch_is_protected_without_leaking_later_closed_epochs() {
        let root = TestRoot::new("incomplete");
        let incomplete = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&incomplete, 1);
        let incomplete_epoch_dir = incomplete.epoch_dir.clone();
        drop(incomplete);
        let closed = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap();
        write_epoch_files(&closed, 1);
        closed.close().unwrap();

        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::Apply), capacity(20))
                .unwrap();
        assert_eq!(report.planned_epochs, 1);
        assert_eq!(report.deleted_epochs, 1);
        assert_eq!(report.protected_incomplete_epochs, 1);
        assert!(!report.recording_storage_complete);
        assert!(incomplete_epoch_dir.exists());
        assert!(!closed.epoch_dir.exists());
    }

    #[test]
    fn crashed_newest_epoch_is_incomplete_and_blocks_complete_status() {
        let root = TestRoot::new("crashed-newest");
        let crashed = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&crashed, 1);
        drop(crashed);

        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap();
        assert_eq!(report.protected_active_epochs, 0);
        assert_eq!(report.protected_incomplete_epochs, 1);
        assert!(!report.recording_storage_complete);
    }

    #[test]
    fn active_epoch_lease_allows_complete_status_and_rejects_second_producer() {
        let root = TestRoot::new("active-lease");
        let active = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-a").unwrap();
        write_epoch_files(&active, 1);

        let error = RecordingEpoch::begin(root.path(), "crypto-hourly", "run-b").unwrap_err();
        assert!(error.to_string().contains("already active"));
        let report =
            run_retention_with_capacity(&config(root.path(), RetentionMode::DryRun), capacity(20))
                .unwrap();
        assert_eq!(report.protected_active_epochs, 1);
        assert_eq!(report.protected_incomplete_epochs, 0);
        assert!(report.recording_storage_complete);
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
            (75, DiskWatermarkState::High),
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
                matches!(
                    expected,
                    DiskWatermarkState::Normal | DiskWatermarkState::Low
                )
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
        assert_eq!(parsed.used_bytes, 256_000);
        assert_eq!(parsed.available_bytes, 768_000);
    }

    #[test]
    fn df_usage_excludes_reserved_blocks_and_never_overflows() {
        let parsed = parse_df_capacity(
            "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/x 1000 700 250 74% /data\n",
        ).unwrap();
        assert_eq!(used_percent(parsed).unwrap(), 74);
        assert_eq!(
            used_percent(FilesystemCapacity {
                total_bytes: u64::MAX,
                used_bytes: u64::MAX - 1,
                available_bytes: 1,
            })
            .unwrap(),
            100
        );
        for capacity in [
            FilesystemCapacity {
                total_bytes: 0,
                used_bytes: 0,
                available_bytes: 0,
            },
            FilesystemCapacity {
                total_bytes: 100,
                used_bytes: 0,
                available_bytes: 0,
            },
            FilesystemCapacity {
                total_bytes: 100,
                used_bytes: 60,
                available_bytes: 50,
            },
        ] {
            assert!(used_percent(capacity).is_err());
        }
        assert!(parse_df_capacity("/dev/x 18446744073709551615 1 1 50% /data").is_err());
    }
}
