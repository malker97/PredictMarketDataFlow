//! Offline, paper-trade-only analysis of atomic binary-market best asks.
//!
//! The primary observation is deliberately narrow: one WebSocket `price_change` event must carry
//! exactly two outcome assets and a `best_ask` for both. That proves an exchange-declared atomic
//! pair without asynchronously joining two books. Legacy JSONL v1 does not contain connection or
//! live apply/resync dispositions, so episodes spanning those observations are labelled as raw
//! continuity evidence rather than as proof that the live mirror remained synchronized.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::error::Error;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

use pm_core::types::events::{MarketEvent, MarketEventFrame, PriceChangeEvent, Side};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::Price;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

type AnyError = Box<dyn Error>;

const DEFAULT_MAX_GAP_US: u64 = 5_000_000;
const OUTPUT_SCHEMA_VERSION: u8 = 1;

fn main() -> Result<(), AnyError> {
    let cli = Cli::parse(env::args().skip(1))?;
    let catalog = cli
        .catalog
        .as_deref()
        .map(read_catalog)
        .transpose()?
        .unwrap_or_default();
    let specs = build_input_groups(&cli)?;
    let mut prepared = prepare_groups(specs)?;
    let mut analysis = Analysis::new(cli.host.clone(), catalog, cli.max_gap_us);
    let mut limiter = RateLimiter::new(cli.max_bytes_per_second);
    let mut file_results = Vec::new();

    for group in &mut prepared {
        analysis.begin_group(&group.label, group.evidence_tier);
        for input in &mut group.files {
            let result = scan_file(input, &mut analysis, &mut limiter)?;
            file_results.push(result);
        }
        analysis.end_group("input_group_end");
    }
    analysis.finish();
    write_outputs(&cli.output_dir, &analysis, &prepared, &file_results)?;
    analysis.print_summary();
    Ok(())
}

#[derive(Debug)]
struct Cli {
    host: String,
    output_dir: PathBuf,
    max_gap_us: u64,
    max_bytes_per_second: u64,
    catalog: Option<PathBuf>,
    inputs: Vec<InputArgument>,
}

#[derive(Debug)]
enum InputArgument {
    Recording(PathBuf),
    InputList(PathBuf),
    EpochManifest(PathBuf),
}

impl Cli {
    fn parse(arguments: impl Iterator<Item = String>) -> Result<Self, AnyError> {
        let mut host = None;
        let mut output_dir = None;
        let mut max_gap_us = DEFAULT_MAX_GAP_US;
        let mut max_bytes_per_second = 0;
        let mut catalog = None;
        let mut inputs = Vec::new();
        let mut arguments = arguments;
        while let Some(argument) = arguments.next() {
            let value = |arguments: &mut dyn Iterator<Item = String>, name: &str| {
                arguments.next().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("{name} requires a value"),
                    )
                })
            };
            match argument.as_str() {
                "--host" => host = Some(value(&mut arguments, "--host")?),
                "--output-dir" => {
                    output_dir = Some(PathBuf::from(value(&mut arguments, "--output-dir")?));
                }
                "--max-gap-us" => {
                    max_gap_us = value(&mut arguments, "--max-gap-us")?.parse()?;
                }
                "--max-bytes-per-second" => {
                    max_bytes_per_second =
                        value(&mut arguments, "--max-bytes-per-second")?.parse()?;
                }
                "--catalog" => {
                    if catalog
                        .replace(PathBuf::from(value(&mut arguments, "--catalog")?))
                        .is_some()
                    {
                        return Err(invalid_input("--catalog may be specified only once"));
                    }
                }
                "--recording" => inputs.push(InputArgument::Recording(PathBuf::from(value(
                    &mut arguments,
                    "--recording",
                )?))),
                "--input-list" => inputs.push(InputArgument::InputList(PathBuf::from(value(
                    &mut arguments,
                    "--input-list",
                )?))),
                "--epoch-manifest" => inputs.push(InputArgument::EpochManifest(PathBuf::from(
                    value(&mut arguments, "--epoch-manifest")?,
                ))),
                "--help" | "-h" => {
                    println!("{}", usage());
                    std::process::exit(0);
                }
                _ => return Err(invalid_input(format!("unknown argument {argument:?}"))),
            }
        }
        let host = host.ok_or_else(|| invalid_input("--host is required"))?;
        let output_dir = output_dir.ok_or_else(|| invalid_input("--output-dir is required"))?;
        if host.trim().is_empty() || host.chars().any(char::is_whitespace) {
            return Err(invalid_input("--host must be one non-empty token"));
        }
        if max_gap_us == 0 {
            return Err(invalid_input("--max-gap-us must be greater than zero"));
        }
        if inputs.is_empty() {
            return Err(invalid_input("at least one recording input is required"));
        }
        Ok(Self {
            host,
            output_dir,
            max_gap_us,
            max_bytes_per_second,
            catalog,
            inputs,
        })
    }
}

fn usage() -> &'static str {
    "analyze_binary_ask_efficiency \\
  --host LABEL --output-dir DIR [--max-gap-us N] [--max-bytes-per-second N] \\
  [--catalog REDIS_CATALOG.json] \\
  (--recording FILE | --input-list FILE | --epoch-manifest CLOSED.json)..."
}

fn invalid_input(message: impl Into<String>) -> AnyError {
    io::Error::new(io::ErrorKind::InvalidInput, message.into()).into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum EvidenceTier {
    AtomicRawContinuityUnproven,
    AtomicRawManagedClosed,
}

#[derive(Debug)]
struct InputGroupSpec {
    label: String,
    evidence_tier: EvidenceTier,
    files: Vec<InputFileSpec>,
}

#[derive(Debug)]
struct InputFileSpec {
    path: PathBuf,
    expected_bytes: Option<u64>,
    expected_sha256: Option<String>,
    segment: Option<u64>,
}

#[derive(Debug)]
struct PreparedGroup {
    label: String,
    evidence_tier: EvidenceTier,
    files: Vec<PreparedFile>,
}

#[derive(Debug)]
struct PreparedFile {
    file_id: u64,
    path: PathBuf,
    file: File,
    before: FileIdentity,
    expected_sha256: Option<String>,
    segment: Option<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
    bytes: u64,
    modified_seconds: i64,
    modified_nanoseconds: i64,
}

impl FileIdentity {
    fn from_metadata(metadata: &fs::Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            bytes: metadata.len(),
            modified_seconds: metadata.mtime(),
            modified_nanoseconds: metadata.mtime_nsec(),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EpochManifest {
    schema_version: u8,
    kind: String,
    source: String,
    epoch: u64,
    run_id: String,
    started_at_ms: u64,
    closed_at_ms: u64,
    epoch_dir: String,
    total_bytes: u64,
    files: Vec<EpochManifestFile>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EpochManifestFile {
    kind: String,
    relative_path: String,
    segment: Option<u64>,
    bytes: u64,
    sha256: String,
}

fn build_input_groups(cli: &Cli) -> Result<Vec<InputGroupSpec>, AnyError> {
    let mut groups = Vec::new();
    for argument in &cli.inputs {
        match argument {
            InputArgument::Recording(path) => groups.push(InputGroupSpec {
                label: format!("recording:{}", path.display()),
                evidence_tier: EvidenceTier::AtomicRawContinuityUnproven,
                files: vec![InputFileSpec {
                    path: path.clone(),
                    expected_bytes: None,
                    expected_sha256: None,
                    segment: None,
                }],
            }),
            InputArgument::InputList(path) => groups.push(read_input_list(path)?),
            InputArgument::EpochManifest(path) => groups.push(read_epoch_manifest(path)?),
        }
    }
    Ok(groups)
}

fn read_input_list(path: &Path) -> Result<InputGroupSpec, AnyError> {
    let contents = fs::read_to_string(path)?;
    let files = contents
        .lines()
        .enumerate()
        .filter_map(|(index, line)| {
            let line = line.trim();
            (!line.is_empty() && !line.starts_with('#')).then_some((index, line))
        })
        .map(|(_index, line)| InputFileSpec {
            path: PathBuf::from(line),
            expected_bytes: None,
            expected_sha256: None,
            segment: None,
        })
        .collect::<Vec<_>>();
    if files.is_empty() {
        return Err(invalid_input(format!(
            "input list {} contained no paths",
            path.display()
        )));
    }
    Ok(InputGroupSpec {
        label: format!("legacy-list:{}", path.display()),
        evidence_tier: EvidenceTier::AtomicRawContinuityUnproven,
        files,
    })
}

fn read_epoch_manifest(path: &Path) -> Result<InputGroupSpec, AnyError> {
    let (manifest_path, manifest) = read_stable_epoch_manifest(path)?;
    validate_component(&manifest.source, "source")?;
    validate_component(&manifest.run_id, "run_id")?;
    if manifest.schema_version != 1
        || manifest.kind != "epoch_closed"
        || manifest.epoch == 0
        || manifest.closed_at_ms < manifest.started_at_ms
        || manifest.total_bytes == 0
    {
        return Err(invalid_input(
            "unsupported or malformed closed epoch manifest",
        ));
    }
    let manifests_dir = manifest_path
        .parent()
        .ok_or_else(|| invalid_input("epoch manifest has no parent"))?;
    let source_root = manifests_dir
        .parent()
        .ok_or_else(|| invalid_input("epoch manifest is outside a source root"))?;
    if manifests_dir.file_name().and_then(|name| name.to_str()) != Some("manifests")
        || source_root.file_name().and_then(|name| name.to_str()) != Some(manifest.source.as_str())
        || source_root
            .parent()
            .and_then(Path::file_name)
            .and_then(|name| name.to_str())
            != Some(".pm-recording-v1")
    {
        return Err(invalid_input(
            "closed manifest path does not match the managed recording layout",
        ));
    }
    let expected_manifest_name = format!("epoch-{:020}.closed.json", manifest.epoch);
    if manifest_path.file_name().and_then(|name| name.to_str())
        != Some(expected_manifest_name.as_str())
    {
        return Err(invalid_input(
            "closed manifest filename does not match epoch",
        ));
    }
    if manifests_dir
        .join(format!("epoch-{:020}.deleted.json", manifest.epoch))
        .exists()
    {
        return Err(io::Error::new(io::ErrorKind::NotFound, "managed epoch was deleted").into());
    }
    let started_manifest = manifests_dir.join(format!("epoch-{:020}.started.json", manifest.epoch));
    let started_metadata = fs::symlink_metadata(&started_manifest)?;
    if started_metadata.file_type().is_symlink() || !started_metadata.is_file() {
        return Err(invalid_input(
            "closed epoch is missing its regular non-symlink started manifest",
        ));
    }
    let epoch_name = format!("epoch-{:020}-{}", manifest.epoch, manifest.run_id);
    if manifest.epoch_dir != format!("epochs/{epoch_name}") {
        return Err(invalid_input(
            "manifest epoch_dir does not match epoch identity",
        ));
    }
    let epoch_dir = source_root.join("epochs").join(epoch_name);
    let epoch_metadata = fs::symlink_metadata(&epoch_dir)?;
    if epoch_metadata.file_type().is_symlink() || !epoch_metadata.is_dir() {
        return Err(invalid_input(
            "managed epoch directory is not a regular directory",
        ));
    }
    if epoch_dir.canonicalize()? != epoch_dir {
        return Err(invalid_input(
            "managed epoch directory contains a symlink or non-canonical component",
        ));
    }

    let mut raw = BTreeMap::new();
    let mut expected_files = BTreeSet::new();
    let mut index_count = 0_u8;
    let mut journal_count = 0_u8;
    let mut total_bytes = 0_u64;
    for file in &manifest.files {
        let relative = Path::new(&file.relative_path);
        if relative.components().count() != 1
            || relative.components().any(|component| {
                matches!(
                    component,
                    Component::RootDir
                        | Component::Prefix(_)
                        | Component::ParentDir
                        | Component::CurDir
                )
            })
        {
            return Err(invalid_input("manifest contains an unsafe relative path"));
        }
        if !valid_sha256(&file.sha256) {
            return Err(invalid_input("manifest contains an invalid SHA-256"));
        }
        if !expected_files.insert(file.relative_path.clone()) {
            return Err(invalid_input("closed manifest repeats an epoch file"));
        }
        let file_path = epoch_dir.join(relative);
        let metadata = fs::symlink_metadata(&file_path)?;
        if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() != file.bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("epoch file changed after close: {}", file_path.display()),
            )
            .into());
        }
        total_bytes = total_bytes
            .checked_add(file.bytes)
            .ok_or_else(|| io::Error::other("epoch byte total overflow"))?;
        match file.kind.as_str() {
            "raw_segment" => {
                let segment = file
                    .segment
                    .ok_or_else(|| invalid_input("raw epoch file is missing segment"))?;
                let expected_name = if segment == 0 {
                    format!("{}.jsonl", manifest.source)
                } else {
                    format!("{}.jsonl.{segment:06}", manifest.source)
                };
                if file.relative_path != expected_name
                    || raw
                        .insert(
                            segment,
                            InputFileSpec {
                                path: file_path,
                                expected_bytes: Some(file.bytes),
                                expected_sha256: Some(file.sha256.clone()),
                                segment: Some(segment),
                            },
                        )
                        .is_some()
                {
                    return Err(invalid_input(
                        "managed raw segment name or number is invalid",
                    ));
                }
            }
            "raw_index" => {
                index_count = index_count.saturating_add(1);
                if file.segment.is_some()
                    || file.relative_path != format!("{}.jsonl.index.jsonl", manifest.source)
                {
                    return Err(invalid_input("managed raw-index entry is invalid"));
                }
            }
            "reference_journal" => {
                journal_count = journal_count.saturating_add(1);
                if file.segment.is_some()
                    || file.relative_path
                        != format!("{}.reference-journal-v1.jsonl", manifest.source)
                {
                    return Err(invalid_input("managed reference-journal entry is invalid"));
                }
            }
            _ => {
                return Err(invalid_input(
                    "closed manifest contains an unknown epoch file kind",
                ));
            }
        }
    }
    for entry in fs::read_dir(&epoch_dir)? {
        let entry = entry?;
        let name = entry.file_name().into_string().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "epoch filename is not UTF-8")
        })?;
        let file_type = entry.file_type()?;
        if file_type.is_symlink() || !file_type.is_file() || !expected_files.contains(&name) {
            return Err(invalid_input(format!(
                "unmanifested or unsafe epoch file: {}",
                entry.path().display()
            )));
        }
    }
    if raw.is_empty()
        || index_count != 1
        || journal_count != 1
        || total_bytes != manifest.total_bytes
        || raw.keys().copied().ne(0..raw.len() as u64)
    {
        return Err(invalid_input(
            "managed epoch files are incomplete, non-contiguous, or have the wrong byte total",
        ));
    }
    Ok(InputGroupSpec {
        label: format!(
            "managed:{}:epoch-{}:{}",
            manifest.source, manifest.epoch, manifest.run_id
        ),
        evidence_tier: EvidenceTier::AtomicRawManagedClosed,
        files: raw.into_values().collect(),
    })
}

fn read_stable_epoch_manifest(path: &Path) -> Result<(PathBuf, EpochManifest), AnyError> {
    let path_before = fs::symlink_metadata(path)?;
    if path_before.file_type().is_symlink() || !path_before.is_file() {
        return Err(invalid_input(
            "epoch manifest must be a regular non-symlink file",
        ));
    }
    let mut file = File::open(path)?;
    let opened_before = file.metadata()?;
    if FileIdentity::from_metadata(&path_before) != FileIdentity::from_metadata(&opened_before) {
        return Err(invalid_input("epoch manifest changed while being opened"));
    }
    let manifest_path = path.canonicalize()?;
    let canonical_before = fs::symlink_metadata(&manifest_path)?;
    if !canonical_before.is_file()
        || FileIdentity::from_metadata(&canonical_before)
            != FileIdentity::from_metadata(&opened_before)
    {
        return Err(invalid_input(
            "epoch manifest canonical identity changed while being opened",
        ));
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let path_after = fs::symlink_metadata(path)?;
    let canonical_after = fs::symlink_metadata(&manifest_path)?;
    let opened_after = file.metadata()?;
    let expected = FileIdentity::from_metadata(&opened_before);
    if path_after.file_type().is_symlink()
        || !path_after.is_file()
        || FileIdentity::from_metadata(&path_after) != expected
        || FileIdentity::from_metadata(&canonical_after) != expected
        || FileIdentity::from_metadata(&opened_after) != expected
        || opened_after.len() != u64::try_from(bytes.len()).unwrap_or(u64::MAX)
    {
        return Err(invalid_input("epoch manifest changed while being read"));
    }
    Ok((manifest_path, serde_json::from_slice(&bytes)?))
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn validate_component(value: &str, label: &str) -> Result<(), AnyError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        Err(invalid_input(format!("unsafe {label} in epoch manifest")))
    } else {
        Ok(())
    }
}

fn prepare_groups(specs: Vec<InputGroupSpec>) -> Result<Vec<PreparedGroup>, AnyError> {
    let mut seen = BTreeSet::new();
    let mut next_file_id = 0_u64;
    let mut prepared = Vec::new();
    for group in specs {
        let mut files = Vec::new();
        for spec in group.files {
            let original_metadata = fs::symlink_metadata(&spec.path)?;
            if original_metadata.file_type().is_symlink() || !original_metadata.is_file() {
                return Err(invalid_input(format!(
                    "input is not a regular non-symlink file: {}",
                    spec.path.display()
                )));
            }
            let path = spec.path.canonicalize()?;
            let canonical_metadata = fs::symlink_metadata(&path)?;
            if canonical_metadata.file_type().is_symlink()
                || !canonical_metadata.is_file()
                || FileIdentity::from_metadata(&original_metadata)
                    != FileIdentity::from_metadata(&canonical_metadata)
            {
                return Err(invalid_input(format!(
                    "input identity changed during canonicalization: {}",
                    spec.path.display()
                )));
            }
            if !seen.insert(path.clone()) {
                return Err(invalid_input(format!(
                    "input file repeated across groups: {}",
                    path.display()
                )));
            }
            let file = File::open(&path)?;
            let before = FileIdentity::from_metadata(&file.metadata()?);
            if before != FileIdentity::from_metadata(&canonical_metadata) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("input changed while being opened: {}", path.display()),
                )
                .into());
            }
            if spec
                .expected_bytes
                .is_some_and(|expected| expected != before.bytes)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("managed input size changed: {}", path.display()),
                )
                .into());
            }
            files.push(PreparedFile {
                file_id: next_file_id,
                path,
                file,
                before,
                expected_sha256: spec.expected_sha256,
                segment: spec.segment,
            });
            next_file_id = next_file_id
                .checked_add(1)
                .ok_or_else(|| io::Error::other("input file id overflow"))?;
        }
        prepared.push(PreparedGroup {
            label: group.label,
            evidence_tier: group.evidence_tier,
            files,
        });
    }
    Ok(prepared)
}

struct RateLimiter {
    bytes_per_second: u64,
    started: Instant,
    bytes: u64,
    next_check: u64,
}

impl RateLimiter {
    fn new(bytes_per_second: u64) -> Self {
        Self {
            bytes_per_second,
            started: Instant::now(),
            bytes: 0,
            next_check: 1 << 20,
        }
    }

    fn account(&mut self, bytes: usize) {
        self.bytes = self.bytes.saturating_add(bytes as u64);
        if self.bytes_per_second == 0 || self.bytes < self.next_check {
            return;
        }
        self.next_check = self.bytes.saturating_add(1 << 20);
        let expected_nanos =
            u128::from(self.bytes) * 1_000_000_000_u128 / u128::from(self.bytes_per_second);
        let expected = Duration::from_nanos(expected_nanos.min(u128::from(u64::MAX)) as u64);
        let elapsed = self.started.elapsed();
        if expected > elapsed {
            std::thread::sleep(expected - elapsed);
        }
    }
}

#[derive(Debug, Serialize)]
struct FileResult {
    file_id: u64,
    path: PathBuf,
    segment: Option<u64>,
    bytes: u64,
    sha256: String,
    first_recv_ts_us: Option<u64>,
    last_recv_ts_us: Option<u64>,
}

fn scan_file(
    input: &mut PreparedFile,
    analysis: &mut Analysis,
    limiter: &mut RateLimiter,
) -> Result<FileResult, AnyError> {
    let mut reader = BufReader::with_capacity(1 << 20, &input.file);
    let mut digest = Sha256::new();
    let mut raw = Vec::new();
    let mut line_number = 0_u64;
    let mut bytes = 0_u64;
    let mut first_recv_ts_us = None;
    let mut last_recv_ts_us = None;
    loop {
        raw.clear();
        let read = reader.read_until(b'\n', &mut raw)?;
        if read == 0 {
            break;
        }
        line_number += 1;
        bytes = bytes
            .checked_add(read as u64)
            .ok_or_else(|| io::Error::other("input byte count overflow"))?;
        digest.update(&raw);
        limiter.account(read);
        let json = raw
            .strip_suffix(b"\n")
            .unwrap_or(&raw)
            .strip_suffix(b"\r")
            .unwrap_or_else(|| raw.strip_suffix(b"\n").unwrap_or(&raw));
        if json.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("empty JSONL line at {}:{line_number}", input.path.display()),
            )
            .into());
        }
        let record: RecordingLine = serde_json::from_slice(json).map_err(|error| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{}:{line_number}: {error}", input.path.display()),
            )
        })?;
        record.validate_version()?;
        first_recv_ts_us.get_or_insert(record.recv_ts_us);
        last_recv_ts_us = Some(record.recv_ts_us);
        analysis.process_record(
            record,
            SourceLocation {
                file_id: input.file_id,
                segment: input.segment,
                line: line_number,
                event_ordinal: 0,
            },
        )?;
    }
    let after = FileIdentity::from_metadata(&input.file.metadata()?);
    if after != input.before || bytes != input.before.bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("input changed while being read: {}", input.path.display()),
        )
        .into());
    }
    let sha256 = hex::encode(digest.finalize());
    if input
        .expected_sha256
        .as_ref()
        .is_some_and(|expected| expected != &sha256)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("managed input digest changed: {}", input.path.display()),
        )
        .into());
    }
    Ok(FileResult {
        file_id: input.file_id,
        path: input.path.clone(),
        segment: input.segment,
        bytes,
        sha256,
        first_recv_ts_us,
        last_recv_ts_us,
    })
}

#[derive(Clone, Debug, Serialize)]
struct SourceLocation {
    file_id: u64,
    segment: Option<u64>,
    line: u64,
    event_ordinal: u32,
}

#[derive(Clone, Debug, Default, Serialize)]
struct MarketMetadata {
    event_slug: Option<String>,
    slug: Option<String>,
    question: Option<String>,
    end_time: Option<String>,
    outcome_a_label: Option<String>,
    outcome_b_label: Option<String>,
}

#[derive(Debug, Deserialize)]
struct CatalogDocument {
    markets: Vec<CatalogMarket>,
}

#[derive(Debug, Deserialize)]
struct CatalogMarket {
    condition_id: String,
    event_slug: String,
    slug: String,
    question: String,
    end_time: Option<String>,
    outcomes: [CatalogOutcome; 2],
}

#[derive(Debug, Deserialize)]
struct CatalogOutcome {
    label: String,
    asset_id: String,
}

fn read_catalog(path: &Path) -> Result<BTreeMap<String, CatalogMarket>, AnyError> {
    let document: CatalogDocument = serde_json::from_slice(&fs::read(path)?)?;
    let mut markets = BTreeMap::new();
    for market in document.markets {
        let condition_id = market.condition_id.clone();
        if markets.insert(condition_id.clone(), market).is_some() {
            return Err(invalid_input(format!(
                "catalog repeats condition_id {condition_id}"
            )));
        }
    }
    Ok(markets)
}

#[derive(Clone, Debug)]
struct PairObservation {
    condition_id: String,
    exchange_timestamp: String,
    recv_ts_us: u64,
    asset_a: String,
    asset_b: String,
    ask_a: Price,
    ask_b: Price,
    hash_a: Option<String>,
    hash_b: Option<String>,
    fingerprint: [u8; 32],
    output_occurrence: u64,
    source: SourceLocation,
}

impl PairObservation {
    fn sum_scaled(&self) -> u64 {
        self.ask_a
            .as_scaled()
            .checked_add(self.ask_b.as_scaled())
            .expect("two bounded prices cannot overflow u64")
    }

    fn edge_scaled(&self) -> Option<u64> {
        Price::SCALE.checked_sub(self.sum_scaled())
    }
}

#[derive(Debug)]
struct MarketState {
    pair: (String, String),
    seen_pair: bool,
    open: Option<OpenEpisode>,
}

#[derive(Debug)]
struct OpenEpisode {
    sequence: u64,
    condition_id: String,
    asset_a: String,
    asset_b: String,
    start_recv_ts_us: u64,
    start_exchange_timestamp: String,
    last_below_recv_ts_us: u64,
    start_sum_scaled: u64,
    min_sum_scaled: u64,
    max_edge_scaled: u64,
    observation_count: u64,
    start_event_fingerprint: String,
    start_fingerprint_output_occurrence: u64,
    left_censored: bool,
    start_source: SourceLocation,
    evidence_tier: EvidenceTier,
}

#[derive(Clone, Debug, Serialize)]
struct OutputObservation {
    schema_version: u8,
    host: String,
    group: String,
    evidence_tier: EvidenceTier,
    role: &'static str,
    condition_id: String,
    metadata: MarketMetadata,
    recv_ts_us: u64,
    exchange_timestamp: String,
    asset_a: String,
    asset_b: String,
    ask_a: String,
    ask_b: String,
    sum: String,
    sum_scaled: u64,
    edge: Option<String>,
    edge_scaled: Option<u64>,
    hash_a: Option<String>,
    hash_b: Option<String>,
    direct_top_size_a: Option<String>,
    direct_top_size_b: Option<String>,
    gross_edge_capacity: Option<String>,
    event_fingerprint: String,
    fingerprint_output_occurrence: u64,
    source: SourceLocation,
}

#[derive(Clone, Debug, Serialize)]
struct OutputEpisode {
    schema_version: u8,
    sequence: u64,
    host: String,
    group: String,
    evidence_tier: EvidenceTier,
    condition_id: String,
    metadata: MarketMetadata,
    asset_a: String,
    asset_b: String,
    start_recv_ts_us: u64,
    end_recv_ts_us: Option<u64>,
    start_exchange_timestamp: String,
    end_exchange_timestamp: Option<String>,
    duration_us: Option<u64>,
    observed_lower_bound_us: u64,
    start_sum: String,
    min_sum: String,
    max_gross_edge: String,
    observation_count: u64,
    start_event_fingerprint: String,
    start_fingerprint_output_occurrence: u64,
    left_censored: bool,
    right_censored: bool,
    censor_reason: Option<String>,
    max_direct_gross_capacity: Option<String>,
    start_source: SourceLocation,
    end_source: Option<SourceLocation>,
}

#[derive(Debug, Default, Serialize)]
struct Counters {
    physical_lines: u64,
    ws_events: u64,
    rest_books: u64,
    price_change_events: u64,
    atomic_pair_observations: u64,
    below_one_observations: u64,
    managed_closed_atomic_pair_observations: u64,
    managed_closed_below_one_observations: u64,
    managed_closed_input_groups: u64,
    legacy_atomic_pair_observations: u64,
    legacy_below_one_observations: u64,
    incomplete_pair_events: u64,
    pair_changes: u64,
    hard_boundaries: u64,
    long_gap_boundaries: u64,
    recv_time_regressions: u64,
    episodes: u64,
    closed_episodes: u64,
    censored_episodes: u64,
    left_censored_episodes: u64,
}

#[derive(Debug, Default, Serialize)]
struct MarketSummary {
    atomic_pair_observations: u64,
    below_one_observations: u64,
    episodes: u64,
    closed_episodes: u64,
    censored_episodes: u64,
    min_sum_scaled: Option<u64>,
    max_edge_scaled: Option<u64>,
}

#[derive(Debug)]
struct Analysis {
    host: String,
    catalog: BTreeMap<String, CatalogMarket>,
    max_gap_us: u64,
    current_group: String,
    current_tier: EvidenceTier,
    last_recv_ts_us: Option<u64>,
    sequence: u64,
    output_fingerprint_occurrences: BTreeMap<[u8; 32], u64>,
    markets: BTreeMap<String, MarketState>,
    market_summaries: BTreeMap<String, MarketSummary>,
    counters: Counters,
    observations: Vec<OutputObservation>,
    episodes: Vec<OutputEpisode>,
    first_recv_ts_us: Option<u64>,
    last_seen_recv_ts_us: Option<u64>,
}

impl Analysis {
    fn new(host: String, catalog: BTreeMap<String, CatalogMarket>, max_gap_us: u64) -> Self {
        Self {
            host,
            catalog,
            max_gap_us,
            current_group: String::new(),
            current_tier: EvidenceTier::AtomicRawContinuityUnproven,
            last_recv_ts_us: None,
            sequence: 0,
            output_fingerprint_occurrences: BTreeMap::new(),
            markets: BTreeMap::new(),
            market_summaries: BTreeMap::new(),
            counters: Counters::default(),
            observations: Vec::new(),
            episodes: Vec::new(),
            first_recv_ts_us: None,
            last_seen_recv_ts_us: None,
        }
    }

    fn begin_group(&mut self, label: &str, tier: EvidenceTier) {
        self.hard_boundary("input_group_start");
        self.current_group = label.to_owned();
        self.current_tier = tier;
        if tier == EvidenceTier::AtomicRawManagedClosed {
            self.counters.managed_closed_input_groups += 1;
        }
        self.last_recv_ts_us = None;
    }

    fn end_group(&mut self, reason: &str) {
        self.hard_boundary(reason);
        self.last_recv_ts_us = None;
    }

    fn finish(&mut self) {
        self.hard_boundary("analysis_end");
    }

    fn process_record(
        &mut self,
        record: RecordingLine,
        mut source: SourceLocation,
    ) -> Result<(), AnyError> {
        self.counters.physical_lines += 1;
        self.first_recv_ts_us.get_or_insert(record.recv_ts_us);
        self.last_seen_recv_ts_us = Some(record.recv_ts_us);
        if let Some(previous) = self.last_recv_ts_us {
            if record.recv_ts_us < previous {
                self.counters.recv_time_regressions += 1;
                self.hard_boundary("recv_time_regression");
            } else if record.recv_ts_us - previous > self.max_gap_us {
                self.counters.long_gap_boundaries += 1;
                self.hard_boundary("global_receive_gap");
            }
        }
        self.last_recv_ts_us = Some(record.recv_ts_us);
        match record.kind {
            RecordingKind::RestBook => {
                self.counters.rest_books += 1;
                let snapshot: OrderBookResponse = serde_json::from_value(record.payload)?;
                self.market_barrier(&snapshot.market, "rest_book_barrier");
            }
            RecordingKind::WsEvent => {
                let frame: MarketEventFrame = serde_json::from_value(record.payload)?;
                match frame {
                    MarketEventFrame::Single(event) => {
                        self.counters.ws_events += 1;
                        self.process_event(event, record.recv_ts_us, source)?;
                    }
                    MarketEventFrame::Batch(events) => {
                        for (ordinal, event) in events.into_iter().enumerate() {
                            self.counters.ws_events += 1;
                            source.event_ordinal = u32::try_from(ordinal).map_err(|_| {
                                io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "event array ordinal exceeds u32",
                                )
                            })?;
                            self.process_event(event, record.recv_ts_us, source.clone())?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn process_event(
        &mut self,
        event: MarketEvent,
        recv_ts_us: u64,
        source: SourceLocation,
    ) -> Result<(), AnyError> {
        match event {
            MarketEvent::PriceChange(event) => {
                self.counters.price_change_events += 1;
                let condition_id = event.market.clone();
                if let Some(observation) = pair_observation(event, recv_ts_us, source)? {
                    self.observe_pair(observation);
                } else {
                    self.counters.incomplete_pair_events += 1;
                    self.market_barrier(&condition_id, "incomplete_pair_event");
                }
            }
            MarketEvent::Book(event) => self.market_barrier(&event.market, "ws_book_barrier"),
            MarketEvent::BestBidAsk(event) => {
                self.market_barrier(&event.market, "single_asset_bba_barrier");
            }
            MarketEvent::NewMarket(event) => {
                self.market_barrier(&event.market, "market_lifecycle_barrier");
            }
            MarketEvent::MarketResolved(event) => {
                self.market_barrier(&event.market, "market_lifecycle_barrier");
            }
            MarketEvent::TickSizeChange(_) | MarketEvent::LastTradePrice(_) => {}
        }
        Ok(())
    }

    fn observe_pair(&mut self, mut observation: PairObservation) {
        self.counters.atomic_pair_observations += 1;
        match self.current_tier {
            EvidenceTier::AtomicRawContinuityUnproven => {
                self.counters.legacy_atomic_pair_observations += 1;
            }
            EvidenceTier::AtomicRawManagedClosed => {
                self.counters.managed_closed_atomic_pair_observations += 1;
            }
        }
        let condition_id = observation.condition_id.clone();
        let pair = (observation.asset_a.clone(), observation.asset_b.clone());
        let pair_changed = self
            .markets
            .get(&condition_id)
            .is_some_and(|state| state.pair != pair);
        if pair_changed {
            self.counters.pair_changes += 1;
            self.market_barrier(&condition_id, "asset_pair_changed");
        }
        let sum = observation.sum_scaled();
        let below = sum < Price::SCALE;
        let summary = self
            .market_summaries
            .entry(condition_id.clone())
            .or_default();
        summary.atomic_pair_observations += 1;
        summary.min_sum_scaled = Some(summary.min_sum_scaled.map_or(sum, |old| old.min(sum)));
        if let Some(edge) = observation.edge_scaled() {
            summary.max_edge_scaled =
                Some(summary.max_edge_scaled.map_or(edge, |old| old.max(edge)));
        }
        if below {
            summary.below_one_observations += 1;
        }

        if below {
            self.assign_output_occurrence(&mut observation);
            let output = self.output_observation(&observation, "opportunity");
            self.observations.push(output);
        }
        let mut closed = None;
        let state = self
            .markets
            .entry(condition_id.clone())
            .or_insert_with(|| MarketState {
                pair,
                seen_pair: false,
                open: None,
            });
        if below {
            self.counters.below_one_observations += 1;
            match self.current_tier {
                EvidenceTier::AtomicRawContinuityUnproven => {
                    self.counters.legacy_below_one_observations += 1;
                }
                EvidenceTier::AtomicRawManagedClosed => {
                    self.counters.managed_closed_below_one_observations += 1;
                }
            }
            if let Some(open) = &mut state.open {
                open.last_below_recv_ts_us = observation.recv_ts_us;
                open.min_sum_scaled = open.min_sum_scaled.min(sum);
                open.max_edge_scaled = open.max_edge_scaled.max(Price::SCALE - sum);
                open.observation_count += 1;
            } else {
                self.sequence += 1;
                state.open = Some(OpenEpisode {
                    sequence: self.sequence,
                    condition_id,
                    asset_a: observation.asset_a.clone(),
                    asset_b: observation.asset_b.clone(),
                    start_recv_ts_us: observation.recv_ts_us,
                    start_exchange_timestamp: observation.exchange_timestamp.clone(),
                    last_below_recv_ts_us: observation.recv_ts_us,
                    start_sum_scaled: sum,
                    min_sum_scaled: sum,
                    max_edge_scaled: Price::SCALE - sum,
                    observation_count: 1,
                    start_event_fingerprint: event_fingerprint(&observation),
                    start_fingerprint_output_occurrence: observation.output_occurrence,
                    left_censored: !state.seen_pair,
                    start_source: observation.source.clone(),
                    evidence_tier: self.current_tier,
                });
            }
        } else {
            closed = state.open.take();
        }
        state.seen_pair = true;
        if let Some(open) = closed {
            self.assign_output_occurrence(&mut observation);
            let output = self.output_observation(&observation, "closure");
            self.observations.push(output);
            self.close_episode(open, Some(&observation), false, None);
        }
    }

    fn assign_output_occurrence(&mut self, observation: &mut PairObservation) {
        let occurrence = self
            .output_fingerprint_occurrences
            .entry(observation.fingerprint)
            .or_default();
        observation.output_occurrence = *occurrence;
        *occurrence = occurrence.saturating_add(1);
    }

    fn market_barrier(&mut self, condition_id: &str, reason: &str) {
        if let Some(mut state) = self.markets.remove(condition_id) {
            if let Some(open) = state.open.take() {
                self.close_episode(open, None, true, Some(reason.to_owned()));
            }
        }
    }

    fn hard_boundary(&mut self, reason: &str) {
        if self.markets.is_empty() {
            return;
        }
        self.counters.hard_boundaries += 1;
        let states = std::mem::take(&mut self.markets);
        for mut state in states.into_values() {
            if let Some(open) = state.open.take() {
                self.close_episode(open, None, true, Some(reason.to_owned()));
            }
        }
    }

    fn close_episode(
        &mut self,
        open: OpenEpisode,
        closure: Option<&PairObservation>,
        right_censored: bool,
        mut censor_reason: Option<String>,
    ) {
        let end_recv_ts_us = closure.map(|item| item.recv_ts_us);
        let visible_duration =
            end_recv_ts_us.and_then(|end| end.checked_sub(open.start_recv_ts_us));
        let duration_us = (!open.left_censored && !right_censored)
            .then_some(visible_duration)
            .flatten();
        let observed_lower_bound_us = visible_duration.unwrap_or_else(|| {
            open.last_below_recv_ts_us
                .saturating_sub(open.start_recv_ts_us)
        });
        let summary = self
            .market_summaries
            .entry(open.condition_id.clone())
            .or_default();
        summary.episodes += 1;
        self.counters.episodes += 1;
        if duration_us.is_some() {
            summary.closed_episodes += 1;
            self.counters.closed_episodes += 1;
        } else {
            summary.censored_episodes += 1;
            self.counters.censored_episodes += 1;
        }
        if open.left_censored {
            self.counters.left_censored_episodes += 1;
            if censor_reason.is_none() {
                censor_reason = Some("input_left_boundary".to_owned());
            }
        }
        self.episodes.push(OutputEpisode {
            schema_version: OUTPUT_SCHEMA_VERSION,
            sequence: open.sequence,
            host: self.host.clone(),
            group: self.current_group.clone(),
            evidence_tier: open.evidence_tier,
            metadata: self.metadata(&open.condition_id, &open.asset_a, &open.asset_b),
            condition_id: open.condition_id,
            asset_a: open.asset_a,
            asset_b: open.asset_b,
            start_recv_ts_us: open.start_recv_ts_us,
            end_recv_ts_us,
            start_exchange_timestamp: open.start_exchange_timestamp,
            end_exchange_timestamp: closure.map(|item| item.exchange_timestamp.clone()),
            duration_us,
            observed_lower_bound_us,
            start_sum: format_scaled(open.start_sum_scaled),
            min_sum: format_scaled(open.min_sum_scaled),
            max_gross_edge: format_scaled(open.max_edge_scaled),
            observation_count: open.observation_count,
            start_event_fingerprint: open.start_event_fingerprint,
            start_fingerprint_output_occurrence: open.start_fingerprint_output_occurrence,
            left_censored: open.left_censored,
            right_censored,
            censor_reason,
            max_direct_gross_capacity: None,
            start_source: open.start_source,
            end_source: closure.map(|item| item.source.clone()),
        });
    }

    fn output_observation(
        &self,
        observation: &PairObservation,
        role: &'static str,
    ) -> OutputObservation {
        OutputObservation {
            schema_version: OUTPUT_SCHEMA_VERSION,
            host: self.host.clone(),
            group: self.current_group.clone(),
            evidence_tier: self.current_tier,
            role,
            condition_id: observation.condition_id.clone(),
            metadata: self.metadata(
                &observation.condition_id,
                &observation.asset_a,
                &observation.asset_b,
            ),
            recv_ts_us: observation.recv_ts_us,
            exchange_timestamp: observation.exchange_timestamp.clone(),
            asset_a: observation.asset_a.clone(),
            asset_b: observation.asset_b.clone(),
            ask_a: observation.ask_a.to_string(),
            ask_b: observation.ask_b.to_string(),
            sum: format_scaled(observation.sum_scaled()),
            sum_scaled: observation.sum_scaled(),
            edge: observation.edge_scaled().map(format_scaled),
            edge_scaled: observation.edge_scaled(),
            hash_a: observation.hash_a.clone(),
            hash_b: observation.hash_b.clone(),
            direct_top_size_a: None,
            direct_top_size_b: None,
            gross_edge_capacity: None,
            event_fingerprint: event_fingerprint(observation),
            fingerprint_output_occurrence: observation.output_occurrence,
            source: observation.source.clone(),
        }
    }

    fn metadata(&self, condition_id: &str, asset_a: &str, asset_b: &str) -> MarketMetadata {
        let Some(market) = self.catalog.get(condition_id) else {
            return MarketMetadata::default();
        };
        let labels = market
            .outcomes
            .iter()
            .map(|outcome| (outcome.asset_id.as_str(), outcome.label.as_str()))
            .collect::<BTreeMap<_, _>>();
        MarketMetadata {
            event_slug: Some(market.event_slug.clone()),
            slug: Some(market.slug.clone()),
            question: Some(market.question.clone()),
            end_time: market.end_time.clone(),
            outcome_a_label: labels.get(asset_a).map(|label| (*label).to_owned()),
            outcome_b_label: labels.get(asset_b).map(|label| (*label).to_owned()),
        }
    }

    fn print_summary(&self) {
        println!(
            "host={} lines={} atomic_pairs={} below_one_observations={} episodes={} closed={} censored={}",
            self.host,
            self.counters.physical_lines,
            self.counters.atomic_pair_observations,
            self.counters.below_one_observations,
            self.counters.episodes,
            self.counters.closed_episodes,
            self.counters.censored_episodes
        );
    }
}

fn pair_observation(
    event: PriceChangeEvent,
    recv_ts_us: u64,
    source: SourceLocation,
) -> Result<Option<PairObservation>, AnyError> {
    let fingerprint = price_change_fingerprint(&event);
    let mut changes = BTreeMap::new();
    for change in &event.price_changes {
        changes.insert(change.asset_id.clone(), change);
    }
    if changes.len() != 2 {
        return Ok(None);
    }
    let mut entries = changes.into_iter();
    let (asset_a, change_a) = entries.next().expect("two-entry map has a first entry");
    let (asset_b, change_b) = entries.next().expect("two-entry map has a second entry");
    let (Some(ask_a), Some(ask_b)) = (change_a.best_ask, change_b.best_ask) else {
        return Ok(None);
    };
    Ok(Some(PairObservation {
        condition_id: event.market,
        exchange_timestamp: event.timestamp,
        recv_ts_us,
        asset_a,
        asset_b,
        ask_a,
        ask_b,
        hash_a: change_a.hash.clone(),
        hash_b: change_b.hash.clone(),
        fingerprint,
        output_occurrence: 0,
        source,
    }))
}

fn event_fingerprint(observation: &PairObservation) -> String {
    hex::encode(observation.fingerprint)
}

fn price_change_fingerprint(event: &PriceChangeEvent) -> [u8; 32] {
    let mut digest = Sha256::new();
    let mut field = |bytes: &[u8]| {
        digest.update(u64::try_from(bytes.len()).unwrap_or(u64::MAX).to_be_bytes());
        digest.update(bytes);
    };
    field(event.market.as_bytes());
    field(event.timestamp.as_bytes());
    for change in &event.price_changes {
        field(change.asset_id.as_bytes());
        field(&change.price.as_scaled().to_be_bytes());
        field(&change.size.as_scaled().to_be_bytes());
        field(match change.side {
            Side::Buy => b"BUY",
            Side::Sell => b"SELL",
        });
        field(
            &change
                .best_bid
                .map(Price::as_scaled)
                .unwrap_or(u64::MAX)
                .to_be_bytes(),
        );
        field(
            &change
                .best_ask
                .map(Price::as_scaled)
                .unwrap_or(u64::MAX)
                .to_be_bytes(),
        );
        field(change.hash.as_deref().unwrap_or("").as_bytes());
    }
    digest.finalize().into()
}

fn format_scaled(scaled: u64) -> String {
    let integer = scaled / Price::SCALE;
    let fraction = scaled % Price::SCALE;
    if fraction == 0 {
        integer.to_string()
    } else {
        let mut value = format!("{integer}.{fraction:06}");
        while value.ends_with('0') {
            value.pop();
        }
        value
    }
}

#[derive(Serialize)]
struct SummaryDocument<'a> {
    schema_version: u8,
    host: &'a str,
    observation_basis: &'static str,
    continuity_warning: &'static str,
    strict_causal_status: &'static str,
    max_gap_us: u64,
    first_recv_ts_us: Option<u64>,
    last_recv_ts_us: Option<u64>,
    counters: &'a Counters,
    duration_us: DurationSummary,
    markets: &'a BTreeMap<String, MarketSummary>,
}

#[derive(Serialize)]
struct DurationSummary {
    count: usize,
    p50: Option<u64>,
    p90: Option<u64>,
    p99: Option<u64>,
    max: Option<u64>,
    total: u64,
}

fn duration_summary(episodes: &[OutputEpisode]) -> DurationSummary {
    let mut values = episodes
        .iter()
        .filter_map(|episode| episode.duration_us)
        .collect::<Vec<_>>();
    values.sort_unstable();
    let percentile = |numerator: usize| {
        if values.is_empty() {
            None
        } else {
            let index = (values.len() * numerator).div_ceil(100).saturating_sub(1);
            values.get(index).copied()
        }
    };
    DurationSummary {
        count: values.len(),
        p50: percentile(50),
        p90: percentile(90),
        p99: percentile(99),
        max: values.last().copied(),
        total: values.iter().copied().sum(),
    }
}

#[derive(Serialize)]
struct InputManifest<'a> {
    schema_version: u8,
    host: &'a str,
    groups: Vec<InputGroupOutput<'a>>,
    files: &'a [FileResult],
}

#[derive(Serialize)]
struct InputGroupOutput<'a> {
    label: &'a str,
    evidence_tier: EvidenceTier,
    file_count: usize,
}

fn write_outputs(
    output_dir: &Path,
    analysis: &Analysis,
    groups: &[PreparedGroup],
    file_results: &[FileResult],
) -> Result<(), AnyError> {
    fs::create_dir(output_dir).map_err(|error| {
        io::Error::new(
            error.kind(),
            format!(
                "output directory must not already exist ({}): {error}",
                output_dir.display()
            ),
        )
    })?;
    write_json_lines(
        create_new_writer(output_dir.join("observations.jsonl"))?,
        &analysis.observations,
    )?;
    write_json_lines(
        create_new_writer(output_dir.join("episodes.jsonl"))?,
        &analysis.episodes,
    )?;
    let summary = SummaryDocument {
        schema_version: OUTPUT_SCHEMA_VERSION,
        host: &analysis.host,
        observation_basis: "same_price_change_event_two_asset_best_asks",
        continuity_warning: "legacy JSONL v1 has no live disconnect/apply/resync journal; censored raw episodes are not strict mirror-continuity proof",
        strict_causal_status: if analysis.counters.managed_closed_input_groups == 0 {
            "no managed closed-epoch input was scanned; no strict-causal conclusion is available"
        } else if analysis.counters.managed_closed_atomic_pair_observations == 0 {
            "managed closed-epoch input had no atomic paired observations"
        } else if analysis.counters.managed_closed_below_one_observations == 0 {
            "managed closed-epoch input was scanned with zero atomic candidates; strict-causal opportunity count is zero without reading sidecars"
        } else {
            "managed atomic candidates require index/journal qualification before any strict-causal claim"
        },
        max_gap_us: analysis.max_gap_us,
        first_recv_ts_us: analysis.first_recv_ts_us,
        last_recv_ts_us: analysis.last_seen_recv_ts_us,
        counters: &analysis.counters,
        duration_us: duration_summary(&analysis.episodes),
        markets: &analysis.market_summaries,
    };
    write_pretty_json(
        create_new_writer(output_dir.join("summary.json"))?,
        &summary,
    )?;
    let manifest = InputManifest {
        schema_version: OUTPUT_SCHEMA_VERSION,
        host: &analysis.host,
        groups: groups
            .iter()
            .map(|group| InputGroupOutput {
                label: &group.label,
                evidence_tier: group.evidence_tier,
                file_count: group.files.len(),
            })
            .collect(),
        files: file_results,
    };
    write_pretty_json(
        create_new_writer(output_dir.join("input-manifest.json"))?,
        &manifest,
    )?;
    let mut report = create_new_writer(output_dir.join("REPORT.md"))?;
    let durations = duration_summary(&analysis.episodes);
    writeln!(report, "# Binary best-ask efficiency — {}\n", analysis.host)?;
    writeln!(
        report,
        "- Physical JSONL lines: {}",
        analysis.counters.physical_lines
    )?;
    writeln!(
        report,
        "- Atomic paired price-change observations: {}",
        analysis.counters.atomic_pair_observations
    )?;
    writeln!(
        report,
        "- Observations with `ask_a + ask_b < 1`: {}",
        analysis.counters.below_one_observations
    )?;
    writeln!(report, "- Episodes: {}", analysis.counters.episodes)?;
    writeln!(
        report,
        "- Managed closed-epoch `<1` observations: {}",
        analysis.counters.managed_closed_below_one_observations
    )?;
    writeln!(
        report,
        "- Managed closed-epoch input groups: {}, atomic paired observations: {}",
        analysis.counters.managed_closed_input_groups,
        analysis.counters.managed_closed_atomic_pair_observations
    )?;
    writeln!(
        report,
        "- Fully observed episode durations: count={}, p50={:?} us, p90={:?} us, p99={:?} us, max={:?} us",
        durations.count, durations.p50, durations.p90, durations.p99, durations.max
    )?;
    writeln!(report, "\n## Evidence boundary\n")?;
    writeln!(
        report,
        "The price test is exact fixed-point and atomic within one upstream `price_change` event. Legacy JSONL v1 does not prove uninterrupted live mirror synchronization, so boundaries and censored episodes are reported fail-closed and are never bridged across input groups, long receive gaps, book/REST events, or single-asset BBA events."
    )?;
    report.flush()?;
    Ok(())
}

fn create_new_writer(path: PathBuf) -> io::Result<BufWriter<File>> {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map(BufWriter::new)
}

fn write_json_lines<T: Serialize>(mut writer: impl Write, values: &[T]) -> Result<(), AnyError> {
    for value in values {
        serde_json::to_writer(&mut writer, value)?;
        writer.write_all(b"\n")?;
    }
    writer.flush()?;
    Ok(())
}

fn write_pretty_json(mut writer: impl Write, value: &impl Serialize) -> Result<(), AnyError> {
    serde_json::to_writer_pretty(&mut writer, value)?;
    writer.write_all(b"\n")?;
    writer.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use pm_core::types::events::{PriceChange, Side};
    use std::sync::atomic::{AtomicU64, Ordering};

    static TEST_SEQUENCE: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn buffered_output_propagates_final_write_failures() {
        struct FailedWrite;

        impl Write for FailedWrite {
            fn write(&mut self, _buffer: &[u8]) -> io::Result<usize> {
                Err(io::Error::other("injected final write failure"))
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let value = serde_json::json!({ "host": "test" });
        let lines_error = write_json_lines(BufWriter::new(FailedWrite), &[&value]).unwrap_err();
        let json_error = write_pretty_json(BufWriter::new(FailedWrite), &value).unwrap_err();
        assert_eq!(lines_error.to_string(), "injected final write failure");
        assert_eq!(json_error.to_string(), "injected final write failure");
    }

    struct TestDirectory(PathBuf);

    impl TestDirectory {
        fn new() -> Self {
            let sequence = TEST_SEQUENCE.fetch_add(1, Ordering::Relaxed);
            let path = env::temp_dir().join(format!("pm-t41-{}-{sequence}", std::process::id()));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDirectory {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn closed_epoch_fixture(raw_kind: &str) -> (TestDirectory, PathBuf) {
        let root = TestDirectory::new();
        let source = "crypto-hourly";
        let run_id = "fixture_run";
        let epoch = 2;
        let source_root = root.0.join(".pm-recording-v1").join(source);
        let manifests = source_root.join("manifests");
        let epoch_name = format!("epoch-{epoch:020}-{run_id}");
        let epoch_dir = source_root.join("epochs").join(&epoch_name);
        fs::create_dir_all(&manifests).unwrap();
        fs::create_dir_all(&epoch_dir).unwrap();
        fs::write(
            manifests.join(format!("epoch-{epoch:020}.started.json")),
            b"{}\n",
        )
        .unwrap();
        let fixtures = [
            (
                "raw_segment",
                format!("{source}.jsonl"),
                Some(0),
                b"raw\n".as_slice(),
            ),
            (
                "raw_index",
                format!("{source}.jsonl.index.jsonl"),
                None,
                b"index\n".as_slice(),
            ),
            (
                "reference_journal",
                format!("{source}.reference-journal-v1.jsonl"),
                None,
                b"journal\n".as_slice(),
            ),
        ];
        let mut total_bytes = 0;
        let files = fixtures
            .into_iter()
            .map(|(kind, relative_path, segment, bytes)| {
                fs::write(epoch_dir.join(&relative_path), bytes).unwrap();
                total_bytes += bytes.len() as u64;
                EpochManifestFile {
                    kind: if kind == "raw_segment" {
                        raw_kind.to_owned()
                    } else {
                        kind.to_owned()
                    },
                    relative_path,
                    segment,
                    bytes: bytes.len() as u64,
                    sha256: hex::encode(Sha256::digest(bytes)),
                }
            })
            .collect();
        let manifest = EpochManifest {
            schema_version: 1,
            kind: "epoch_closed".to_owned(),
            source: source.to_owned(),
            epoch,
            run_id: run_id.to_owned(),
            started_at_ms: 1,
            closed_at_ms: 2,
            epoch_dir: format!("epochs/{epoch_name}"),
            total_bytes,
            files,
        };
        let manifest_path = manifests.join(format!("epoch-{epoch:020}.closed.json"));
        fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        (root, manifest_path)
    }
    use pm_core::types::Size;

    fn price(value: &str) -> Price {
        value.parse().unwrap()
    }

    fn size(value: &str) -> Size {
        value.parse().unwrap()
    }

    fn source(line: u64) -> SourceLocation {
        SourceLocation {
            file_id: 0,
            segment: None,
            line,
            event_ordinal: 0,
        }
    }

    fn pair(recv_ts_us: u64, ask_a: &str, ask_b: &str) -> PairObservation {
        PairObservation {
            condition_id: "condition".to_owned(),
            exchange_timestamp: recv_ts_us.to_string(),
            recv_ts_us,
            asset_a: "a".to_owned(),
            asset_b: "b".to_owned(),
            ask_a: price(ask_a),
            ask_b: price(ask_b),
            hash_a: Some("ha".to_owned()),
            hash_b: Some("hb".to_owned()),
            fingerprint: [recv_ts_us as u8; 32],
            output_occurrence: 0,
            source: source(recv_ts_us),
        }
    }

    fn recording(recv_ts_us: u64, ask_a: &str, ask_b: &str) -> RecordingLine {
        let change = |asset: &str, ask: &str| PriceChange {
            asset_id: asset.to_owned(),
            price: price(ask),
            size: size("1"),
            side: Side::Sell,
            hash: None,
            best_bid: None,
            best_ask: Some(price(ask)),
        };
        let frame = MarketEventFrame::Single(MarketEvent::PriceChange(PriceChangeEvent {
            market: "condition".to_owned(),
            price_changes: vec![change("a", ask_a), change("b", ask_b)],
            timestamp: recv_ts_us.to_string(),
        }));
        RecordingLine::new(
            recv_ts_us,
            RecordingKind::WsEvent,
            serde_json::to_value(frame).unwrap(),
        )
    }

    fn analysis() -> Analysis {
        let mut analysis = Analysis::new("test".to_owned(), BTreeMap::new(), 5_000_000);
        analysis.begin_group("fixture", EvidenceTier::AtomicRawContinuityUnproven);
        analysis
    }

    #[test]
    fn strict_less_than_one_and_equality_closes_episode() {
        let mut analysis = analysis();
        analysis.observe_pair(pair(10, "0.49", "0.50"));
        analysis.observe_pair(pair(25, "0.50", "0.50"));
        assert_eq!(analysis.counters.below_one_observations, 1);
        assert_eq!(analysis.episodes.len(), 1);
        assert!(analysis.episodes[0].left_censored);
        assert_eq!(analysis.episodes[0].duration_us, None);
        assert_eq!(analysis.episodes[0].observed_lower_bound_us, 15);
        assert_eq!(analysis.episodes[0].end_recv_ts_us, Some(25));
    }

    #[test]
    fn transition_from_normal_produces_exact_closed_duration() {
        let mut analysis = analysis();
        analysis.observe_pair(pair(1, "0.50", "0.50"));
        analysis.observe_pair(pair(4, "0.48", "0.51"));
        analysis.observe_pair(pair(4, "0.47", "0.52"));
        analysis.observe_pair(pair(11, "0.50", "0.50"));
        assert_eq!(analysis.episodes[0].duration_us, Some(7));
        assert_eq!(analysis.episodes[0].observed_lower_bound_us, 7);
        assert_eq!(analysis.episodes[0].observation_count, 2);
        assert_eq!(analysis.episodes[0].min_sum, "0.99");
    }

    #[test]
    fn boundary_right_censors_and_does_not_bridge() {
        let mut analysis = analysis();
        analysis.observe_pair(pair(1, "0.50", "0.50"));
        analysis.observe_pair(pair(2, "0.40", "0.50"));
        analysis.observe_pair(pair(5, "0.39", "0.50"));
        analysis.end_group("fixture_end");
        analysis.begin_group("next", EvidenceTier::AtomicRawContinuityUnproven);
        analysis.observe_pair(pair(20, "0.50", "0.50"));
        assert_eq!(analysis.episodes.len(), 1);
        assert!(analysis.episodes[0].right_censored);
        assert_eq!(analysis.episodes[0].duration_us, None);
        assert_eq!(analysis.episodes[0].observed_lower_bound_us, 3);
        assert_eq!(
            analysis.episodes[0].censor_reason.as_deref(),
            Some("fixture_end")
        );
    }

    #[test]
    fn receive_time_regression_censors_and_does_not_bridge() {
        let mut analysis = analysis();
        analysis
            .process_record(recording(10, "0.50", "0.50"), source(1))
            .unwrap();
        analysis
            .process_record(recording(20, "0.49", "0.50"), source(2))
            .unwrap();
        analysis
            .process_record(recording(15, "0.50", "0.50"), source(3))
            .unwrap();
        analysis
            .process_record(recording(16, "0.49", "0.50"), source(4))
            .unwrap();
        analysis
            .process_record(recording(17, "0.50", "0.50"), source(5))
            .unwrap();

        assert_eq!(analysis.counters.recv_time_regressions, 1);
        assert_eq!(analysis.episodes.len(), 2);
        assert!(analysis.episodes[0].right_censored);
        assert_eq!(
            analysis.episodes[0].censor_reason.as_deref(),
            Some("recv_time_regression")
        );
        assert_eq!(analysis.episodes[1].duration_us, Some(1));
    }

    #[test]
    fn receive_gap_above_limit_censors_open_episode() {
        let mut analysis = analysis();
        analysis
            .process_record(recording(1, "0.50", "0.50"), source(1))
            .unwrap();
        analysis
            .process_record(recording(2, "0.49", "0.50"), source(2))
            .unwrap();
        analysis
            .process_record(recording(5_000_003, "0.50", "0.50"), source(3))
            .unwrap();

        assert_eq!(analysis.counters.long_gap_boundaries, 1);
        assert_eq!(analysis.episodes.len(), 1);
        assert!(analysis.episodes[0].right_censored);
        assert_eq!(
            analysis.episodes[0].censor_reason.as_deref(),
            Some("global_receive_gap")
        );
    }

    #[test]
    fn interleaved_markets_keep_independent_episodes() {
        let mut analysis = analysis();
        let mut other = pair(2, "0.49", "0.50");
        other.condition_id = "other".to_owned();
        analysis.observe_pair(pair(1, "0.50", "0.50"));
        analysis.observe_pair(other.clone());
        analysis.observe_pair(pair(3, "0.49", "0.50"));
        other.recv_ts_us = 4;
        other.ask_a = price("0.50");
        analysis.observe_pair(other);
        analysis.observe_pair(pair(5, "0.50", "0.50"));
        assert_eq!(analysis.episodes.len(), 2);
    }

    #[test]
    fn pair_parser_sorts_assets_without_claiming_unverified_top_size() {
        let event = PriceChangeEvent {
            market: "condition".to_owned(),
            timestamp: "7".to_owned(),
            price_changes: vec![
                PriceChange {
                    asset_id: "b".to_owned(),
                    price: price("0.4"),
                    size: size("12"),
                    side: Side::Sell,
                    hash: Some("hb".to_owned()),
                    best_bid: Some(price("0.39")),
                    best_ask: Some(price("0.4")),
                },
                PriceChange {
                    asset_id: "a".to_owned(),
                    price: price("0.59"),
                    size: size("10"),
                    side: Side::Sell,
                    hash: Some("ha".to_owned()),
                    best_bid: Some(price("0.58")),
                    best_ask: Some(price("0.59")),
                },
            ],
        };
        let observation = pair_observation(event, 10, source(1)).unwrap().unwrap();
        assert_eq!(observation.asset_a, "a");
        assert_eq!(observation.asset_b, "b");
        assert_eq!(observation.sum_scaled(), 990_000);
        let output = analysis().output_observation(&observation, "opportunity");
        assert_eq!(output.direct_top_size_a, None);
        assert_eq!(output.direct_top_size_b, None);
        assert_eq!(output.gross_edge_capacity, None);
    }

    #[test]
    fn missing_ask_or_third_asset_is_not_an_atomic_pair() {
        let change = |asset: &str, ask: Option<Price>| PriceChange {
            asset_id: asset.to_owned(),
            price: price("0.5"),
            size: size("1"),
            side: Side::Buy,
            hash: None,
            best_bid: None,
            best_ask: ask,
        };
        let missing = PriceChangeEvent {
            market: "condition".to_owned(),
            timestamp: "1".to_owned(),
            price_changes: vec![change("a", Some(price("0.5"))), change("b", None)],
        };
        assert!(pair_observation(missing, 1, source(1)).unwrap().is_none());
        let third = PriceChangeEvent {
            market: "condition".to_owned(),
            timestamp: "2".to_owned(),
            price_changes: vec![
                change("a", Some(price("0.3"))),
                change("b", Some(price("0.3"))),
                change("c", Some(price("0.3"))),
            ],
        };
        assert!(pair_observation(third, 2, source(2)).unwrap().is_none());
    }

    #[test]
    fn incomplete_pair_event_censors_an_open_episode() {
        let mut analysis = analysis();
        analysis.observe_pair(pair(1, "0.50", "0.50"));
        analysis.observe_pair(pair(2, "0.49", "0.50"));
        let incomplete = PriceChangeEvent {
            market: "condition".to_owned(),
            timestamp: "3".to_owned(),
            price_changes: vec![PriceChange {
                asset_id: "a".to_owned(),
                price: price("0.49"),
                size: size("1"),
                side: Side::Buy,
                hash: None,
                best_bid: Some(price("0.48")),
                best_ask: Some(price("0.49")),
            }],
        };
        analysis
            .process_event(MarketEvent::PriceChange(incomplete), 3, source(3))
            .unwrap();
        assert_eq!(analysis.episodes.len(), 1);
        assert!(analysis.episodes[0].right_censored);
        assert_eq!(
            analysis.episodes[0].censor_reason.as_deref(),
            Some("incomplete_pair_event")
        );
    }

    #[test]
    fn duplicate_event_fingerprints_receive_stable_occurrences() {
        let mut analysis = analysis();
        analysis.observe_pair(pair(1, "0.50", "0.50"));
        let mut first = pair(2, "0.49", "0.50");
        first.fingerprint = [9; 32];
        let mut second = first.clone();
        second.recv_ts_us = 3;
        analysis.observe_pair(first);
        analysis.observe_pair(second);
        assert_eq!(analysis.observations[0].fingerprint_output_occurrence, 0);
        assert_eq!(analysis.observations[1].fingerprint_output_occurrence, 1);
    }

    #[test]
    fn non_candidate_history_does_not_accumulate_fingerprint_state() {
        let mut analysis = analysis();
        for recv_ts_us in 1..=10_000 {
            let mut observation = pair(recv_ts_us, "0.50", "0.50");
            observation.fingerprint = Sha256::digest(recv_ts_us.to_be_bytes()).into();
            analysis.observe_pair(observation);
        }
        assert!(analysis.observations.is_empty());
        assert!(analysis.output_fingerprint_occurrences.is_empty());
    }

    #[test]
    fn fingerprint_distinguishes_same_top_different_change_fragments() {
        let event = |size_value: &str| PriceChangeEvent {
            market: "condition".to_owned(),
            timestamp: "7".to_owned(),
            price_changes: vec![
                PriceChange {
                    asset_id: "a".to_owned(),
                    price: price("0.4"),
                    size: size(size_value),
                    side: Side::Buy,
                    hash: Some("ha".to_owned()),
                    best_bid: Some(price("0.4")),
                    best_ask: Some(price("0.41")),
                },
                PriceChange {
                    asset_id: "b".to_owned(),
                    price: price("0.58"),
                    size: size("1"),
                    side: Side::Sell,
                    hash: Some("hb".to_owned()),
                    best_bid: Some(price("0.57")),
                    best_ask: Some(price("0.58")),
                },
            ],
        };
        assert_ne!(
            price_change_fingerprint(&event("1")),
            price_change_fingerprint(&event("2"))
        );
    }

    #[test]
    fn real_raw_segment_manifest_shape_is_accepted() {
        let (_root, manifest) = closed_epoch_fixture("raw_segment");
        let group = read_epoch_manifest(&manifest).unwrap();
        assert_eq!(group.evidence_tier, EvidenceTier::AtomicRawManagedClosed);
        assert_eq!(group.files.len(), 1);
        assert_eq!(group.files[0].segment, Some(0));
    }

    #[test]
    fn obsolete_raw_manifest_kind_is_rejected() {
        let (_root, manifest) = closed_epoch_fixture("raw");
        let error = read_epoch_manifest(&manifest).unwrap_err();
        assert!(error.to_string().contains("unknown epoch file kind"));
    }

    #[test]
    fn scaled_formatter_never_uses_floating_point() {
        assert_eq!(format_scaled(0), "0");
        assert_eq!(format_scaled(1), "0.000001");
        assert_eq!(format_scaled(990_000), "0.99");
        assert_eq!(format_scaled(1_000_000), "1");
        assert_eq!(format_scaled(12_345_678), "12.345678");
    }
}
