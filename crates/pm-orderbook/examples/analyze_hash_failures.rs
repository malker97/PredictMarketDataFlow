//! One-shot forensic analysis for T3.2a hash failures.
//!
//! The recording contains many assets, while T1.4's `OrderBookReplayer` intentionally owns one
//! book. This tool fans each recorded event out to one replayer per target asset, preserving the
//! physical recording order and the T1.4/T1.3 application semantics. It then computes
//! counterfactual official summary hashes outside product code to classify every mismatch.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::error::Error;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Cursor, Read};
use std::path::{Component, Path, PathBuf};

use pm_core::types::events::{
    BestBidAskEvent, BookEvent, LastTradePriceEvent, MarketEvent, MarketEventFrame, PriceChange,
    PriceChangeEvent, Side, TickSizeChangeEvent,
};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, LastTradePrice, Price, Size};
use pm_orderbook::replay::{OrderBookReplayer, ReplayReport};
use pm_orderbook::{
    generate_orderbook_summary_hash, DirtyReason, OrderBook, OrderBookCounters, SyncState,
};
use serde::Deserialize;
use sha2::{Digest, Sha256};

const DEFAULT_RECORDING: &str = "data/recordings/smoke-20260724-crypto-hourly.jsonl";

type AnyError = Box<dyn Error>;

fn main() -> Result<(), AnyError> {
    let mut path = None;
    let mut epoch_manifest = None;
    let mut policy = ReplayPolicy::LiveRestEpoch;
    let mut arguments = env::args().skip(1);
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--raw-t1.4" => policy = ReplayPolicy::RawT14,
            "--epoch-manifest" => {
                let value = arguments.next().ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--epoch-manifest requires a path",
                    )
                })?;
                if epoch_manifest.replace(value).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "--epoch-manifest may be specified only once",
                    )
                    .into());
                }
            }
            _ if argument.starts_with('-') => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("unknown argument {argument:?}"),
                )
                .into());
            }
            _ => {
                if path.replace(argument).is_some() {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "only one recording path may be specified",
                    )
                    .into());
                }
            }
        }
    }
    if path.is_some() && epoch_manifest.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "use either a recording path or --epoch-manifest, not both",
        )
        .into());
    }
    let input = if let Some(manifest) = epoch_manifest {
        RecordingInput::from_epoch_manifest(Path::new(&manifest))?
    } else {
        let path = path.unwrap_or_else(|| DEFAULT_RECORDING.to_owned());
        RecordingInput {
            label: path.clone(),
            files: vec![RecordingFile {
                path: PathBuf::from(path),
                expected: None,
            }],
        }
    };
    let auxiliary = index_auxiliary_observations(&input)?;
    let analysis = analyze_recording(&input, &auxiliary, policy)?;
    analysis.print(&input.label);
    Ok(())
}

#[derive(Debug)]
struct RecordingInput {
    label: String,
    files: Vec<RecordingFile>,
}

#[derive(Debug)]
struct RecordingFile {
    path: PathBuf,
    expected: Option<ExpectedRecordingFile>,
}

#[derive(Debug)]
struct ExpectedRecordingFile {
    bytes: u64,
    sha256: String,
    identity: FileIdentity,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct FileIdentity {
    device: u64,
    inode: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EpochReplayManifest {
    schema_version: u8,
    kind: String,
    source: String,
    epoch: u64,
    run_id: String,
    started_at_ms: u64,
    closed_at_ms: u64,
    epoch_dir: String,
    total_bytes: u64,
    files: Vec<EpochReplayFile>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EpochReplayFile {
    kind: String,
    relative_path: String,
    segment: Option<u64>,
    bytes: u64,
    sha256: String,
}

impl RecordingInput {
    fn from_epoch_manifest(path: &Path) -> Result<Self, AnyError> {
        let (manifest_path, manifest) = read_epoch_manifest(path)?;
        validate_safe_component(&manifest.source, "source")?;
        validate_safe_component(&manifest.run_id, "run_id")?;
        if manifest.schema_version != 1
            || manifest.kind != "epoch_closed"
            || manifest.epoch == 0
            || manifest.closed_at_ms < manifest.started_at_ms
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest is not a supported closed recording epoch",
            )
            .into());
        }
        let manifests = manifest_path
            .parent()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "manifest has no parent"))?;
        let source_root = manifests.parent().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "manifest is outside a source layout",
            )
        })?;
        if manifests.file_name().and_then(|name| name.to_str()) != Some("manifests")
            || source_root.file_name().and_then(|name| name.to_str())
                != Some(manifest.source.as_str())
            || source_root
                .parent()
                .and_then(Path::file_name)
                .and_then(|name| name.to_str())
                != Some(".pm-recording-v1")
            || manifest_path.file_name().and_then(|name| name.to_str())
                != Some(format!("epoch-{:020}.closed.json", manifest.epoch).as_str())
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "closed manifest path did not match its source and epoch",
            )
            .into());
        }
        let epoch_name = format!("epoch-{:020}-{}", manifest.epoch, manifest.run_id);
        if manifest.epoch_dir != format!("epochs/{epoch_name}") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "closed manifest epoch_dir did not match its identity",
            )
            .into());
        }
        let epoch_dir = source_root.join("epochs").join(&epoch_name);
        let epoch_metadata = std::fs::symlink_metadata(&epoch_dir)?;
        if epoch_metadata.file_type().is_symlink() || !epoch_metadata.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "epoch directory must be a regular non-symlink directory",
            )
            .into());
        }
        if epoch_dir.canonicalize()? != epoch_dir {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "epoch directory contains a symlink or non-canonical component",
            )
            .into());
        }
        if manifests
            .join(format!("epoch-{:020}.deleted.json", manifest.epoch))
            .exists()
        {
            return Err(
                io::Error::new(io::ErrorKind::NotFound, "epoch was already deleted").into(),
            );
        }
        let mut raw = BTreeMap::<u64, RecordingFile>::new();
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
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "epoch manifest contains an unsafe relative path",
                )
                .into());
            }
            let file_path = epoch_dir.join(relative);
            if !expected_files.insert(file.relative_path.clone()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "closed manifest repeated an epoch file",
                )
                .into());
            }
            let metadata = std::fs::symlink_metadata(&file_path)?;
            if metadata.file_type().is_symlink()
                || !metadata.is_file()
                || metadata.len() != file.bytes
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("epoch file changed after close: {}", file_path.display()),
                )
                .into());
            }
            if !valid_sha256(&file.sha256) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("epoch file has an invalid SHA-256: {}", file_path.display()),
                )
                .into());
            }
            total_bytes = total_bytes.checked_add(file.bytes).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "epoch byte total overflowed")
            })?;
            match file.kind.as_str() {
                "raw_segment" => {
                    let segment = file.segment.ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "raw segment omitted its number")
                    })?;
                    let expected = if segment == 0 {
                        format!("{}.jsonl", manifest.source)
                    } else {
                        format!("{}.jsonl.{segment:06}", manifest.source)
                    };
                    if file.relative_path != expected
                        || raw
                            .insert(
                                segment,
                                RecordingFile {
                                    path: file_path,
                                    expected: Some(ExpectedRecordingFile {
                                        bytes: file.bytes,
                                        sha256: file.sha256.clone(),
                                        identity: file_identity(&metadata),
                                    }),
                                },
                            )
                            .is_some()
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "raw segment name or number was invalid",
                        )
                        .into());
                    }
                }
                "raw_index" => {
                    index_count = index_count.saturating_add(1);
                    if file.segment.is_some()
                        || file.relative_path != format!("{}.jsonl.index.jsonl", manifest.source)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "raw index manifest entry was invalid",
                        )
                        .into());
                    }
                    verify_manifest_auxiliary_file(
                        &file_path,
                        &ExpectedRecordingFile {
                            bytes: file.bytes,
                            sha256: file.sha256.clone(),
                            identity: file_identity(&metadata),
                        },
                    )?;
                }
                "reference_journal" => {
                    journal_count = journal_count.saturating_add(1);
                    if file.segment.is_some()
                        || file.relative_path
                            != format!("{}.reference-journal-v1.jsonl", manifest.source)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "reference journal manifest entry was invalid",
                        )
                        .into());
                    }
                    verify_manifest_auxiliary_file(
                        &file_path,
                        &ExpectedRecordingFile {
                            bytes: file.bytes,
                            sha256: file.sha256.clone(),
                            identity: file_identity(&metadata),
                        },
                    )?;
                }
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "closed manifest contained an unknown file kind",
                    )
                    .into());
                }
            }
        }
        for entry in std::fs::read_dir(&epoch_dir)? {
            let entry = entry?;
            let name = entry.file_name().into_string().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "epoch file name was not UTF-8")
            })?;
            let file_type = entry.file_type()?;
            if file_type.is_symlink() || !file_type.is_file() || !expected_files.contains(&name) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "unmanifested or unsafe epoch file: {}",
                        entry.path().display()
                    ),
                )
                .into());
            }
        }
        if raw.is_empty()
            || index_count != 1
            || journal_count != 1
            || total_bytes != manifest.total_bytes
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "closed manifest omitted required files or had the wrong byte total",
            )
            .into());
        }
        for (expected, actual) in (0_u64..).zip(raw.keys().copied()) {
            if expected != actual {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("raw segment gap: expected {expected}, found {actual}"),
                )
                .into());
            }
        }
        Ok(Self {
            label: format!(
                "epoch_manifest={} source={} epoch={} run_id={}",
                manifest_path.display(),
                manifest.source,
                manifest.epoch,
                manifest.run_id
            ),
            files: raw.into_values().collect(),
        })
    }
}

fn read_epoch_manifest(path: &Path) -> Result<(PathBuf, EpochReplayManifest), AnyError> {
    let path_before = fs::symlink_metadata(path)?;
    if path_before.file_type().is_symlink() || !path_before.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "epoch manifest must be a regular non-symlink file",
        )
        .into());
    }
    let mut file = File::open(path)?;
    let opened_before = file.metadata()?;
    if !opened_before.is_file() || !same_file_identity(&path_before, &opened_before) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "epoch manifest changed while it was opened",
        )
        .into());
    }
    let manifest_path = path.canonicalize()?;
    let canonical_before = fs::symlink_metadata(&manifest_path)?;
    if !canonical_before.is_file() || !same_file_identity(&opened_before, &canonical_before) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "epoch manifest canonical path changed while it was opened",
        )
        .into());
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    let path_after = fs::symlink_metadata(path)?;
    let canonical_after = fs::symlink_metadata(&manifest_path)?;
    let opened_after = file.metadata()?;
    let actual_bytes = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if path_after.file_type().is_symlink()
        || !path_after.is_file()
        || !canonical_after.is_file()
        || !same_file_identity(&path_before, &path_after)
        || !same_file_identity(&canonical_before, &canonical_after)
        || !same_file_identity(&opened_before, &opened_after)
        || opened_after.len() != actual_bytes
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "epoch manifest changed while it was read",
        )
        .into());
    }
    Ok((manifest_path, serde_json::from_slice(&bytes)?))
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

struct OpenedManifestFile {
    path_before: fs::Metadata,
    opened_before: fs::Metadata,
    reader: DigestingReader<File>,
}

struct DigestingReader<R> {
    inner: R,
    hasher: Sha256,
    bytes: u64,
}

impl<R> DigestingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes: 0,
        }
    }

    fn finish(self) -> (R, u64, String) {
        (self.inner, self.bytes, hex::encode(self.hasher.finalize()))
    }
}

impl<R: Read> Read for DigestingReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buffer)?;
        self.hasher.update(&buffer[..read]);
        self.bytes = self
            .bytes
            .checked_add(u64::try_from(read).unwrap_or(u64::MAX))
            .ok_or_else(|| io::Error::other("recording byte count overflowed"))?;
        Ok(read)
    }
}

fn verify_manifest_auxiliary_file(
    path: &Path,
    expected: &ExpectedRecordingFile,
) -> Result<(), AnyError> {
    let OpenedManifestFile {
        path_before,
        opened_before,
        mut reader,
    } = open_manifest_file(path, expected)?;
    io::copy(&mut reader, &mut io::sink())?;
    finish_manifest_file(path, expected, path_before, opened_before, reader)
}

fn open_manifest_file(
    path: &Path,
    expected: &ExpectedRecordingFile,
) -> Result<OpenedManifestFile, AnyError> {
    let path_before = fs::symlink_metadata(path)?;
    if path_before.file_type().is_symlink()
        || !path_before.is_file()
        || path_before.len() != expected.bytes
        || file_identity(&path_before) != expected.identity
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "epoch file changed after manifest validation: {}",
                path.display()
            ),
        )
        .into());
    }
    let file = File::open(path)?;
    let opened_before = file.metadata()?;
    if !opened_before.is_file()
        || !same_file_identity(&path_before, &opened_before)
        || opened_before.len() != expected.bytes
        || file_identity(&opened_before) != expected.identity
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("epoch file changed while it was opened: {}", path.display()),
        )
        .into());
    }
    Ok(OpenedManifestFile {
        path_before,
        opened_before,
        reader: DigestingReader::new(file),
    })
}

fn finish_manifest_file(
    path: &Path,
    expected: &ExpectedRecordingFile,
    path_before: fs::Metadata,
    opened_before: fs::Metadata,
    reader: DigestingReader<File>,
) -> Result<(), AnyError> {
    let (file, actual_bytes, actual_sha256) = reader.finish();
    let path_after = fs::symlink_metadata(path)?;
    let opened_after = file.metadata()?;
    if path_after.file_type().is_symlink()
        || !path_after.is_file()
        || !same_file_identity(&path_before, &path_after)
        || !same_file_identity(&opened_before, &opened_after)
        || file_identity(&path_after) != expected.identity
        || file_identity(&opened_after) != expected.identity
        || opened_after.len() != actual_bytes
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "epoch file changed while it was replayed: {}",
                path.display()
            ),
        )
        .into());
    }
    if actual_bytes != expected.bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "epoch file byte length changed after close: {}",
                path.display()
            ),
        )
        .into());
    }
    if actual_sha256 != expected.sha256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("epoch file digest changed after close: {}", path.display()),
        )
        .into());
    }
    Ok(())
}

#[cfg(unix)]
fn file_identity(metadata: &fs::Metadata) -> FileIdentity {
    use std::os::unix::fs::MetadataExt;

    FileIdentity {
        device: metadata.dev(),
        inode: metadata.ino(),
    }
}

#[cfg(not(unix))]
fn file_identity(metadata: &fs::Metadata) -> FileIdentity {
    FileIdentity {
        device: 0,
        inode: metadata.len(),
    }
}

fn same_file_identity(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    file_identity(left) == file_identity(right)
}

fn validate_safe_component(value: &str, label: &str) -> Result<(), AnyError> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("manifest {label} is not a safe path component"),
        )
        .into());
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Location {
    line: usize,
    event_index: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WireOrder {
    Ascending,
    Descending,
}

impl WireOrder {
    fn infer(levels: &[BookLevel]) -> Option<Self> {
        levels
            .windows(2)
            .find_map(|pair| match pair[0].price.cmp(&pair[1].price) {
                Ordering::Less => Some(Self::Ascending),
                Ordering::Greater => Some(Self::Descending),
                Ordering::Equal => None,
            })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LastTradeSource {
    WsLastTradePrice,
    WsBook,
    RestBook,
}

impl LastTradeSource {
    const fn label(self) -> &'static str {
        match self {
            Self::WsLastTradePrice => "ws_last_trade_price",
            Self::WsBook => "ws_book",
            Self::RestBook => "rest_book",
        }
    }
}

#[derive(Clone, Debug)]
struct LastTradeObservation {
    location: Location,
    recv_ts_us: u64,
    value: LastTradePrice,
    source: LastTradeSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TickSource {
    WsTickSizeChange,
    WsBook,
    RestBook,
}

impl TickSource {
    const fn label(self) -> &'static str {
        match self {
            Self::WsTickSizeChange => "ws_tick_size_change",
            Self::WsBook => "ws_book",
            Self::RestBook => "rest_book",
        }
    }
}

#[derive(Clone, Debug)]
struct TickObservation {
    location: Location,
    recv_ts_us: u64,
    value: Price,
    source: TickSource,
}

#[derive(Clone, Debug)]
struct PriceBatchObservation {
    location: Location,
    recv_ts_us: u64,
    market: String,
    timestamp: String,
    changes: Vec<PriceChange>,
    hash: Option<String>,
}

#[derive(Clone, Debug)]
struct RestSnapshotObservation {
    location: Location,
    recv_ts_us: u64,
    snapshot: OrderBookResponse,
}

#[derive(Default)]
struct AuxiliaryIndex {
    last_trades: BTreeMap<String, Vec<LastTradeObservation>>,
    ticks: BTreeMap<String, Vec<TickObservation>>,
    price_batches: BTreeMap<String, Vec<PriceBatchObservation>>,
    rest_snapshots: BTreeMap<String, Vec<RestSnapshotObservation>>,
}

fn index_auxiliary_observations(input: &RecordingInput) -> Result<AuxiliaryIndex, AnyError> {
    let mut index = AuxiliaryIndex::default();
    visit_recording_lines(input, |line_number, line| {
        match line.kind {
            RecordingKind::WsEvent => {
                let frame: MarketEventFrame =
                    decode_payload(line.payload, line_number, "ws_event")?;
                for (event_index, event) in frame_events(frame).into_iter().enumerate() {
                    let location = Location {
                        line: line_number,
                        event_index,
                    };
                    match event {
                        MarketEvent::Book(snapshot) => {
                            if let Some(value) = snapshot.last_trade_price {
                                index
                                    .last_trades
                                    .entry(snapshot.asset_id.clone())
                                    .or_default()
                                    .push(LastTradeObservation {
                                        location,
                                        recv_ts_us: line.recv_ts_us,
                                        value,
                                        source: LastTradeSource::WsBook,
                                    });
                            }
                            if let Some(value) = snapshot.tick_size {
                                index.ticks.entry(snapshot.asset_id).or_default().push(
                                    TickObservation {
                                        location,
                                        recv_ts_us: line.recv_ts_us,
                                        value,
                                        source: TickSource::WsBook,
                                    },
                                );
                            }
                        }
                        MarketEvent::LastTradePrice(event) => {
                            index.last_trades.entry(event.asset_id).or_default().push(
                                LastTradeObservation {
                                    location,
                                    recv_ts_us: line.recv_ts_us,
                                    value: event.price.into(),
                                    source: LastTradeSource::WsLastTradePrice,
                                },
                            );
                        }
                        MarketEvent::TickSizeChange(event) => {
                            let observations = index.ticks.entry(event.asset_id).or_default();
                            observations.push(TickObservation {
                                location,
                                recv_ts_us: line.recv_ts_us,
                                value: event.old_tick_size,
                                source: TickSource::WsTickSizeChange,
                            });
                            observations.push(TickObservation {
                                location,
                                recv_ts_us: line.recv_ts_us,
                                value: event.new_tick_size,
                                source: TickSource::WsTickSizeChange,
                            });
                        }
                        MarketEvent::PriceChange(event) => {
                            let assets = event
                                .price_changes
                                .iter()
                                .map(|change| change.asset_id.clone())
                                .collect::<BTreeSet<_>>();
                            for asset_id in assets {
                                let changes = event
                                    .price_changes
                                    .iter()
                                    .filter(|change| change.asset_id == asset_id)
                                    .cloned()
                                    .collect::<Vec<_>>();
                                let hash = common_change_hash(&changes);
                                index.price_batches.entry(asset_id).or_default().push(
                                    PriceBatchObservation {
                                        location,
                                        recv_ts_us: line.recv_ts_us,
                                        market: event.market.clone(),
                                        timestamp: event.timestamp.clone(),
                                        changes,
                                        hash,
                                    },
                                );
                            }
                        }
                        MarketEvent::BestBidAsk(_)
                        | MarketEvent::NewMarket(_)
                        | MarketEvent::MarketResolved(_) => {}
                    }
                }
            }
            RecordingKind::RestBook => {
                let snapshot: OrderBookResponse =
                    decode_payload(line.payload, line_number, "rest_book")?;
                let location = Location {
                    line: line_number,
                    event_index: 0,
                };
                if let Some(value) = snapshot.last_trade_price {
                    index
                        .last_trades
                        .entry(snapshot.asset_id.clone())
                        .or_default()
                        .push(LastTradeObservation {
                            location,
                            recv_ts_us: line.recv_ts_us,
                            value,
                            source: LastTradeSource::RestBook,
                        });
                }
                index
                    .ticks
                    .entry(snapshot.asset_id.clone())
                    .or_default()
                    .push(TickObservation {
                        location,
                        recv_ts_us: line.recv_ts_us,
                        value: snapshot.tick_size,
                        source: TickSource::RestBook,
                    });
                index
                    .rest_snapshots
                    .entry(snapshot.asset_id.clone())
                    .or_default()
                    .push(RestSnapshotObservation {
                        location,
                        recv_ts_us: line.recv_ts_us,
                        snapshot,
                    });
            }
        }
        Ok(())
    })?;
    Ok(index)
}

fn visit_recording_lines(
    input: &RecordingInput,
    mut visitor: impl FnMut(usize, RecordingLine) -> Result<(), AnyError>,
) -> Result<(), AnyError> {
    if input.files.is_empty() {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "recording input is empty").into());
    }
    let mut global_line = 0_usize;
    for recording_file in &input.files {
        if let Some(expected) = recording_file.expected.as_ref() {
            visit_manifest_recording_file(
                recording_file,
                expected,
                &mut global_line,
                &mut visitor,
            )?;
        } else {
            let mut reader = BufReader::new(File::open(&recording_file.path)?);
            visit_reader_lines(&mut reader, &mut global_line, &mut visitor)?;
        }
    }
    Ok(())
}

fn visit_manifest_recording_file(
    recording_file: &RecordingFile,
    expected: &ExpectedRecordingFile,
    global_line: &mut usize,
    visitor: &mut impl FnMut(usize, RecordingLine) -> Result<(), AnyError>,
) -> Result<(), AnyError> {
    let OpenedManifestFile {
        path_before,
        opened_before,
        reader,
    } = open_manifest_file(&recording_file.path, expected)?;
    let mut reader = BufReader::new(reader);
    visit_reader_lines(&mut reader, global_line, visitor)?;
    finish_manifest_file(
        &recording_file.path,
        expected,
        path_before,
        opened_before,
        reader.into_inner(),
    )
}

fn visit_reader_lines(
    reader: &mut impl BufRead,
    global_line: &mut usize,
    visitor: &mut impl FnMut(usize, RecordingLine) -> Result<(), AnyError>,
) -> Result<(), AnyError> {
    let mut text = String::new();
    loop {
        text.clear();
        if reader.read_line(&mut text)? == 0 {
            return Ok(());
        }
        *global_line = global_line.saturating_add(1);
        if text.trim().is_empty() {
            continue;
        }
        visitor(*global_line, decode_recording_line(&text, *global_line)?)?;
    }
}

#[derive(Clone, Debug, Default)]
struct HashMetadata {
    min_order_size: Option<Size>,
    tick_size: Option<Price>,
    neg_risk: Option<bool>,
    last_trade_price: Option<LastTradePrice>,
    bid_order: Option<WireOrder>,
    ask_order: Option<WireOrder>,
}

impl HashMetadata {
    fn install_ws_snapshot(&mut self, snapshot: &BookEvent, same_instrument: bool) {
        if !same_instrument {
            *self = Self::default();
        }
        self.min_order_size = snapshot.min_order_size.or(self.min_order_size);
        self.tick_size = snapshot.tick_size.or(self.tick_size);
        self.neg_risk = snapshot.neg_risk.or(self.neg_risk);
        self.last_trade_price = snapshot.last_trade_price.or(self.last_trade_price);
        self.bid_order = WireOrder::infer(&snapshot.bids).or(self.bid_order);
        self.ask_order = WireOrder::infer(&snapshot.asks).or(self.ask_order);
    }

    fn install_rest_snapshot(&mut self, snapshot: &OrderBookResponse, same_instrument: bool) {
        if !same_instrument {
            *self = Self::default();
        }
        self.min_order_size = Some(snapshot.min_order_size);
        self.tick_size = Some(snapshot.tick_size);
        self.neg_risk = Some(snapshot.neg_risk);
        self.last_trade_price = snapshot.last_trade_price.or(self.last_trade_price);
        self.bid_order = WireOrder::infer(&snapshot.bids).or(self.bid_order);
        self.ask_order = WireOrder::infer(&snapshot.asks).or(self.ask_order);
    }
}

#[derive(Clone, Debug)]
struct SummaryState {
    market: String,
    asset_id: String,
    timestamp: String,
    bids: BTreeMap<Price, Size>,
    asks: BTreeMap<Price, Size>,
    metadata: HashMetadata,
}

impl SummaryState {
    fn from_book(book: &OrderBook, metadata: &HashMetadata) -> Option<Self> {
        Some(Self {
            market: book.market().to_owned(),
            asset_id: book.asset_id().to_owned(),
            timestamp: book.timestamp()?.to_owned(),
            bids: book.bids().clone(),
            asks: book.asks().clone(),
            metadata: metadata.clone(),
        })
    }

    fn apply_change(&mut self, change: &PriceChange) {
        let levels = match change.side {
            Side::Buy => &mut self.bids,
            Side::Sell => &mut self.asks,
        };
        levels.remove(&change.price);
        if change.size != Size::ZERO {
            levels.insert(change.price, change.size);
        }
    }

    fn calculate_hash(&self) -> Option<String> {
        let snapshot = OrderBookResponse {
            market: self.market.clone(),
            asset_id: self.asset_id.clone(),
            timestamp: self.timestamp.clone(),
            hash: String::new(),
            bids: ordered_levels(
                &self.bids,
                self.metadata.bid_order.unwrap_or(WireOrder::Descending),
            ),
            asks: ordered_levels(
                &self.asks,
                self.metadata.ask_order.unwrap_or(WireOrder::Ascending),
            ),
            min_order_size: self.metadata.min_order_size?,
            tick_size: self.metadata.tick_size?,
            neg_risk: self.metadata.neg_risk?,
            last_trade_price: self.metadata.last_trade_price,
        };
        generate_orderbook_summary_hash(&snapshot).ok()
    }

    fn best_bid(&self) -> Option<Price> {
        self.bids.last_key_value().map(|(&price, _)| price)
    }

    fn best_ask(&self) -> Option<Price> {
        self.asks.first_key_value().map(|(&price, _)| price)
    }
}

fn ordered_levels(levels: &BTreeMap<Price, Size>, order: WireOrder) -> Vec<BookLevel> {
    match order {
        WireOrder::Ascending => levels
            .iter()
            .map(|(&price, &size)| BookLevel { price, size })
            .collect(),
        WireOrder::Descending => levels
            .iter()
            .rev()
            .map(|(&price, &size)| BookLevel { price, size })
            .collect(),
    }
}

#[derive(Clone, Debug)]
struct IgnoredEvent {
    location: Location,
    recv_ts_us: u64,
}

#[derive(Clone, Debug)]
struct BufferedPriceChange {
    location: Location,
    timestamp: String,
    changes: Vec<PriceChange>,
}

#[derive(Clone, Debug)]
struct RecoveryWindow {
    rest_line: usize,
    snapshot_timestamp: String,
    rejected_changes: Vec<BufferedPriceChange>,
}

#[derive(Default)]
struct AssetState {
    replayer: OrderBookReplayer,
    metadata: HashMetadata,
    last_target_recv_ts_us: Option<u64>,
    last_verified_location: Option<Location>,
    last_ignored_last_trade: Option<IgnoredEvent>,
    last_ignored_best_bid_ask: Option<IgnoredEvent>,
    rejected_while_unsynced: Vec<BufferedPriceChange>,
    recovery_window: Option<RecoveryWindow>,
}

#[derive(Clone, Debug)]
struct CandidateMatch {
    line: usize,
    delta_us: i128,
    value: String,
    source: &'static str,
}

impl CandidateMatch {
    const fn is_prior(&self) -> bool {
        self.delta_us <= 0
    }
}

#[derive(Clone, Debug)]
struct RecoveryGapMatch {
    rest_line: usize,
    snapshot_timestamp: String,
    first_rejected_line: usize,
    last_rejected_line: usize,
    rejected_count: usize,
    replayed_count: usize,
    timestamp_rule: &'static str,
}

#[derive(Clone, Debug)]
struct MultiEventBatchMatch {
    first_line: usize,
    final_line: usize,
    event_count: usize,
    level_change_count: usize,
    span_us: u64,
    last_trade_override: Option<String>,
    last_trade_source: Option<&'static str>,
}

#[derive(Clone, Debug)]
struct RestSnapshotMatch {
    line: usize,
    delta_us: i128,
    timestamp: String,
    bid_level_differences: usize,
    ask_level_differences: usize,
    last_trade_price: String,
}

#[derive(Clone, Debug)]
struct FailureRecord {
    location: Location,
    recv_ts_us: u64,
    event_type: &'static str,
    asset_id: String,
    market: String,
    expected: String,
    actual: String,
    classification: &'static str,
    frame_event_count: usize,
    frame_asset_count: usize,
    price_change_count: usize,
    matching_change_count: usize,
    interval_us: Option<u64>,
    ignored_last_trade_since_verified: bool,
    ignored_best_bid_ask_since_verified: bool,
    declared_top_matches_local: Option<bool>,
    last_trade_match: Option<CandidateMatch>,
    tick_match: Option<CandidateMatch>,
    recovery_gap_match: Option<RecoveryGapMatch>,
    multi_event_batch_match: Option<MultiEventBatchMatch>,
    rest_snapshot_match: Option<RestSnapshotMatch>,
    timestamp: String,
    last_trade_price: String,
    tick_size: String,
    best_bid: String,
    best_ask: String,
    bid_levels: usize,
    ask_levels: usize,
}

#[derive(Default)]
struct PriceChangeStats {
    target_applications: u64,
    single_entry_events: u64,
    multi_entry_events: u64,
    same_asset_multi_events: u64,
    same_asset_conflicting_hash_events: u64,
    same_asset_all_prefix_hashes_match: u64,
    conflicting_hash_rejections: u64,
}

struct Analysis {
    replay_policy: ReplayPolicy,
    lines_processed: usize,
    assets: BTreeMap<String, AssetState>,
    hash_succeeded: u64,
    hash_failed: u64,
    rejected: u64,
    unverified: u64,
    hash_success_by_event: BTreeMap<&'static str, u64>,
    hash_failure_by_event: BTreeMap<&'static str, u64>,
    failures: Vec<FailureRecord>,
    reconstruction_disagreements: u64,
    price_change_stats: PriceChangeStats,
    rest_snapshot_rollbacks: u64,
    last_trade_events: u64,
    ignored_best_bid_ask_events: u64,
    tick_size_change_events: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplayPolicy {
    RawT14,
    LiveRestEpoch,
}

impl ReplayPolicy {
    const fn label(self) -> &'static str {
        match self {
            Self::RawT14 => "raw_t1.4_snapshot_epoch",
            Self::LiveRestEpoch => "t1.4_with_live_rest_epoch",
        }
    }
}

impl Analysis {
    fn new(replay_policy: ReplayPolicy) -> Self {
        Self {
            replay_policy,
            lines_processed: 0,
            assets: BTreeMap::new(),
            hash_succeeded: 0,
            hash_failed: 0,
            rejected: 0,
            unverified: 0,
            hash_success_by_event: BTreeMap::new(),
            hash_failure_by_event: BTreeMap::new(),
            failures: Vec::new(),
            reconstruction_disagreements: 0,
            price_change_stats: PriceChangeStats::default(),
            rest_snapshot_rollbacks: 0,
            last_trade_events: 0,
            ignored_best_bid_ask_events: 0,
            tick_size_change_events: 0,
        }
    }
}

fn analyze_recording(
    input: &RecordingInput,
    auxiliary: &AuxiliaryIndex,
    replay_policy: ReplayPolicy,
) -> Result<Analysis, AnyError> {
    let mut analysis = Analysis::new(replay_policy);
    visit_recording_lines(input, |line_number, line| {
        analysis.lines_processed += 1;

        match line.kind {
            RecordingKind::WsEvent => {
                let frame: MarketEventFrame =
                    decode_payload(line.payload, line_number, "ws_event")?;
                let events = frame_events(frame);
                let frame_event_count = events.len();
                let frame_asset_count = frame_assets(&events).len();
                for (event_index, event) in events.into_iter().enumerate() {
                    let context = EventContext {
                        location: Location {
                            line: line_number,
                            event_index,
                        },
                        recv_ts_us: line.recv_ts_us,
                        frame_event_count,
                        frame_asset_count,
                    };
                    analysis.process_ws_event(event, context, auxiliary)?;
                }
            }
            RecordingKind::RestBook => {
                let snapshot: OrderBookResponse =
                    decode_payload(line.payload, line_number, "rest_book")?;
                let context = EventContext {
                    location: Location {
                        line: line_number,
                        event_index: 0,
                    },
                    recv_ts_us: line.recv_ts_us,
                    frame_event_count: 1,
                    frame_asset_count: 1,
                };
                analysis.process_rest_snapshot(snapshot, context)?;
            }
        }
        Ok(())
    })?;
    Ok(analysis)
}

#[derive(Clone, Copy)]
struct EventContext {
    location: Location,
    recv_ts_us: u64,
    frame_event_count: usize,
    frame_asset_count: usize,
}

impl Analysis {
    fn process_ws_event(
        &mut self,
        event: MarketEvent,
        context: EventContext,
        auxiliary: &AuxiliaryIndex,
    ) -> Result<(), AnyError> {
        match event {
            MarketEvent::Book(snapshot) => self.process_ws_snapshot(snapshot, context),
            MarketEvent::PriceChange(event) => self.process_price_change(event, context, auxiliary),
            MarketEvent::TickSizeChange(event) => self.process_tick_change(event, context),
            MarketEvent::BestBidAsk(event) => self.process_best_bid_ask(event, context),
            MarketEvent::LastTradePrice(event) => self.process_last_trade_price(event, context),
            MarketEvent::NewMarket(_) | MarketEvent::MarketResolved(_) => Ok(()),
        }
    }

    fn process_ws_snapshot(
        &mut self,
        snapshot: BookEvent,
        context: EventContext,
    ) -> Result<(), AnyError> {
        let asset_id = snapshot.asset_id.clone();
        let mut state = self.assets.remove(&asset_id).unwrap_or_default();
        if self.replay_policy == ReplayPolicy::LiveRestEpoch
            && matches!(state.replayer.book().sync_state(), SyncState::Dirty { .. })
            && timestamp_is_older(&snapshot.timestamp, state.replayer.book().timestamp())
        {
            self.rest_snapshot_rollbacks += 1;
            self.rejected += 1;
            state.last_target_recv_ts_us = Some(context.recv_ts_us);
            self.assets.insert(asset_id, state);
            return Ok(());
        }
        let before_market = state.replayer.book().market().to_owned();
        let before_asset = state.replayer.book().asset_id().to_owned();
        let before = state.replayer.book().counters().clone();
        let report = replay_ws_event(
            &mut state.replayer,
            context.recv_ts_us,
            &MarketEvent::Book(snapshot.clone()),
        )?;
        let after = state.replayer.book().counters().clone();
        if report.applied_updates > 0 {
            let same_instrument =
                before_asset == snapshot.asset_id && before_market == snapshot.market;
            state
                .metadata
                .install_ws_snapshot(&snapshot, same_instrument);
            state.metadata.last_trade_price = state.replayer.book().last_trade_price_wire();
        }
        state.last_target_recv_ts_us = Some(context.recv_ts_us);
        self.record_counter_delta("ws_book", &before, &after);
        if after.hash_verifications_succeeded > before.hash_verifications_succeeded {
            state.last_verified_location = Some(context.location);
            state.rejected_while_unsynced.clear();
            state.recovery_window = None;
        }
        if after.hash_verifications_failed > before.hash_verifications_failed {
            self.record_non_price_failure("ws_book", &asset_id, context, &state);
        }
        self.assets.insert(asset_id, state);
        Ok(())
    }

    fn process_rest_snapshot(
        &mut self,
        snapshot: OrderBookResponse,
        context: EventContext,
    ) -> Result<(), AnyError> {
        let asset_id = snapshot.asset_id.clone();
        let mut state = self.assets.remove(&asset_id).unwrap_or_default();
        let before_market = state.replayer.book().market().to_owned();
        let before_asset = state.replayer.book().asset_id().to_owned();
        let before = state.replayer.book().counters().clone();
        let report = replay_rest_book(&mut state.replayer, context.recv_ts_us, &snapshot)?;
        let after = state.replayer.book().counters().clone();
        if report.applied_updates > 0 {
            let same_instrument =
                before_asset == snapshot.asset_id && before_market == snapshot.market;
            state
                .metadata
                .install_rest_snapshot(&snapshot, same_instrument);
            state.metadata.last_trade_price = state.replayer.book().last_trade_price_wire();
        }
        state.last_target_recv_ts_us = Some(context.recv_ts_us);
        self.record_counter_delta("rest_book", &before, &after);
        if after.hash_verifications_succeeded > before.hash_verifications_succeeded {
            state.last_verified_location = Some(context.location);
            let rejected_changes = std::mem::take(&mut state.rejected_while_unsynced);
            state.recovery_window = (!rejected_changes.is_empty()).then_some(RecoveryWindow {
                rest_line: context.location.line,
                snapshot_timestamp: snapshot.timestamp.clone(),
                rejected_changes,
            });
        }
        if after.hash_verifications_failed > before.hash_verifications_failed {
            self.record_non_price_failure("rest_book", &asset_id, context, &state);
        }
        self.assets.insert(asset_id, state);
        Ok(())
    }

    fn process_tick_change(
        &mut self,
        event: TickSizeChangeEvent,
        context: EventContext,
    ) -> Result<(), AnyError> {
        self.tick_size_change_events += 1;
        let asset_id = event.asset_id.clone();
        let Some(state) = self.assets.get_mut(&asset_id) else {
            return Ok(());
        };
        let before = state.replayer.book().counters().clone();
        let report = replay_ws_event(
            &mut state.replayer,
            context.recv_ts_us,
            &MarketEvent::TickSizeChange(event.clone()),
        )?;
        let after = state.replayer.book().counters().clone();
        if report.applied_updates > 0 {
            state.metadata.tick_size = Some(event.new_tick_size);
        }
        state.last_target_recv_ts_us = Some(context.recv_ts_us);
        self.record_counter_delta("tick_size_change", &before, &after);
        Ok(())
    }

    fn process_best_bid_ask(
        &mut self,
        event: BestBidAskEvent,
        context: EventContext,
    ) -> Result<(), AnyError> {
        self.ignored_best_bid_ask_events += 1;
        let Some(state) = self.assets.get_mut(&event.asset_id) else {
            return Ok(());
        };
        let _ = replay_ws_event(
            &mut state.replayer,
            context.recv_ts_us,
            &MarketEvent::BestBidAsk(event),
        )?;
        state.last_target_recv_ts_us = Some(context.recv_ts_us);
        state.last_ignored_best_bid_ask = Some(IgnoredEvent {
            location: context.location,
            recv_ts_us: context.recv_ts_us,
        });
        Ok(())
    }

    fn process_last_trade_price(
        &mut self,
        event: LastTradePriceEvent,
        context: EventContext,
    ) -> Result<(), AnyError> {
        self.last_trade_events += 1;
        let target_assets = self
            .assets
            .iter()
            .filter(|(_, state)| state.replayer.book().market() == event.market)
            .map(|(asset_id, _)| asset_id.clone())
            .collect::<Vec<_>>();
        for asset_id in target_assets {
            let state = self
                .assets
                .get_mut(&asset_id)
                .expect("target asset was collected from the same map");
            let _ = replay_ws_event(
                &mut state.replayer,
                context.recv_ts_us,
                &MarketEvent::LastTradePrice(event.clone()),
            )?;
            state.metadata.last_trade_price = state.replayer.book().last_trade_price_wire();
            state.last_target_recv_ts_us = Some(context.recv_ts_us);
            state.last_ignored_last_trade = Some(IgnoredEvent {
                location: context.location,
                recv_ts_us: context.recv_ts_us,
            });
        }
        Ok(())
    }

    fn process_price_change(
        &mut self,
        event: PriceChangeEvent,
        context: EventContext,
        auxiliary: &AuxiliaryIndex,
    ) -> Result<(), AnyError> {
        let targets = event
            .price_changes
            .iter()
            .map(|change| change.asset_id.clone())
            .collect::<BTreeSet<_>>();

        for asset_id in targets {
            let Some(mut state) = self.assets.remove(&asset_id) else {
                continue;
            };
            self.price_change_stats.target_applications += 1;
            if event.price_changes.len() == 1 {
                self.price_change_stats.single_entry_events += 1;
            } else {
                self.price_change_stats.multi_entry_events += 1;
            }

            let matching_changes = event
                .price_changes
                .iter()
                .filter(|change| change.asset_id == asset_id)
                .collect::<Vec<_>>();
            let pre_summary = SummaryState::from_book(state.replayer.book(), &state.metadata);
            self.record_same_asset_batch_stats(&event, &matching_changes, pre_summary.as_ref());

            let was_synced = state.replayer.book().sync_state().is_synced();
            let before = state.replayer.book().counters().clone();
            let interval_us = state
                .last_target_recv_ts_us
                .and_then(|previous| context.recv_ts_us.checked_sub(previous));
            let report = replay_ws_event(
                &mut state.replayer,
                context.recv_ts_us,
                &MarketEvent::PriceChange(event.clone()),
            )?;
            state.metadata.last_trade_price = state.replayer.book().last_trade_price_wire();
            let after = state.replayer.book().counters().clone();
            self.record_counter_delta("price_change", &before, &after);

            if after.hash_verifications_succeeded > before.hash_verifications_succeeded {
                state.last_verified_location = Some(context.location);
                state.recovery_window = None;
            }
            if matches!(
                state.replayer.book().sync_state(),
                SyncState::Dirty {
                    reason: DirtyReason::ConflictingHashes { .. },
                    ..
                }
            ) && after.rejected_events > before.rejected_events
            {
                self.price_change_stats.conflicting_hash_rejections += 1;
            }

            if after.hash_verifications_failed > before.hash_verifications_failed {
                let post_summary = SummaryState::from_book(state.replayer.book(), &state.metadata)
                    .ok_or_else(|| {
                        io::Error::other("hash failure did not leave a complete local summary")
                    })?;
                let (expected, actual) = mismatch_hashes(state.replayer.book())?;
                if post_summary.calculate_hash().as_deref() != Some(actual.as_str()) {
                    self.reconstruction_disagreements += 1;
                }
                let failure = classify_price_failure(PriceFailureInput {
                    asset_id: &asset_id,
                    event: &event,
                    matching_changes: &matching_changes,
                    pre_summary: pre_summary.as_ref(),
                    post_summary: &post_summary,
                    expected: &expected,
                    actual: &actual,
                    interval_us,
                    state: &state,
                    context,
                    auxiliary,
                });
                self.failures.push(failure);
                state.rejected_while_unsynced.clear();
                state.recovery_window = None;
            } else if report.rejected_updates > 0 && !was_synced {
                state.rejected_while_unsynced.push(BufferedPriceChange {
                    location: context.location,
                    timestamp: event.timestamp.clone(),
                    changes: matching_changes.into_iter().cloned().collect(),
                });
            }

            state.last_target_recv_ts_us = Some(context.recv_ts_us);
            self.assets.insert(asset_id, state);
        }
        Ok(())
    }

    fn record_same_asset_batch_stats(
        &mut self,
        event: &PriceChangeEvent,
        matching_changes: &[&PriceChange],
        pre_summary: Option<&SummaryState>,
    ) {
        if matching_changes.len() <= 1 {
            return;
        }
        self.price_change_stats.same_asset_multi_events += 1;
        let hashes = matching_changes
            .iter()
            .filter_map(|change| change.hash.as_deref())
            .collect::<BTreeSet<_>>();
        if hashes.len() > 1 {
            self.price_change_stats.same_asset_conflicting_hash_events += 1;
        }

        let Some(mut running) = pre_summary.cloned() else {
            return;
        };
        running.timestamp.clone_from(&event.timestamp);
        let all_prefixes_match = matching_changes.iter().all(|change| {
            running.apply_change(change);
            running.calculate_hash().as_deref() == change.hash.as_deref()
        });
        if all_prefixes_match {
            self.price_change_stats.same_asset_all_prefix_hashes_match += 1;
        }
    }

    fn record_counter_delta(
        &mut self,
        event_type: &'static str,
        before: &OrderBookCounters,
        after: &OrderBookCounters,
    ) {
        let succeeded = after
            .hash_verifications_succeeded
            .saturating_sub(before.hash_verifications_succeeded);
        let failed = after
            .hash_verifications_failed
            .saturating_sub(before.hash_verifications_failed);
        self.hash_succeeded += succeeded;
        self.hash_failed += failed;
        self.rejected += after.rejected_events.saturating_sub(before.rejected_events);
        self.unverified += after
            .unverified_events
            .saturating_sub(before.unverified_events);
        *self.hash_success_by_event.entry(event_type).or_default() += succeeded;
        *self.hash_failure_by_event.entry(event_type).or_default() += failed;
    }

    fn record_non_price_failure(
        &mut self,
        event_type: &'static str,
        asset_id: &str,
        context: EventContext,
        state: &AssetState,
    ) {
        let Ok((expected, actual)) = mismatch_hashes(state.replayer.book()) else {
            return;
        };
        let Some(summary) = SummaryState::from_book(state.replayer.book(), &state.metadata) else {
            return;
        };
        self.failures.push(FailureRecord {
            location: context.location,
            recv_ts_us: context.recv_ts_us,
            event_type,
            asset_id: asset_id.to_owned(),
            market: summary.market.clone(),
            expected,
            actual,
            classification: "snapshot_hash_mismatch",
            frame_event_count: context.frame_event_count,
            frame_asset_count: context.frame_asset_count,
            price_change_count: 0,
            matching_change_count: 0,
            interval_us: None,
            ignored_last_trade_since_verified: false,
            ignored_best_bid_ask_since_verified: false,
            declared_top_matches_local: None,
            last_trade_match: None,
            tick_match: None,
            recovery_gap_match: None,
            multi_event_batch_match: None,
            rest_snapshot_match: None,
            timestamp: summary.timestamp.clone(),
            last_trade_price: last_trade_label(summary.metadata.last_trade_price),
            tick_size: option_display(summary.metadata.tick_size),
            best_bid: option_display(summary.best_bid()),
            best_ask: option_display(summary.best_ask()),
            bid_levels: summary.bids.len(),
            ask_levels: summary.asks.len(),
        });
    }

    fn print(&self, path: &str) {
        println!("input={path}");
        println!(
            "replay_policy={} rest_snapshot_rollbacks={}",
            self.replay_policy.label(),
            self.rest_snapshot_rollbacks
        );
        println!(
            "lines={} assets={} hash_succeeded={} hash_failed={} failures_captured={} coverage={}/{}",
            self.lines_processed,
            self.assets.len(),
            self.hash_succeeded,
            self.hash_failed,
            self.failures.len(),
            self.failures.len(),
            self.hash_failed
        );
        println!(
            "rejected={} unverified={} reconstruction_disagreements={}",
            self.rejected, self.unverified, self.reconstruction_disagreements
        );
        println!(
            "known_ws_events: last_trade_price={} ignored_best_bid_ask={} tick_size_change={}",
            self.last_trade_events, self.ignored_best_bid_ask_events, self.tick_size_change_events
        );
        println!("hash_success_by_event={:?}", self.hash_success_by_event);
        println!("hash_failure_by_event={:?}", self.hash_failure_by_event);
        println!(
            "price_change_targets={} single_entry={} multi_entry={} same_asset_multi={} same_asset_conflicting_hash={} same_asset_all_prefix_hashes_match={} conflicting_hash_rejections={}",
            self.price_change_stats.target_applications,
            self.price_change_stats.single_entry_events,
            self.price_change_stats.multi_entry_events,
            self.price_change_stats.same_asset_multi_events,
            self.price_change_stats.same_asset_conflicting_hash_events,
            self.price_change_stats.same_asset_all_prefix_hashes_match,
            self.price_change_stats.conflicting_hash_rejections
        );

        let mut classes = BTreeMap::<&str, usize>::new();
        let mut shapes = BTreeMap::<String, usize>::new();
        let mut intervals = BTreeMap::<&str, usize>::new();
        let mut ignored_last_trade = 0;
        let mut ignored_best_bid_ask = 0;
        let mut declared_top_matches = 0;
        let mut declared_top_mismatches = 0;
        let mut batch_event_counts = BTreeMap::<usize, usize>::new();
        let mut batch_spans = Vec::new();
        let mut recovery_replay_counts = BTreeMap::<usize, usize>::new();
        let mut last_trade_deltas = Vec::new();
        for failure in &self.failures {
            *classes.entry(failure.classification).or_default() += 1;
            *shapes
                .entry(format!(
                    "changes={}/matching={}/frame_events={}/frame_assets={}",
                    failure.price_change_count,
                    failure.matching_change_count,
                    failure.frame_event_count,
                    failure.frame_asset_count
                ))
                .or_default() += 1;
            *intervals
                .entry(interval_bucket(failure.interval_us))
                .or_default() += 1;
            ignored_last_trade += usize::from(failure.ignored_last_trade_since_verified);
            ignored_best_bid_ask += usize::from(failure.ignored_best_bid_ask_since_verified);
            match failure.declared_top_matches_local {
                Some(true) => declared_top_matches += 1,
                Some(false) => declared_top_mismatches += 1,
                None => {}
            }
            if let Some(batch) = &failure.multi_event_batch_match {
                *batch_event_counts.entry(batch.event_count).or_default() += 1;
                batch_spans.push(batch.span_us);
            }
            if let Some(gap) = &failure.recovery_gap_match {
                *recovery_replay_counts
                    .entry(gap.replayed_count)
                    .or_default() += 1;
            }
            if let Some(candidate) = &failure.last_trade_match {
                last_trade_deltas.push(candidate.delta_us.unsigned_abs());
            }
        }

        println!("classifications:");
        for (class, count) in sorted_counts(&classes) {
            println!(
                "  {class}: {count} ({:.2}%)",
                percentage(count, self.failures.len())
            );
        }
        println!(
            "ignored_since_last_verified: last_trade_price={} ({:.2}%) best_bid_ask={} ({:.2}%)",
            ignored_last_trade,
            percentage(ignored_last_trade, self.failures.len()),
            ignored_best_bid_ask,
            percentage(ignored_best_bid_ask, self.failures.len())
        );
        println!(
            "declared_price_change_top: matches={} mismatches={}",
            declared_top_matches, declared_top_mismatches
        );
        println!(
            "multi_event_batch_event_counts={:?} span_us_p50={} span_us_p95={} span_us_max={}",
            batch_event_counts,
            percentile_u64(&mut batch_spans, 50),
            percentile_u64(&mut batch_spans, 95),
            batch_spans.iter().copied().max().unwrap_or(0)
        );
        println!(
            "recovery_gap_replayed_event_counts={:?}",
            recovery_replay_counts
        );
        println!(
            "last_trade_candidate_abs_delta_us_p50={} p95={} max={}",
            percentile_u128(&mut last_trade_deltas, 50),
            percentile_u128(&mut last_trade_deltas, 95),
            last_trade_deltas.iter().copied().max().unwrap_or(0)
        );
        println!("failure_shapes:");
        for (shape, count) in sorted_owned_counts(&shapes) {
            println!(
                "  {shape}: {count} ({:.2}%)",
                percentage(count, self.failures.len())
            );
        }
        println!("failure_intervals:");
        for (bucket, count) in sorted_counts(&intervals) {
            println!(
                "  {bucket}: {count} ({:.2}%)",
                percentage(count, self.failures.len())
            );
        }
        println!("failure_landmarks:");
        for ordinal in [1_usize, 698, self.failures.len()] {
            if let Some(failure) = ordinal
                .checked_sub(1)
                .and_then(|index| self.failures.get(index))
            {
                println!(
                    "  ordinal={} line={}.{} recv_ts_us={} class={}",
                    ordinal,
                    failure.location.line,
                    failure.location.event_index,
                    failure.recv_ts_us,
                    failure.classification
                );
            }
        }
        println!("representatives:");
        for (class, _) in sorted_counts(&classes) {
            for failure in self
                .failures
                .iter()
                .filter(|failure| failure.classification == class)
                .take(3)
            {
                print_failure(failure);
            }
        }
    }
}

struct PriceFailureInput<'a> {
    asset_id: &'a str,
    event: &'a PriceChangeEvent,
    matching_changes: &'a [&'a PriceChange],
    pre_summary: Option<&'a SummaryState>,
    post_summary: &'a SummaryState,
    expected: &'a str,
    actual: &'a str,
    interval_us: Option<u64>,
    state: &'a AssetState,
    context: EventContext,
    auxiliary: &'a AuxiliaryIndex,
}

fn classify_price_failure(input: PriceFailureInput<'_>) -> FailureRecord {
    let PriceFailureInput {
        asset_id,
        event,
        matching_changes,
        pre_summary,
        post_summary,
        expected,
        actual,
        interval_us,
        state,
        context,
        auxiliary,
    } = input;
    let multi_event_batch_match = match_multi_event_batch(
        auxiliary.price_batches.get(asset_id),
        auxiliary.last_trades.get(asset_id),
        pre_summary,
        expected,
        context,
    );
    let recovery_gap_match = match_recovery_gap(
        state.recovery_window.as_ref(),
        pre_summary,
        event,
        matching_changes,
        expected,
    );
    let last_trade_match = best_last_trade_match(
        auxiliary.last_trades.get(asset_id),
        post_summary,
        expected,
        context,
    );
    let tick_match = best_tick_match(
        auxiliary.ticks.get(asset_id),
        post_summary,
        expected,
        context,
    );
    let rest_snapshot_match = best_rest_snapshot_match(
        auxiliary.rest_snapshots.get(asset_id),
        post_summary,
        expected,
        context,
    );
    let intermediate_match =
        matches_intermediate_state(pre_summary, event, matching_changes, expected);
    let pre_state_match = pre_summary
        .and_then(SummaryState::calculate_hash)
        .as_deref()
        == Some(expected);
    let pre_levels_event_timestamp_match = pre_summary.is_some_and(|pre| {
        let mut candidate = pre.clone();
        candidate.timestamp.clone_from(&event.timestamp);
        candidate.calculate_hash().as_deref() == Some(expected)
    });
    let post_levels_previous_timestamp_match = pre_summary.is_some_and(|pre| {
        let mut candidate = post_summary.clone();
        candidate.timestamp.clone_from(&pre.timestamp);
        candidate.calculate_hash().as_deref() == Some(expected)
    });
    let declared_top_matches_local = declared_top_matches(post_summary, matching_changes);
    let ignored_last_trade_since_verified = ignored_since_verified(
        state.last_ignored_last_trade.as_ref(),
        state.last_verified_location,
    );
    let ignored_best_bid_ask_since_verified = ignored_since_verified(
        state.last_ignored_best_bid_ask.as_ref(),
        state.last_verified_location,
    );

    let classification = if multi_event_batch_match
        .as_ref()
        .is_some_and(|batch| batch.last_trade_override.is_some())
    {
        "multi_event_batch_plus_last_trade_price"
    } else if multi_event_batch_match.is_some() {
        "multi_event_batch_final_hash"
    } else if recovery_gap_match.is_some() {
        "resync_handoff_dropped_price_changes"
    } else if intermediate_match {
        "multi_change_intermediate_hash"
    } else if let Some(candidate) = &last_trade_match {
        match (candidate.is_prior(), candidate.source) {
            (true, "ws_last_trade_price") => "last_trade_price_prior_ignored",
            (false, "ws_last_trade_price") => "last_trade_price_announced_after_hash",
            (false, "rest_book" | "ws_book") => "last_trade_price_revealed_by_snapshot",
            _ => "last_trade_price_other_timing",
        }
    } else if let Some(candidate) = &tick_match {
        match (candidate.is_prior(), candidate.source) {
            (true, "ws_tick_size_change") => "tick_size_prior_event",
            (false, "ws_tick_size_change") => "tick_size_announced_after_hash",
            _ => "tick_size_revealed_by_snapshot",
        }
    } else if pre_state_match {
        "price_change_hash_is_pre_event_state"
    } else if pre_levels_event_timestamp_match {
        "price_change_hash_uses_pre_change_levels"
    } else if post_levels_previous_timestamp_match {
        "price_change_hash_uses_previous_timestamp"
    } else if rest_snapshot_match.is_some() {
        "expected_hash_matches_authoritative_rest_state"
    } else if declared_top_matches_local == Some(false) {
        "unexplained_depth_top_divergence"
    } else if ignored_best_bid_ask_since_verified {
        "unexplained_after_ignored_best_bid_ask"
    } else {
        "unexplained_full_summary"
    };

    FailureRecord {
        location: context.location,
        recv_ts_us: context.recv_ts_us,
        event_type: "price_change",
        asset_id: asset_id.to_owned(),
        market: event.market.clone(),
        expected: expected.to_owned(),
        actual: actual.to_owned(),
        classification,
        frame_event_count: context.frame_event_count,
        frame_asset_count: context.frame_asset_count,
        price_change_count: event.price_changes.len(),
        matching_change_count: matching_changes.len(),
        interval_us,
        ignored_last_trade_since_verified,
        ignored_best_bid_ask_since_verified,
        declared_top_matches_local,
        last_trade_match,
        tick_match,
        recovery_gap_match,
        multi_event_batch_match,
        rest_snapshot_match,
        timestamp: post_summary.timestamp.clone(),
        last_trade_price: last_trade_label(post_summary.metadata.last_trade_price),
        tick_size: option_display(post_summary.metadata.tick_size),
        best_bid: option_display(post_summary.best_bid()),
        best_ask: option_display(post_summary.best_ask()),
        bid_levels: post_summary.bids.len(),
        ask_levels: post_summary.asks.len(),
    }
}

fn best_rest_snapshot_match(
    observations: Option<&Vec<RestSnapshotObservation>>,
    post_summary: &SummaryState,
    expected: &str,
    context: EventContext,
) -> Option<RestSnapshotMatch> {
    let mut best: Option<RestSnapshotMatch> = None;
    for observation in observations.into_iter().flatten() {
        if observation.snapshot.hash != expected
            || generate_orderbook_summary_hash(&observation.snapshot).as_deref() != Ok(expected)
        {
            continue;
        }
        let candidate = RestSnapshotMatch {
            line: observation.location.line,
            delta_us: i128::from(observation.recv_ts_us) - i128::from(context.recv_ts_us),
            timestamp: observation.snapshot.timestamp.clone(),
            bid_level_differences: level_difference_count(
                &post_summary.bids,
                &observation.snapshot.bids,
            ),
            ask_level_differences: level_difference_count(
                &post_summary.asks,
                &observation.snapshot.asks,
            ),
            last_trade_price: last_trade_label(observation.snapshot.last_trade_price),
        };
        let replace = best
            .as_ref()
            .is_none_or(|current| candidate.delta_us.abs() < current.delta_us.abs());
        if replace {
            best = Some(candidate);
        }
    }
    best
}

fn level_difference_count(local: &BTreeMap<Price, Size>, authority: &[BookLevel]) -> usize {
    let authority = authority
        .iter()
        .map(|level| (level.price, level.size))
        .collect::<BTreeMap<_, _>>();
    local
        .keys()
        .chain(authority.keys())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .filter(|price| local.get(price) != authority.get(price))
        .count()
}

fn match_multi_event_batch(
    observations: Option<&Vec<PriceBatchObservation>>,
    last_trades: Option<&Vec<LastTradeObservation>>,
    pre_summary: Option<&SummaryState>,
    expected: &str,
    context: EventContext,
) -> Option<MultiEventBatchMatch> {
    let observations = observations?;
    let current_index = observations
        .iter()
        .position(|observation| observation.location == context.location)?;
    let current = observations.get(current_index)?;
    if current.hash.as_deref() != Some(expected) {
        return None;
    }

    let mut candidate = pre_summary?.clone();
    candidate.timestamp.clone_from(&current.timestamp);
    let mut event_count = 0;
    let mut level_change_count = 0;
    let mut batch_prices = Vec::new();
    for observation in &observations[current_index..] {
        if observation.market != current.market
            || observation.timestamp != current.timestamp
            || observation.hash.as_deref() != Some(expected)
        {
            break;
        }
        event_count += 1;
        level_change_count += observation.changes.len();
        for change in &observation.changes {
            candidate.apply_change(change);
            batch_prices.push(change.price);
        }
        if event_count < 2 {
            continue;
        }
        let current_metadata_matches = candidate.calculate_hash().as_deref() == Some(expected);
        let last_trade_override = (!current_metadata_matches)
            .then(|| matching_last_trade_override(&candidate, expected, last_trades, &batch_prices))
            .flatten();
        if !current_metadata_matches && last_trade_override.is_none() {
            continue;
        }
        return Some(MultiEventBatchMatch {
            first_line: current.location.line,
            final_line: observation.location.line,
            event_count,
            level_change_count,
            span_us: observation.recv_ts_us.saturating_sub(current.recv_ts_us),
            last_trade_override: last_trade_override.as_ref().map(|(value, _)| value.clone()),
            last_trade_source: last_trade_override.map(|(_, source)| source),
        });
    }
    None
}

fn matching_last_trade_override(
    candidate: &SummaryState,
    expected: &str,
    observations: Option<&Vec<LastTradeObservation>>,
    batch_prices: &[Price],
) -> Option<(String, &'static str)> {
    for observation in observations.into_iter().flatten() {
        let mut with_last_trade = candidate.clone();
        with_last_trade.metadata.last_trade_price = Some(observation.value);
        if with_last_trade.calculate_hash().as_deref() == Some(expected) {
            return Some((
                last_trade_label(Some(observation.value)),
                observation.source.label(),
            ));
        }
    }
    for &price in batch_prices {
        let mut with_last_trade = candidate.clone();
        with_last_trade.metadata.last_trade_price = Some(price.into());
        if with_last_trade.calculate_hash().as_deref() == Some(expected) {
            return Some((price.to_string(), "price_change_batch_price"));
        }
    }
    None
}

fn match_recovery_gap(
    recovery: Option<&RecoveryWindow>,
    pre_summary: Option<&SummaryState>,
    event: &PriceChangeEvent,
    matching_changes: &[&PriceChange],
    expected: &str,
) -> Option<RecoveryGapMatch> {
    let recovery = recovery?;
    let pre_summary = pre_summary?;
    for timestamp_rule in [
        "newer_than_snapshot",
        "at_or_after_snapshot",
        "all_rejected",
    ] {
        let selected = recovery
            .rejected_changes
            .iter()
            .filter(|buffered| {
                include_buffered_timestamp(
                    &buffered.timestamp,
                    &recovery.snapshot_timestamp,
                    timestamp_rule,
                )
            })
            .collect::<Vec<_>>();
        if selected.is_empty() {
            continue;
        }
        let mut candidate = pre_summary.clone();
        for buffered in &selected {
            candidate.timestamp.clone_from(&buffered.timestamp);
            for change in &buffered.changes {
                candidate.apply_change(change);
            }
        }
        candidate.timestamp.clone_from(&event.timestamp);
        for change in matching_changes {
            candidate.apply_change(change);
        }
        if candidate.calculate_hash().as_deref() != Some(expected) {
            continue;
        }
        return Some(RecoveryGapMatch {
            rest_line: recovery.rest_line,
            snapshot_timestamp: recovery.snapshot_timestamp.clone(),
            first_rejected_line: selected
                .first()
                .map_or(0, |buffered| buffered.location.line),
            last_rejected_line: selected.last().map_or(0, |buffered| buffered.location.line),
            rejected_count: recovery.rejected_changes.len(),
            replayed_count: selected.len(),
            timestamp_rule,
        });
    }
    None
}

fn include_buffered_timestamp(timestamp: &str, snapshot: &str, rule: &str) -> bool {
    match rule {
        "newer_than_snapshot" => compare_numeric_timestamps(timestamp, snapshot)
            .is_some_and(|ordering| ordering == Ordering::Greater),
        "at_or_after_snapshot" => compare_numeric_timestamps(timestamp, snapshot)
            .is_some_and(|ordering| ordering != Ordering::Less),
        "all_rejected" => true,
        _ => false,
    }
}

fn best_last_trade_match(
    observations: Option<&Vec<LastTradeObservation>>,
    post_summary: &SummaryState,
    expected: &str,
    context: EventContext,
) -> Option<CandidateMatch> {
    let mut best: Option<CandidateMatch> = None;
    for observation in observations.into_iter().flatten() {
        let mut candidate = post_summary.clone();
        candidate.metadata.last_trade_price = Some(observation.value);
        if candidate.calculate_hash().as_deref() != Some(expected) {
            continue;
        }
        let matched = CandidateMatch {
            line: observation.location.line,
            delta_us: i128::from(observation.recv_ts_us) - i128::from(context.recv_ts_us),
            value: last_trade_label(Some(observation.value)),
            source: observation.source.label(),
        };
        choose_better_match(&mut best, matched);
    }
    best
}

fn best_tick_match(
    observations: Option<&Vec<TickObservation>>,
    post_summary: &SummaryState,
    expected: &str,
    context: EventContext,
) -> Option<CandidateMatch> {
    let mut best: Option<CandidateMatch> = None;
    for observation in observations.into_iter().flatten() {
        let mut candidate = post_summary.clone();
        candidate.metadata.tick_size = Some(observation.value);
        if candidate.calculate_hash().as_deref() != Some(expected) {
            continue;
        }
        let matched = CandidateMatch {
            line: observation.location.line,
            delta_us: i128::from(observation.recv_ts_us) - i128::from(context.recv_ts_us),
            value: observation.value.to_string(),
            source: observation.source.label(),
        };
        choose_better_match(&mut best, matched);
    }
    best
}

fn choose_better_match(best: &mut Option<CandidateMatch>, candidate: CandidateMatch) {
    let replace = best.as_ref().is_none_or(|current| {
        candidate.delta_us.abs() < current.delta_us.abs()
            || (candidate.delta_us.abs() == current.delta_us.abs()
                && candidate.is_prior()
                && !current.is_prior())
    });
    if replace {
        *best = Some(candidate);
    }
}

fn matches_intermediate_state(
    pre_summary: Option<&SummaryState>,
    event: &PriceChangeEvent,
    matching_changes: &[&PriceChange],
    expected: &str,
) -> bool {
    if matching_changes.len() <= 1 {
        return false;
    }
    let Some(mut running) = pre_summary.cloned() else {
        return false;
    };
    running.timestamp.clone_from(&event.timestamp);
    for (index, change) in matching_changes.iter().enumerate() {
        running.apply_change(change);
        if index + 1 < matching_changes.len()
            && running.calculate_hash().as_deref() == Some(expected)
        {
            return true;
        }
    }
    false
}

fn declared_top_matches(
    post_summary: &SummaryState,
    matching_changes: &[&PriceChange],
) -> Option<bool> {
    let declared_bid = matching_changes
        .iter()
        .rev()
        .find_map(|change| change.best_bid);
    let declared_ask = matching_changes
        .iter()
        .rev()
        .find_map(|change| change.best_ask);
    if declared_bid.is_none() && declared_ask.is_none() {
        return None;
    }
    Some(
        declared_bid.is_none_or(|price| post_summary.best_bid() == Some(price))
            && declared_ask.is_none_or(|price| post_summary.best_ask() == Some(price)),
    )
}

fn ignored_since_verified(ignored: Option<&IgnoredEvent>, last_verified: Option<Location>) -> bool {
    ignored.is_some_and(|ignored| {
        let _ = ignored.recv_ts_us;
        last_verified.is_none_or(|verified| ignored.location > verified)
    })
}

fn mismatch_hashes(book: &OrderBook) -> Result<(String, String), AnyError> {
    match book.sync_state() {
        SyncState::Dirty {
            reason: DirtyReason::HashMismatch { expected, actual },
            ..
        } => Ok((expected.clone(), actual.clone())),
        state => Err(io::Error::other(format!(
            "hash failure counter changed without HashMismatch state: {state:?}"
        ))
        .into()),
    }
}

fn timestamp_is_older(incoming: &str, current: Option<&str>) -> bool {
    let Some(current) = current else {
        return false;
    };
    compare_numeric_timestamps(incoming, current).is_some_and(|ordering| ordering == Ordering::Less)
}

fn compare_numeric_timestamps(left: &str, right: &str) -> Option<Ordering> {
    Some(left.parse::<u128>().ok()?.cmp(&right.parse::<u128>().ok()?))
}

fn replay_ws_event(
    replayer: &mut OrderBookReplayer,
    recv_ts_us: u64,
    event: &MarketEvent,
) -> Result<ReplayReport, AnyError> {
    let line = RecordingLine::new(
        recv_ts_us,
        RecordingKind::WsEvent,
        serde_json::to_value(event)?,
    );
    replay_one_line(replayer, &line)
}

fn replay_rest_book(
    replayer: &mut OrderBookReplayer,
    recv_ts_us: u64,
    snapshot: &OrderBookResponse,
) -> Result<ReplayReport, AnyError> {
    let line = RecordingLine::new(
        recv_ts_us,
        RecordingKind::RestBook,
        serde_json::to_value(snapshot)?,
    );
    replay_one_line(replayer, &line)
}

fn replay_one_line(
    replayer: &mut OrderBookReplayer,
    line: &RecordingLine,
) -> Result<ReplayReport, AnyError> {
    let mut encoded = serde_json::to_vec(line)?;
    encoded.push(b'\n');
    Ok(replayer.replay_incremental(Cursor::new(encoded))?)
}

fn decode_recording_line(text: &str, line_number: usize) -> Result<RecordingLine, AnyError> {
    let line: RecordingLine = serde_json::from_str(text).map_err(|error| {
        io::Error::other(format!(
            "invalid recording envelope on line {line_number}: {error}"
        ))
    })?;
    line.validate_version().map_err(|error| {
        io::Error::other(format!(
            "invalid recording version on line {line_number}: {error}"
        ))
    })?;
    Ok(line)
}

fn decode_payload<T: serde::de::DeserializeOwned>(
    payload: serde_json::Value,
    line_number: usize,
    kind: &str,
) -> Result<T, AnyError> {
    serde_json::from_value(payload).map_err(|error| {
        io::Error::other(format!(
            "invalid {kind} payload on line {line_number}: {error}"
        ))
        .into()
    })
}

fn frame_events(frame: MarketEventFrame) -> Vec<MarketEvent> {
    match frame {
        MarketEventFrame::Single(event) => vec![event],
        MarketEventFrame::Batch(events) => events,
    }
}

fn common_change_hash(changes: &[PriceChange]) -> Option<String> {
    let first = changes
        .first()?
        .hash
        .as_deref()
        .filter(|hash| !hash.is_empty())?;
    if changes
        .iter()
        .all(|change| change.hash.as_deref() == Some(first))
    {
        Some(first.to_owned())
    } else {
        None
    }
}

fn frame_assets(events: &[MarketEvent]) -> BTreeSet<&str> {
    let mut assets = BTreeSet::new();
    for event in events {
        match event {
            MarketEvent::Book(event) => {
                assets.insert(event.asset_id.as_str());
            }
            MarketEvent::PriceChange(event) => {
                assets.extend(
                    event
                        .price_changes
                        .iter()
                        .map(|change| change.asset_id.as_str()),
                );
            }
            MarketEvent::TickSizeChange(event) => {
                assets.insert(event.asset_id.as_str());
            }
            MarketEvent::BestBidAsk(event) => {
                assets.insert(event.asset_id.as_str());
            }
            MarketEvent::LastTradePrice(event) => {
                assets.insert(event.asset_id.as_str());
            }
            MarketEvent::NewMarket(event) => {
                assets.extend(event.assets_ids.iter().map(String::as_str));
            }
            MarketEvent::MarketResolved(event) => {
                assets.extend(event.assets_ids.iter().map(String::as_str));
            }
        }
    }
    assets
}

fn last_trade_label(value: Option<LastTradePrice>) -> String {
    match value {
        Some(LastTradePrice::Empty) => "<empty>".to_owned(),
        Some(LastTradePrice::Price(price)) => price.to_string(),
        None => "<missing>".to_owned(),
    }
}

fn option_display<T: ToString>(value: Option<T>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "<none>".to_owned())
}

fn interval_bucket(interval_us: Option<u64>) -> &'static str {
    match interval_us {
        None => "unknown",
        Some(0..=999) => "<1ms",
        Some(1_000..=9_999) => "1-10ms",
        Some(10_000..=99_999) => "10-100ms",
        Some(100_000..=999_999) => "100ms-1s",
        Some(_) => ">=1s",
    }
}

fn percentage(count: usize, total: usize) -> f64 {
    if total == 0 {
        0.0
    } else {
        count as f64 * 100.0 / total as f64
    }
}

fn percentile_u64(values: &mut [u64], percentile: usize) -> u64 {
    values.sort_unstable();
    values
        .get(percentile_index(values.len(), percentile))
        .copied()
        .unwrap_or(0)
}

fn percentile_u128(values: &mut [u128], percentile: usize) -> u128 {
    values.sort_unstable();
    values
        .get(percentile_index(values.len(), percentile))
        .copied()
        .unwrap_or(0)
}

fn percentile_index(len: usize, percentile: usize) -> usize {
    len.saturating_sub(1).saturating_mul(percentile) / 100
}

fn sorted_counts<'a>(counts: &'a BTreeMap<&'a str, usize>) -> Vec<(&'a str, usize)> {
    let mut values = counts
        .iter()
        .map(|(&key, &value)| (key, value))
        .collect::<Vec<_>>();
    values.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(right.0)));
    values
}

fn sorted_owned_counts(counts: &BTreeMap<String, usize>) -> Vec<(&str, usize)> {
    let mut values = counts
        .iter()
        .map(|(key, &value)| (key.as_str(), value))
        .collect::<Vec<_>>();
    values.sort_by(|left, right| right.1.cmp(&left.1).then_with(|| left.0.cmp(right.0)));
    values
}

fn print_failure(failure: &FailureRecord) {
    let ltp_match = failure
        .last_trade_match
        .as_ref()
        .map(|candidate| {
            format!(
                "{}:{} value={} delta_us={}",
                candidate.source, candidate.line, candidate.value, candidate.delta_us
            )
        })
        .unwrap_or_else(|| "none".to_owned());
    let tick_match = failure
        .tick_match
        .as_ref()
        .map(|candidate| {
            format!(
                "{}:{} value={} delta_us={}",
                candidate.source, candidate.line, candidate.value, candidate.delta_us
            )
        })
        .unwrap_or_else(|| "none".to_owned());
    let recovery_gap = failure
        .recovery_gap_match
        .as_ref()
        .map(|gap| {
            format!(
                "rest_line={} snapshot_ts={} rejected_lines={}-{} buffered={} replayed={} rule={}",
                gap.rest_line,
                gap.snapshot_timestamp,
                gap.first_rejected_line,
                gap.last_rejected_line,
                gap.rejected_count,
                gap.replayed_count,
                gap.timestamp_rule
            )
        })
        .unwrap_or_else(|| "none".to_owned());
    let multi_event_batch = failure
        .multi_event_batch_match
        .as_ref()
        .map(|batch| {
            format!(
                "lines={}-{} events={} changes={} span_us={} ltp_override={} ltp_source={}",
                batch.first_line,
                batch.final_line,
                batch.event_count,
                batch.level_change_count,
                batch.span_us,
                batch.last_trade_override.as_deref().unwrap_or("none"),
                batch.last_trade_source.unwrap_or("none")
            )
        })
        .unwrap_or_else(|| "none".to_owned());
    let rest_snapshot = failure
        .rest_snapshot_match
        .as_ref()
        .map(|snapshot| {
            format!(
                "line={} delta_us={} ts={} level_diffs={}/{} ltp={}",
                snapshot.line,
                snapshot.delta_us,
                snapshot.timestamp,
                snapshot.bid_level_differences,
                snapshot.ask_level_differences,
                snapshot.last_trade_price
            )
        })
        .unwrap_or_else(|| "none".to_owned());
    println!(
        "  class={} line={}.{} recv_ts_us={} event={} asset={} market={} interval_us={:?} changes={}/matching={} frame={}/{} expected={} actual={} state=[ts={} ltp={} tick={} best={}/{} levels={}/{}] ignored_since_verified=[ltp={} bba={}] declared_top_matches={:?} ltp_match=[{}] tick_match=[{}] recovery_gap=[{}] multi_event_batch=[{}] rest_snapshot=[{}]",
        failure.classification,
        failure.location.line,
        failure.location.event_index,
        failure.recv_ts_us,
        failure.event_type,
        failure.asset_id,
        failure.market,
        failure.interval_us,
        failure.price_change_count,
        failure.matching_change_count,
        failure.frame_event_count,
        failure.frame_asset_count,
        failure.expected,
        failure.actual,
        failure.timestamp,
        failure.last_trade_price,
        failure.tick_size,
        failure.best_bid,
        failure.best_ask,
        failure.bid_levels,
        failure.ask_levels,
        failure.ignored_last_trade_since_verified,
        failure.ignored_best_bid_ask_since_verified,
        failure.declared_top_matches_local,
        ltp_match,
        tick_match,
        recovery_gap,
        multi_event_batch,
        rest_snapshot
    );
}

#[cfg(test)]
mod epoch_input_tests {
    use super::*;

    #[test]
    fn closed_epoch_manifest_preserves_segment_order_and_rejects_gaps() {
        let root = TestRoot::new();
        let manifest = write_manifest(&root.path, &[0, 1]);
        let input = RecordingInput::from_epoch_manifest(&manifest).unwrap();
        assert_eq!(input.files.len(), 2);
        assert!(input.files[0].path.ends_with("crypto-hourly.jsonl"));
        assert!(input.files[1].path.ends_with("crypto-hourly.jsonl.000001"));

        std::fs::remove_dir_all(root.path.join(".pm-recording-v1")).unwrap();
        let manifest = write_manifest(&root.path, &[0, 2]);
        let error = RecordingInput::from_epoch_manifest(&manifest).unwrap_err();
        assert!(error.to_string().contains("raw segment gap"));
    }

    #[test]
    fn same_size_in_place_mutation_between_replay_passes_is_rejected() {
        let root = TestRoot::new();
        let manifest = write_manifest(&root.path, &[0]);
        let input = RecordingInput::from_epoch_manifest(&manifest).unwrap();
        let auxiliary = index_auxiliary_observations(&input).unwrap();
        let path = &input.files[0].path;
        let identity_before = fs::symlink_metadata(path).unwrap();
        let replacement = recording_bytes(2);
        assert_eq!(replacement.len() as u64, identity_before.len());

        fs::write(path, replacement).unwrap();
        let identity_after = fs::symlink_metadata(path).unwrap();
        assert!(same_file_identity(&identity_before, &identity_after));
        let error = analyze_recording(&input, &auxiliary, ReplayPolicy::LiveRestEpoch)
            .err()
            .expect("same-size mutation must fail the analysis pass");
        assert!(error.to_string().contains("digest changed"));
    }

    #[cfg(unix)]
    #[test]
    fn same_content_path_replacement_after_manifest_validation_is_rejected() {
        let root = TestRoot::new();
        let manifest = write_manifest(&root.path, &[0]);
        let input = RecordingInput::from_epoch_manifest(&manifest).unwrap();
        let path = input.files[0].path.clone();
        let identity_before = fs::symlink_metadata(&path).unwrap();
        let replacement = path.with_file_name("same-content-replacement.tmp");
        fs::write(&replacement, fs::read(&path).unwrap()).unwrap();
        fs::rename(&replacement, &path).unwrap();
        let identity_after = fs::symlink_metadata(&path).unwrap();
        assert!(!same_file_identity(&identity_before, &identity_after));

        let error = index_auxiliary_observations(&input)
            .err()
            .expect("same-content replacement must fail against the captured identity");
        assert!(error
            .to_string()
            .contains("changed after manifest validation"));
    }

    #[cfg(unix)]
    #[test]
    fn same_size_path_replacement_during_replay_is_rejected() {
        let root = TestRoot::new();
        let manifest = write_manifest(&root.path, &[0]);
        let input = RecordingInput::from_epoch_manifest(&manifest).unwrap();
        let path = input.files[0].path.clone();
        let replacement = path.with_file_name("same-size-replacement.tmp");
        let bytes = fs::read(&path).unwrap();
        let mut replaced = false;

        let error = visit_recording_lines(&input, |_line_number, _line| {
            if !replaced {
                fs::write(&replacement, &bytes)?;
                fs::rename(&replacement, &path)?;
                replaced = true;
            }
            Ok(())
        })
        .unwrap_err();
        assert!(error.to_string().contains("changed while it was replayed"));
    }

    #[test]
    fn legacy_recording_path_remains_supported() {
        let root = TestRoot::new();
        let path = root.path.join("legacy.jsonl");
        fs::write(&path, recording_bytes(1)).unwrap();
        let input = RecordingInput {
            label: path.display().to_string(),
            files: vec![RecordingFile {
                path,
                expected: None,
            }],
        };

        let auxiliary = index_auxiliary_observations(&input).unwrap();
        analyze_recording(&input, &auxiliary, ReplayPolicy::LiveRestEpoch).unwrap();
    }

    fn write_manifest(root: &Path, segments: &[u64]) -> PathBuf {
        let source_root = root.join(".pm-recording-v1").join("crypto-hourly");
        let epoch_name = "epoch-00000000000000000001-run-1";
        let epoch_dir = source_root.join("epochs").join(epoch_name);
        let manifests = source_root.join("manifests");
        std::fs::create_dir_all(&epoch_dir).unwrap();
        std::fs::create_dir_all(&manifests).unwrap();
        let mut files = Vec::new();
        let mut total_bytes = 0_u64;
        for &segment in segments {
            let name = if segment == 0 {
                "crypto-hourly.jsonl".to_owned()
            } else {
                format!("crypto-hourly.jsonl.{segment:06}")
            };
            let bytes = recording_bytes(segment.saturating_add(1));
            std::fs::write(epoch_dir.join(&name), &bytes).unwrap();
            total_bytes += u64::try_from(bytes.len()).unwrap();
            files.push(serde_json::json!({
                "kind": "raw_segment",
                "relative_path": name,
                "segment": segment,
                "bytes": bytes.len(),
                "sha256": hex::encode(Sha256::digest(&bytes))
            }));
        }
        for (kind, name) in [
            ("raw_index", "crypto-hourly.jsonl.index.jsonl"),
            (
                "reference_journal",
                "crypto-hourly.reference-journal-v1.jsonl",
            ),
        ] {
            let bytes = b"{}\n";
            std::fs::write(epoch_dir.join(name), bytes).unwrap();
            total_bytes += u64::try_from(bytes.len()).unwrap();
            files.push(serde_json::json!({
                "kind": kind,
                "relative_path": name,
                "bytes": bytes.len(),
                "sha256": hex::encode(Sha256::digest(bytes))
            }));
        }
        let path = manifests.join("epoch-00000000000000000001.closed.json");
        std::fs::write(
            &path,
            serde_json::to_vec(&serde_json::json!({
                "schema_version": 1,
                "kind": "epoch_closed",
                "source": "crypto-hourly",
                "epoch": 1,
                "run_id": "run-1",
                "started_at_ms": 1,
                "closed_at_ms": 2,
                "epoch_dir": format!("epochs/{epoch_name}"),
                "total_bytes": total_bytes,
                "files": files
            }))
            .unwrap(),
        )
        .unwrap();
        path
    }

    fn recording_bytes(recv_ts_us: u64) -> Vec<u8> {
        let mut bytes = serde_json::to_vec(&RecordingLine::new(
            recv_ts_us,
            RecordingKind::WsEvent,
            serde_json::json!([]),
        ))
        .unwrap();
        bytes.push(b'\n');
        bytes
    }

    struct TestRoot {
        path: PathBuf,
    }

    impl TestRoot {
        fn new() -> Self {
            static NEXT_ROOT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let nonce = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let sequence = NEXT_ROOT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let path = std::env::current_dir()
                .unwrap()
                .join("target")
                .join("epoch-replay-tests")
                .join(format!("{}-{nonce}-{sequence}", std::process::id()));
            std::fs::create_dir_all(&path).unwrap();
            Self { path }
        }
    }

    impl Drop for TestRoot {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }
}
