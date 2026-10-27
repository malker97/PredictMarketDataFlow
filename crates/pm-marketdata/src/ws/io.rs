use std::error::Error;
use std::fmt;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use serde::Serialize;
use serde_json::Value;
use sha1::{Digest, Sha1};
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::{interval, sleep, sleep_until, timeout, timeout_at, MissedTickBehavior};
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};

use crate::discovery::{BackoffPolicy, SubscriptionDiff};
use crate::metrics::MetricsHandle;
use crate::recording_retention::{RecordingFileWriter, RecordingWriterReport};
use crate::reference_evidence::{
    ensure_jsonl_append_boundary, ensure_run_id_unused, new_evidence_run_id, RawIngressGuard,
    RawRecordingReceipt, RawRecordingStatus, REFERENCE_EVIDENCE_SCHEMA_VERSION,
};

use super::book_set::{BookSet, BookSetError, BookSetUpdate};
use super::protocol::{
    initial_subscription_message, subscription_update_message, ControlMessage, MarketWsProtocol,
    ResyncRequest, SubscriptionMessageError, SubscriptionOperation, SubscriptionOptions,
    DEFAULT_MARKET_WS_ENDPOINT,
};

/// Error returned by a non-blocking recording hook.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum RecordingHookError {
    /// The bounded writer queue is full; the caller must account for the unrecorded event.
    #[error("JSONL recording queue is full")]
    QueueFull,
    /// The writer task has stopped.
    #[error("JSONL recording writer is closed")]
    WriterClosed,
}

/// Optional, non-blocking sink for T1.4 v1 recording lines.
pub trait RecordingHook: Send {
    /// Attempts to enqueue one already parsed event frame without waiting for disk I/O.
    fn try_record(&mut self, line: RecordingLine) -> Result<(), RecordingHookError>;

    /// Enqueues a line and returns its audit join key when this recorder supports sidecars.
    fn try_record_with_receipt(
        &mut self,
        line: RecordingLine,
    ) -> Result<Option<RawRecordingReceipt>, RecordingHookError> {
        self.try_record(line).map(|()| None)
    }

    /// Starts a source ingress interval when this hook owns the durable recorder.
    fn begin_ingress(&self) -> RawIngressGuard {
        RawIngressGuard::noop()
    }
}

/// Recording hook that deliberately does nothing.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopRecordingHook;

impl RecordingHook for NoopRecordingHook {
    fn try_record(&mut self, _line: RecordingLine) -> Result<(), RecordingHookError> {
        Ok(())
    }
}

/// Bounded, non-blocking JSONL producer backed by one asynchronous file-writer task.
#[derive(Clone, Debug)]
pub struct AsyncJsonlRecorder {
    sender: mpsc::Sender<QueuedRecording>,
    next_raw_record_id: Arc<Mutex<u64>>,
    status: RawRecordingStatus,
}

#[derive(Debug)]
struct QueuedRecording {
    receipt: RawRecordingReceipt,
    line: RecordingLine,
}

#[derive(Serialize)]
struct RawRecordingIndexLine<'a> {
    schema_version: u8,
    run_id: &'a str,
    raw_record_id: u64,
    gap_epoch: u64,
    segment: u64,
    line: u64,
    raw_sha1: String,
}

/// Default maximum size of one JSONL recording segment (256 MiB).
pub const DEFAULT_RECORDING_ROTATION_BYTES: u64 = 256 * 1024 * 1024;

impl AsyncJsonlRecorder {
    /// Opens an append-only stream with the default 256 MiB segment limit.
    ///
    /// The returned handle completes after every sender clone is dropped. Awaiting it surfaces
    /// serialization, write, and final flush errors.
    pub async fn create(
        path: impl AsRef<Path>,
        capacity: usize,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        Self::create_rotating(path, capacity, DEFAULT_RECORDING_ROTATION_BYTES).await
    }

    /// Opens an append-only stream with deterministic size-based log rotation.
    ///
    /// The supplied path is segment zero. Later segments append `.000001`, `.000002`, and so on
    /// to its file name. Reopening continues the highest contiguous segment, preserving replay
    /// order across process restarts. A single oversized line is never split across files.
    pub async fn create_rotating(
        path: impl AsRef<Path>,
        capacity: usize,
        max_segment_bytes: u64,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        let run_id = new_evidence_run_id()?;
        Self::create_rotating_with_run_id(path, capacity, max_segment_bytes, run_id).await
    }

    /// Opens a rotating raw stream with an explicit process/run identity.
    pub async fn create_rotating_with_run_id(
        path: impl AsRef<Path>,
        capacity: usize,
        max_segment_bytes: u64,
        run_id: impl Into<String>,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        Self::open_rotating(
            path.as_ref(),
            capacity,
            max_segment_bytes,
            run_id.into(),
            false,
        )
        .await
    }

    /// Creates an epoch's raw and index files exclusively, retaining their incremental SHA-256.
    /// Existing files are rejected instead of adopting an unhashed prefix.
    pub async fn create_epoch(
        path: impl AsRef<Path>,
        capacity: usize,
        max_segment_bytes: u64,
        run_id: impl Into<String>,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        Self::open_rotating(
            path.as_ref(),
            capacity,
            max_segment_bytes,
            run_id.into(),
            true,
        )
        .await
    }

    async fn open_rotating(
        path: &Path,
        capacity: usize,
        max_segment_bytes: u64,
        run_id: String,
        create_new: bool,
    ) -> io::Result<(Self, JoinHandle<io::Result<RecordingWriterReport>>)> {
        if capacity == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "JSONL recorder capacity must be greater than zero",
            ));
        }
        if max_segment_bytes == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "JSONL recorder segment size must be greater than zero",
            ));
        }

        let base_path = path.to_path_buf();
        let index_path = recording_index_path(&base_path)?;
        if run_id.trim().is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "JSONL recorder run_id must not be empty",
            ));
        }
        let (mut segment, segment_path) = if create_new {
            (0, base_path.clone())
        } else {
            let latest = latest_recording_segment(&base_path).await?;
            ensure_jsonl_append_boundary(&latest.1).await?;
            ensure_jsonl_append_boundary(&index_path).await?;
            ensure_run_id_unused(&index_path, &run_id).await?;
            latest
        };
        let mut file = RecordingFileWriter::open(&segment_path, create_new).await?;
        let mut segment_bytes = file.bytes();
        let mut segment_line = if create_new {
            0
        } else {
            recording_segment_line_count(&segment_path).await?
        };
        let mut index_file = RecordingFileWriter::open(&index_path, create_new).await?;
        let status = RawRecordingStatus::new(run_id, base_path.clone(), index_path);
        let writer_status = status.clone();
        let (sender, mut receiver) = mpsc::channel::<QueuedRecording>(capacity);
        let writer = tokio::spawn(async move {
            let result = async {
                let mut report = RecordingWriterReport::default();
                while let Some(queued) = receiver.recv().await {
                    let encoded = serde_json::to_vec(&queued.line)
                        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                    let line_bytes = u64::try_from(encoded.len())
                        .unwrap_or(u64::MAX)
                        .saturating_add(1);
                    if segment_bytes > 0
                        && segment_bytes.saturating_add(line_bytes) > max_segment_bytes
                    {
                        file.finish(&mut report).await?;
                        index_file.flush().await?;
                        segment = segment
                            .checked_add(1)
                            .ok_or_else(|| io::Error::other("raw segment number overflowed"))?;
                        let next_path = recording_segment_path(&base_path, segment)?;
                        file = RecordingFileWriter::open(&next_path, create_new).await?;
                        segment_bytes = file.bytes();
                        segment_line = if create_new {
                            0
                        } else {
                            recording_segment_line_count(&next_path).await?
                        };
                    }
                    file.write_jsonl(&encoded).await?;
                    segment_bytes = segment_bytes.saturating_add(line_bytes);
                    segment_line = segment_line.saturating_add(1);

                    let raw_sha1 = hex::encode(Sha1::digest(&encoded));
                    let index = RawRecordingIndexLine {
                        schema_version: REFERENCE_EVIDENCE_SCHEMA_VERSION,
                        run_id: &queued.receipt.run_id,
                        raw_record_id: queued.receipt.raw_record_id,
                        gap_epoch: queued.receipt.gap_epoch,
                        segment,
                        line: segment_line,
                        raw_sha1,
                    };
                    let index = serde_json::to_vec(&index)
                        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                    index_file.write_jsonl(&index).await?;
                    writer_status.record_persisted(queued.receipt.raw_record_id);
                }
                file.finish(&mut report).await?;
                index_file.finish(&mut report).await?;
                Ok(report)
            }
            .await;
            writer_status.mark_writer_stopped();
            result
        });
        Ok((
            Self {
                sender,
                next_raw_record_id: Arc::new(Mutex::new(0)),
                status,
            },
            writer,
        ))
    }

    /// Returns the shared raw-writer checkpoint used by reference evidence.
    #[must_use]
    pub fn status(&self) -> RawRecordingStatus {
        self.status.clone()
    }
}

fn recording_segment_path(base_path: &Path, segment: u64) -> io::Result<PathBuf> {
    if segment == 0 {
        return Ok(base_path.to_path_buf());
    }
    let Some(file_name) = base_path.file_name() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "JSONL recorder path must name a file",
        ));
    };
    let mut rotated_name = file_name.to_os_string();
    rotated_name.push(format!(".{segment:06}"));
    Ok(base_path.with_file_name(rotated_name))
}

fn recording_index_path(base_path: &Path) -> io::Result<PathBuf> {
    let Some(file_name) = base_path.file_name() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "JSONL recorder path must name a file",
        ));
    };
    let mut index_name = file_name.to_os_string();
    index_name.push(".index.jsonl");
    Ok(base_path.with_file_name(index_name))
}

async fn latest_recording_segment(base_path: &Path) -> io::Result<(u64, PathBuf)> {
    let mut segment = 0_u64;
    loop {
        let next_segment = segment.saturating_add(1);
        let next_path = recording_segment_path(base_path, next_segment)?;
        match tokio::fs::metadata(&next_path).await {
            Ok(_) => segment = next_segment,
            Err(error) if error.kind() == io::ErrorKind::NotFound => break,
            Err(error) => return Err(error),
        }
    }
    Ok((segment, recording_segment_path(base_path, segment)?))
}

async fn recording_segment_line_count(path: &Path) -> io::Result<u64> {
    let file = tokio::fs::File::open(path).await?;
    let mut reader = BufReader::new(file);
    let mut buffer = Vec::new();
    let mut lines = 0_u64;
    loop {
        buffer.clear();
        if reader.read_until(b'\n', &mut buffer).await? == 0 {
            break;
        }
        lines = lines.saturating_add(1);
    }
    Ok(lines)
}

impl RecordingHook for AsyncJsonlRecorder {
    fn try_record(&mut self, line: RecordingLine) -> Result<(), RecordingHookError> {
        self.try_record_with_receipt(line).map(|_| ())
    }

    fn try_record_with_receipt(
        &mut self,
        line: RecordingLine,
    ) -> Result<Option<RawRecordingReceipt>, RecordingHookError> {
        let mut next_raw_record_id = self
            .next_raw_record_id
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let raw_record_id = next_raw_record_id.saturating_add(1);
        let receipt = RawRecordingReceipt {
            run_id: self.status.run_id().to_owned(),
            raw_record_id,
            gap_epoch: self.status.gap_epoch(),
        };
        if let Err(error) = self.sender.try_send(QueuedRecording {
            receipt: receipt.clone(),
            line,
        }) {
            self.status.record_gap();
            return Err(match error {
                mpsc::error::TrySendError::Full(_) => RecordingHookError::QueueFull,
                mpsc::error::TrySendError::Closed(_) => RecordingHookError::WriterClosed,
            });
        }
        *next_raw_record_id = raw_record_id;
        self.status.record_accepted(raw_record_id);
        Ok(Some(receipt))
    }

    fn begin_ingress(&self) -> RawIngressGuard {
        self.status.ingress_guard()
    }
}

/// Segmented timestamps for one received market-data frame.
///
/// All monotonic fields share one process-local origin, so subtracting adjacent fields yields
/// socket-to-decode and decode-to-apply latency. `recv_ts_us` is the same monotonic-anchored system
/// timestamp written to JSONL. Exchange age is informational and never controls the connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LatencyObservation {
    /// Monotonic-anchored Unix receive time in microseconds.
    pub recv_ts_us: u64,
    /// First exchange timestamp found in the frame, converted from milliseconds when numeric.
    pub exchange_ts_us: Option<u64>,
    /// Process-monotonic socket-receive timestamp.
    pub socket_receive_mono_us: u64,
    /// Process-monotonic timestamp after JSON decoding.
    pub decode_complete_mono_us: u64,
    /// Process-monotonic timestamp after order-book routing/application.
    pub apply_complete_mono_us: u64,
    /// Process-monotonic timestamp after non-blocking publication intents were enqueued.
    pub publish_intent_complete_mono_us: u64,
    /// Number of explicit event/control dispositions produced.
    pub dispositions: usize,
}

impl LatencyObservation {
    /// Exchange-to-local receive age in signed microseconds, when an exchange timestamp exists.
    #[must_use]
    pub fn exchange_to_receive_us(&self) -> Option<i128> {
        self.exchange_ts_us
            .map(|exchange| i128::from(self.recv_ts_us) - i128::from(exchange))
    }

    /// Local socket receive to JSON decode duration.
    #[must_use]
    pub fn socket_to_decode_us(&self) -> u64 {
        self.decode_complete_mono_us
            .saturating_sub(self.socket_receive_mono_us)
    }

    /// Typed routing and order-book apply duration after JSON decode.
    #[must_use]
    pub fn decode_to_apply_us(&self) -> u64 {
        self.apply_complete_mono_us
            .saturating_sub(self.decode_complete_mono_us)
    }

    /// Order-book application completion to publication-intent enqueue completion.
    #[must_use]
    pub fn apply_to_publish_intent_us(&self) -> u64 {
        self.publish_intent_complete_mono_us
            .saturating_sub(self.apply_complete_mono_us)
    }
}

/// Observer for segmented latency records.
pub trait LatencyObserver: Send {
    /// Records one sample. The observer has no connection-control return value by design.
    fn observe(&mut self, observation: LatencyObservation);
}

/// Latency observer that deliberately discards samples.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopLatencyObserver;

impl LatencyObserver for NoopLatencyObserver {
    fn observe(&mut self, _observation: LatencyObservation) {}
}

/// A message sent through the injectable WebSocket transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OutboundMessage {
    /// UTF-8 text.
    Text(String),
    /// WebSocket ping control frame.
    Ping(Vec<u8>),
    /// WebSocket pong control frame.
    Pong(Vec<u8>),
    /// Graceful close request.
    Close,
}

/// A message received from the injectable WebSocket transport.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InboundMessage {
    /// UTF-8 text.
    Text(String),
    /// Binary data.
    Binary(Vec<u8>),
    /// WebSocket ping control frame.
    Ping(Vec<u8>),
    /// WebSocket pong control frame.
    Pong(Vec<u8>),
    /// Peer close frame.
    Close,
    /// A low-level message that has no supported semantic representation.
    Other(String),
}

/// Transport error independent of tokio-tungstenite's concrete error type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransportError {
    message: String,
}

impl TransportError {
    /// Wraps a transport-specific error message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl Error for TransportError {}

// Peer/transport text is untrusted. Keep compact logs bounded and avoid logging URLs.
fn bounded_diagnostic_text(text: &str) -> String {
    if text.contains("://") {
        "[text containing URL omitted]".to_owned()
    } else {
        text.chars().take(256).collect()
    }
}

/// Injectable async transport boundary used by [`MarketWsClient`].
///
/// Tests implement this trait with in-memory queues. All subscription, routing, backoff, dirty,
/// recording, and latency semantics live above this boundary.
pub trait WsTransport: Send {
    /// Opens a connection to the configured endpoint.
    fn connect<'a>(
        &'a mut self,
        endpoint: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>>;

    /// Sends one message.
    fn send<'a>(
        &'a mut self,
        message: OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>>;

    /// Waits for the next message; `None` is an EOF-style disconnect.
    fn receive(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<InboundMessage>, TransportError>> + Send + '_>>;
}

type TungsteniteStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Production tokio-tungstenite transport adapter.
#[derive(Debug, Default)]
pub struct TungsteniteTransport {
    stream: Option<TungsteniteStream>,
}

impl TungsteniteTransport {
    /// Creates a disconnected adapter.
    #[must_use]
    pub const fn new() -> Self {
        Self { stream: None }
    }
}

impl WsTransport for TungsteniteTransport {
    fn connect<'a>(
        &'a mut self,
        endpoint: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        Box::pin(async move {
            let (stream, _response) = connect_async(endpoint)
                .await
                .map_err(|error| TransportError::new(error.to_string()))?;
            self.stream = Some(stream);
            Ok(())
        })
    }

    fn send<'a>(
        &'a mut self,
        message: OutboundMessage,
    ) -> Pin<Box<dyn Future<Output = Result<(), TransportError>> + Send + 'a>> {
        Box::pin(async move {
            let Some(stream) = self.stream.as_mut() else {
                return Err(TransportError::new("WebSocket transport is not connected"));
            };
            let message = match message {
                OutboundMessage::Text(text) => Message::Text(text),
                OutboundMessage::Ping(payload) => Message::Ping(payload),
                OutboundMessage::Pong(payload) => Message::Pong(payload),
                OutboundMessage::Close => Message::Close(None),
            };
            stream
                .send(message)
                .await
                .map_err(|error| TransportError::new(error.to_string()))
        })
    }

    fn receive(
        &mut self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<InboundMessage>, TransportError>> + Send + '_>>
    {
        Box::pin(async move {
            let Some(stream) = self.stream.as_mut() else {
                return Err(TransportError::new("WebSocket transport is not connected"));
            };
            match stream.next().await {
                Some(Ok(Message::Text(text))) => Ok(Some(InboundMessage::Text(text))),
                Some(Ok(Message::Binary(bytes))) => Ok(Some(InboundMessage::Binary(bytes))),
                Some(Ok(Message::Ping(payload))) => Ok(Some(InboundMessage::Ping(payload))),
                Some(Ok(Message::Pong(payload))) => Ok(Some(InboundMessage::Pong(payload))),
                Some(Ok(Message::Close(frame))) => {
                    tracing::info!(
                        component = "market_ws",
                        source = "clob_market",
                        connection_role = "main",
                        event_type = "peer_close_frame",
                        close_code = ?frame.as_ref().map(|frame| u16::from(frame.code)),
                        close_reason = ?frame.as_ref().map(|frame| bounded_diagnostic_text(&frame.reason)),
                        "main market WebSocket received a peer Close frame"
                    );
                    Ok(Some(InboundMessage::Close))
                }
                Some(Ok(Message::Frame(frame))) => {
                    Ok(Some(InboundMessage::Other(format!("{frame:?}"))))
                }
                Some(Err(error)) => Err(TransportError::new(error.to_string())),
                None => Ok(None),
            }
        })
    }
}

/// Runtime settings for the reconnecting client.
#[derive(Clone, Debug)]
pub struct MarketWsConfig {
    /// Configurable market-channel endpoint.
    pub endpoint: String,
    /// Exponential reconnect policy.
    pub backoff: BackoffPolicy,
    /// Continuous subscribed lifetime required before the backoff counter resets.
    pub stable_connection_period: Duration,
    /// Text `PING` interval required by the market channel.
    pub ping_interval: Duration,
    /// Maximum subscribed lifetime without a valid inbound payload or heartbeat.
    pub inbound_timeout: Duration,
    /// Maximum duration of a connection attempt or non-close send.
    pub operation_timeout: Duration,
    /// Maximum duration of a best-effort graceful close.
    pub close_timeout: Duration,
    /// Quiet period after which a pending price-change batch is finalized.
    pub batch_finalize_after: Duration,
    /// Initial and dynamic subscription options.
    pub subscription: SubscriptionOptions,
}

impl Default for MarketWsConfig {
    fn default() -> Self {
        Self {
            endpoint: DEFAULT_MARKET_WS_ENDPOINT.to_owned(),
            backoff: BackoffPolicy::default(),
            stable_connection_period: Duration::from_secs(60),
            ping_interval: Duration::from_secs(10),
            inbound_timeout: Duration::from_secs(30),
            operation_timeout: Duration::from_secs(15),
            close_timeout: Duration::from_secs(1),
            batch_finalize_after: Duration::from_millis(50),
            subscription: SubscriptionOptions::default(),
        }
    }
}

impl MarketWsConfig {
    fn validate(&self) -> Result<(), WsRunError> {
        if self.endpoint.trim().is_empty() {
            return Err(WsRunError::InvalidConfig("WebSocket endpoint is empty"));
        }
        if self.stable_connection_period.is_zero() {
            return Err(WsRunError::InvalidConfig(
                "stable connection period must be greater than zero",
            ));
        }
        if self.ping_interval.is_zero() {
            return Err(WsRunError::InvalidConfig(
                "ping interval must be greater than zero",
            ));
        }
        if self.inbound_timeout.is_zero()
            || self.operation_timeout.is_zero()
            || self.close_timeout.is_zero()
        {
            return Err(WsRunError::InvalidConfig(
                "inbound, operation, and close timeouts must be greater than zero",
            ));
        }
        if self.batch_finalize_after.is_zero() {
            return Err(WsRunError::InvalidConfig(
                "batch finalize quiet period must be greater than zero",
            ));
        }
        // Exercise the same validation used by message construction without requiring assets.
        if !matches!(self.subscription.level, 1..=3) {
            return Err(WsRunError::Subscription(
                SubscriptionMessageError::InvalidLevel(self.subscription.level),
            ));
        }
        Ok(())
    }
}

/// Commands accepted by a running client.
#[derive(Clone, Debug)]
pub enum WsCommand {
    /// Apply one exact T2.1 hot-reload diff.
    ApplySubscriptionDiff(SubscriptionDiff),
    /// Stop after a best-effort graceful close.
    Shutdown,
}

/// Terminal client setup or command error.
#[derive(Debug, Error)]
pub enum WsRunError {
    /// Invalid runtime setting.
    #[error("invalid market WebSocket config: {0}")]
    InvalidConfig(&'static str),
    /// Subscription JSON construction failed.
    #[error(transparent)]
    Subscription(#[from] SubscriptionMessageError),
    /// A discovery diff was inconsistent with the current book set.
    #[error(transparent)]
    BookSet(#[from] BookSetError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ConnectedExit {
    Disconnected,
    NoSubscriptions,
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetryWait {
    Retry,
    Shutdown,
}

#[derive(Debug)]
struct ReceiveClock {
    origin: Instant,
    origin_unix_us: u64,
}

impl ReceiveClock {
    fn new() -> Self {
        let origin_unix_us = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros()
            .try_into()
            .unwrap_or(u64::MAX);
        Self {
            origin: Instant::now(),
            origin_unix_us,
        }
    }

    fn monotonic_us(&self) -> u64 {
        self.origin
            .elapsed()
            .as_micros()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    fn monotonic_duration(&self) -> Duration {
        self.origin.elapsed()
    }

    fn capture_receive(&self) -> (u64, u64) {
        let monotonic_us = self.monotonic_us();
        (
            monotonic_us,
            self.origin_unix_us.saturating_add(monotonic_us),
        )
    }
}

/// Reconnecting market WebSocket client generic over transport, recording, and metrics sinks.
pub struct MarketWsClient<T, R = NoopRecordingHook, L = NoopLatencyObserver>
where
    T: WsTransport,
    R: RecordingHook,
    L: LatencyObserver,
{
    config: MarketWsConfig,
    protocol: MarketWsProtocol,
    transport: T,
    recording: R,
    latency: L,
    metrics: Option<MetricsHandle>,
    resync_sender: Option<mpsc::UnboundedSender<ResyncRequest>>,
    health_sender: Option<watch::Sender<super::protocol::ConnectionHealth>>,
    clock: ReceiveClock,
    last_valid_inbound: Option<tokio::time::Instant>,
}

impl<T, R, L> fmt::Debug for MarketWsClient<T, R, L>
where
    T: WsTransport + fmt::Debug,
    R: RecordingHook + fmt::Debug,
    L: LatencyObserver + fmt::Debug,
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("MarketWsClient")
            .field("config", &self.config)
            .field("protocol", &self.protocol)
            .field("transport", &self.transport)
            .field("recording", &self.recording)
            .field("latency", &self.latency)
            .field("metrics_enabled", &self.metrics.is_some())
            .field("resync_hook_enabled", &self.resync_sender.is_some())
            .field("health_hook_enabled", &self.health_sender.is_some())
            .finish_non_exhaustive()
    }
}

impl<T, R, L> MarketWsClient<T, R, L>
where
    T: WsTransport,
    R: RecordingHook,
    L: LatencyObserver,
{
    /// Creates a client without opening a network connection.
    pub fn new(
        transport: T,
        books: BookSet,
        config: MarketWsConfig,
        recording: R,
        latency: L,
    ) -> Result<Self, WsRunError> {
        config.validate()?;
        let protocol =
            MarketWsProtocol::new(books, config.backoff, config.stable_connection_period);
        Ok(Self {
            config,
            protocol,
            transport,
            recording,
            latency,
            metrics: None,
            resync_sender: None,
            health_sender: None,
            clock: ReceiveClock::new(),
            last_valid_inbound: None,
        })
    }

    /// Installs a non-blocking T2.3 resync-request hook.
    #[must_use]
    pub fn with_resync_sender(mut self, sender: mpsc::UnboundedSender<ResyncRequest>) -> Self {
        self.resync_sender = Some(sender);
        self
    }

    /// Wires protocol counters, order-book deltas, and latency windows into one registry.
    #[must_use]
    pub fn with_metrics(mut self, metrics: MetricsHandle) -> Self {
        self.protocol.set_metrics(metrics.clone());
        self.metrics = Some(metrics);
        self
    }

    /// Publishes live connection snapshots for daemon-level health evaluation.
    #[must_use]
    pub fn with_health_sender(
        mut self,
        sender: watch::Sender<super::protocol::ConnectionHealth>,
    ) -> Self {
        let _ = sender.send(self.protocol.connection_health());
        self.health_sender = Some(sender);
        self
    }

    /// Pure protocol/book state owned by the client.
    #[must_use]
    pub const fn protocol(&self) -> &MarketWsProtocol {
        &self.protocol
    }

    /// Mutable protocol access, including the T2.3 resync queue and book collection.
    pub fn protocol_mut(&mut self) -> &mut MarketWsProtocol {
        &mut self.protocol
    }

    /// Returns the transport, recorder, and observer for deterministic post-run assertions.
    pub fn into_parts(self) -> (MarketWsProtocol, T, R, L) {
        (self.protocol, self.transport, self.recording, self.latency)
    }

    /// Runs until [`WsCommand::Shutdown`] or command-channel closure.
    ///
    /// Transport failures are non-terminal: all books are dirtied, a T2.3 request is queued, and
    /// the next attempt uses exponential backoff. A successful subscription send never resets it.
    pub async fn run(
        &mut self,
        commands: &mut mpsc::Receiver<WsCommand>,
    ) -> Result<(), WsRunError> {
        loop {
            if self.protocol.books().is_empty() {
                match commands.recv().await {
                    Some(WsCommand::ApplySubscriptionDiff(diff)) => {
                        let _ingress = self.recording.begin_ingress();
                        self.protocol.apply_subscription_diff(&diff)?;
                        continue;
                    }
                    Some(WsCommand::Shutdown) | None => return Ok(()),
                }
            }

            let endpoint = self.config.endpoint.clone();
            let connection = timeout(
                self.config.operation_timeout,
                self.transport.connect(&endpoint),
            )
            .await
            .unwrap_or_else(|_| {
                Err(TransportError::new(format!(
                    "WebSocket connect timed out after {} ms",
                    self.config.operation_timeout.as_millis()
                )))
            });
            if let Err(error) = connection {
                let connection_generation = self.connection_generation();
                let delay = {
                    let _ingress = self.recording.begin_ingress();
                    let delay = self
                        .protocol
                        .on_disconnected(self.clock.monotonic_duration());
                    self.publish_connection_health();
                    self.flush_resync_requests();
                    delay
                };
                tracing::warn!(
                    component = "market_ws",
                    source = "clob_market",
                    connection_role = "main",
                    connection_generation,
                    event_type = "connect_failed",
                    cause = "connect",
                    error = ?bounded_diagnostic_text(&error.to_string()),
                    retry_after_ms = delay.as_millis(),
                    "market WebSocket connect failed"
                );
                if self.wait_for_retry(delay, commands).await? == RetryWait::Shutdown {
                    return Ok(());
                }
                continue;
            }
            let _ingress = self.recording.begin_ingress();
            self.protocol.on_connected(self.clock.monotonic_duration());
            drop(_ingress);
            self.publish_connection_health();

            let subscription = initial_subscription_message(
                self.protocol.books().asset_ids(),
                self.config.subscription,
            )?;
            if self
                .send(OutboundMessage::Text(subscription), "initial_subscription")
                .await
                .is_err()
            {
                let delay = {
                    let _ingress = self.recording.begin_ingress();
                    let delay = self
                        .protocol
                        .on_disconnected(self.clock.monotonic_duration());
                    self.publish_connection_health();
                    self.flush_resync_requests();
                    delay
                };
                if self.wait_for_retry(delay, commands).await? == RetryWait::Shutdown {
                    return Ok(());
                }
                continue;
            }
            let _ingress = self.recording.begin_ingress();
            self.protocol
                .on_subscribe_success(self.clock.monotonic_duration());
            drop(_ingress);
            self.publish_connection_health();

            let connected_exit = self.run_connected(commands).await;
            self.last_valid_inbound = None;
            match connected_exit? {
                ConnectedExit::Disconnected => {
                    let delay = {
                        let _ingress = self.recording.begin_ingress();
                        let delay = self
                            .protocol
                            .on_disconnected(self.clock.monotonic_duration());
                        self.publish_connection_health();
                        self.flush_resync_requests();
                        delay
                    };
                    if self.wait_for_retry(delay, commands).await? == RetryWait::Shutdown {
                        return Ok(());
                    }
                }
                ConnectedExit::NoSubscriptions => {
                    let _ingress = self.recording.begin_ingress();
                    self.protocol
                        .on_intentional_disconnect(self.clock.monotonic_duration());
                    self.publish_connection_health();
                }
                ConnectedExit::Shutdown => {
                    let _ingress = self.recording.begin_ingress();
                    self.protocol
                        .on_intentional_disconnect(self.clock.monotonic_duration());
                    self.publish_connection_health();
                    return Ok(());
                }
            }
        }
    }

    async fn run_connected(
        &mut self,
        commands: &mut mpsc::Receiver<WsCommand>,
    ) -> Result<ConnectedExit, WsRunError> {
        self.last_valid_inbound = Some(tokio::time::Instant::now());
        let mut heartbeat = interval(self.config.ping_interval);
        heartbeat.set_missed_tick_behavior(MissedTickBehavior::Skip);
        heartbeat.tick().await;
        let mut batch_finalizer = interval(self.config.batch_finalize_after);
        batch_finalizer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        batch_finalizer.tick().await;
        let stable_timer = sleep(self.config.stable_connection_period);
        tokio::pin!(stable_timer);
        let mut stability_observed = false;

        loop {
            let inbound_deadline = self
                .last_valid_inbound
                .expect("subscribed connections have an inbound deadline")
                + self.config.inbound_timeout;
            tokio::select! {
                _ = sleep_until(inbound_deadline) => {
                    tracing::warn!(
                        component = "market_ws",
                        source = "clob_market",
                        connection_role = "main",
                        connection_generation = self.connection_generation(),
                        event_type = "inbound_timeout",
                        cause = "receive_deadline",
                        timeout_ms = self.config.inbound_timeout.as_millis(),
                        "market WebSocket received no valid inbound activity before its deadline"
                    );
                    return Ok(ConnectedExit::Disconnected);
                }
                _ = &mut stable_timer, if !stability_observed => {
                    stability_observed = true;
                    let _ingress = self.recording.begin_ingress();
                    let _ = self
                        .protocol
                        .observe_connection_alive(self.clock.monotonic_duration());
                    self.publish_connection_health();
                }
                command = commands.recv() => {
                    match command {
                        Some(WsCommand::ApplySubscriptionDiff(diff)) => {
                            let update = {
                                let _ingress = self.recording.begin_ingress();
                                self.protocol.apply_subscription_diff(&diff)?
                            };
                            if self.send_subscription_update(update).await.is_err() {
                                return Ok(ConnectedExit::Disconnected);
                            }
                            if self.protocol.books().is_empty() {
                                let _ = self.send(OutboundMessage::Close, "no_subscriptions_close").await;
                                self.log_connection_exit("no_subscriptions");
                                return Ok(ConnectedExit::NoSubscriptions);
                            }
                        }
                        command @ (Some(WsCommand::Shutdown) | None) => {
                            let cause = if command.is_some() { "shutdown_command" } else { "command_channel_closed" };
                            let _ = self.send(OutboundMessage::Close, cause).await;
                            self.log_connection_exit(cause);
                            return Ok(ConnectedExit::Shutdown);
                        }
                    }
                }
                message = self.transport.receive() => {
                    match message {
                        Ok(Some(message)) => {
                            if self.handle_inbound(message).await? {
                                return Ok(ConnectedExit::Disconnected);
                            }
                        }
                        Ok(None) => {
                            self.log_connection_exit("eof");
                            return Ok(ConnectedExit::Disconnected);
                        }
                        Err(error) => {
                            tracing::warn!(
                                component = "market_ws",
                                source = "clob_market",
                                connection_role = "main",
                                connection_generation = self.connection_generation(),
                                event_type = "receive_failed",
                                cause = "receive_error",
                                error = ?bounded_diagnostic_text(&error.to_string()),
                                "market WebSocket receive failed"
                            );
                            return Ok(ConnectedExit::Disconnected);
                        }
                    }
                }
                _ = heartbeat.tick() => {
                    if self.send(OutboundMessage::Text("PING".to_owned()), "heartbeat_ping").await.is_err() {
                        return Ok(ConnectedExit::Disconnected);
                    }
                }
                _ = batch_finalizer.tick() => {
                    let _ingress = self.recording.begin_ingress();
                    let _ = self
                        .protocol
                        .finalize_quiet_batches(self.config.batch_finalize_after);
                    self.flush_resync_requests();
                }
            }
        }
    }

    fn connection_generation(&self) -> u64 {
        self.protocol
            .shared_connection_state()
            .snapshot()
            .generation
    }

    fn log_connection_exit(&self, cause: &'static str) {
        tracing::info!(
            component = "market_ws",
            source = "clob_market",
            connection_role = "main",
            connection_generation = self.connection_generation(),
            event_type = "connection_exit",
            cause,
            "main market WebSocket driver is leaving the connection"
        );
    }

    fn log_send_failure(&self, cause: &'static str, error: &impl fmt::Display) {
        let event_type = match cause {
            "initial_subscription" => "initial_subscription_failed",
            "heartbeat_ping" => "heartbeat_send_failed",
            _ => "send_failed",
        };
        tracing::warn!(
            component = "market_ws",
            source = "clob_market",
            connection_role = "main",
            connection_generation = self.connection_generation(),
            event_type,
            cause,
            error = ?bounded_diagnostic_text(&error.to_string()),
            "main market WebSocket outbound operation failed"
        );
    }

    async fn send(
        &mut self,
        message: OutboundMessage,
        cause: &'static str,
    ) -> Result<(), TransportError> {
        let closing = matches!(message, OutboundMessage::Close);
        let duration = if closing {
            self.config.close_timeout
        } else {
            self.config.operation_timeout
        };
        let operation_deadline = tokio::time::Instant::now() + duration;
        let inbound_deadline = self
            .last_valid_inbound
            .filter(|_| !closing)
            .map(|last| last + self.config.inbound_timeout);
        let deadline = inbound_deadline.map_or(operation_deadline, |inbound| {
            inbound.min(operation_deadline)
        });
        match timeout_at(deadline, self.transport.send(message)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                self.log_send_failure(cause, &error);
                Err(error)
            }
            Err(_) => {
                let event_type =
                    if inbound_deadline.is_some_and(|inbound| inbound <= operation_deadline) {
                        "inbound_timeout"
                    } else if closing {
                        "close_timeout"
                    } else {
                        "send_timeout"
                    };
                tracing::warn!(
                    component = "market_ws",
                    source = "clob_market",
                    connection_role = "main",
                    connection_generation = self.connection_generation(),
                    event_type,
                    cause,
                    "market WebSocket send exceeded its deadline"
                );
                Err(TransportError::new(event_type))
            }
        }
    }

    async fn send_subscription_update(
        &mut self,
        update: BookSetUpdate,
    ) -> Result<(), TransportError> {
        if !update.removed_assets.is_empty() {
            let message = subscription_update_message(
                SubscriptionOperation::Unsubscribe,
                update.removed_assets,
                self.config.subscription,
            )
            .map_err(|error| {
                self.log_send_failure("unsubscribe_message", &error);
                TransportError::new(error.to_string())
            })?;
            self.send(OutboundMessage::Text(message), "unsubscribe_update")
                .await?;
            let _ingress = self.recording.begin_ingress();
            self.protocol.on_subscription_update_success();
        }
        if !update.added_assets.is_empty() {
            let message = subscription_update_message(
                SubscriptionOperation::Subscribe,
                update.added_assets,
                self.config.subscription,
            )
            .map_err(|error| {
                self.log_send_failure("subscribe_message", &error);
                TransportError::new(error.to_string())
            })?;
            self.send(OutboundMessage::Text(message), "subscribe_update")
                .await?;
            let _ingress = self.recording.begin_ingress();
            self.protocol.on_subscription_update_success();
        }
        Ok(())
    }

    /// Returns true when the message closes the connection.
    async fn handle_inbound(&mut self, message: InboundMessage) -> Result<bool, WsRunError> {
        match message {
            InboundMessage::Text(text) => {
                match text.trim() {
                    "PONG" => {
                        self.last_valid_inbound = Some(tokio::time::Instant::now());
                        let _ = self.protocol.handle_control(ControlMessage::Pong);
                    }
                    "PING" => {
                        self.last_valid_inbound = Some(tokio::time::Instant::now());
                        let _ = self.protocol.handle_control(ControlMessage::Ping);
                        if self
                            .send(OutboundMessage::Text("PONG".to_owned()), "text_pong")
                            .await
                            .is_err()
                        {
                            return Ok(true);
                        }
                    }
                    _ => {
                        self.process_market_text(&text);
                    }
                }
                Ok(false)
            }
            InboundMessage::Binary(bytes) => {
                self.protocol.record_binary_frame();
                match String::from_utf8(bytes) {
                    Ok(text) => self.process_market_text(&text),
                    Err(_) => {
                        let _ingress = self.recording.begin_ingress();
                        let _ = self
                            .protocol
                            .handle_unsupported_transport_message("non_utf8_binary");
                        self.flush_resync_requests();
                    }
                }
                Ok(false)
            }
            InboundMessage::Ping(payload) => {
                self.last_valid_inbound = Some(tokio::time::Instant::now());
                let _ = self.protocol.handle_control(ControlMessage::Ping);
                Ok(self
                    .send(OutboundMessage::Pong(payload), "control_pong")
                    .await
                    .is_err())
            }
            InboundMessage::Pong(_) => {
                self.last_valid_inbound = Some(tokio::time::Instant::now());
                let _ = self.protocol.handle_control(ControlMessage::Pong);
                Ok(false)
            }
            InboundMessage::Close => {
                self.log_connection_exit("peer_close");
                Ok(true)
            }
            InboundMessage::Other(label) => {
                let _ingress = self.recording.begin_ingress();
                let _ = self.protocol.handle_unsupported_transport_message(&label);
                self.flush_resync_requests();
                Ok(false)
            }
        }
    }

    fn process_market_text(&mut self, raw: &str) {
        // The fence spans receive timestamp capture, raw acceptance, live apply, and causal
        // journal acceptance. Publisher snapshots taken across a preemption window are withheld.
        let _ingress = self.recording.begin_ingress();
        let (socket_receive_mono_us, recv_ts_us) = self.clock.capture_receive();
        let parsed = serde_json::from_str::<Value>(raw);
        let decode_complete_mono_us = self.clock.monotonic_us();

        let (report, exchange_ts_us) = match parsed {
            Ok(payload) => {
                let exchange_ts_us = first_exchange_timestamp_us(&payload);
                let line = RecordingLine::new(recv_ts_us, RecordingKind::WsEvent, payload.clone());
                let receipt = match self.recording.try_record_with_receipt(line) {
                    Ok(receipt) => receipt,
                    Err(error) => {
                        self.protocol.record_recording_failure();
                        if let Some(metrics) = &self.metrics {
                            metrics.record_recording_error(error);
                        }
                        tracing::warn!(
                            component = "recorder",
                            source = "clob_market",
                            event_type = "recording_hook_failure",
                            error = %error,
                            "market WebSocket recording hook failed"
                        );
                        None
                    }
                };
                let (report, valid_inbound) = self
                    .protocol
                    .handle_recorded_json_value_with_validity(payload, receipt);
                if valid_inbound {
                    self.last_valid_inbound = Some(tokio::time::Instant::now());
                }
                (report, exchange_ts_us)
            }
            Err(_) => (self.protocol.handle_json_parse_failure(raw), None),
        };

        let publish_intent_complete_mono_us = self.clock.monotonic_us();
        let apply_complete_mono_us =
            publish_intent_complete_mono_us.saturating_sub(report.apply_to_publish_intent_us);
        let observation = LatencyObservation {
            recv_ts_us,
            exchange_ts_us,
            socket_receive_mono_us,
            decode_complete_mono_us,
            apply_complete_mono_us,
            publish_intent_complete_mono_us,
            dispositions: report.dispositions.len(),
        };
        self.flush_resync_requests();
        self.protocol.observe_latency(&observation);
        if let Some(metrics) = &self.metrics {
            metrics.observe_latency(&observation);
        }
        self.latency.observe(observation);
    }

    fn flush_resync_requests(&mut self) {
        let Some(sender) = self.resync_sender.as_ref() else {
            return;
        };
        for request in self.protocol.drain_resync_requests() {
            if let Err(error) = sender.send(request) {
                self.protocol.record_resync_delivery_failure();
                tracing::warn!(
                    component = "resync",
                    source = "clob_market",
                    event_type = "resync_delivery_failed",
                    asset_id = %error.0.asset_id,
                    market = %error.0.market,
                    "T2.3 resync request receiver is closed"
                );
            }
        }
    }

    fn publish_connection_health(&self) {
        if let Some(sender) = &self.health_sender {
            let _ = sender.send(self.protocol.connection_health());
        }
    }

    async fn wait_for_retry(
        &mut self,
        delay: Duration,
        commands: &mut mpsc::Receiver<WsCommand>,
    ) -> Result<RetryWait, WsRunError> {
        let retry = sleep(delay);
        tokio::pin!(retry);
        loop {
            tokio::select! {
                _ = &mut retry => return Ok(RetryWait::Retry),
                command = commands.recv() => {
                    match command {
                        Some(WsCommand::ApplySubscriptionDiff(diff)) => {
                            let _ingress = self.recording.begin_ingress();
                            self.protocol.apply_subscription_diff(&diff)?;
                        }
                        Some(WsCommand::Shutdown) | None => return Ok(RetryWait::Shutdown),
                    }
                }
            }
        }
    }
}

fn first_exchange_timestamp_us(payload: &Value) -> Option<u64> {
    let event = match payload {
        Value::Array(events) => events.first()?,
        event => event,
    };
    event
        .get("timestamp")
        .and_then(Value::as_str)
        .and_then(|timestamp| timestamp.parse::<u64>().ok())
        .and_then(|milliseconds| milliseconds.checked_mul(1_000))
}
