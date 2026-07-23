//! Versioned JSON Lines envelope shared by market-data recorders and replayers.

use std::error::Error;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The only recording schema version understood by this release.
///
/// Version 1 is one JSON object per physical line with `recv_ts_us`, `kind`, `payload`, and `v`
/// fields. Readers must reject an unknown version rather than guessing its semantics. Any future
/// incompatible change to the envelope or payload interpretation must use a new version number.
pub const RECORDING_SCHEMA_VERSION: u32 = 1;

/// The protocol carried by a version-1 recording line's raw JSON payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RecordingKind {
    /// A market WebSocket event object or event array.
    WsEvent,
    /// A successful REST `GET /book` response object.
    RestBook,
}

/// One versioned line in a Polymarket market-data JSONL recording.
///
/// The `payload` remains a [`serde_json::Value`] at the shared-contract layer. Consumers select
/// its concrete pm-core protocol type from [`RecordingLine::kind`]. This keeps recording lossless
/// at the JSON data-model level and prevents the recorder from rejecting newly added event fields.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordingLine {
    /// Local receive timestamp in microseconds.
    ///
    /// This records when the local process received the message. It is not an exchange timestamp
    /// and does not override the input line order during replay.
    pub recv_ts_us: u64,
    /// Selects how the raw JSON payload must be decoded.
    pub kind: RecordingKind,
    /// Original WebSocket event/frame or REST book response as JSON data.
    pub payload: Value,
    /// Recording schema version; version-1 lines contain the four fields documented here.
    pub v: u32,
}

impl RecordingLine {
    /// Creates a version-1 recording line.
    #[must_use]
    pub const fn new(recv_ts_us: u64, kind: RecordingKind, payload: Value) -> Self {
        Self {
            recv_ts_us,
            kind,
            payload,
            v: RECORDING_SCHEMA_VERSION,
        }
    }

    /// Rejects a line whose schema version is not understood by this release.
    pub const fn validate_version(&self) -> Result<(), RecordingVersionError> {
        if self.v == RECORDING_SCHEMA_VERSION {
            Ok(())
        } else {
            Err(RecordingVersionError { found: self.v })
        }
    }
}

/// An input line used a recording schema version this release cannot interpret.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordingVersionError {
    /// Unsupported version found in the input line.
    pub found: u32,
}

impl fmt::Display for RecordingVersionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "unsupported recording schema version {}; expected {}",
            self.found, RECORDING_SCHEMA_VERSION
        )
    }
}

impl Error for RecordingVersionError {}
