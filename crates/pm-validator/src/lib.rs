//! Independent, read-only validation of Redis order-book views against CLOB REST.

#![forbid(unsafe_code)]

mod clients;
mod model;
mod report;
mod validator;

pub use clients::{
    asset_snapshot_key, asset_top_key, ClobBookReader, ClobBookReaderConfig, RedisReadError,
    RedisViewPayload, RedisViewReadFuture, RedisViewReader, RedisViewReaderClient,
    RestBookReadError, RestBookReadFuture, RestBookReader,
};
pub use model::{
    BookDiff, ContentComparison, HashComparison, LevelDifference, ReportKind, RoundCoverage,
    Severity, Side, SoakAssessment, SourceError, SourceKind, StateContinuity, StateTransition,
    SummaryReport, ValidationEvent, ValidationInspection, ValidationOutcome, Verdict,
    VerdictCounts, VerifiedWsHashEntry, ViewSnapshotDocument, ViewSyncState, ViewTopDocument,
    VIEW_SCHEMA_VERSION,
};
pub use report::{HistoryTracker, JsonlWriteError, JsonlWriter};
pub use validator::{
    MirrorValidator, ValidatorConfig, ValidatorConfigError, DEFAULT_EXCHANGE_FRESHNESS_MS,
    DEFAULT_PUBLICATION_FRESHNESS_MS, DEFAULT_RACE_TOLERANCE_MS,
};
