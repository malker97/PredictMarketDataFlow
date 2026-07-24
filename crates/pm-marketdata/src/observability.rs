//! Process-wide tracing setup and stable structured-field conventions.

use std::env;
use std::error::Error;
use std::fmt;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::registry::LookupSpan;

/// Environment variable selecting `compact` or `json` tracing output.
pub const LOG_FORMAT_ENV: &str = "PM_MARKETDATA_LOG_FORMAT";

/// Field contract used by `pm-marketdata` structured events.
///
/// `component` identifies the subsystem, `source` identifies the external or logical data source,
/// `event_type` is a stable machine-readable event name, and `asset_id` is present only for
/// asset-scoped events. Human-readable messages remain descriptions, not parsing contracts.
pub const TRACING_FIELD_CONVENTIONS: [&str; 4] = ["asset_id", "source", "component", "event_type"];

/// Supported tracing output encodings.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum LogFormat {
    /// Human-readable single-line output.
    #[default]
    Compact,
    /// Newline-delimited JSON output.
    Json,
}

impl LogFormat {
    /// Reads [`LOG_FORMAT_ENV`], defaulting unknown or missing values to compact output.
    #[must_use]
    pub fn from_env() -> Self {
        match env::var(LOG_FORMAT_ENV) {
            Ok(value) if value.eq_ignore_ascii_case("json") => Self::Json,
            Ok(value) if value.eq_ignore_ascii_case("compact") => Self::Compact,
            Ok(_) | Err(_) => Self::Compact,
        }
    }
}

/// Installs the process-global tracing subscriber.
///
/// Calling this more than once returns the subscriber's normal initialization error.
pub fn init_tracing(format: LogFormat) -> Result<(), Box<dyn Error + Send + Sync + 'static>> {
    match format {
        LogFormat::Compact => tracing_subscriber::fmt().compact().try_init(),
        LogFormat::Json => tracing_subscriber::fmt()
            .event_format(JsonEventFormatter)
            .try_init(),
    }
}

/// Installs tracing using [`LOG_FORMAT_ENV`].
pub fn init_tracing_from_env() -> Result<(), Box<dyn Error + Send + Sync + 'static>> {
    init_tracing(LogFormat::from_env())
}

#[derive(Clone, Copy, Debug)]
struct JsonEventFormatter;

impl<S, N> FormatEvent<S, N> for JsonEventFormatter
where
    S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    N: for<'writer> FormatFields<'writer> + 'static,
{
    fn format_event(
        &self,
        _context: &FmtContext<'_, S, N>,
        mut writer: Writer<'_>,
        event: &Event<'_>,
    ) -> fmt::Result {
        let metadata = event.metadata();
        let mut fields = JsonFieldVisitor::default();
        event.record(&mut fields);
        let timestamp_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX);
        fields.values.insert(
            "timestamp_ms".to_owned(),
            Value::Number(timestamp_ms.into()),
        );
        fields.values.insert(
            "level".to_owned(),
            Value::String(metadata.level().to_string()),
        );
        fields.values.insert(
            "target".to_owned(),
            Value::String(metadata.target().to_owned()),
        );
        let encoded =
            serde_json::to_string(&Value::Object(fields.values)).map_err(|_| fmt::Error)?;
        writeln!(writer, "{encoded}")
    }
}

#[derive(Default)]
struct JsonFieldVisitor {
    values: Map<String, Value>,
}

impl Visit for JsonFieldVisitor {
    fn record_f64(&mut self, field: &Field, value: f64) {
        self.values.insert(
            field.name().to_owned(),
            serde_json::Number::from_f64(value)
                .map(Value::Number)
                .unwrap_or(Value::Null),
        );
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.values
            .insert(field.name().to_owned(), Value::Number(value.into()));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.values
            .insert(field.name().to_owned(), Value::Number(value.into()));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.values
            .insert(field.name().to_owned(), Value::Bool(value));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.values
            .insert(field.name().to_owned(), Value::String(value.to_owned()));
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.values
            .insert(field.name().to_owned(), Value::String(format!("{value:?}")));
    }
}
