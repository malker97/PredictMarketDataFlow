use std::collections::BTreeSet;
use std::env;
use std::error::Error;
use std::fs::OpenOptions;
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_validator::{
    ClobBookReader, ClobBookReaderConfig, HistoryTracker, JsonlWriter, MirrorValidator,
    RedisViewReaderClient, ReportKind, SummaryReport, ValidatorConfig,
    DEFAULT_EXCHANGE_FRESHNESS_MS, DEFAULT_PUBLICATION_FRESHNESS_MS, VIEW_SCHEMA_VERSION,
};
use redis::AsyncCommands;
use serde::Deserialize;
use tokio::time::timeout;
use tokio::time::{interval, interval_at, Instant, MissedTickBehavior};

const HELP: &str = "\
Independent Redis/CLOB order-book validator

Usage:
  pm-validator --asset TOKEN [--asset TOKEN ...] [options]

Options:
  --asset TOKEN                 Asset to validate; repeatable
  --assets A,B,C                Comma-separated assets
  --catalog-source SOURCE       Load and refresh assets from pm:v2:catalog:SOURCE
  --redis-url URL               Default: redis://127.0.0.1/
  --clob-url URL                Default: https://clob.polymarket.com
  --output PATH                 Append-only JSONL path (default: pm-validator.jsonl)
  --interval-ms N               Validation interval (default: 30000)
  --summary-interval-ms N       Periodic report interval (default: 60000)
  --exchange-freshness-ms N     Maximum exchange timestamp age (default: 10000)
  --publication-freshness-ms N  Maximum top/snapshot publish age (default: 150000)
  --freshness-ms N              Deprecated compatibility alias; sets both dimensions
  --race-window-ms N            Cross-source timestamp tolerance (default: 5000)
  --redis-timeout-ms N          Per Redis connect/MGET timeout (default: 2000)
  --rest-timeout-ms N           Per REST request timeout (default: 15000)
  --once                        Run exactly one round, then emit the final report
  -h, --help                    Show this help

Environment fallbacks:
  PM_VALIDATOR_ASSETS, PM_VALIDATOR_CATALOG_SOURCE, PM_VALIDATOR_REDIS_URL, PM_VALIDATOR_CLOB_URL,
  PM_VALIDATOR_OUTPUT, PM_VALIDATOR_INTERVAL_MS, PM_VALIDATOR_SUMMARY_INTERVAL_MS,
  PM_VALIDATOR_EXCHANGE_FRESHNESS_MS, PM_VALIDATOR_PUBLICATION_FRESHNESS_MS,
  PM_VALIDATOR_FRESHNESS_MS (deprecated compatibility fallback),
  PM_VALIDATOR_RACE_WINDOW_MS,
  PM_VALIDATOR_REDIS_TIMEOUT_MS, PM_VALIDATOR_REST_TIMEOUT_MS
";

#[derive(Debug)]
struct Cli {
    assets: Vec<String>,
    catalog_source: Option<String>,
    redis_url: String,
    clob_url: String,
    output: PathBuf,
    interval: Duration,
    summary_interval: Duration,
    exchange_freshness: Duration,
    publication_freshness: Duration,
    race_window: Duration,
    redis_timeout: Duration,
    rest_timeout: Duration,
    once: bool,
    legacy_freshness_used: bool,
}

enum CliCommand {
    Run(Box<Cli>),
    Help,
}

#[derive(Deserialize)]
struct CatalogDocument {
    schema_version: u8,
    source: String,
    published_at_ms: u64,
    markets: Vec<CatalogMarket>,
}

#[derive(Deserialize)]
struct CatalogMarket {
    outcomes: [CatalogOutcome; 2],
}

#[derive(Deserialize)]
struct CatalogOutcome {
    asset_id: String,
}

struct CatalogAssetReader {
    source: String,
    connection: redis::aio::MultiplexedConnection,
    operation_timeout: Duration,
    publication_freshness_ms: u64,
}

impl CatalogAssetReader {
    async fn connect(
        redis_url: &str,
        source: &str,
        operation_timeout: Duration,
        publication_freshness: Duration,
    ) -> Result<Self, Box<dyn Error>> {
        let client = redis::Client::open(redis_url)?;
        let connection = timeout(operation_timeout, client.get_multiplexed_async_connection())
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "catalog Redis connect timed out")
            })??;
        Ok(Self {
            source: source.to_owned(),
            connection,
            operation_timeout,
            publication_freshness_ms: u64::try_from(publication_freshness.as_millis())
                .unwrap_or(u64::MAX),
        })
    }

    async fn read_assets(&mut self) -> Result<Vec<String>, Box<dyn Error>> {
        let key = format!("pm:v2:catalog:{}", self.source);
        let json = timeout(
            self.operation_timeout,
            self.connection.get::<_, Option<String>>(&key),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "catalog Redis GET timed out"))??
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, format!("{key} is absent")))?;
        decode_catalog_assets(
            &self.source,
            self.publication_freshness_ms,
            unix_timestamp_ms(),
            &json,
        )
    }
}

fn decode_catalog_assets(
    source: &str,
    publication_freshness_ms: u64,
    checked_at_ms: u64,
    json: &str,
) -> Result<Vec<String>, Box<dyn Error>> {
    let catalog: CatalogDocument = serde_json::from_str(json)?;
    if catalog.schema_version != VIEW_SCHEMA_VERSION || catalog.source != source {
        return Err(format!(
            "catalog identity mismatch: schema={} source={}",
            catalog.schema_version, catalog.source
        )
        .into());
    }
    let age = checked_at_ms.saturating_sub(catalog.published_at_ms);
    if catalog.published_at_ms > checked_at_ms || age > publication_freshness_ms {
        return Err(format!("catalog publication timestamp is unusable; age={age} ms").into());
    }
    let assets = catalog
        .markets
        .into_iter()
        .flat_map(|market| market.outcomes.into_iter())
        .map(|outcome| outcome.asset_id)
        .filter(|asset| !asset.is_empty())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    if assets.is_empty() {
        return Err("catalog contained no assets".into());
    }
    Ok(assets)
}

impl Cli {
    fn parse() -> Result<CliCommand, String> {
        Self::parse_from(env::args().skip(1), |name| env::var(name))
    }

    fn parse_from<I, F>(arguments: I, mut read_env: F) -> Result<CliCommand, String>
    where
        I: IntoIterator<Item = String>,
        F: FnMut(&str) -> Result<String, env::VarError>,
    {
        let mut assets = env_optional(&mut read_env, "PM_VALIDATOR_ASSETS")?
            .map(|value| split_assets(&value))
            .unwrap_or_default();
        let mut catalog_source = env_optional(&mut read_env, "PM_VALIDATOR_CATALOG_SOURCE")?
            .filter(|value| !value.trim().is_empty());
        let mut redis_url = env_optional(&mut read_env, "PM_VALIDATOR_REDIS_URL")?
            .unwrap_or_else(|| "redis://127.0.0.1/".to_owned());
        let mut clob_url = env_optional(&mut read_env, "PM_VALIDATOR_CLOB_URL")?
            .unwrap_or_else(|| "https://clob.polymarket.com".to_owned());
        let mut output = env_optional(&mut read_env, "PM_VALIDATOR_OUTPUT")?
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("pm-validator.jsonl"));
        let mut interval_ms = env_millis(&mut read_env, "PM_VALIDATOR_INTERVAL_MS", 30_000)?;
        let mut summary_interval_ms =
            env_millis(&mut read_env, "PM_VALIDATOR_SUMMARY_INTERVAL_MS", 60_000)?;
        let legacy_freshness_env = env_optional_millis(&mut read_env, "PM_VALIDATOR_FRESHNESS_MS")?;
        let exchange_freshness_env =
            env_optional_millis(&mut read_env, "PM_VALIDATOR_EXCHANGE_FRESHNESS_MS")?;
        let publication_freshness_env =
            env_optional_millis(&mut read_env, "PM_VALIDATOR_PUBLICATION_FRESHNESS_MS")?;
        let mut race_window_ms = env_u64(
            &mut read_env,
            "PM_VALIDATOR_RACE_WINDOW_MS",
            pm_validator::DEFAULT_RACE_TOLERANCE_MS,
        )?;
        let mut redis_timeout_ms =
            env_millis(&mut read_env, "PM_VALIDATOR_REDIS_TIMEOUT_MS", 2_000)?;
        let mut rest_timeout_ms =
            env_millis(&mut read_env, "PM_VALIDATOR_REST_TIMEOUT_MS", 15_000)?;
        let mut legacy_freshness_cli = None;
        let mut exchange_freshness_cli = None;
        let mut publication_freshness_cli = None;
        let mut once = false;

        let mut arguments = arguments.into_iter();
        while let Some(argument) = arguments.next() {
            let (flag, inline_value) = argument
                .split_once('=')
                .map_or((argument.as_str(), None), |(flag, value)| {
                    (flag, Some(value))
                });
            match flag {
                "-h" | "--help" => return Ok(CliCommand::Help),
                "--once" if inline_value.is_none() => once = true,
                "--asset" => {
                    let value = option_value(inline_value, &mut arguments, flag)?;
                    add_asset(&mut assets, &value)?;
                }
                "--assets" => {
                    let value = option_value(inline_value, &mut arguments, flag)?;
                    for asset in split_assets(&value) {
                        add_asset(&mut assets, &asset)?;
                    }
                }
                "--catalog-source" => {
                    catalog_source = Some(option_value(inline_value, &mut arguments, flag)?);
                }
                "--redis-url" => {
                    redis_url = option_value(inline_value, &mut arguments, flag)?;
                }
                "--clob-url" => {
                    clob_url = option_value(inline_value, &mut arguments, flag)?;
                }
                "--output" => {
                    output = PathBuf::from(option_value(inline_value, &mut arguments, flag)?);
                }
                "--interval-ms" => {
                    interval_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--summary-interval-ms" => {
                    summary_interval_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--freshness-ms" => {
                    legacy_freshness_cli = Some(parse_millis(
                        flag,
                        &option_value(inline_value, &mut arguments, flag)?,
                    )?);
                }
                "--exchange-freshness-ms" => {
                    exchange_freshness_cli = Some(parse_millis(
                        flag,
                        &option_value(inline_value, &mut arguments, flag)?,
                    )?);
                }
                "--publication-freshness-ms" => {
                    publication_freshness_cli = Some(parse_millis(
                        flag,
                        &option_value(inline_value, &mut arguments, flag)?,
                    )?);
                }
                "--race-window-ms" => {
                    race_window_ms =
                        parse_u64(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--redis-timeout-ms" => {
                    redis_timeout_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                "--rest-timeout-ms" => {
                    rest_timeout_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
                }
                _ => return Err(format!("unknown option: {argument}")),
            }
        }

        let assets = assets
            .into_iter()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        if assets.is_empty() && catalog_source.is_none() {
            return Err(
                "at least one asset or a PM_VALIDATOR_CATALOG_SOURCE is required".to_owned(),
            );
        }
        if !assets.is_empty() && catalog_source.is_some() {
            return Err("static assets and catalog source are mutually exclusive".to_owned());
        }
        if catalog_source.as_ref().is_some_and(|source| {
            source.is_empty()
                || !source
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        }) {
            return Err("catalog source contains invalid Redis key characters".to_owned());
        }
        if redis_url.trim().is_empty() {
            return Err("--redis-url must not be empty".to_owned());
        }
        if clob_url.trim().is_empty() {
            return Err("--clob-url must not be empty".to_owned());
        }
        if output.as_os_str().is_empty() {
            return Err("--output must not be empty".to_owned());
        }
        let (exchange_freshness_ms, exchange_used_legacy) = resolve_freshness_dimension(
            exchange_freshness_cli,
            legacy_freshness_cli,
            exchange_freshness_env,
            legacy_freshness_env,
            DEFAULT_EXCHANGE_FRESHNESS_MS,
        );
        let (publication_freshness_ms, publication_used_legacy) = resolve_freshness_dimension(
            publication_freshness_cli,
            legacy_freshness_cli,
            publication_freshness_env,
            legacy_freshness_env,
            DEFAULT_PUBLICATION_FRESHNESS_MS,
        );

        Ok(CliCommand::Run(Box::new(Self {
            assets,
            catalog_source,
            redis_url,
            clob_url,
            output,
            interval: Duration::from_millis(interval_ms),
            summary_interval: Duration::from_millis(summary_interval_ms),
            exchange_freshness: Duration::from_millis(exchange_freshness_ms),
            publication_freshness: Duration::from_millis(publication_freshness_ms),
            race_window: Duration::from_millis(race_window_ms),
            redis_timeout: Duration::from_millis(redis_timeout_ms),
            rest_timeout: Duration::from_millis(rest_timeout_ms),
            once,
            legacy_freshness_used: exchange_used_legacy || publication_used_legacy,
        })))
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pm-validator: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    let mut cli = match Cli::parse().map_err(invalid_input)? {
        CliCommand::Run(cli) => cli,
        CliCommand::Help => {
            print!("{HELP}");
            return Ok(());
        }
    };
    if cli.legacy_freshness_used {
        eprintln!(
            "pm-validator: --freshness-ms/PM_VALIDATOR_FRESHNESS_MS is deprecated; migrate to the exchange/publication-specific settings"
        );
    }
    let mut catalog_reader = match cli.catalog_source.as_deref() {
        Some(source) => {
            let mut reader = CatalogAssetReader::connect(
                &cli.redis_url,
                source,
                cli.redis_timeout,
                cli.publication_freshness,
            )
            .await?;
            match reader.read_assets().await {
                Ok(assets) => cli.assets = assets,
                Err(error) => {
                    eprintln!(
                        "pm-validator: initial catalog read failed; first round will remain fail-closed until refresh succeeds: {error}"
                    );
                }
            }
            Some(reader)
        }
        None => None,
    };
    let redis = RedisViewReaderClient::new(&cli.redis_url, cli.redis_timeout)?;
    let rest = ClobBookReader::new(ClobBookReaderConfig {
        base_url: cli.clob_url,
        request_timeout: cli.rest_timeout,
        user_agent: "pm-validator/0.1".to_owned(),
    })?;
    let validator = MirrorValidator::new(
        redis,
        rest,
        ValidatorConfig {
            exchange_freshness_limit: cli.exchange_freshness,
            publication_freshness_limit: cli.publication_freshness,
            race_tolerance: cli.race_window,
        },
    )?;
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&cli.output)?;
    let mut jsonl = JsonlWriter::new(BufWriter::new(file));
    let started_at_ms = unix_timestamp_ms();
    let run_id = format!("{started_at_ms}-{}", std::process::id());
    let mut history = HistoryTracker::new(run_id, started_at_ms);
    let mut rounds_completed = 0_u64;

    let mut validation_tick = interval(cli.interval);
    validation_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut summary_tick = interval_at(Instant::now() + cli.summary_interval, cli.summary_interval);
    summary_tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            result = &mut shutdown => {
                result?;
                break;
            }
            _ = validation_tick.tick() => {
                let mut catalog_refresh_succeeded = catalog_reader.is_none();
                if let Some(reader) = catalog_reader.as_mut() {
                    match reader.read_assets().await {
                        Ok(assets) => {
                            cli.assets = assets;
                            catalog_refresh_succeeded = true;
                        }
                        Err(error) => {
                            eprintln!("pm-validator: catalog refresh failed; retaining last valid asset set: {error}");
                        }
                    }
                }
                let round = rounds_completed.saturating_add(1);
                let expected_assets = cli.assets.clone();
                history.begin_round(
                    round,
                    unix_timestamp_ms(),
                    expected_assets.clone(),
                    catalog_refresh_succeeded,
                );
                for asset_id in &expected_assets {
                    let outcome = validator.validate_asset(asset_id).await;
                    let event = history.record(round, outcome);
                    jsonl.write_record(&event)?;
                }
                let _ = history.complete_round(round, unix_timestamp_ms());
                rounds_completed = round;
                if cli.once {
                    break;
                }
                let report = history.summary(
                    unix_timestamp_ms(),
                    rounds_completed,
                    ReportKind::Periodic,
                );
                jsonl.write_record(&report)?;
                write_summary_stdout(&report)?;
            }
            _ = summary_tick.tick() => {
                let report = history.summary(
                    unix_timestamp_ms(),
                    rounds_completed,
                    ReportKind::Periodic,
                );
                jsonl.write_record(&report)?;
                write_summary_stdout(&report)?;
            }
        }
    }

    let final_report = history.summary(unix_timestamp_ms(), rounds_completed, ReportKind::Final);
    jsonl.write_record(&final_report)?;
    write_summary_stdout(&final_report)?;
    Ok(())
}

fn option_value<I>(
    inline_value: Option<&str>,
    arguments: &mut I,
    flag: &str,
) -> Result<String, String>
where
    I: Iterator<Item = String>,
{
    inline_value
        .map(str::to_owned)
        .or_else(|| arguments.next())
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn add_asset(assets: &mut Vec<String>, value: &str) -> Result<(), String> {
    let asset = value.trim();
    if asset.is_empty() {
        return Err("asset ID must not be empty".to_owned());
    }
    assets.push(asset.to_owned());
    Ok(())
}

fn split_assets(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|asset| !asset.is_empty())
        .map(str::to_owned)
        .collect()
}

fn resolve_freshness_dimension(
    specific_cli: Option<u64>,
    legacy_cli: Option<u64>,
    specific_env: Option<u64>,
    legacy_env: Option<u64>,
    default: u64,
) -> (u64, bool) {
    if let Some(value) = specific_cli {
        (value, false)
    } else if let Some(value) = legacy_cli {
        (value, true)
    } else if let Some(value) = specific_env {
        (value, false)
    } else if let Some(value) = legacy_env {
        (value, true)
    } else {
        (default, false)
    }
}

fn env_optional<F>(read_env: &mut F, name: &str) -> Result<Option<String>, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    match read_env(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(error) => Err(format!("failed to read {name}: {error}")),
    }
}

fn env_optional_millis<F>(read_env: &mut F, name: &str) -> Result<Option<u64>, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    env_optional(read_env, name)?
        .map(|value| parse_millis(name, &value))
        .transpose()
}

fn env_millis<F>(read_env: &mut F, name: &str, default: u64) -> Result<u64, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    let milliseconds = env_u64(read_env, name, default)?;
    if milliseconds == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(milliseconds)
}

fn env_u64<F>(read_env: &mut F, name: &str, default: u64) -> Result<u64, String>
where
    F: FnMut(&str) -> Result<String, env::VarError>,
{
    env_optional(read_env, name)?.map_or(Ok(default), |value| parse_u64(name, &value))
}

fn parse_millis(name: &str, value: &str) -> Result<u64, String> {
    let milliseconds = parse_u64(name, value)?;
    if milliseconds == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(milliseconds)
}

fn parse_u64(name: &str, value: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|error| format!("{name} must be an integer: {error}"))
}

fn invalid_input(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn unix_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .unwrap_or_default()
}

fn write_summary_stdout(report: &SummaryReport) -> Result<(), Box<dyn Error>> {
    let json = serde_json::to_string(report)?;
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{json}")?;
    stdout.flush()?;
    Ok(())
}

#[cfg(unix)]
async fn shutdown_signal() -> io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn parse_cli(arguments: &[&str], environment: &[(&str, &str)]) -> Result<Cli, String> {
        let environment = environment.iter().copied().collect::<BTreeMap<_, _>>();
        match Cli::parse_from(arguments.iter().map(|value| (*value).to_owned()), |name| {
            environment
                .get(name)
                .map(|value| (*value).to_owned())
                .ok_or(env::VarError::NotPresent)
        })? {
            CliCommand::Run(cli) => Ok(*cli),
            CliCommand::Help => Err("unexpected help command".to_owned()),
        }
    }

    #[test]
    fn split_freshness_defaults_match_validator_contract() {
        let cli = parse_cli(&["--asset", "asset-1"], &[]).unwrap();

        assert_eq!(
            cli.exchange_freshness,
            Duration::from_millis(DEFAULT_EXCHANGE_FRESHNESS_MS)
        );
        assert_eq!(
            cli.publication_freshness,
            Duration::from_millis(DEFAULT_PUBLICATION_FRESHNESS_MS)
        );
        assert!(!cli.legacy_freshness_used);
    }

    #[test]
    fn specific_environment_values_override_legacy_per_dimension() {
        let legacy = parse_cli(
            &["--asset", "asset-1"],
            &[("PM_VALIDATOR_FRESHNESS_MS", "8000")],
        )
        .unwrap();
        assert_eq!(legacy.exchange_freshness, Duration::from_millis(8_000));
        assert_eq!(legacy.publication_freshness, Duration::from_millis(8_000));
        assert!(legacy.legacy_freshness_used);

        let split = parse_cli(
            &["--asset", "asset-1"],
            &[
                ("PM_VALIDATOR_FRESHNESS_MS", "8000"),
                ("PM_VALIDATOR_EXCHANGE_FRESHNESS_MS", "9000"),
                ("PM_VALIDATOR_PUBLICATION_FRESHNESS_MS", "140000"),
            ],
        )
        .unwrap();
        assert_eq!(split.exchange_freshness, Duration::from_millis(9_000));
        assert_eq!(split.publication_freshness, Duration::from_millis(140_000));
        assert!(!split.legacy_freshness_used);
    }

    #[test]
    fn specific_cli_overrides_legacy_cli_regardless_of_argument_order() {
        let environment = [
            ("PM_VALIDATOR_EXCHANGE_FRESHNESS_MS", "9000"),
            ("PM_VALIDATOR_PUBLICATION_FRESHNESS_MS", "140000"),
        ];
        let forward = parse_cli(
            &[
                "--asset",
                "asset-1",
                "--freshness-ms",
                "7000",
                "--exchange-freshness-ms",
                "6000",
            ],
            &environment,
        )
        .unwrap();
        let reverse = parse_cli(
            &[
                "--asset",
                "asset-1",
                "--exchange-freshness-ms",
                "6000",
                "--freshness-ms",
                "7000",
            ],
            &environment,
        )
        .unwrap();

        for cli in [forward, reverse] {
            assert_eq!(cli.exchange_freshness, Duration::from_millis(6_000));
            assert_eq!(cli.publication_freshness, Duration::from_millis(7_000));
            assert!(cli.legacy_freshness_used);
        }
    }

    #[test]
    fn every_freshness_cli_rejects_zero() {
        for flag in [
            "--exchange-freshness-ms",
            "--publication-freshness-ms",
            "--freshness-ms",
        ] {
            let error = parse_cli(&["--asset", "asset-1", flag, "0"], &[]).unwrap_err();
            assert!(error.contains("must be greater than zero"), "{error}");
        }
    }

    #[test]
    fn catalog_source_is_authoritative_and_static_assets_are_mutually_exclusive() {
        let cli = parse_cli(&[], &[("PM_VALIDATOR_CATALOG_SOURCE", "crypto-hourly")]).unwrap();
        assert!(cli.assets.is_empty());
        assert_eq!(cli.catalog_source.as_deref(), Some("crypto-hourly"));

        let error = parse_cli(
            &["--asset", "asset-1"],
            &[("PM_VALIDATOR_CATALOG_SOURCE", "crypto-hourly")],
        )
        .unwrap_err();
        assert!(error.contains("mutually exclusive"));
    }

    #[test]
    fn catalog_decode_is_sorted_deduplicated_and_fail_closed() {
        let json = serde_json::json!({
            "schema_version": VIEW_SCHEMA_VERSION,
            "source": "crypto-hourly",
            "published_at_ms": 9_950,
            "markets": [
                {"outcomes": [{"asset_id": "2"}, {"asset_id": "1"}]},
                {"outcomes": [{"asset_id": "3"}, {"asset_id": "2"}]}
            ]
        })
        .to_string();
        assert_eq!(
            decode_catalog_assets("crypto-hourly", 100, 10_000, &json).unwrap(),
            vec!["1", "2", "3"]
        );
        let mut old_schema: serde_json::Value = serde_json::from_str(&json).unwrap();
        old_schema["schema_version"] = serde_json::json!(1);
        assert!(
            decode_catalog_assets("crypto-hourly", 100, 10_000, &old_schema.to_string()).is_err()
        );
        assert!(decode_catalog_assets("daily-temperature", 100, 10_000, &json).is_err());
        assert!(decode_catalog_assets("crypto-hourly", 49, 10_000, &json).is_err());
        assert!(decode_catalog_assets("crypto-hourly", 100, 9_000, &json).is_err());
    }
}
