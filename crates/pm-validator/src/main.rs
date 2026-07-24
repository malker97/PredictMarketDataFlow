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
};
use tokio::time::{interval, interval_at, Instant, MissedTickBehavior};

const HELP: &str = "\
Independent Redis/CLOB order-book validator

Usage:
  pm-validator --asset TOKEN [--asset TOKEN ...] [options]

Options:
  --asset TOKEN                 Asset to validate; repeatable
  --assets A,B,C                Comma-separated assets
  --redis-url URL               Default: redis://127.0.0.1/
  --clob-url URL                Default: https://clob.polymarket.com
  --output PATH                 Append-only JSONL path (default: pm-validator.jsonl)
  --interval-ms N               Validation interval (default: 30000)
  --summary-interval-ms N       Periodic report interval (default: 60000)
  --freshness-ms N              Maximum Redis view age (default: 10000)
  --race-window-ms N            Cross-source timestamp tolerance (default: 5000)
  --redis-timeout-ms N          Per Redis connect/MGET timeout (default: 2000)
  --rest-timeout-ms N           Per REST request timeout (default: 15000)
  --once                        Run exactly one round, then emit the final report
  -h, --help                    Show this help

Environment fallbacks:
  PM_VALIDATOR_ASSETS, PM_VALIDATOR_REDIS_URL, PM_VALIDATOR_CLOB_URL,
  PM_VALIDATOR_OUTPUT, PM_VALIDATOR_INTERVAL_MS, PM_VALIDATOR_SUMMARY_INTERVAL_MS,
  PM_VALIDATOR_FRESHNESS_MS, PM_VALIDATOR_RACE_WINDOW_MS,
  PM_VALIDATOR_REDIS_TIMEOUT_MS, PM_VALIDATOR_REST_TIMEOUT_MS
";

#[derive(Debug)]
struct Cli {
    assets: Vec<String>,
    redis_url: String,
    clob_url: String,
    output: PathBuf,
    interval: Duration,
    summary_interval: Duration,
    freshness: Duration,
    race_window: Duration,
    redis_timeout: Duration,
    rest_timeout: Duration,
    once: bool,
}

enum CliCommand {
    Run(Cli),
    Help,
}

impl Cli {
    fn parse() -> Result<CliCommand, String> {
        let mut assets = env::var("PM_VALIDATOR_ASSETS")
            .ok()
            .map(|value| split_assets(&value))
            .unwrap_or_default();
        let mut redis_url =
            env::var("PM_VALIDATOR_REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1/".to_owned());
        let mut clob_url = env::var("PM_VALIDATOR_CLOB_URL")
            .unwrap_or_else(|_| "https://clob.polymarket.com".to_owned());
        let mut output = env::var("PM_VALIDATOR_OUTPUT")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("pm-validator.jsonl"));
        let mut interval_ms = env_millis("PM_VALIDATOR_INTERVAL_MS", 30_000)?;
        let mut summary_interval_ms = env_millis("PM_VALIDATOR_SUMMARY_INTERVAL_MS", 60_000)?;
        let mut freshness_ms = env_millis("PM_VALIDATOR_FRESHNESS_MS", 10_000)?;
        let mut race_window_ms = env_u64("PM_VALIDATOR_RACE_WINDOW_MS", 5_000)?;
        let mut redis_timeout_ms = env_millis("PM_VALIDATOR_REDIS_TIMEOUT_MS", 2_000)?;
        let mut rest_timeout_ms = env_millis("PM_VALIDATOR_REST_TIMEOUT_MS", 15_000)?;
        let mut once = false;

        let mut arguments = env::args().skip(1);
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
                    freshness_ms =
                        parse_millis(flag, &option_value(inline_value, &mut arguments, flag)?)?;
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
        if assets.is_empty() {
            return Err("at least one --asset or PM_VALIDATOR_ASSETS value is required".to_owned());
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

        Ok(CliCommand::Run(Self {
            assets,
            redis_url,
            clob_url,
            output,
            interval: Duration::from_millis(interval_ms),
            summary_interval: Duration::from_millis(summary_interval_ms),
            freshness: Duration::from_millis(freshness_ms),
            race_window: Duration::from_millis(race_window_ms),
            redis_timeout: Duration::from_millis(redis_timeout_ms),
            rest_timeout: Duration::from_millis(rest_timeout_ms),
            once,
        }))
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
    let cli = match Cli::parse().map_err(invalid_input)? {
        CliCommand::Run(cli) => cli,
        CliCommand::Help => {
            print!("{HELP}");
            return Ok(());
        }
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
            freshness_limit: cli.freshness,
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
                rounds_completed = rounds_completed.saturating_add(1);
                for asset_id in &cli.assets {
                    let outcome = validator.validate_asset(asset_id).await;
                    let event = history.record(rounds_completed, outcome);
                    jsonl.write_record(&event)?;
                }
                if cli.once {
                    break;
                }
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

fn env_millis(name: &str, default: u64) -> Result<u64, String> {
    let milliseconds = env_u64(name, default)?;
    if milliseconds == 0 {
        return Err(format!("{name} must be greater than zero"));
    }
    Ok(milliseconds)
}

fn env_u64(name: &str, default: u64) -> Result<u64, String> {
    match env::var(name) {
        Ok(value) => parse_u64(name, &value),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(format!("failed to read {name}: {error}")),
    }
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
