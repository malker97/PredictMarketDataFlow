use std::env;
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pm_marketdata::{
    run_retention, validate_retention_status_path, write_status_file, DiskWatermarks,
    RetentionConfig, RetentionMode, RECORDING_EPOCH_SCHEMA_VERSION,
};
use serde::Serialize;

const DEFAULT_MAX_AGE_SECS: u64 = 7 * 24 * 60 * 60;
const DEFAULT_MAX_MANAGED_BYTES: u64 = 50 * 1024 * 1024 * 1024;

#[derive(Debug)]
struct Cli {
    config: RetentionConfig,
    status_file: Option<PathBuf>,
}

#[derive(Serialize)]
struct FailureReport<'a> {
    schema_version: u8,
    source: &'a str,
    root: String,
    checked_at_ms: u64,
    mode: &'static str,
    retention_failures: u64,
    recording_storage_complete: bool,
    error: String,
}

fn main() -> ExitCode {
    let cli = match parse_cli(env::args_os()) {
        Ok(Some(cli)) => cli,
        Ok(None) => return ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pm-recording-retention: {error}");
            return ExitCode::FAILURE;
        }
    };
    let status_file = match cli.status_file.as_deref() {
        Some(path) => {
            match validate_retention_status_path(&cli.config.root, &cli.config.source, path) {
                Ok(path) => Some(path),
                Err(error) => {
                    eprintln!("pm-recording-retention: unsafe status target: {error}");
                    return ExitCode::FAILURE;
                }
            }
        }
        None => None,
    };
    match run_retention(&cli.config) {
        Ok(report) => {
            let json = serde_json::to_string(&report).expect("retention report is serializable");
            println!("{json}");
            if let Some(path) = status_file.as_deref() {
                if let Err(error) = write_status_file(path, &report) {
                    eprintln!("pm-recording-retention: failed to write status: {error}");
                    return ExitCode::FAILURE;
                }
            }
            if report.hard_threshold_breached
                || (cli.config.mode == RetentionMode::Apply
                    && report.disk_pressure_triggered
                    && !report.disk_pressure_target_reached)
            {
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(error) => {
            let failure = FailureReport {
                schema_version: RECORDING_EPOCH_SCHEMA_VERSION,
                source: &cli.config.source,
                root: cli.config.root.display().to_string(),
                checked_at_ms: unix_time_ms(),
                mode: match cli.config.mode {
                    RetentionMode::DryRun => "dry_run",
                    RetentionMode::Apply => "apply",
                },
                retention_failures: 1,
                recording_storage_complete: false,
                error: error.to_string(),
            };
            let json = serde_json::to_string(&failure).expect("failure report is serializable");
            eprintln!("{json}");
            if let Some(path) = status_file.as_deref() {
                if let Err(status_error) =
                    write_atomic_status(path, json.as_bytes(), &cli.config.root, &cli.config.source)
                {
                    eprintln!(
                        "pm-recording-retention: failed to write failure status: {status_error}"
                    );
                }
            }
            ExitCode::FAILURE
        }
    }
}

fn parse_cli(args: impl IntoIterator<Item = OsString>) -> Result<Option<Cli>, String> {
    let mut args = args.into_iter();
    let _program = args.next();
    let mut root = None;
    let mut source = None;
    let mut max_age_secs = DEFAULT_MAX_AGE_SECS;
    let mut max_managed_bytes = DEFAULT_MAX_MANAGED_BYTES;
    let mut min_closed_age_secs = 0;
    let mut watermarks = DiskWatermarks::default();
    let mut mode = RetentionMode::DryRun;
    let mut mode_was_explicit = false;
    let mut status_file = None;
    while let Some(argument) = args.next() {
        let argument = argument
            .into_string()
            .map_err(|_| "arguments must be valid UTF-8".to_owned())?;
        match argument.as_str() {
            "--help" | "-h" => {
                print_help();
                return Ok(None);
            }
            "--root" => root = Some(path_value(&mut args, "--root")?),
            "--source" => source = Some(string_value(&mut args, "--source")?),
            "--max-age-secs" => max_age_secs = number_value(&mut args, "--max-age-secs")?,
            "--min-closed-age-secs" => {
                min_closed_age_secs = number_value(&mut args, "--min-closed-age-secs")?
            }
            "--max-managed-bytes" | "--max-bytes" => {
                max_managed_bytes = number_value(&mut args, &argument)?
            }
            "--low-percent" => watermarks.low_percent = percent_value(&mut args, "--low-percent")?,
            "--high-percent" => {
                watermarks.high_percent = percent_value(&mut args, "--high-percent")?
            }
            "--hard-percent" => {
                watermarks.hard_percent = percent_value(&mut args, "--hard-percent")?
            }
            "--status-file" => status_file = Some(path_value(&mut args, "--status-file")?),
            "--dry-run" => {
                if mode_was_explicit {
                    return Err("retention mode may be specified only once".to_owned());
                }
                mode = RetentionMode::DryRun;
                mode_was_explicit = true;
            }
            "--apply" => {
                if mode_was_explicit {
                    return Err("retention mode may be specified only once".to_owned());
                }
                mode = RetentionMode::Apply;
                mode_was_explicit = true;
            }
            _ => return Err(format!("unknown argument {argument:?}; use --help")),
        }
    }
    let root = root.ok_or_else(|| "--root is required".to_owned())?;
    let source = source.ok_or_else(|| "--source is required".to_owned())?;
    Ok(Some(Cli {
        config: RetentionConfig {
            root,
            source,
            max_age: Duration::from_secs(max_age_secs),
            max_bytes: max_managed_bytes,
            min_closed_age: Duration::from_secs(min_closed_age_secs),
            watermarks,
            mode,
        },
        status_file,
    }))
}

fn string_value(args: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))?
        .into_string()
        .map_err(|_| format!("{flag} value must be valid UTF-8"))
}

fn path_value(args: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<PathBuf, String> {
    args.next()
        .map(PathBuf::from)
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn number_value(args: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<u64, String> {
    string_value(args, flag)?
        .parse::<u64>()
        .map_err(|error| format!("{flag} must be an unsigned integer: {error}"))
}

fn percent_value(args: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<u8, String> {
    let value = number_value(args, flag)?;
    u8::try_from(value).map_err(|_| format!("{flag} must be between 0 and 255"))
}

fn write_atomic_status(path: &Path, bytes: &[u8], root: &Path, source: &str) -> Result<(), String> {
    let path =
        validate_retention_status_path(root, source, path).map_err(|error| error.to_string())?;
    let parent = path
        .parent()
        .ok_or_else(|| "status path must have a parent".to_owned())?;
    let temporary = parent.join(format!(
        ".{}.tmp-{}-{}",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("retention-status"),
        std::process::id(),
        unix_time_ms()
    ));
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(|error| error.to_string())?;
    file.write_all(bytes)
        .and_then(|()| file.write_all(b"\n"))
        .and_then(|()| file.sync_all())
        .map_err(|error| error.to_string())?;
    fs::rename(&temporary, &path).map_err(|error| error.to_string())?;
    File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| error.to_string())
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn print_help() {
    println!(
        "pm-recording-retention --root PATH --source SOURCE [OPTIONS]\n\
         \nDefaults to an audit-only dry run. Managed epochs are bounded by both age and bytes;\n\
         root-level legacy recordings are reported but never adopted or deleted.\n\
         High filesystem usage also deletes oldest eligible closed epochs until low is reached.\n\
         \nOptions:\n\
           --max-age-secs N          default: {DEFAULT_MAX_AGE_SECS}\n\
           --max-managed-bytes N     default: {DEFAULT_MAX_MANAGED_BYTES}\n\
           --min-closed-age-secs N   protect recent closed epochs from all new decisions (default: 0)\n\
           --low-percent N           default: 70\n\
           --high-percent N          default: 75\n\
           --hard-percent N          default: 90\n\
           --status-file PATH        atomically replace machine-readable status\n\
           --dry-run                 report decisions without deletion (default)\n\
           --apply                   delete only a validated closed epoch prefix"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_to_dry_run_and_configurable_limits() {
        let cli = parse_cli([
            OsString::from("pm-recording-retention"),
            OsString::from("--root"),
            OsString::from("/var/lib/evidence"),
            OsString::from("--source"),
            OsString::from("crypto-hourly"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cli.config.mode, RetentionMode::DryRun);
        assert_eq!(cli.config.max_age, Duration::from_secs(604_800));
        assert_eq!(cli.config.max_bytes, 53_687_091_200);
        assert_eq!(cli.config.min_closed_age, Duration::ZERO);
    }

    #[test]
    fn apply_and_alias_are_explicit() {
        let cli = parse_cli([
            OsString::from("pm-recording-retention"),
            OsString::from("--root"),
            OsString::from("/var/lib/evidence"),
            OsString::from("--source"),
            OsString::from("crypto-hourly"),
            OsString::from("--max-bytes"),
            OsString::from("100"),
            OsString::from("--min-closed-age-secs"),
            OsString::from("86400"),
            OsString::from("--apply"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(cli.config.mode, RetentionMode::Apply);
        assert_eq!(cli.config.max_bytes, 100);
        assert_eq!(cli.config.min_closed_age, Duration::from_secs(86_400));
    }
}
