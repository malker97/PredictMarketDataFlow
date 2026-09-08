use std::env;
use std::error::Error;
use std::ffi::OsString;
use std::fmt;
use std::io;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use pm_marketdata::{
    discover_markets, init_tracing, new_evidence_run_id, parse_gamma_page,
    run_periodic_metrics_summary, AsyncJsonlRecorder, BackoffPolicy, BookSet, ClobRestClient,
    ConnectionHealth, DaemonConfig, DiscoveryHealth, DiscoveryRunner, DiscoveryUpdate, GammaClient,
    MarketSource, MarketWsClient, MetricsRegistry, NoopLatencyObserver, NoopRecordingHook,
    RecordingEpoch, RecordingWriterReport, RedisEnqueueResult, RedisMaterializedViewClient,
    RedisPublisher, RedisPublisherHandle, RedisPublisherReport, ReferenceJournalHandle,
    RestAuditRecoveryChannels, RestAuditReport, RestAuditWorker, RestRequestPacer, ResyncRunReport,
    ResyncWorker, RunnerError, RuntimeHealthSnapshot, TargetRefreshReport, TargetRefreshWorker,
    TungsteniteTransport, WsCommand, WsRunError, WsTargetSnapshotClient,
};
use tokio::sync::{mpsc, watch};
use tokio::task::{JoinError, JoinHandle};
use tokio::time::{interval, MissedTickBehavior};

type BoxError = Box<dyn Error + Send + Sync + 'static>;

#[derive(Debug)]
struct MainError(String);

impl fmt::Display for MainError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for MainError {}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Cli {
    config_path: Option<PathBuf>,
    check_config: bool,
    offline: bool,
    help: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StopReason {
    Signal(&'static str),
    SignalRegistrationFailed,
    DiscoveryEnded,
    WebSocketEnded,
    ResyncEnded,
    TargetRefreshEnded,
    RestAuditEnded,
    PublisherEnded,
}

#[tokio::main]
async fn main() -> ExitCode {
    match try_main().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("pm-marketdata: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn try_main() -> Result<(), BoxError> {
    let cli = parse_cli(env::args_os())?;
    if cli.help {
        print_help();
        return Ok(());
    }
    let config = DaemonConfig::load(cli.config_path.as_deref())?;
    init_tracing(config.log_format)?;
    let effective_config = serde_json::to_string(&config.redacted_json())?;
    tracing::info!(
        component = "daemon",
        source = config.source.as_str(),
        event_type = "effective_config",
        config = %effective_config,
        "loaded effective daemon configuration"
    );

    if cli.check_config {
        return check_config(&config, cli.offline).await;
    }
    run_daemon(config).await
}

fn parse_cli<I>(arguments: I) -> Result<Cli, BoxError>
where
    I: IntoIterator<Item = OsString>,
{
    let mut arguments = arguments.into_iter();
    let _program = arguments.next();
    let mut cli = Cli::default();
    while let Some(argument) = arguments.next() {
        let argument = argument
            .into_string()
            .map_err(|_| boxed_error("command-line arguments must be valid UTF-8"))?;
        match argument.as_str() {
            "--check-config" => cli.check_config = true,
            "--offline" => cli.offline = true,
            "--help" | "-h" => cli.help = true,
            "--config" => {
                let value = arguments
                    .next()
                    .ok_or_else(|| boxed_error("--config requires a path"))?;
                if cli.config_path.replace(PathBuf::from(value)).is_some() {
                    return Err(boxed_error("--config may only be supplied once"));
                }
            }
            _ if argument.starts_with("--config=") => {
                let value = argument
                    .split_once('=')
                    .map(|(_, value)| value)
                    .unwrap_or_default();
                if value.is_empty() {
                    return Err(boxed_error("--config requires a non-empty path"));
                }
                if cli.config_path.replace(PathBuf::from(value)).is_some() {
                    return Err(boxed_error("--config may only be supplied once"));
                }
            }
            _ => {
                return Err(boxed_error(format!(
                    "unknown argument {argument:?}; use --help for usage"
                )));
            }
        }
    }
    if cli.offline && !cli.check_config {
        return Err(boxed_error(
            "--offline is only valid together with --check-config",
        ));
    }
    Ok(cli)
}

fn print_help() {
    println!(
        "\
pm-marketdata

Usage:
  pm-marketdata [--config PATH]
  pm-marketdata [--config PATH] --check-config [--offline]

Options:
  --config PATH   Load a flat TOML file before applying PM_MD_* environment overrides.
  --check-config  Validate all component configuration and print source slug rules.
  --offline       With --check-config, skip the Gamma HTTP connectivity check.
  -h, --help      Show this help.

Exit status:
  0  Configuration check or graceful SIGINT/SIGTERM shutdown completed successfully.
  1  Configuration, startup, component, join, recorder flush, or shutdown failure."
    );
}

async fn check_config(config: &DaemonConfig, offline: bool) -> Result<(), BoxError> {
    let registry = MetricsRegistry::new(config.metrics_config())?;
    let metrics = registry.handle();
    let gamma = GammaClient::new_for_source(config.gamma_client_config(), config.source)?;
    let clob = ClobRestClient::new(config.clob_rest_client_config())?;
    let ws = MarketWsClient::new(
        TungsteniteTransport::new(),
        BookSet::new(),
        config.market_ws_config(),
        NoopRecordingHook,
        NoopLatencyObserver,
    )?
    .with_metrics(metrics.clone());
    let books = ws.protocol().shared_books();
    let connection_state = ws.protocol().shared_connection_state();
    let rest_pacer = Arc::new(RestRequestPacer::new(
        config.resync_worker_config().rate_limit,
    )?);
    let (resync_sender, _resync_receiver) = mpsc::unbounded_channel();
    let (target_refresh_sender, _target_refresh_receiver) = mpsc::channel(1);
    let target_ws = config.market_ws_config();
    let _target_refresh = TargetRefreshWorker::new(
        WsTargetSnapshotClient::new(target_ws.endpoint, target_ws.subscription),
        books.clone(),
        connection_state.clone(),
    )
    .with_metrics(metrics.clone());
    let _audit = RestAuditWorker::new(
        clob.clone(),
        books.clone(),
        connection_state.clone(),
        RestAuditRecoveryChannels::new(resync_sender, target_refresh_sender.clone()),
        NoopRecordingHook,
        rest_pacer.clone(),
        config.rest_audit_config(),
    )?
    .with_metrics(metrics.clone());
    let _resync = ResyncWorker::new(
        clob,
        books,
        connection_state,
        NoopRecordingHook,
        config.resync_worker_config(),
    )?
    .with_target_refresh_sender(target_refresh_sender)
    .with_rest_pacer(rest_pacer)
    .with_metrics(metrics);
    if let Some(redis_url) = &config.redis_url {
        let _redis = RedisMaterializedViewClient::from_url(redis_url)?;
    }

    println!(
        "effective configuration:\n{}",
        serde_json::to_string_pretty(&config.redacted_json())?
    );
    println!("source slug rules ({}):", config.source.as_str());
    if config.source == MarketSource::CryptoHourly {
        for symbol in &config.crypto_symbols {
            println!("  - {}*", symbol.slug_prefix());
        }
    } else {
        for prefix in config.source.slug_prefixes() {
            println!("  - {prefix}*");
        }
    }

    if offline {
        println!("Gamma connectivity: skipped (--offline); no network connection was attempted");
    } else {
        let body = gamma.fetch_page(config.source, None).await?;
        let page = parse_gamma_page(&body)?;
        let matches = discover_markets(page.events());
        let up_or_down_matches = matches
            .iter()
            .filter(|market| market.source == MarketSource::CryptoHourly)
            .count();
        let temperature_matches = matches
            .iter()
            .filter(|market| market.source == MarketSource::DailyTemperature)
            .count();
        println!(
            "Gamma connectivity: ok (first page parsed, {} events, \
             up-or-down matches={}, temperature matches={}, next_cursor={})",
            page.events().len(),
            up_or_down_matches,
            temperature_matches,
            page.next_cursor().unwrap_or("<none>")
        );
    }
    println!("configuration check: ok");
    Ok(())
}

async fn run_daemon(config: DaemonConfig) -> Result<(), BoxError> {
    let metrics_registry = MetricsRegistry::new(config.metrics_config())?;
    let metrics = metrics_registry.handle();
    let gamma = GammaClient::new_for_source(config.gamma_client_config(), config.source)?;
    let clob = ClobRestClient::new(config.clob_rest_client_config())?;
    let rest_pacer = Arc::new(RestRequestPacer::new(
        config.resync_worker_config().rate_limit,
    )?);
    let redis_client = config
        .redis_url
        .as_deref()
        .map(RedisMaterializedViewClient::from_url)
        .transpose()?;

    let producer_instance_id = new_evidence_run_id()?;
    let recording_epoch = RecordingEpoch::begin(
        &config.recording_dir,
        config.source.as_str(),
        &producer_instance_id,
    )?;
    let recording_path = recording_epoch.recording_path();
    let (recorder, recorder_writer) = AsyncJsonlRecorder::create_epoch(
        &recording_path,
        config.recording_queue_capacity,
        config.recording_rotation_bytes,
        producer_instance_id.clone(),
    )
    .await?;
    let reference_journal_path = recording_epoch.reference_journal_path();
    let (reference_journal, reference_journal_writer) = match ReferenceJournalHandle::create_epoch(
        &reference_journal_path,
        config.recording_queue_capacity,
        recorder.status(),
    )
    .await
    {
        Ok(created) => created,
        Err(error) => {
            return fail_after_recorder_setup(
                recorder,
                recorder_writer,
                format!("failed to create reference journal: {error}"),
            )
            .await;
        }
    };

    let (resync_sender, resync_receiver) = mpsc::unbounded_channel();
    let (ws_health_sender, ws_health_receiver) = watch::channel(initial_ws_health());
    let mut ws_client = match MarketWsClient::new(
        TungsteniteTransport::new(),
        BookSet::new(),
        config.market_ws_config(),
        recorder.clone(),
        NoopLatencyObserver,
    ) {
        Ok(client) => client
            .with_resync_sender(resync_sender.clone())
            .with_metrics(metrics.clone())
            .with_health_sender(ws_health_sender),
        Err(error) => {
            return fail_after_evidence_setup(
                reference_journal,
                reference_journal_writer,
                recorder,
                recorder_writer,
                format!("failed to construct market WebSocket client: {error}"),
            )
            .await;
        }
    };
    ws_client
        .protocol_mut()
        .install_reference_journal(reference_journal.clone());
    let shared_books = ws_client.protocol().shared_books();
    let shared_connection_state = ws_client.protocol().shared_connection_state();
    let (ws_command_sender, mut ws_command_receiver) = mpsc::channel(32);
    let (target_refresh_sender, target_refresh_receiver) = mpsc::channel(32);

    let mut redis_publisher_config = config.redis_publisher_config();
    redis_publisher_config.producer_instance_id = producer_instance_id;
    let (mut publisher_handle, mut publisher_task) = match redis_client {
        Some(client) => {
            match RedisPublisher::spawn_with_metrics(
                client,
                shared_books.clone(),
                redis_publisher_config,
                metrics.clone(),
            ) {
                Ok((handle, task)) => (Some(handle), Some(task)),
                Err(error) => {
                    drop(ws_client);
                    return fail_after_evidence_setup(
                        reference_journal,
                        reference_journal_writer,
                        recorder,
                        recorder_writer,
                        format!("failed to construct Redis publisher: {error}"),
                    )
                    .await;
                }
            }
        }
        None => (None, None),
    };
    if let Some(publisher) = publisher_handle.as_ref() {
        ws_client
            .protocol_mut()
            .set_redis_publisher(publisher.clone());
    }
    let target_ws = config.market_ws_config();
    let mut target_refresh_worker = TargetRefreshWorker::new(
        WsTargetSnapshotClient::new(target_ws.endpoint, target_ws.subscription),
        shared_books.clone(),
        shared_connection_state.clone(),
    )
    .with_metrics(metrics.clone())
    .with_ingress_status(recorder.status());
    if let Some(publisher) = publisher_handle.as_ref() {
        target_refresh_worker = target_refresh_worker.with_redis_publisher(publisher.clone());
    }

    let mut resync_worker = match ResyncWorker::new(
        clob.clone(),
        shared_books.clone(),
        shared_connection_state.clone(),
        recorder.clone(),
        config.resync_worker_config(),
    ) {
        Ok(worker) => worker
            .with_target_refresh_sender(target_refresh_sender.clone())
            .with_rest_pacer(rest_pacer.clone())
            .with_metrics(metrics.clone()),
        Err(error) => {
            drop(ws_client);
            drop(publisher_handle.take());
            if let Some(task) = publisher_task.take() {
                let _ = task.await;
            }
            return fail_after_evidence_setup(
                reference_journal,
                reference_journal_writer,
                recorder,
                recorder_writer,
                format!("failed to construct resync worker: {error}"),
            )
            .await;
        }
    };
    if let Some(publisher) = publisher_handle.as_ref() {
        resync_worker = resync_worker.with_redis_publisher(publisher.clone());
    }

    let mut rest_audit = match RestAuditWorker::new(
        clob,
        shared_books.clone(),
        shared_connection_state.clone(),
        RestAuditRecoveryChannels::new(resync_sender.clone(), target_refresh_sender.clone()),
        recorder.clone(),
        rest_pacer,
        config.rest_audit_config(),
    ) {
        Ok(worker) => worker.with_metrics(metrics.clone()),
        Err(error) => {
            drop(ws_client);
            drop(publisher_handle.take());
            if let Some(task) = publisher_task.take() {
                let _ = task.await;
            }
            return fail_after_evidence_setup(
                reference_journal,
                reference_journal_writer,
                recorder,
                recorder_writer,
                format!("failed to construct REST audit worker: {error}"),
            )
            .await;
        }
    };
    if let Some(publisher) = publisher_handle.as_ref() {
        rest_audit = rest_audit.with_redis_publisher(publisher.clone());
    }

    let discovery_backoff = BackoffPolicy::new(
        config.discovery_backoff_initial,
        config.discovery_backoff_max,
    );
    let mut discovery_runner =
        DiscoveryRunner::new(gamma, config.discovery_interval, discovery_backoff)
            .with_crypto_symbols(config.crypto_symbols.clone())
            .with_metrics(metrics);

    let (metrics_shutdown_sender, metrics_shutdown_receiver) = watch::channel(false);
    let metrics_task = tokio::spawn(run_periodic_metrics_summary(
        metrics_registry.clone(),
        metrics_shutdown_receiver,
    ));
    let resync_task = tokio::spawn(resync_worker.run(resync_receiver));
    let mut target_refresh_task = tokio::spawn(target_refresh_worker.run(target_refresh_receiver));
    let (rest_audit_shutdown_sender, rest_audit_shutdown_receiver) = watch::channel(false);
    let mut rest_audit_task = tokio::spawn(rest_audit.run(rest_audit_shutdown_receiver));
    let mut ws_task = tokio::spawn(async move { ws_client.run(&mut ws_command_receiver).await });
    let (discovery_update_sender, mut discovery_updates) = mpsc::channel(8);
    let mut discovery_task =
        tokio::spawn(async move { discovery_runner.run(discovery_update_sender).await });
    // Keep this original sender as a liveness guard. Data-plane tasks own their own clones, but
    // they all stop before the Redis publisher drains retirement archives during shutdown.
    // Dropping this guard earlier would let the raw writer exit before the archive settle fence.

    tracing::info!(
        component = "daemon",
        source = config.source.as_str(),
        event_type = "started",
        recording_path = %recording_path.display(),
        reference_journal_path = %reference_journal_path.display(),
        redis_enabled = publisher_handle.is_some(),
        "pm-marketdata daemon started"
    );

    let mut latest_discovery_health = DiscoveryHealth::default();
    let mut health_ticker = interval(config.health_report_interval);
    health_ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let signal = shutdown_signal();
    tokio::pin!(signal);
    let mut discovery_outcome = None;
    let mut ws_outcome = None;
    let mut rest_audit_outcome = None;
    let mut target_refresh_outcome = None;
    let mut signal_error = None;

    let stop_reason = loop {
        tokio::select! {
            result = &mut signal => {
                match result {
                    Ok(name) => break StopReason::Signal(name),
                    Err(error) => {
                        signal_error = Some(error.to_string());
                        break StopReason::SignalRegistrationFailed;
                    }
                }
            }
            result = &mut discovery_task => {
                discovery_outcome = Some(result);
                break StopReason::DiscoveryEnded;
            }
            result = &mut ws_task => {
                ws_outcome = Some(result);
                break StopReason::WebSocketEnded;
            }
            result = &mut rest_audit_task => {
                rest_audit_outcome = Some(result);
                break StopReason::RestAuditEnded;
            }
            result = &mut target_refresh_task => {
                target_refresh_outcome = Some(result);
                break StopReason::TargetRefreshEnded;
            }
            update = discovery_updates.recv() => {
                match update {
                    Some(DiscoveryUpdate::Refreshed { diff, health }) => {
                        latest_discovery_health = health;
                        if ws_command_sender
                            .send(WsCommand::ApplySubscriptionDiff(diff))
                            .await
                            .is_err()
                        {
                            break StopReason::WebSocketEnded;
                        }
                    }
                    Some(DiscoveryUpdate::Failed { health }) => {
                        latest_discovery_health = health;
                    }
                    None => break StopReason::DiscoveryEnded,
                }
            }
            _ = health_ticker.tick() => {
                report_runtime_health(
                    &latest_discovery_health,
                    *ws_health_receiver.borrow(),
                    &shared_books,
                    config.health_policy(),
                    config.source.as_str(),
                    publisher_handle.as_ref(),
                );
                if resync_task.is_finished() {
                    break StopReason::ResyncEnded;
                }
                if rest_audit_task.is_finished() {
                    break StopReason::RestAuditEnded;
                }
                if target_refresh_task.is_finished() {
                    break StopReason::TargetRefreshEnded;
                }
                if publisher_task
                    .as_ref()
                    .is_some_and(JoinHandle::is_finished)
                {
                    break StopReason::PublisherEnded;
                }
            }
        }
    };

    match stop_reason {
        StopReason::Signal(name) => tracing::info!(
            component = "daemon",
            source = config.source.as_str(),
            event_type = "shutdown_requested",
            signal = name,
            "graceful shutdown requested"
        ),
        _ => tracing::error!(
            component = "daemon",
            source = config.source.as_str(),
            event_type = "component_stopped",
            reason = ?stop_reason,
            "daemon component stopped before an operator signal"
        ),
    }

    let mut errors = Vec::new();
    if let Some(error) = signal_error {
        errors.push(format!(
            "failed to register shutdown signal handler: {error}"
        ));
    }

    // 1. Stop discovery by dropping its update receiver, per the T2.1 lifecycle contract.
    drop(discovery_updates);
    if discovery_outcome.is_none() {
        discovery_outcome = Some(discovery_task.await);
    }
    collect_discovery_outcome(
        discovery_outcome,
        stop_reason == StopReason::DiscoveryEnded,
        &mut errors,
    );

    // 2. Stop the auditor first so it cannot queue REST or target refresh during shutdown.
    let _ = rest_audit_shutdown_sender.send(true);
    if rest_audit_outcome.is_none() {
        rest_audit_outcome = Some(rest_audit_task.await);
    }
    match rest_audit_outcome {
        Some(Ok(report)) => {
            if stop_reason == StopReason::RestAuditEnded {
                errors.push("REST audit ended before shutdown was requested".to_owned());
            }
            log_rest_audit_report(&report, config.source.as_str());
        }
        Some(Err(error)) => errors.push(format!("REST audit task failed: {error}")),
        None => errors.push("REST audit produced no join outcome".to_owned()),
    }

    // 3. Ask the WebSocket task to send a best-effort close and then join it.
    if ws_outcome.is_none() {
        if ws_command_sender.send(WsCommand::Shutdown).await.is_err() {
            errors.push("market WebSocket command channel closed during shutdown".to_owned());
        }
        ws_outcome = Some(ws_task.await);
    }
    drop(ws_command_sender);
    collect_ws_outcome(
        ws_outcome,
        stop_reason == StopReason::WebSocketEnded,
        &mut errors,
    );

    // 4. Closing the last request sender makes T2.3 drain queued and in-flight resync work.
    drop(resync_sender);
    match resync_task.await {
        Ok(report) => {
            if stop_reason == StopReason::ResyncEnded {
                errors.push("resync worker ended before its request channel closed".to_owned());
            }
            log_resync_report(&report, config.source.as_str());
        }
        Err(error) => errors.push(format!("resync worker task failed: {error}")),
    }

    // 5. No producer remains; close and drain isolated target-refresh sessions.
    drop(target_refresh_sender);
    if target_refresh_outcome.is_none() {
        target_refresh_outcome = Some(target_refresh_task.await);
    }
    match target_refresh_outcome {
        Some(Ok(report)) => {
            if stop_reason == StopReason::TargetRefreshEnded {
                errors.push("target refresh worker ended before shutdown".to_owned());
            }
            log_target_refresh_report(&report, config.source.as_str());
        }
        Some(Err(error)) => errors.push(format!("target refresh task failed: {error}")),
        None => errors.push("target refresh task produced no join outcome".to_owned()),
    }

    // Stop the metrics logger after data-plane tasks so its final counters remain complete.
    let _ = metrics_shutdown_sender.send(true);
    if let Err(error) = metrics_task.await {
        errors.push(format!("metrics summary task failed: {error}"));
    }

    // Send one final real health snapshot while the Redis publisher handle is still alive.
    report_runtime_health(
        &latest_discovery_health,
        *ws_health_receiver.borrow(),
        &shared_books,
        config.health_policy(),
        config.source.as_str(),
        publisher_handle.as_ref(),
    );

    // 6. No mutation producer remains. Drain the publisher while the evidence writers are still
    // alive so a retirement received immediately before shutdown can wait out its settle delay,
    // fence durable raw/journal evidence, and publish its immutable archive.
    drop(publisher_handle.take());
    if let Some(task) = publisher_task.take() {
        match task.await {
            Ok(report) => {
                if stop_reason == StopReason::PublisherEnded {
                    errors.push("Redis publisher ended before its handle was dropped".to_owned());
                }
                if report.drain_incomplete {
                    errors.push(format!(
                        "Redis publisher shutdown drain incomplete: pending_asset_intents={}, pending_retired_archives={}",
                        report.pending_asset_intents, report.pending_retired_archives
                    ));
                }
                log_publisher_report(&report, config.source.as_str());
            }
            Err(error) => errors.push(format!("Redis publisher task failed: {error}")),
        }
    }

    // 7. The publisher has completed every evidence-dependent archive; close and flush the causal
    // journal only now.
    let mut evidence_flush_succeeded = true;
    let mut journal_report = None;
    let mut raw_report = None;
    if let Err(error) = reference_journal.shutdown().await {
        evidence_flush_succeeded = false;
        errors.push(format!("reference journal shutdown failed: {error}"));
    }
    match reference_journal_writer.await {
        Ok(Ok(report)) => journal_report = Some(report),
        Ok(Err(error)) => {
            evidence_flush_succeeded = false;
            errors.push(format!(
                "reference journal writer failed during final write or flush: {error}"
            ));
        }
        Err(error) => {
            evidence_flush_succeeded = false;
            errors.push(format!("reference journal writer task failed: {error}"));
        }
    }

    // 8. Every raw recorder clone is now gone; await its writer and final flush.
    drop(recorder);
    match recorder_writer.await {
        Ok(Ok(report)) => raw_report = Some(report),
        Ok(Err(error)) => {
            evidence_flush_succeeded = false;
            errors.push(format!(
                "recorder writer failed during final write or flush: {error}"
            ));
        }
        Err(error) => {
            evidence_flush_succeeded = false;
            errors.push(format!("recorder writer task failed: {error}"));
        }
    }
    if evidence_flush_succeeded {
        match recording_epoch.close_with_writer_reports(
            raw_report.expect("successful raw writer supplied a report"),
            journal_report.expect("successful journal writer supplied a report"),
        ) {
            Ok(closed) => tracing::info!(
                component = "recorder",
                source = config.source.as_str(),
                event_type = "recording_epoch_closed",
                epoch = closed.epoch,
                total_bytes = closed.total_bytes,
                files = closed.files.len(),
                "recording epoch closed after all evidence writers flushed"
            ),
            Err(error) => errors.push(format!("recording epoch close failed: {error}")),
        }
    }

    if errors.is_empty() {
        tracing::info!(
            component = "daemon",
            source = config.source.as_str(),
            event_type = "shutdown_complete",
            "graceful shutdown completed"
        );
        Ok(())
    } else {
        Err(boxed_error(format!(
            "daemon stopped with {} error(s): {}",
            errors.len(),
            errors.join("; ")
        )))
    }
}

async fn fail_after_evidence_setup<T>(
    journal: ReferenceJournalHandle,
    journal_writer: JoinHandle<io::Result<RecordingWriterReport>>,
    recorder: AsyncJsonlRecorder,
    recorder_writer: JoinHandle<io::Result<RecordingWriterReport>>,
    primary_error: String,
) -> Result<T, BoxError> {
    let mut messages = vec![primary_error];
    if let Err(error) = journal.shutdown().await {
        messages.push(format!("reference journal shutdown also failed: {error}"));
    }
    match journal_writer.await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => messages.push(format!(
            "reference journal final write or flush also failed: {error}"
        )),
        Err(error) => messages.push(format!("reference journal task also failed: {error}")),
    }
    drop(recorder);
    match recorder_writer.await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => {
            messages.push(format!(
                "recorder final write or flush also failed: {error}"
            ));
        }
        Err(error) => messages.push(format!("recorder writer task also failed: {error}")),
    }
    Err(boxed_error(messages.join("; ")))
}

async fn fail_after_recorder_setup<T>(
    recorder: AsyncJsonlRecorder,
    writer: JoinHandle<io::Result<RecordingWriterReport>>,
    primary_error: String,
) -> Result<T, BoxError> {
    drop(recorder);
    let message = match writer.await {
        Ok(Ok(_)) => primary_error,
        Ok(Err(error)) => {
            format!("{primary_error}; recorder final write or flush also failed: {error}")
        }
        Err(error) => format!("{primary_error}; recorder writer task also failed: {error}"),
    };
    Err(boxed_error(message))
}

fn report_runtime_health(
    discovery: &DiscoveryHealth,
    ws: ConnectionHealth,
    books: &pm_marketdata::SharedBookSet,
    policy: pm_marketdata::HealthPolicy,
    source: &str,
    publisher: Option<&RedisPublisherHandle>,
) {
    let health = {
        let books = books.read();
        RuntimeHealthSnapshot::evaluate(discovery, ws, &books, policy)
    };
    if let Some(publisher) = publisher {
        let results = health.report_to(publisher);
        if results.contains(&RedisEnqueueResult::Closed) {
            tracing::warn!(
                component = "health",
                source,
                event_type = "health_publisher_closed",
                "runtime health could not be queued because the Redis publisher stopped"
            );
        }
    }
    match serde_json::to_string(&health) {
        Ok(snapshot) => tracing::info!(
            component = "health",
            source,
            event_type = "runtime_health",
            health = %snapshot,
            "evaluated runtime component health"
        ),
        Err(error) => tracing::warn!(
            component = "health",
            source,
            event_type = "health_serialization_failed",
            error = %error,
            "failed to serialize runtime health"
        ),
    }
}

fn collect_discovery_outcome(
    outcome: Option<Result<Result<(), RunnerError>, JoinError>>,
    ended_early: bool,
    errors: &mut Vec<String>,
) {
    match outcome {
        Some(Ok(Err(RunnerError::UpdateReceiverDropped))) if !ended_early => {}
        Some(Ok(Err(error))) => errors.push(format!("discovery runner stopped: {error}")),
        Some(Ok(Ok(()))) if ended_early => {
            errors.push("discovery runner ended before shutdown".to_owned());
        }
        Some(Ok(Ok(()))) => {}
        Some(Err(error)) => errors.push(format!("discovery runner task failed: {error}")),
        None => errors.push("discovery runner produced no join outcome".to_owned()),
    }
}

fn collect_ws_outcome(
    outcome: Option<Result<Result<(), WsRunError>, JoinError>>,
    ended_early: bool,
    errors: &mut Vec<String>,
) {
    match outcome {
        Some(Ok(Ok(()))) if !ended_early => {}
        Some(Ok(Ok(()))) => {
            errors.push("market WebSocket task ended before shutdown".to_owned());
        }
        Some(Ok(Err(error))) => {
            errors.push(format!("market WebSocket task stopped: {error}"));
        }
        Some(Err(error)) => errors.push(format!("market WebSocket task failed: {error}")),
        None => errors.push("market WebSocket task produced no join outcome".to_owned()),
    }
}

fn log_resync_report(report: &ResyncRunReport, source: &str) {
    tracing::info!(
        component = "resync",
        source,
        event_type = "shutdown_report",
        requests_received = report.requests_received,
        requests_deduplicated = report.requests_deduplicated,
        requests_coalesced_newer = report.requests_coalesced_newer,
        requests_stale = report.requests_stale,
        rounds_superseded = report.rounds_superseded,
        rest_attempts = report.rest_attempts,
        rest_failures = report.rest_failures,
        verification_failures = report.verification_failures,
        recording_failures = report.recording_failures,
        resync_requeued_after_exhaustion = report.resync_requeued_after_exhaustion,
        ambiguous_target_refresh_requested = report.ambiguous_target_refresh_requested,
        ambiguous_target_refresh_delivery_failed = report.ambiguous_target_refresh_delivery_failed,
        replay_hash_target_refresh_requested = report.replay_hash_target_refresh_requested,
        replay_hash_target_refresh_delivery_failed =
            report.replay_hash_target_refresh_delivery_failed,
        snapshot_rollback_target_refresh_requested =
            report.snapshot_rollback_target_refresh_requested,
        snapshot_rollback_target_refresh_delivery_failed =
            report.snapshot_rollback_target_refresh_delivery_failed,
        outcomes = report.outcomes.len(),
        "resync worker drained"
    );
}

fn log_target_refresh_report(report: &TargetRefreshReport, source: &str) {
    tracing::info!(
        component = "target_refresh",
        source,
        event_type = "shutdown_report",
        requests_received = report.requests_received,
        succeeded = report.succeeded,
        stale = report.stale,
        delivery_failed = report.delivery_failed,
        "isolated target refresh worker drained"
    );
}

fn log_rest_audit_report(report: &RestAuditReport, source: &str) {
    tracing::info!(
        component = "rest_audit",
        source,
        event_type = "shutdown_report",
        checked = report.checked,
        exact = report.exact,
        reference_stale = report.reference_stale,
        inconclusive = report.inconclusive,
        persistent_mismatch = report.persistent_mismatch,
        repair_requested = report.repair_requested,
        obsolete = report.obsolete,
        failures = report.failures,
        "periodic REST audit stopped"
    );
}

fn log_publisher_report(report: &RedisPublisherReport, source: &str) {
    tracing::info!(
        component = "redis",
        source,
        event_type = "shutdown_report",
        intents_received = report.metrics.intents_received,
        publish_failures = report.metrics.publish_failures,
        asset_writes_succeeded = report.metrics.asset_writes_succeeded,
        health_writes_succeeded = report.metrics.health_writes_succeeded,
        pending_asset_intents = report.pending_asset_intents,
        pending_retired_archives = report.pending_retired_archives,
        drain_incomplete = report.drain_incomplete,
        "Redis publisher stopped"
    );
}

const fn initial_ws_health() -> ConnectionHealth {
    ConnectionHealth {
        connected: false,
        subscribed: false,
        stable: false,
        consecutive_failures: 0,
        last_retry_delay: None,
    }
}

#[cfg(unix)]
async fn shutdown_signal() -> io::Result<&'static str> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => {
            result?;
            Ok("SIGINT")
        }
        _ = terminate.recv() => Ok("SIGTERM"),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() -> io::Result<&'static str> {
    tokio::signal::ctrl_c().await?;
    Ok("SIGINT")
}

fn boxed_error(message: impl Into<String>) -> BoxError {
    Box::new(MainError(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_accepts_offline_config_check() {
        let cli = parse_cli([
            OsString::from("pm-marketdata"),
            OsString::from("--config"),
            OsString::from("daemon.toml"),
            OsString::from("--check-config"),
            OsString::from("--offline"),
        ])
        .expect("valid CLI");
        assert_eq!(
            cli,
            Cli {
                config_path: Some(PathBuf::from("daemon.toml")),
                check_config: true,
                offline: true,
                help: false,
            }
        );
    }

    #[test]
    fn cli_rejects_offline_daemon_mode() {
        let error = parse_cli([OsString::from("pm-marketdata"), OsString::from("--offline")])
            .expect_err("offline daemon mode must fail");
        assert!(error
            .to_string()
            .contains("--offline is only valid together"));
    }

    #[test]
    fn graceful_shutdown_drains_publisher_before_closing_evidence_writers() {
        let source = include_str!("main.rs");
        let publisher_drain = source
            .find("Drain the publisher while the evidence writers are still")
            .expect("publisher drain phase must remain explicit");
        let journal_shutdown = source
            .find("The publisher has completed every evidence-dependent archive")
            .expect("journal shutdown phase must remain explicit");
        let recorder_guard_drop = source
            .find("    drop(recorder);")
            .expect("raw recorder liveness guard must be released explicitly");
        assert!(publisher_drain < journal_shutdown);
        assert!(journal_shutdown < recorder_guard_drop);
    }
}
