//! Same-workload, separate-process close benchmark; run each mode in release profile.
//! Files were just written, so results describe a warm-cache local filesystem, not production I/O.
use std::error::Error;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_marketdata::{
    new_evidence_run_id, AsyncJsonlRecorder, RecordingEpoch, RecordingHook, ReferenceBookState,
    ReferenceDisposition, ReferenceJournalHandle, ReferenceJournalRecord, ReferenceMutationSource,
};

#[cfg(unix)]
fn resources() -> Result<(f64, u64), Box<dyn Error>> {
    let mut usage = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // getrusage initializes the provided struct on success; no value is read on error.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let usage = unsafe { usage.assume_init() };
    let cpu = usage.ru_utime.tv_sec as f64
        + usage.ru_utime.tv_usec as f64 / 1_000_000.0
        + usage.ru_stime.tv_sec as f64
        + usage.ru_stime.tv_usec as f64 / 1_000_000.0;
    let rss = u64::try_from(usage.ru_maxrss)?;
    Ok((
        cpu,
        if cfg!(target_os = "macos") {
            rss
        } else {
            rss * 1024
        },
    ))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    let mode = args.first().map(String::as_str).unwrap_or("incremental");
    if !matches!(mode, "incremental" | "full") || args.len() > 2 {
        return Err("usage: benchmark_recording_epoch_close [incremental|full] [raw-MiB]".into());
    }
    let mib = args
        .get(1)
        .map(|v| v.parse::<u64>())
        .transpose()?
        .unwrap_or(64);
    let rows = mib.checked_mul(128).ok_or("size overflow")?;
    let unique = new_evidence_run_id()?;
    let run = "benchmark-recording-close";
    let root = std::env::temp_dir().join(format!("pm-close-benchmark-{unique}"));
    std::fs::create_dir(&root)?;
    let root = root.canonicalize()?;
    let begin = Instant::now();
    let cpu_begin = resources()?.0;
    let epoch = RecordingEpoch::begin(&root, "crypto-hourly", run)?;
    let (mut raw, raw_writer) = if mode == "incremental" {
        AsyncJsonlRecorder::create_epoch(epoch.recording_path(), 64, 8 * 1024 * 1024, run).await?
    } else {
        AsyncJsonlRecorder::create_rotating_with_run_id(
            epoch.recording_path(),
            64,
            8 * 1024 * 1024,
            run,
        )
        .await?
    };
    let (journal, journal_writer) = if mode == "incremental" {
        ReferenceJournalHandle::create_epoch(epoch.reference_journal_path(), 64, raw.status())
            .await?
    } else {
        ReferenceJournalHandle::create(epoch.reference_journal_path(), 64, raw.status()).await?
    };
    let state = ReferenceBookState::capture(&pm_orderbook::OrderBook::default());
    for sequence in 1..=rows {
        let line = RecordingLine::new(
            sequence,
            RecordingKind::WsEvent,
            serde_json::json!({"payload":"x".repeat(8192), "sequence":sequence}),
        );
        // Pace before enqueue instead of retrying QueueFull: retries intentionally advance the
        // recorder gap epoch and would make the index bytes differ between benchmark runs.
        while {
            let checkpoint = raw.status().checkpoint();
            checkpoint
                .accepted_record_id
                .saturating_sub(checkpoint.persisted_record_id)
                >= 32
        } {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        raw.try_record(line)?;
        let record = ReferenceJournalRecord {
            replay_actions: None,
            bootstrap_origin: None,
            mutation_started_at_ms: None,
            schema_version: 1,
            run_id: run.to_owned(),
            causal_seq: sequence,
            asset_id: "benchmark".into(),
            condition_id: "benchmark".into(),
            source: ReferenceMutationSource::WsContinuityBarrier,
            disposition: ReferenceDisposition::Barrier,
            connection_generation: Some(1),
            context: None,
            before: state.clone(),
            after: state.clone(),
            barrier_reason: Some("benchmark".into()),
        };
        while {
            let checkpoint = journal.checkpoint();
            checkpoint
                .accepted_causal_seq
                .saturating_sub(checkpoint.persisted_causal_seq)
                >= 32
        } {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        journal.try_record(record)?;
    }
    let shutdown = Instant::now();
    journal.shutdown().await?;
    let journal_report = journal_writer.await??;
    drop(raw);
    let raw_report = raw_writer.await??;
    let seal = Instant::now();
    let closed = epoch.close_with_writer_reports(raw_report, journal_report)?;
    let close_ms = seal.elapsed().as_secs_f64() * 1000.0;
    let shutdown_ms = shutdown.elapsed().as_secs_f64() * 1000.0;
    let total_ms = begin.elapsed().as_secs_f64() * 1000.0;
    let (cpu, rss) = resources()?;
    println!(
        "{}",
        serde_json::json!({
            "mode":mode,"rows":rows,"bytes":closed.total_bytes,"files":closed.files.len(),
            "files_digest":hex::encode(Sha256::digest(serde_json::to_vec(&closed.files)?)),
            "close_ms":close_ms,"drain_and_close_ms":shutdown_ms,"total_ms":total_ms,
            "total_cpu_seconds":cpu-cpu_begin,"peak_rss_bytes":rss,
            "close_bulk_read_bytes":if mode == "full" {closed.total_bytes} else {0},
            "scope":"warm-cache local FS; full writer+close CPU/RSS; excludes cleanup; no production throughput claim"
        })
    );
    std::fs::remove_dir_all(root)?;
    Ok(())
}
