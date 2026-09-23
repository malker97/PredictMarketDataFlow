use std::collections::BTreeMap;
use std::path::PathBuf;

use pm_core::types::events::{
    MarketEvent, MarketResolvedEvent, PriceChange, PriceChangeEvent, Side,
};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, LastTradePrice, Price, Size};
use pm_orderbook::{generate_orderbook_summary_hash, OrderBook, SyncState};
use pm_validator::{
    preflight_reference_fork, reference_raw_sha1, verify_reference_fork, RawIndexRecord,
    RawPhysicalRecord, RawRecordingCheckpoint, RawRecordingReceipt, RawTargetEvent,
    ReconciliationFailureReason, ReferenceAssetRead, ReferenceBookState, ReferenceCausalContext,
    ReferenceDisposition, ReferenceEvidenceDocument, ReferenceEvidenceGate,
    ReferenceEvidenceGateState, ReferenceEvidenceScan, ReferenceForkClassification,
    ReferenceForkConvergence, ReferenceForkObservation, ReferenceForkPreflightInput,
    ReferenceForkVerification, ReferenceForkVerificationInput, ReferenceIngressFence,
    ReferenceJournalCheckpoint, ReferenceJournalRecord, ReferenceLineageDescriptor,
    ReferenceLineageStatus, ReferenceMutationSource, ReferenceRecoveryToken,
    ReferenceRetiredArchiveIdentity, ReferenceSyncState, RestCausalContext, SequentialScanCoverage,
    StableRangeWitness, VerifiedWsHashEntry, ViewSnapshotDocument, ViewSyncState, ViewTopDocument,
    WsCausalContext,
};

const ASSET: &str = "asset-a";
const CONDITION: &str = "condition-a";
const RUN: &str = "00112233445566778899aabbccddeeff";
const GENERATION: u64 = 7;

fn price(value: &str) -> Price {
    value.parse().expect("valid price")
}

fn size(value: &str) -> Size {
    value.parse().expect("valid size")
}

fn book(timestamp: &str, ask_size: &str) -> OrderBookResponse {
    let mut book = OrderBookResponse {
        market: CONDITION.to_owned(),
        asset_id: ASSET.to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids: vec![BookLevel {
            price: price("0.40"),
            size: size("10"),
        }],
        asks: vec![BookLevel {
            price: price("0.60"),
            size: size(ask_size),
        }],
        min_order_size: size("1"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(LastTradePrice::from(price("0.50"))),
    };
    book.hash = generate_orderbook_summary_hash(&book).expect("hashable book");
    book
}

fn change(timestamp: &str, ask_size: &str, hash: &str) -> PriceChangeEvent {
    PriceChangeEvent {
        market: CONDITION.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: ASSET.to_owned(),
            price: price("0.60"),
            size: size(ask_size),
            side: Side::Sell,
            hash: Some(hash.to_owned()),
            best_bid: None,
            best_ask: None,
        }],
        timestamp: timestamp.to_owned(),
    }
}

fn state(book: &OrderBook) -> ReferenceBookState {
    let (sync_state, last_verified_hash) = match book.sync_state() {
        SyncState::Synced { last_verified_hash } => (
            ReferenceSyncState::Synced {
                last_verified_hash: last_verified_hash.clone(),
            },
            Some(last_verified_hash.clone()),
        ),
        SyncState::Pending {
            timestamp,
            expected_hash,
            ..
        } => (
            ReferenceSyncState::Pending {
                timestamp: timestamp.clone(),
                expected_hash: expected_hash.clone(),
            },
            None,
        ),
        SyncState::Dirty { .. } | SyncState::Resyncing { .. } => {
            panic!("fixture book must remain replayable")
        }
    };
    let recovery = book.recovery_token();
    ReferenceBookState {
        sync_state,
        timestamp: book.timestamp().map(str::to_owned),
        calculated_hash: book.calculate_hash().ok(),
        last_verified_hash,
        recovery_incarnation: recovery.incarnation,
        recovery_revision: recovery.revision,
    }
}

fn stable_prefix(records: u64) -> StableRangeWitness {
    StableRangeWitness {
        range_start: 0,
        raw_start_line: 0,
        first_device: 1,
        first_inode: 2,
        second_device: 1,
        second_inode: 2,
        range_end_exclusive: 100,
        first_file_len: 100,
        // A live writer may append while the verifier reads the already-captured prefix.
        second_file_len: 140,
        range_records: records,
        first_range_sha256: "a".repeat(64),
        second_range_sha256: "a".repeat(64),
    }
}

fn raw_line(
    id: u64,
    recv_ts_us: u64,
    kind: RecordingKind,
    payload: serde_json::Value,
) -> (RawIndexRecord, RawPhysicalRecord) {
    let encoded = serde_json::to_vec(&RecordingLine::new(recv_ts_us, kind, payload))
        .expect("serialize raw line");
    (
        RawIndexRecord {
            schema_version: 1,
            run_id: RUN.to_owned(),
            raw_record_id: id,
            gap_epoch: 0,
            segment: 0,
            line: id,
            raw_sha1: reference_raw_sha1(&encoded),
        },
        RawPhysicalRecord {
            segment: 0,
            line: id,
            exact_json: encoded,
        },
    )
}

fn ws_context(raw_record_id: u64) -> ReferenceCausalContext {
    ReferenceCausalContext::Ws(WsCausalContext {
        raw: RawRecordingReceipt {
            run_id: RUN.to_owned(),
            raw_record_id,
            gap_epoch: 0,
        },
        connection_generation: GENERATION,
        frame_ordinal: raw_record_id,
        event_ordinal: 0,
        asset_ordinal: 0,
    })
}

fn fixture(with_prefix: bool) -> ReferenceForkVerificationInput {
    fixture_with_prefix_count(usize::from(with_prefix))
}

fn fixture_with_prefix_count(prefix_count: usize) -> ReferenceForkVerificationInput {
    fixture_shape(prefix_count, false)
}

fn fixture_shape(prefix_count: usize, derived_prefix: bool) -> ReferenceForkVerificationInput {
    let root_rest = book("100", "5");
    let rest_fork = book("110", "7");
    let ws_candidate = book("110", "6");
    let converged_rest = book("120", "8");

    let mut live = OrderBook::from_book_snapshot(&root_rest);
    let root_state = state(&live);
    let mut raw_payloads = vec![(
        500_000,
        RecordingKind::RestBook,
        serde_json::to_value(&root_rest).expect("root json"),
    )];
    let mut transitions = Vec::new();
    let mut previous = root_state.clone();
    for ordinal in 0..prefix_count {
        let prefix_book = book("110", &(7 + ordinal).to_string());
        let prefix_hash = if derived_prefix && ordinal == 0 {
            &ws_candidate.hash
        } else {
            &prefix_book.hash
        };
        let prefix_event = change("110", &(7 + ordinal).to_string(), prefix_hash);
        let _ = live.apply_price_change_checked(&prefix_event);
        let after = state(&live);
        raw_payloads.push((
            800_000,
            RecordingKind::WsEvent,
            serde_json::to_value(MarketEvent::PriceChange(prefix_event)).expect("prefix json"),
        ));
        transitions.push((previous, after.clone()));
        previous = after;
    }
    let candidate_event = change("110", "6", &ws_candidate.hash);
    let _ = live.apply_price_change_checked(&candidate_event);
    let candidate_pending_state = state(&live);
    raw_payloads.push((
        900_000,
        RecordingKind::WsEvent,
        serde_json::to_value(MarketEvent::PriceChange(candidate_event)).expect("candidate json"),
    ));
    transitions.push((previous, candidate_pending_state.clone()));
    let quiet_finalize_transition = derived_prefix.then(|| {
        let _ = live.finalize_pending_batch();
        (candidate_pending_state.clone(), state(&live))
    });
    let candidate_state = quiet_finalize_transition
        .as_ref()
        .map_or(candidate_pending_state, |(_, after)| after.clone());
    let candidate_verified_ws_hash_chain = live
        .verified_ws_hash_chain()
        .iter()
        .map(|entry| VerifiedWsHashEntry {
            timestamp: entry.timestamp.clone(),
            hash: entry.hash.clone(),
            proof_created_at_ms: entry.proof_created_at_ms,
            valid_until_ms: entry.valid_until_ms,
        })
        .collect::<Vec<_>>();
    let convergence_event = change("120", "8", &converged_rest.hash);
    let _ = live.apply_price_change_checked(&convergence_event);
    let convergence_state = state(&live);
    raw_payloads.push((
        1_900_000,
        RecordingKind::WsEvent,
        serde_json::to_value(MarketEvent::PriceChange(convergence_event))
            .expect("convergence json"),
    ));
    transitions.push((candidate_state, convergence_state.clone()));

    let raw_count = u64::try_from(raw_payloads.len()).expect("small fixture");
    let mut raw_index = Vec::new();
    let mut raw_records = Vec::new();
    for (ordinal, (recv_ts_us, kind, payload)) in raw_payloads.into_iter().enumerate() {
        let id = u64::try_from(ordinal).expect("small fixture") + 1;
        let (index, raw) = raw_line(id, recv_ts_us, kind, payload);
        raw_index.push(index);
        raw_records.push(raw);
    }

    let root_context = ReferenceCausalContext::Rest(RestCausalContext {
        raw: RawRecordingReceipt {
            run_id: RUN.to_owned(),
            raw_record_id: 1,
            gap_epoch: 0,
        },
        connection_generation: GENERATION,
    });
    let mut journal = vec![ReferenceJournalRecord {
        replay_actions: None,
        bootstrap_origin: None,
        mutation_started_at_ms: None,
        schema_version: 1,
        run_id: RUN.to_owned(),
        causal_seq: 1,
        asset_id: ASSET.to_owned(),
        condition_id: CONDITION.to_owned(),
        source: ReferenceMutationSource::RestResync,
        disposition: ReferenceDisposition::VerifiedRoot,
        connection_generation: Some(GENERATION),
        context: Some(root_context),
        before: root_state.clone(),
        after: root_state.clone(),
        barrier_reason: None,
    }];
    for (ordinal, (before, after)) in transitions.into_iter().enumerate() {
        let id = u64::try_from(ordinal).expect("small fixture") + 2;
        journal.push(ReferenceJournalRecord {
            replay_actions: None,
            bootstrap_origin: None,
            mutation_started_at_ms: None,
            schema_version: 1,
            run_id: RUN.to_owned(),
            causal_seq: id,
            asset_id: ASSET.to_owned(),
            condition_id: CONDITION.to_owned(),
            source: ReferenceMutationSource::WsPriceChange,
            disposition: ReferenceDisposition::VerifiedMutation,
            connection_generation: Some(GENERATION),
            context: Some(ws_context(id)),
            before,
            after,
            barrier_reason: None,
        });
    }
    if let Some((before, after)) = quiet_finalize_transition {
        let insert_at = prefix_count.saturating_add(2);
        for record in journal.iter_mut().skip(insert_at) {
            record.causal_seq = record.causal_seq.saturating_add(1);
        }
        journal.insert(
            insert_at,
            ReferenceJournalRecord {
                replay_actions: None,
                bootstrap_origin: None,
                mutation_started_at_ms: None,
                schema_version: 1,
                run_id: RUN.to_owned(),
                causal_seq: u64::try_from(insert_at).expect("small fixture") + 1,
                asset_id: ASSET.to_owned(),
                condition_id: CONDITION.to_owned(),
                source: ReferenceMutationSource::WsQuietFinalize,
                disposition: ReferenceDisposition::VerifiedMutation,
                connection_generation: Some(GENERATION),
                context: None,
                before,
                after,
                barrier_reason: None,
            },
        );
    }
    let journal_count = u64::try_from(journal.len()).expect("small fixture");

    let published_at_ms = 2_500;
    let view_version = 43;
    let top = ViewTopDocument {
        schema_version: 2,
        view_version,
        asset_id: ASSET.to_owned(),
        condition_id: CONDITION.to_owned(),
        timestamp: Some(converged_rest.timestamp.clone()),
        published_at_ms,
        sync_state: ViewSyncState::Synced,
        sync_reason: None,
        dirty_for_ms: None,
        last_verified_hash: Some(converged_rest.hash.clone()),
        best_bid: live.best_bid(),
        best_ask: live.best_ask(),
        spread: live.spread(),
    };
    let snapshot = ViewSnapshotDocument {
        schema_version: 2,
        view_version,
        asset_id: ASSET.to_owned(),
        condition_id: CONDITION.to_owned(),
        timestamp: converged_rest.timestamp.clone(),
        published_at_ms,
        sync_state: ViewSyncState::Synced,
        last_verified_hash: converged_rest.hash.clone(),
        verified_ws_hash_chain: live
            .verified_ws_hash_chain()
            .iter()
            .map(|entry| VerifiedWsHashEntry {
                timestamp: entry.timestamp.clone(),
                hash: entry.hash.clone(),
                proof_created_at_ms: entry.proof_created_at_ms,
                valid_until_ms: entry.valid_until_ms,
            })
            .collect(),
        bids: live.bids_by_depth().collect(),
        asks: live.asks_by_depth().collect(),
    };
    let recovery = live.recovery_token();
    let evidence = ReferenceEvidenceDocument {
        schema_version: 1,
        view_version,
        producer_instance_id: RUN.to_owned(),
        asset_id: ASSET.to_owned(),
        condition_id: CONDITION.to_owned(),
        published_at_ms,
        timestamp: converged_rest.timestamp.clone(),
        last_verified_hash: converged_rest.hash.clone(),
        recovery_token: ReferenceRecoveryToken {
            incarnation: recovery.incarnation,
            revision: recovery.revision,
        },
        global_invalidation_epoch: 3,
        ingress_fence: ReferenceIngressFence {
            started_at_ms: 2_500,
            ingress_seq: raw_count,
        },
        lineage: ReferenceLineageDescriptor {
            replay_dependency: None,
            root_input: None,
            status: ReferenceLineageStatus::Complete,
            lineage_truncated: false,
            run_id: RUN.to_owned(),
            connection_generation: Some(GENERATION),
            root_causal_seq: Some(1),
            tail_causal_seq: Some(journal_count),
            root_raw_record_id: Some(1),
            tail_raw_record_id: Some(raw_count),
            max_raw_record_id: Some(raw_count),
            raw_gap_epoch: Some(0),
            root_state: Some(root_state),
            tail_state: Some(convergence_state),
        },
        journal: ReferenceJournalCheckpoint {
            run_id: RUN.to_owned(),
            path: PathBuf::from("/evidence/source.reference-journal-v1.jsonl"),
            accepted_causal_seq: journal_count,
            persisted_causal_seq: journal_count,
            writer_alive: true,
            raw: RawRecordingCheckpoint {
                run_id: RUN.to_owned(),
                base_path: PathBuf::from("/evidence/source.jsonl"),
                index_path: PathBuf::from("/evidence/source.jsonl.index.jsonl"),
                accepted_record_id: raw_count,
                persisted_record_id: raw_count,
                ingress_started_seq: raw_count,
                ingress_completed_seq: raw_count,
                gap_epoch: 0,
                writer_alive: true,
            },
        },
    };
    let asset = ReferenceAssetRead {
        closed_prefix: None,
        retired_archive: Some(ReferenceRetiredArchiveIdentity {
            schema_version: 1,
            source: "crypto-hourly".to_owned(),
            producer_instance_id: RUN.to_owned(),
            archived_at_ms: published_at_ms,
            view_version,
            root_causal_seq: 1,
            payload_sha256: "1".repeat(64),
        }),
        top: Some(top),
        snapshot: Some(snapshot),
        evidence: Some(evidence),
    };
    let gate = |published_at_ms| ReferenceEvidenceGate {
        schema_version: 1,
        source: "crypto-hourly".to_owned(),
        producer_instance_id: RUN.to_owned(),
        published_at_ms,
        state: ReferenceEvidenceGateState::Ready,
        global_invalidation_epoch: 3,
        raw_gap_epoch: Some(0),
        writers_healthy: Some(true),
    };
    ReferenceForkVerificationInput {
        source: "crypto-hourly".to_owned(),
        expected_producer_instance_id: RUN.to_owned(),
        expected_root_causal_seq: 1,
        gate_first_read_at_ms: 2_650,
        gate_second_read_at_ms: 2_750,
        verified_at_ms: 2_800,
        gate_freshness_ms: 1_000,
        gate_first: Some(gate(2_600)),
        asset_first: asset.clone(),
        scan: ReferenceEvidenceScan {
            epoch_scoped: false,
            raw_index_range: stable_prefix(raw_count),
            journal_range: stable_prefix(journal_count),
            raw_segment_ranges: BTreeMap::from([(
                0,
                StableRangeWitness {
                    raw_start_line: 1,
                    ..stable_prefix(raw_count)
                },
            )]),
            raw_index_coverage: SequentialScanCoverage {
                scanned_from: 1,
                schema_version: 1,
                run_id: RUN.to_owned(),
                scanned_through: raw_count,
                sequence_complete: true,
                retained_mapping_records: raw_count,
                retained_target_records: raw_count - 1,
            },
            journal_coverage: SequentialScanCoverage {
                scanned_from: 1,
                schema_version: 1,
                run_id: RUN.to_owned(),
                scanned_through: journal_count,
                sequence_complete: true,
                retained_mapping_records: 0,
                retained_target_records: journal_count,
            },
            raw_index,
            raw_records,
            target_raw_events: (2..=raw_count)
                .map(|raw_record_id| RawTargetEvent {
                    raw_record_id,
                    event_ordinal: 0,
                })
                .collect(),
            journal,
        },
        asset_second: asset,
        gate_second: Some(gate(2_700)),
        observation: ReferenceForkObservation {
            asset_id: ASSET.to_owned(),
            condition_id: CONDITION.to_owned(),
            checked_at_ms: 1_000,
            ws_timestamp: ws_candidate.timestamp,
            ws_hash: ws_candidate.hash,
            view_version: view_version - 2,
            candidate_snapshot_published_at_ms: 950,
            candidate_verified_ws_hash_chain,
            rest_book: rest_fork,
        },
        convergence: ReferenceForkConvergence {
            validation_event_id: "validator-run:convergence".to_owned(),
            validation_sequence: 2,
            validation_round: 2,
            checked_at_ms: 2_000,
            view_version: view_version - 1,
            rest_book: converged_rest,
        },
    }
}

fn expired_prefix_fixture() -> ReferenceForkVerificationInput {
    let mut input = fixture_shape(1, true);
    input.observation.checked_at_ms = 5_100;
    input.observation.candidate_snapshot_published_at_ms = 200;
    let candidate_match = input
        .observation
        .candidate_verified_ws_hash_chain
        .iter_mut()
        .find(|entry| entry.hash == input.observation.rest_book.hash)
        .expect("derived candidate prefix exists");
    candidate_match.proof_created_at_ms = Some(100);
    candidate_match.valid_until_ms = Some(5_100);
    retime_fixture_after_expired_candidate(&mut input);
    input
}

fn retime_fixture_after_expired_candidate(input: &mut ReferenceForkVerificationInput) {
    input.convergence.checked_at_ms = 6_000;
    for asset in [&mut input.asset_first, &mut input.asset_second] {
        asset.top.as_mut().expect("top").published_at_ms = 6_500;
        asset.snapshot.as_mut().expect("snapshot").published_at_ms = 6_500;
        asset
            .retired_archive
            .as_mut()
            .expect("archive")
            .archived_at_ms = 6_500;
        let evidence = asset.evidence.as_mut().expect("evidence");
        evidence.published_at_ms = 6_500;
        evidence.ingress_fence.started_at_ms = 6_500;
    }
    input
        .gate_first
        .as_mut()
        .expect("first gate")
        .published_at_ms = 6_600;
    input
        .gate_second
        .as_mut()
        .expect("second gate")
        .published_at_ms = 6_700;
    input.gate_first_read_at_ms = 6_650;
    input.gate_second_read_at_ms = 6_750;
    input.verified_at_ms = 6_800;
}

fn assert_unresolved(
    input: &ReferenceForkVerificationInput,
    expected: ReconciliationFailureReason,
) {
    match verify_reference_fork(input) {
        ReferenceForkVerification::Unresolved { reasons } => {
            assert!(reasons.contains(&expected), "reasons={reasons:?}");
        }
        ReferenceForkVerification::Reconciled(proof) => {
            panic!("unexpected reconciliation: {proof:?}")
        }
    }
}

fn replace_synced_hash(state: &mut ReferenceBookState, hash: &str) {
    state.calculated_hash = Some(hash.to_owned());
    state.last_verified_hash = Some(hash.to_owned());
    state.sync_state = ReferenceSyncState::Synced {
        last_verified_hash: hash.to_owned(),
    };
}

fn preflight(input: &ReferenceForkVerificationInput) -> Result<(), ReconciliationFailureReason> {
    preflight_reference_fork(ReferenceForkPreflightInput {
        source: &input.source,
        expected_producer_instance_id: &input.expected_producer_instance_id,
        expected_root_causal_seq: input.expected_root_causal_seq,
        gate_first_read_at_ms: input.gate_first_read_at_ms,
        gate_freshness_ms: input.gate_freshness_ms,
        gate_first: input.gate_first.as_ref(),
        asset_first: &input.asset_first,
        observation: &input.observation,
        convergence: &input.convergence,
    })
}

fn append_persisted_unjournaled_event(
    input: &mut ReferenceForkVerificationInput,
    event: MarketEvent,
) {
    let next_id = input
        .scan
        .raw_index_coverage
        .scanned_through
        .saturating_add(1);
    let (index, raw) = raw_line(
        next_id,
        2_100_000,
        RecordingKind::WsEvent,
        serde_json::to_value(event).expect("unapplied target json"),
    );
    input.scan.raw_index.push(index);
    input.scan.raw_records.push(raw);
    input.scan.target_raw_events.push(RawTargetEvent {
        raw_record_id: next_id,
        event_ordinal: 0,
    });
    input.scan.raw_index_coverage.scanned_through = next_id;
    input.scan.raw_index_coverage.retained_mapping_records += 1;
    input.scan.raw_index_coverage.retained_target_records += 1;
    input.scan.raw_index_range.range_records = next_id;
    input
        .scan
        .raw_segment_ranges
        .get_mut(&0)
        .expect("segment")
        .range_records = next_id;
    for asset in [&mut input.asset_first, &mut input.asset_second] {
        let raw = &mut asset.evidence.as_mut().expect("evidence").journal.raw;
        raw.accepted_record_id = next_id;
        raw.persisted_record_id = next_id;
    }
}

fn repeat_candidate_state_with_quiet_finalize(input: &mut ReferenceForkVerificationInput) {
    let candidate_state = input.scan.journal[1].after.clone();
    for record in input.scan.journal.iter_mut().skip(2) {
        record.causal_seq = record.causal_seq.saturating_add(1);
    }
    input.scan.journal.insert(
        2,
        ReferenceJournalRecord {
            replay_actions: None,
            bootstrap_origin: None,
            mutation_started_at_ms: None,
            schema_version: 1,
            run_id: RUN.to_owned(),
            causal_seq: 3,
            asset_id: ASSET.to_owned(),
            condition_id: CONDITION.to_owned(),
            source: ReferenceMutationSource::WsQuietFinalize,
            disposition: ReferenceDisposition::VerifiedMutation,
            connection_generation: Some(GENERATION),
            context: None,
            before: candidate_state.clone(),
            after: candidate_state,
            barrier_reason: None,
        },
    );
    input.scan.journal_coverage.scanned_through += 1;
    input.scan.journal_coverage.retained_target_records += 1;
    input.scan.journal_range.range_records += 1;
    for asset in [&mut input.asset_first, &mut input.asset_second] {
        let evidence = asset.evidence.as_mut().expect("evidence");
        evidence.lineage.tail_causal_seq = evidence
            .lineage
            .tail_causal_seq
            .map(|value| value.saturating_add(1));
        evidence.journal.accepted_causal_seq += 1;
        evidence.journal.persisted_causal_seq += 1;
    }
}

#[test]
fn sha1_matches_standard_vectors() {
    assert_eq!(
        reference_raw_sha1(b""),
        "da39a3ee5e6b4b0d3255bfef95601890afd80709"
    );
    assert_eq!(
        reference_raw_sha1(b"abc"),
        "a9993e364706816aba3e25717850c26c9cd0d89d"
    );
}

#[test]
fn independently_replays_upstream_fork_and_higher_exact_convergence() {
    let input = fixture(false);
    preflight(&input).expect("valid Redis evidence passes negative-only preflight");
    let ReferenceForkVerification::Reconciled(proof) = verify_reference_fork(&input) else {
        panic!("valid fork must reconcile");
    };
    assert_eq!(proof.root_causal_seq, 1);
    assert_eq!(proof.candidate_causal_seq, 2);
    assert_eq!(proof.convergence_causal_seq, 3);
    assert_ne!(proof.ws_hash, proof.rest_hash);
}

#[test]
fn explicit_stop_keeps_completed_proof_and_refuses_a_cancelled_replay() {
    let input = fixture(false);
    let stop = pm_validator::ProofCancellation::default();
    let complete = pm_validator::verify_reference_fork_cancellable(&input, &stop);
    assert!(matches!(complete, ReferenceForkVerification::Reconciled(_)));
    stop.request_stop();
    let worker =
        std::thread::spawn(move || pm_validator::verify_reference_fork_cancellable(&input, &stop));
    assert!(
        matches!(worker.join().unwrap(), ReferenceForkVerification::Unresolved { reasons }
        if reasons == std::collections::BTreeSet::from([ReconciliationFailureReason::ShutdownRequested]))
    );
    assert!(matches!(complete, ReferenceForkVerification::Reconciled(_)));
}

#[test]
fn retired_proof_replays_ws_book_mutation_with_inherited_metadata() {
    let mut input = fixture(false);
    let mut payload = serde_json::to_value(&input.convergence.rest_book).unwrap();
    payload["event_type"] = serde_json::json!("book");
    for field in [
        "min_order_size",
        "tick_size",
        "neg_risk",
        "last_trade_price",
    ] {
        payload.as_object_mut().unwrap().remove(field);
    }
    let isolated = OrderBook::from_book_snapshot(
        &serde_json::from_value::<pm_core::types::events::BookEvent>(payload.clone()).unwrap(),
    );
    assert!(
        isolated.verified_view().is_err(),
        "metadata cannot be invented by a new root"
    );
    let (index, raw) = raw_line(3, 1_900_000, RecordingKind::WsEvent, payload.clone());
    input.scan.raw_index[2] = index;
    input.scan.raw_records[2] = raw;
    input.scan.journal[2].source = ReferenceMutationSource::WsBook;
    for asset in [&mut input.asset_first, &mut input.asset_second] {
        asset
            .snapshot
            .as_mut()
            .unwrap()
            .verified_ws_hash_chain
            .clear();
    }
    let result = verify_reference_fork(&input);
    let ReferenceForkVerification::Reconciled(proof) = result else {
        panic!(
            "complete retired proof must replay ordinary WS book from its prior state: {result:?}"
        );
    };
    assert_eq!(proof.root_causal_seq, 1);
    assert_eq!(proof.convergence_causal_seq, 3);

    let mut missing_chain = fixture(false);
    for asset in [
        &mut missing_chain.asset_first,
        &mut missing_chain.asset_second,
    ] {
        asset
            .snapshot
            .as_mut()
            .unwrap()
            .verified_ws_hash_chain
            .clear();
    }
    assert_unresolved(
        &missing_chain,
        ReconciliationFailureReason::ReplayVerifiedChainMismatch,
    );
    let mut invented_chain = input.clone();
    invented_chain
        .asset_first
        .snapshot
        .as_mut()
        .unwrap()
        .verified_ws_hash_chain = fixture(false)
        .asset_first
        .snapshot
        .unwrap()
        .verified_ws_hash_chain;
    invented_chain.asset_second = invented_chain.asset_first.clone();
    assert_unresolved(
        &invented_chain,
        ReconciliationFailureReason::ReplayVerifiedChainMismatch,
    );
    let mut wrong = input.clone();
    wrong.scan.journal[2].disposition = ReferenceDisposition::VerifiedRoot;
    assert_unresolved(&wrong, ReconciliationFailureReason::JournalInvalid);
    let mut wrong = input.clone();
    wrong.scan.journal[2].after.recovery_revision += 1;
    assert_unresolved(
        &wrong,
        ReconciliationFailureReason::JournalContinuityMismatch,
    );
    let mut wrong = input.clone();
    wrong.scan.journal[2].connection_generation = Some(GENERATION + 1);
    assert_unresolved(
        &wrong,
        ReconciliationFailureReason::JournalContinuityMismatch,
    );
    let mut wrong = input.clone();
    payload["last_trade_price"] = serde_json::json!("0.75");
    let (index, raw) = raw_line(3, 1_900_000, RecordingKind::WsEvent, payload);
    wrong.scan.raw_index[2] = index;
    wrong.scan.raw_records[2] = raw;
    assert_unresolved(&wrong, ReconciliationFailureReason::ReplayFailed);

    // Forge otherwise consistent witnesses for an identity switch followed by a switch back.
    // The raw payload identity must be rejected before the later book can hide that switch.
    for wrong_asset in [true, false] {
        let mut switched = input.clone();
        let mut other = input.convergence.rest_book.clone();
        if wrong_asset {
            other.asset_id = "other-asset".to_owned();
        } else {
            other.market = "other-condition".to_owned();
        }
        other.hash = generate_orderbook_summary_hash(&other).unwrap();
        let mut payload = serde_json::to_value(&other).unwrap();
        payload["event_type"] = serde_json::json!("book");
        let (index, raw) = raw_line(3, 1_900_000, RecordingKind::WsEvent, payload);
        switched.scan.raw_index[2] = index;
        switched.scan.raw_records[2] = raw;
        let mut other_state = switched.scan.journal[2].after.clone();
        other_state.calculated_hash = Some(other.hash.clone());
        other_state.last_verified_hash = Some(other.hash.clone());
        other_state.sync_state = ReferenceSyncState::Synced {
            last_verified_hash: other.hash,
        };
        switched.scan.journal[2].after = other_state.clone();
        let mut restored = input.scan.journal[2].clone();
        restored.causal_seq = 4;
        restored.context = Some(ws_context(4));
        restored.before = other_state;
        switched.scan.journal.push(restored);
        let mut payload = serde_json::to_value(&input.convergence.rest_book).unwrap();
        payload["event_type"] = serde_json::json!("book");
        let (index, raw) = raw_line(4, 1_950_000, RecordingKind::WsEvent, payload);
        switched.scan.raw_index.push(index);
        switched.scan.raw_records.push(raw);
        switched.scan.target_raw_events.push(RawTargetEvent {
            raw_record_id: 4,
            event_ordinal: 0,
        });
        switched.scan.raw_index_range = stable_prefix(4);
        switched.scan.journal_range = stable_prefix(4);
        switched.scan.raw_segment_ranges.insert(
            0,
            StableRangeWitness {
                raw_start_line: 1,
                ..stable_prefix(4)
            },
        );
        switched.scan.raw_index_coverage.scanned_through = 4;
        switched.scan.raw_index_coverage.retained_mapping_records = 4;
        switched.scan.raw_index_coverage.retained_target_records = 3;
        switched.scan.journal_coverage.scanned_through = 4;
        switched.scan.journal_coverage.retained_target_records = 4;
        let evidence = switched.asset_first.evidence.as_mut().unwrap();
        evidence.lineage.tail_causal_seq = Some(4);
        evidence.lineage.tail_raw_record_id = Some(4);
        evidence.lineage.max_raw_record_id = Some(4);
        evidence.journal.accepted_causal_seq = 4;
        evidence.journal.persisted_causal_seq = 4;
        evidence.journal.raw.accepted_record_id = 4;
        evidence.journal.raw.persisted_record_id = 4;
        evidence.journal.raw.ingress_started_seq = 4;
        evidence.journal.raw.ingress_completed_seq = 4;
        evidence.ingress_fence.ingress_seq = 4;
        switched.asset_second = switched.asset_first.clone();
        assert_unresolved(
            &switched,
            ReconciliationFailureReason::AssetIdentityMismatch,
        );
    }
}

#[test]
fn preflight_rejects_stale_or_unready_gate_before_scan() {
    let mut stale = fixture(false);
    stale.gate_first_read_at_ms = stale
        .gate_first
        .as_ref()
        .expect("gate")
        .published_at_ms
        .saturating_add(stale.gate_freshness_ms)
        .saturating_add(1);
    assert_eq!(
        preflight(&stale),
        Err(ReconciliationFailureReason::GateStale)
    );

    let mut unready = fixture(false);
    unready.gate_first.as_mut().expect("gate").state = ReferenceEvidenceGateState::Invalid;
    assert_eq!(
        preflight(&unready),
        Err(ReconciliationFailureReason::GateNotReady)
    );
}

#[test]
fn preflight_rejects_missing_or_invalid_asset_evidence_before_scan() {
    let mut awaiting = fixture(false);
    awaiting.asset_first.retired_archive = None;
    assert_eq!(
        preflight(&awaiting),
        Err(ReconciliationFailureReason::AwaitingRetiredEvidence)
    );

    let mut missing = fixture(false);
    missing.asset_first.evidence = None;
    assert_eq!(
        preflight(&missing),
        Err(ReconciliationFailureReason::RetiredEvidenceInvalid)
    );

    let mut pending = fixture(false);
    pending
        .asset_first
        .evidence
        .as_mut()
        .expect("evidence")
        .journal
        .accepted_causal_seq += 1;
    assert_eq!(
        preflight(&pending),
        Err(ReconciliationFailureReason::CheckpointInvalid)
    );
}

#[test]
fn gate_freshness_is_bound_to_each_read_completion_not_scan_completion() {
    let mut input = fixture(false);
    input
        .gate_second
        .as_mut()
        .expect("second gate")
        .published_at_ms = 100_000;
    input.gate_second_read_at_ms = 100_050;
    input.verified_at_ms = 100_060;

    assert!(matches!(
        verify_reference_fork(&input),
        ReferenceForkVerification::Reconciled(_)
    ));

    let mut stale_second = input;
    stale_second.gate_second_read_at_ms = 101_001;
    stale_second.verified_at_ms = 101_002;
    assert_unresolved(&stale_second, ReconciliationFailureReason::GateStale);
}

#[test]
fn gate_read_time_reversal_and_invalid_retired_identity_fail_closed() {
    let mut reversed = fixture(false);
    reversed.gate_first_read_at_ms = 2_800;
    reversed.gate_second_read_at_ms = 2_750;
    reversed.verified_at_ms = 2_900;
    assert_unresolved(&reversed, ReconciliationFailureReason::GateTimeInvalid);

    let mut bad_archive = fixture(false);
    bad_archive
        .asset_first
        .retired_archive
        .as_mut()
        .expect("retired archive")
        .producer_instance_id = "wrong-producer".to_owned();
    assert_eq!(
        preflight(&bad_archive),
        Err(ReconciliationFailureReason::RetiredEvidenceInvalid)
    );

    let mut bad_nested_schema = fixture(false);
    bad_nested_schema
        .asset_first
        .top
        .as_mut()
        .expect("retired top")
        .schema_version += 1;
    assert_eq!(
        preflight(&bad_nested_schema),
        Err(ReconciliationFailureReason::RetiredEvidenceInvalid),
        "unknown schemas inside an immutable archive are terminal archive corruption"
    );

    let mut bad_root = fixture(false);
    bad_root
        .asset_first
        .retired_archive
        .as_mut()
        .expect("retired archive")
        .root_causal_seq += 1;
    assert_eq!(
        preflight(&bad_root),
        Err(ReconciliationFailureReason::RetiredEvidenceInvalid)
    );

    let mut bad_digest = fixture(false);
    bad_digest
        .asset_first
        .retired_archive
        .as_mut()
        .expect("retired archive")
        .payload_sha256 = "not-a-sha256".to_owned();
    assert_eq!(
        preflight(&bad_digest),
        Err(ReconciliationFailureReason::RetiredEvidenceInvalid)
    );

    let mut producer_rollover = fixture(false);
    for gate in [
        producer_rollover.gate_first.as_mut().expect("first gate"),
        producer_rollover.gate_second.as_mut().expect("second gate"),
    ] {
        gate.producer_instance_id = "producer-b".to_owned();
    }
    assert_eq!(
        preflight(&producer_rollover),
        Err(ReconciliationFailureReason::GateChanged),
        "a new producer gate cannot authorize the candidate producer's archive"
    );
}

#[test]
fn preflight_marks_a_lineage_root_after_the_candidate_as_absent() {
    let mut input = fixture(false);
    input
        .asset_first
        .evidence
        .as_mut()
        .expect("evidence")
        .lineage
        .root_state
        .as_mut()
        .expect("root state")
        .timestamp = Some("111".to_owned());
    assert_eq!(
        preflight(&input),
        Err(ReconciliationFailureReason::CandidateNotFound)
    );

    input
        .asset_first
        .evidence
        .as_mut()
        .expect("evidence")
        .lineage
        .root_state
        .as_mut()
        .expect("root state")
        .timestamp = Some("not-comparable".to_owned());
    preflight(&input).expect("an incomparable timestamp cannot prove candidate absence");
}

#[test]
fn preflight_reuses_candidate_and_convergence_self_verification() {
    let mut bad_candidate = fixture(false);
    bad_candidate.observation.rest_book.hash = "0".repeat(40);
    assert_eq!(
        preflight(&bad_candidate),
        Err(ReconciliationFailureReason::RestNotSelfVerified)
    );

    let mut bad_convergence = fixture(false);
    bad_convergence.convergence.rest_book.hash = "0".repeat(40);
    assert_eq!(
        preflight(&bad_convergence),
        Err(ReconciliationFailureReason::ConvergenceNotExact)
    );
}

#[test]
fn append_after_captured_prefix_is_allowed() {
    let mut input = fixture(false);
    input.scan.raw_index_range.second_file_len = 10_000;
    input.scan.journal_range.second_file_len = 20_000;
    input
        .scan
        .raw_segment_ranges
        .get_mut(&0)
        .expect("segment")
        .second_file_len = 30_000;
    assert!(matches!(
        verify_reference_fork(&input),
        ReferenceForkVerification::Reconciled(_)
    ));
}

#[test]
fn stable_prefix_rejects_truncate_replace_and_prefix_mutation() {
    let mut truncated = fixture(false);
    truncated.scan.journal_range.second_file_len = 99;
    assert_unresolved(&truncated, ReconciliationFailureReason::StablePrefixChanged);

    let mut replaced = fixture(false);
    replaced.scan.raw_index_range.second_inode += 1;
    assert_unresolved(&replaced, ReconciliationFailureReason::StablePrefixChanged);

    let mut changed = fixture(false);
    changed.scan.raw_index_range.second_range_sha256 =
        "da39a3ee5e6b4b0d3255bfef95601890afd80709".to_owned();
    assert_unresolved(&changed, ReconciliationFailureReason::StablePrefixChanged);
}

#[test]
fn impossible_ranges_and_legacy_raw_seek_fail_closed() {
    let mut impossible = fixture(false);
    impossible.scan.raw_index_range.range_end_exclusive = 1;
    assert_unresolved(
        &impossible,
        ReconciliationFailureReason::StablePrefixChanged,
    );
    let mut legacy_seek = fixture(false);
    let raw = legacy_seek.scan.raw_segment_ranges.get_mut(&0).unwrap();
    raw.range_start = 1;
    raw.raw_start_line = 2;
    assert_unresolved(
        &legacy_seek,
        ReconciliationFailureReason::StablePrefixChanged,
    );
    let mut extra_segment = fixture(false);
    extra_segment.scan.epoch_scoped = true;
    let mut raw = extra_segment.scan.raw_segment_ranges[&0].clone();
    raw.range_start = 1;
    raw.raw_start_line = 2;
    extra_segment.scan.raw_segment_ranges.insert(1, raw);
    assert_unresolved(
        &extra_segment,
        ReconciliationFailureReason::StablePrefixChanged,
    );
}

#[test]
fn raw_event_without_causal_apply_is_unresolved() {
    let mut input = fixture(false);
    input.scan.target_raw_events.push(RawTargetEvent {
        raw_record_id: 2,
        event_ordinal: 1,
    });
    input.scan.raw_index_coverage.retained_target_records += 1;
    assert_unresolved(&input, ReconciliationFailureReason::RawEventUnjournaled);
}

#[test]
fn persisted_target_after_lineage_tail_is_unresolved() {
    let mut input = fixture(false);
    let event = change("121", "9", &book("121", "9").hash);
    append_persisted_unjournaled_event(&mut input, MarketEvent::PriceChange(event));
    assert_unresolved(&input, ReconciliationFailureReason::RawEventUnjournaled);
}

#[test]
fn persisted_market_resolution_without_barrier_is_unresolved() {
    let mut input = fixture(false);
    append_persisted_unjournaled_event(
        &mut input,
        MarketEvent::MarketResolved(MarketResolvedEvent {
            id: "resolved-1".to_owned(),
            market: CONDITION.to_owned(),
            assets_ids: vec![ASSET.to_owned()],
            winning_asset_id: ASSET.to_owned(),
            winning_outcome: "Yes".to_owned(),
            event_message: None,
            timestamp: "121".to_owned(),
            tags: Vec::new(),
        }),
    );
    assert_unresolved(&input, ReconciliationFailureReason::RawEventUnjournaled);
}

#[test]
fn replay_stage_reason_codes_are_stable() {
    let cases = [
        (
            ReconciliationFailureReason::ReplayRootStateMismatch,
            "replay_root_state_mismatch",
        ),
        (
            ReconciliationFailureReason::ReplayTransitionBeforeMismatch,
            "replay_transition_before_mismatch",
        ),
        (
            ReconciliationFailureReason::ReplayTransitionAfterMismatch,
            "replay_transition_after_mismatch",
        ),
        (
            ReconciliationFailureReason::ReplayMaterializedTailMismatch,
            "replay_materialized_tail_mismatch",
        ),
        (
            ReconciliationFailureReason::ReplayVerifiedChainMismatch,
            "replay_verified_chain_mismatch",
        ),
        (
            ReconciliationFailureReason::ReplayResponseMetadataMismatch,
            "replay_response_metadata_mismatch",
        ),
        (
            ReconciliationFailureReason::ReplayResponseHashMismatch,
            "replay_response_hash_mismatch",
        ),
    ];
    for (reason, expected) in cases {
        assert_eq!(reason.code(), expected);
    }
}

#[test]
fn wrong_root_state_reports_root_stage() {
    let mut input = fixture(false);
    let wrong = "0000000000000000000000000000000000000000";
    let mut wrong_root = input.scan.journal[0].after.clone();
    replace_synced_hash(&mut wrong_root, wrong);
    input.scan.journal[0].after = wrong_root.clone();
    input.scan.journal[1].before = wrong_root.clone();
    for asset in [&mut input.asset_first, &mut input.asset_second] {
        asset
            .evidence
            .as_mut()
            .expect("evidence")
            .lineage
            .root_state = Some(wrong_root.clone());
    }
    assert_unresolved(&input, ReconciliationFailureReason::ReplayRootStateMismatch);
}

#[test]
fn wrong_apply_state_reports_transition_after_stage() {
    let mut input = fixture(false);
    let wrong = "0000000000000000000000000000000000000000";
    replace_synced_hash(&mut input.scan.journal[1].after, wrong);
    input.scan.journal[2].before = input.scan.journal[1].after.clone();
    assert_unresolved(
        &input,
        ReconciliationFailureReason::ReplayTransitionAfterMismatch,
    );
}

#[test]
fn wrong_materialized_depth_reports_tail_stage() {
    let mut input = fixture(false);
    for asset in [&mut input.asset_first, &mut input.asset_second] {
        asset.snapshot.as_mut().expect("snapshot").bids[0].size = size("11");
    }
    assert_unresolved(
        &input,
        ReconciliationFailureReason::ReplayMaterializedTailMismatch,
    );
}

#[test]
fn wrong_verified_chain_metadata_reports_chain_stage() {
    let mut input = fixture(false);
    for asset in [&mut input.asset_first, &mut input.asset_second] {
        asset
            .snapshot
            .as_mut()
            .expect("snapshot")
            .verified_ws_hash_chain
            .last_mut()
            .expect("chain tail")
            .proof_created_at_ms = Some(1);
    }
    assert_unresolved(
        &input,
        ReconciliationFailureReason::ReplayVerifiedChainMismatch,
    );
}

#[test]
fn prior_verified_ws_prefix_is_not_an_upstream_fork() {
    let input = fixture(true);
    assert_unresolved(&input, ReconciliationFailureReason::IntraBatchPrefix);
}

#[test]
fn evicted_verified_prefix_history_fails_closed() {
    let input = fixture_with_prefix_count(65);
    assert_eq!(
        preflight(&input),
        Err(ReconciliationFailureReason::PrefixEvidenceTruncated)
    );
    assert_unresolved(&input, ReconciliationFailureReason::PrefixEvidenceTruncated);
}

#[test]
fn expired_derived_prefix_is_separate_from_upstream_and_deadline_is_exclusive() {
    let input = expired_prefix_fixture();
    preflight(&input).expect("deadline equality is expired and scan eligible");
    let ReferenceForkVerification::Reconciled(proof) = verify_reference_fork(&input) else {
        panic!("expired authorized prefix must reconcile");
    };
    let ReferenceForkClassification::ExpiredAuthorizedPrefix(witness) = &proof.classification
    else {
        panic!("expired prefix must not be labelled upstream");
    };
    assert_eq!(witness.chains.replay_candidate_states.len(), 1);
    assert_eq!(witness.candidate_match.valid_until_ms, Some(5_100));
    assert_eq!(witness.candidate_match_index, 0);
    assert_eq!(witness.replay_match_index, 0);

    let mut before_deadline = input;
    before_deadline.observation.checked_at_ms = 5_099;
    assert_eq!(
        preflight(&before_deadline),
        Err(ReconciliationFailureReason::PrefixStillAuthorized)
    );

    for checked_at_ms in [5_291, 5_529] {
        let mut observed_late = expired_prefix_fixture();
        observed_late.observation.checked_at_ms = checked_at_ms;
        assert!(matches!(
            verify_reference_fork(&observed_late),
            ReferenceForkVerification::Reconciled(proof)
                if matches!(proof.classification, ReferenceForkClassification::ExpiredAuthorizedPrefix(_))
        ));
    }
}

#[test]
fn expired_prefix_candidate_metadata_fails_closed_before_replay() {
    let mut wrong_ttl = expired_prefix_fixture();
    wrong_ttl.observation.candidate_verified_ws_hash_chain[0].valid_until_ms = Some(5_099);
    assert_eq!(
        preflight(&wrong_ttl),
        Err(ReconciliationFailureReason::PrefixMetadataInvalid)
    );

    let mut created_after_check = expired_prefix_fixture();
    created_after_check
        .observation
        .candidate_snapshot_published_at_ms = 6_000;
    created_after_check
        .observation
        .candidate_verified_ws_hash_chain[0]
        .proof_created_at_ms = Some(5_200);
    created_after_check
        .observation
        .candidate_verified_ws_hash_chain[0]
        .valid_until_ms = Some(10_200);
    assert_eq!(
        preflight(&created_after_check),
        Err(ReconciliationFailureReason::PrefixMetadataInvalid)
    );

    let mut malformed_pair = expired_prefix_fixture();
    malformed_pair.observation.candidate_verified_ws_hash_chain[0].valid_until_ms = None;
    assert_eq!(
        preflight(&malformed_pair),
        Err(ReconciliationFailureReason::PrefixMetadataInvalid)
    );
}

#[test]
fn candidate_and_replay_prefix_matches_must_agree_exactly_once() {
    let mut candidate_only = fixture(false);
    candidate_only
        .observation
        .candidate_verified_ws_hash_chain
        .insert(
            0,
            VerifiedWsHashEntry {
                timestamp: candidate_only.observation.ws_timestamp.clone(),
                hash: candidate_only.observation.rest_book.hash.clone(),
                proof_created_at_ms: Some(100),
                valid_until_ms: Some(5_100),
            },
        );
    candidate_only
        .observation
        .candidate_snapshot_published_at_ms = 200;
    candidate_only.observation.checked_at_ms = 5_100;
    retime_fixture_after_expired_candidate(&mut candidate_only);
    assert_unresolved(
        &candidate_only,
        ReconciliationFailureReason::PrefixClassificationMismatch,
    );

    let mut replay_only = fixture(true);
    replay_only
        .observation
        .candidate_verified_ws_hash_chain
        .remove(0);
    preflight(&replay_only).expect("candidate side alone remains upstream eligible");
    assert_unresolved(
        &replay_only,
        ReconciliationFailureReason::PrefixClassificationMismatch,
    );
}

#[test]
fn replay_chain_at_retention_capacity_fails_even_with_short_candidate_chain() {
    let mut input = fixture_with_prefix_count(65);
    let tail = input
        .observation
        .candidate_verified_ws_hash_chain
        .last()
        .expect("tail")
        .clone();
    input.observation.candidate_verified_ws_hash_chain = vec![tail];
    preflight(&input).expect("short candidate chain can proceed to replay");
    assert_unresolved(&input, ReconciliationFailureReason::PrefixEvidenceTruncated);
}

#[test]
fn repeated_replay_candidate_state_is_ambiguous_not_last_match_wins() {
    let mut input = fixture(false);
    repeat_candidate_state_with_quiet_finalize(&mut input);
    assert_unresolved(&input, ReconciliationFailureReason::CandidateStateAmbiguous);
}

#[test]
fn empty_candidate_chain_is_missing_evidence_not_a_benefit() {
    let mut empty_candidate = fixture(false);
    empty_candidate
        .observation
        .candidate_verified_ws_hash_chain
        .clear();
    assert_eq!(
        preflight(&empty_candidate),
        Err(ReconciliationFailureReason::PrefixEvidenceMissing)
    );
}

#[test]
fn barrier_resync_or_generation_change_is_unresolved() {
    let mut barrier = fixture(false);
    barrier.scan.journal[1].disposition = ReferenceDisposition::Barrier;
    barrier.scan.journal[1].barrier_reason = Some("rest_resync_begin".to_owned());
    assert_unresolved(&barrier, ReconciliationFailureReason::JournalBarrier);

    let mut generation = fixture(false);
    generation.scan.journal[1].connection_generation = Some(GENERATION + 1);
    assert_unresolved(
        &generation,
        ReconciliationFailureReason::JournalContinuityMismatch,
    );

    let mut recovery = fixture(false);
    recovery.scan.journal[1].after.recovery_revision = recovery.scan.journal[1]
        .after
        .recovery_revision
        .saturating_add(1);
    recovery.scan.journal[2].before = recovery.scan.journal[1].after.clone();
    assert_unresolved(
        &recovery,
        ReconciliationFailureReason::JournalContinuityMismatch,
    );
}

#[test]
fn recorder_gap_bad_hash_and_missing_evidence_fail_closed() {
    let mut gap = fixture(false);
    gap.scan.raw_index_coverage.sequence_complete = false;
    assert_unresolved(&gap, ReconciliationFailureReason::RawIndexInvalid);

    let mut bad_hash = fixture(false);
    bad_hash.scan.raw_records[1].exact_json.push(b' ');
    assert_unresolved(&bad_hash, ReconciliationFailureReason::RawDigestMismatch);

    let mut missing = fixture(false);
    missing.asset_first.evidence = None;
    missing.asset_second.evidence = None;
    assert_unresolved(
        &missing,
        ReconciliationFailureReason::RetiredEvidenceInvalid,
    );
}

#[test]
fn no_higher_exact_convergence_is_unresolved() {
    let mut input = fixture(false);
    input.convergence.rest_book = book("110", "6");
    assert_unresolved(&input, ReconciliationFailureReason::ConvergenceNotHigher);
}

#[test]
fn changed_gate_or_asset_double_read_is_unresolved() {
    let mut gate = fixture(false);
    gate.gate_second
        .as_mut()
        .expect("gate")
        .global_invalidation_epoch += 1;
    assert_unresolved(&gate, ReconciliationFailureReason::GateChanged);

    let mut asset = fixture(false);
    asset
        .asset_second
        .evidence
        .as_mut()
        .expect("evidence")
        .view_version += 1;
    assert_unresolved(&asset, ReconciliationFailureReason::AssetReadChanged);

    let mut archive_bytes = fixture(false);
    archive_bytes
        .asset_second
        .retired_archive
        .as_mut()
        .expect("retired archive")
        .payload_sha256 = "2".repeat(64);
    assert_unresolved(
        &archive_bytes,
        ReconciliationFailureReason::AssetReadChanged,
    );
}

#[test]
fn ingress_fence_must_start_after_convergence_and_checkpoint_must_be_drained() {
    let mut overlapping = fixture(false);
    let convergence_checked_at_ms = overlapping.convergence.checked_at_ms;
    for asset in [&mut overlapping.asset_first, &mut overlapping.asset_second] {
        asset
            .evidence
            .as_mut()
            .expect("evidence")
            .ingress_fence
            .started_at_ms = convergence_checked_at_ms;
    }
    assert_unresolved(&overlapping, ReconciliationFailureReason::GateTimeInvalid);

    let mut published_before_fence = fixture(false);
    for asset in [
        &mut published_before_fence.asset_first,
        &mut published_before_fence.asset_second,
    ] {
        let evidence = asset.evidence.as_mut().expect("evidence");
        evidence.published_at_ms = evidence.ingress_fence.started_at_ms.saturating_sub(1);
        asset.top.as_mut().expect("top").published_at_ms = evidence.published_at_ms;
        asset.snapshot.as_mut().expect("snapshot").published_at_ms = evidence.published_at_ms;
        asset
            .retired_archive
            .as_mut()
            .expect("retired archive")
            .archived_at_ms = evidence.published_at_ms;
    }
    assert_unresolved(
        &published_before_fence,
        ReconciliationFailureReason::GateTimeInvalid,
    );

    let mut raw_pending = fixture(false);
    for asset in [&mut raw_pending.asset_first, &mut raw_pending.asset_second] {
        asset
            .evidence
            .as_mut()
            .expect("evidence")
            .journal
            .raw
            .accepted_record_id += 1;
    }
    assert_unresolved(&raw_pending, ReconciliationFailureReason::CheckpointInvalid);

    let mut ingress_pending = fixture(false);
    for asset in [
        &mut ingress_pending.asset_first,
        &mut ingress_pending.asset_second,
    ] {
        asset
            .evidence
            .as_mut()
            .expect("evidence")
            .journal
            .raw
            .ingress_started_seq += 1;
    }
    assert_unresolved(
        &ingress_pending,
        ReconciliationFailureReason::CheckpointInvalid,
    );

    let mut journal_pending = fixture(false);
    for asset in [
        &mut journal_pending.asset_first,
        &mut journal_pending.asset_second,
    ] {
        asset
            .evidence
            .as_mut()
            .expect("evidence")
            .journal
            .accepted_causal_seq += 1;
    }
    assert_unresolved(
        &journal_pending,
        ReconciliationFailureReason::CheckpointInvalid,
    );
}
