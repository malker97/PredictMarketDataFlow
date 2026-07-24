use std::io::Cursor;

use pm_core::types::events::{MarketEvent, PriceChange, PriceChangeEvent, Side};
use pm_core::types::recording::{RecordingKind, RecordingLine};
use pm_core::types::rest::OrderBookResponse;
use pm_core::types::{BookLevel, Price, Size};
use pm_orderbook::replay::{
    OrderBookReplayer, ReplaySnapshot, ReplaySyncState, ReplayTransitionReason, SnapshotExpectation,
};
use pm_orderbook::{
    generate_orderbook_summary_hash, ApplyOutcome, DirtyReason, OrderBook, SyncStateKind,
};

const MARKET: &str = "0xaabbcc";
const ASSET_ID: &str = "100";

fn price(value: &str) -> Price {
    value.parse().expect("test price must be valid")
}

fn size(value: &str) -> Size {
    value.parse().expect("test size must be valid")
}

fn level(price_value: &str, size_value: &str) -> BookLevel {
    BookLevel {
        price: price(price_value),
        size: size(size_value),
    }
}

fn signed_snapshot(
    timestamp: &str,
    bids: Vec<BookLevel>,
    asks: Vec<BookLevel>,
) -> OrderBookResponse {
    let mut snapshot = OrderBookResponse {
        market: MARKET.to_owned(),
        asset_id: ASSET_ID.to_owned(),
        timestamp: timestamp.to_owned(),
        hash: String::new(),
        bids,
        asks,
        min_order_size: size("100"),
        tick_size: price("0.01"),
        neg_risk: false,
        last_trade_price: Some(price("0.5").into()),
    };
    snapshot.hash =
        generate_orderbook_summary_hash(&snapshot).expect("test snapshot must be hashable");
    snapshot
}

fn change(
    timestamp: &str,
    price_value: &str,
    size_value: &str,
    side: Side,
    hash: &str,
    best_bid: &str,
    best_ask: &str,
) -> PriceChangeEvent {
    PriceChangeEvent {
        market: MARKET.to_owned(),
        price_changes: vec![PriceChange {
            asset_id: ASSET_ID.to_owned(),
            price: price(price_value),
            size: size(size_value),
            side,
            hash: Some(hash.to_owned()),
            best_bid: Some(price(best_bid)),
            best_ask: Some(price(best_ask)),
        }],
        timestamp: timestamp.to_owned(),
    }
}

fn rest_line(recv_ts_us: u64, snapshot: &OrderBookResponse) -> RecordingLine {
    RecordingLine::new(
        recv_ts_us,
        RecordingKind::RestBook,
        serde_json::to_value(snapshot).unwrap(),
    )
}

fn ws_line(recv_ts_us: u64, event: MarketEvent) -> RecordingLine {
    RecordingLine::new(
        recv_ts_us,
        RecordingKind::WsEvent,
        serde_json::to_value(event).unwrap(),
    )
}

fn jsonl(lines: &[RecordingLine]) -> String {
    let mut output = String::new();
    for line in lines {
        output.push_str(&serde_json::to_string(line).unwrap());
        output.push('\n');
    }
    output
}

fn run(lines: &[RecordingLine]) -> pm_orderbook::replay::ReplayReport {
    let input = jsonl(lines);
    let mut replayer = OrderBookReplayer::default();
    replayer
        .replay(Cursor::new(input.as_bytes()))
        .expect("replay must succeed")
}

struct Fixture {
    full_stream: Vec<RecordingLine>,
    expected_after_each_full_line: Vec<ReplaySnapshot>,
    recovery_line: RecordingLine,
    expected_recovery: ReplaySnapshot,
}

fn fixture() -> Fixture {
    // This is the T1.3 py-clob-client golden vector, extended with two coherent increments.
    let initial = signed_snapshot(
        "123456789",
        vec![level("0.3", "100"), level("0.4", "100")],
        vec![level("0.6", "100"), level("0.7", "100")],
    );
    assert_eq!(initial.hash, "0458ea5755c9f73d64a14636fa5c36ed460ec394");

    let after_first = signed_snapshot(
        "123456790",
        vec![level("0.3", "100"), level("0.4", "100"), level("0.5", "80")],
        vec![level("0.6", "100"), level("0.7", "100")],
    );
    let first_change = change(
        "123456790",
        "0.5",
        "80",
        Side::Buy,
        &after_first.hash,
        "0.5",
        "0.6",
    );

    let after_second = signed_snapshot(
        "123456791",
        vec![level("0.3", "100"), level("0.4", "100"), level("0.5", "80")],
        vec![level("0.6", "110"), level("0.7", "100")],
    );
    let second_change = change(
        "123456791",
        "0.6",
        "110",
        Side::Sell,
        &after_second.hash,
        "0.5",
        "0.6",
    );

    let recovered = signed_snapshot(
        "123456792",
        vec![level("0.3", "100"), level("0.4", "100"), level("0.5", "80")],
        vec![level("0.6", "110"), level("0.7", "100")],
    );

    let mut expected_book = OrderBook::from_book_snapshot(&initial);
    let expected_initial = ReplaySnapshot::from_book(&expected_book);
    assert_eq!(
        expected_book.apply_price_change_checked(&first_change),
        ApplyOutcome::Applied {
            levels: 1,
            verified: true
        }
    );
    let expected_after_first = ReplaySnapshot::from_book(&expected_book);
    assert_eq!(
        expected_book.apply_price_change_checked(&second_change),
        ApplyOutcome::Applied {
            levels: 1,
            verified: true
        }
    );
    let expected_after_second = ReplaySnapshot::from_book(&expected_book);
    let expected_recovery = ReplaySnapshot::from_book(&OrderBook::from_book_snapshot(&recovered));

    Fixture {
        full_stream: vec![
            rest_line(1_000_000, &initial),
            ws_line(1_000_001, MarketEvent::PriceChange(first_change)),
            ws_line(1_000_002, MarketEvent::PriceChange(second_change)),
        ],
        expected_after_each_full_line: vec![
            expected_initial,
            expected_after_first,
            expected_after_second,
        ],
        recovery_line: rest_line(1_000_003, &recovered),
        expected_recovery,
    }
}

#[test]
fn normal_full_replay_is_synced_after_every_line() {
    let fixture = fixture();
    let input = jsonl(&fixture.full_stream);
    let expectations: Vec<_> = fixture
        .expected_after_each_full_line
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, snapshot)| SnapshotExpectation::new(index + 1, snapshot))
        .collect();
    let mut replayer = OrderBookReplayer::default();

    let report = replayer
        .replay_with_expectations(Cursor::new(input.as_bytes()), &expectations)
        .unwrap();

    assert_eq!(report.lines_processed, 3);
    assert_eq!(report.applied_updates, 3);
    assert_eq!(report.rejected_updates, 0);
    assert_eq!(report.unverified_updates, 0);
    assert_eq!(report.ignored_updates, 0);
    assert!(matches!(report.final_state, ReplaySyncState::Synced { .. }));
    assert_eq!(report.state_transitions.len(), 1);
    assert_eq!(report.state_transitions[0].sequence, 1);
    assert_eq!(report.state_transitions[0].line_number, 1);
    assert_eq!(report.state_transitions[0].from, SyncStateKind::Resyncing);
    assert_eq!(report.state_transitions[0].to, SyncStateKind::Synced);
    assert!(report
        .state_transitions
        .iter()
        .all(|transition| transition.to != SyncStateKind::Dirty));
    report
        .assert_final_snapshot(&fixture.expected_after_each_full_line[2])
        .unwrap();
}

#[test]
fn dropped_increment_triggers_hash_mismatch_and_dirty() {
    let fixture = fixture();
    let mut dropped_stream = fixture.full_stream;
    let dropped_line = dropped_stream.remove(1);
    assert_eq!(dropped_line.kind, RecordingKind::WsEvent);

    let report = run(&dropped_stream);

    assert_eq!(report.applied_updates, 2);
    assert_eq!(report.rejected_updates, 0);
    assert_eq!(report.unverified_updates, 1);
    assert!(matches!(
        report.final_state,
        ReplaySyncState::Dirty {
            reason: DirtyReason::HashMismatch { .. }
        }
    ));
    assert_eq!(report.state_transitions.len(), 3);
    assert_eq!(report.state_transitions[1].to, SyncStateKind::Pending);
    assert!(matches!(
        report.state_transitions[1].reason,
        ReplayTransitionReason::BatchPending { .. }
    ));
    let mismatch = &report.state_transitions[2];
    assert_eq!(mismatch.sequence, 3);
    assert_eq!(mismatch.line_number, 2);
    assert_eq!(mismatch.from, SyncStateKind::Pending);
    assert_eq!(mismatch.to, SyncStateKind::Dirty);
    assert!(matches!(
        mismatch.reason,
        ReplayTransitionReason::BecameDirty {
            reason: DirtyReason::HashMismatch { .. }
        }
    ));
}

#[test]
fn rest_snapshot_recovers_dirty_through_resyncing_to_synced() {
    let fixture = fixture();
    let mut recovery_stream = fixture.full_stream;
    recovery_stream.remove(1);
    recovery_stream.push(fixture.recovery_line);
    let input = jsonl(&recovery_stream);
    let expectation = SnapshotExpectation::new(3, fixture.expected_recovery.clone());
    let mut replayer = OrderBookReplayer::default();

    let report = replayer
        .replay_with_expectations(Cursor::new(input.as_bytes()), &[expectation])
        .unwrap();

    assert_eq!(report.applied_updates, 3);
    assert_eq!(report.rejected_updates, 0);
    assert_eq!(report.unverified_updates, 1);
    assert!(matches!(report.final_state, ReplaySyncState::Synced { .. }));
    assert_eq!(report.state_transitions.len(), 5);
    assert_eq!(
        report
            .state_transitions
            .iter()
            .map(|transition| (transition.line_number, transition.from, transition.to))
            .collect::<Vec<_>>(),
        vec![
            (1, SyncStateKind::Resyncing, SyncStateKind::Synced),
            (2, SyncStateKind::Synced, SyncStateKind::Pending),
            (3, SyncStateKind::Pending, SyncStateKind::Dirty),
            (3, SyncStateKind::Dirty, SyncStateKind::Resyncing),
            (3, SyncStateKind::Resyncing, SyncStateKind::Synced),
        ]
    );
    assert!(matches!(
        report.state_transitions[3].reason,
        ReplayTransitionReason::ResyncStarted { .. }
    ));
    assert!(matches!(
        report.state_transitions[4].reason,
        ReplayTransitionReason::HashVerified { .. }
    ));
    report
        .assert_final_snapshot(&fixture.expected_recovery)
        .unwrap();
}

#[test]
fn replaying_identical_input_twice_is_deterministic() {
    let fixture = fixture();
    let mut stream = fixture.full_stream;
    stream.remove(1);
    stream.push(fixture.recovery_line);

    let first = run(&stream);
    let second = run(&stream);

    assert_eq!(first.applied_updates, second.applied_updates);
    assert_eq!(first.rejected_updates, second.rejected_updates);
    assert_eq!(first.unverified_updates, second.unverified_updates);
    assert_eq!(first.state_transitions, second.state_transitions);
    assert_eq!(first.final_snapshot, second.final_snapshot);
    assert_eq!(first, second);
}
