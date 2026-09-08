#!/usr/bin/env python3
"""Fail-closed audit of every complete round in an explicit AWS validator run."""

from __future__ import annotations

import argparse
import collections
import json
import sys
from pathlib import Path

VALID_RECORD_TYPES = frozenset({"validation", "summary"})
VALID_VERDICTS = frozenset(
    {
        "EXACT",
        "REFERENCE_STALE",
        "DRIFT",
        "VIEW_DIRTY",
        "VIEW_STALE",
        "UNAVAILABLE",
        "RACE_INCONCLUSIVE",
    }
)
VALID_CONTENT_COMPARISONS = frozenset(
    {"EXACT", "REFERENCE_STALE", "MISMATCH", "NOT_COMPARABLE"}
)


class AuditFailure(RuntimeError):
    """A deployment-gate invariant was not satisfied."""


def require(condition: bool, message: object) -> None:
    if not condition:
        raise AuditFailure(str(message))


# BEGIN CATALOG RETIREMENT V1 -- keep standalone consumers identical.
def valid_catalog_retirement(record, expected_assets=None):
    """Accept only the captured retirement race; never count it as content-resolved."""
    reason = "catalog_retired_during_round"
    witness = record.get("catalog_retirement")
    reasons = record.get("reason_codes", [])
    if not isinstance(reasons, list):
        return False
    if witness is None and reason not in reasons:
        return True
    try:
        def keys(value, names):
            return isinstance(value, dict) and set(value) == set(names.split())

        def integer(value, minimum=0, maximum=2**64 - 1):
            return type(value) is int and minimum <= value <= maximum

        def fresh(published, read_at, limit):
            return integer(published, 1) and integer(read_at, published) and read_at - published <= limit

        def catalog(value, source, limit):
            assets = value["asset_ids"]
            return (keys(value, "schema_version source published_at_ms asset_ids read_at_ms")
                    and type(value["schema_version"]) is int and value["schema_version"] == 2
                    and value["source"] == source and isinstance(assets, list) and bool(assets)
                    and all(isinstance(a, str) and a for a in assets)
                    and assets == sorted(set(assets))
                    and fresh(value["published_at_ms"], value["read_at_ms"], limit))

        def identity(value, source, limit):
            gate = value["gate"]
            return (keys(value, "epoch_before epoch_after gate started_at_ms completed_at_ms")
                    and integer(value["epoch_before"], 1)
                    and type(value["epoch_after"]) is int and value["epoch_after"] == value["epoch_before"]
                    and integer(value["started_at_ms"]) and integer(value["completed_at_ms"], value["started_at_ms"])
                    and keys(gate, "schema_version source producer_instance_id published_at_ms state global_invalidation_epoch raw_gap_epoch writers_healthy")
                    and type(gate["schema_version"]) is int and gate["schema_version"] == 1
                    and gate["source"] == source and isinstance(gate["producer_instance_id"], str)
                    and bool(gate["producer_instance_id"]) and gate["state"] == "ready"
                    and gate["writers_healthy"] is True and integer(gate["raw_gap_epoch"])
                    and integer(gate["global_invalidation_epoch"])
                    and fresh(gate["published_at_ms"], value["completed_at_ms"], limit))

        def asset(value):
            return (keys(value, "lifecycle_token lifecycle_pttl_ms live_keys_absent started_at_ms completed_at_ms")
                    and isinstance(value["lifecycle_token"], str)
                    and integer(value["lifecycle_pttl_ms"], 1, 2**63 - 1) and value["live_keys_absent"] is True
                    and integer(value["started_at_ms"]) and integer(value["completed_at_ms"], value["started_at_ms"]))

        if not keys(witness, "schema_version round_catalog identity_before first catalog_after second identity_after original_checked_at_ms original_source_errors"):
            return False
        before, after = witness["round_catalog"], witness["catalog_after"]
        first, second = witness["first"], witness["second"]
        i0, i1 = witness["identity_before"], witness["identity_after"]
        source, limit = before["source"], record["publication_freshness_limit_ms"]
        if not (isinstance(source, str) and source and integer(limit, 1)
                and type(witness["schema_version"]) is int and witness["schema_version"] == 1
                and record["verdict"] == "RACE_INCONCLUSIVE" and record["content_comparison"] == "NOT_COMPARABLE"
                and reasons == [reason] and record["source_errors"] == [] and record["severity"] == "WARNING"
                and all(integer(record[k]) for k in ("elapsed_ms", "exchange_freshness_limit_ms", "race_tolerance_ms"))
                and record["hashes"]["rest_reported_calculated_match"] is True
                and isinstance(record["hashes"]["rest_reported_hash"], str) and bool(record["hashes"]["rest_reported_hash"])
                and record["hashes"]["rest_reported_hash"] == record["hashes"]["rest_calculated_hash"]
                and isinstance(record["rest_timestamp"], str) and record["rest_timestamp"].isascii()
                and record["rest_timestamp"].isdecimal() and 0 < int(record["rest_timestamp"]) <= witness["original_checked_at_ms"]
                and all(record.get(k) is None for k in ("view_sync_state", "view_version", "view_timestamp", "view_published_at_ms", "view_snapshot_published_at_ms", "timestamp_delta_ms"))
                and witness["original_source_errors"] == [{"source": "REDIS", "stage": "top_lookup", "message": "top key was absent"}]
                and catalog(before, source, limit) and catalog(after, source, limit)
                and (expected_assets is None or before["asset_ids"] == sorted(expected_assets))
                and record["asset_id"] in before["asset_ids"] and record["asset_id"] not in after["asset_ids"]
                and after["published_at_ms"] > before["published_at_ms"]
                and identity(i0, source, limit) and identity(i1, source, limit)
                and i0["epoch_before"] == i1["epoch_before"]
                and all(i0["gate"][k] == i1["gate"][k] for k in ("producer_instance_id", "global_invalidation_epoch", "raw_gap_epoch"))
                and asset(first) and asset(second) and first["lifecycle_token"] == second["lifecycle_token"]
                and second["lifecycle_pttl_ms"] <= first["lifecycle_pttl_ms"]):
            return False
        epoch, revision, producer = first["lifecycle_token"].split(":", 2)
        if epoch != str(i0["epoch_before"]) or not revision.isascii() or not revision.isdecimal() or str(int(revision)) != revision or not 0 < int(revision) <= 2**64 - 1 or producer != i0["gate"]["producer_instance_id"]:
            return False
        times = [i0["completed_at_ms"], before["read_at_ms"], record["started_at_ms"], first["started_at_ms"], first["completed_at_ms"], witness["original_checked_at_ms"], after["read_at_ms"], second["started_at_ms"], second["completed_at_ms"], i1["started_at_ms"], i1["completed_at_ms"]]
        return (all(integer(t) for t in times) and times == sorted(times)
                and type(record["checked_at_ms"]) is int and record["checked_at_ms"] == times[-1])
    except (KeyError, TypeError, ValueError, AttributeError):
        return False
# END CATALOG RETIREMENT V1


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Fail-closed audit of an explicit AWS validator run."
    )
    parser.add_argument("validation_jsonl", type=Path)
    parser.add_argument("--run-id", required=True)
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    rows = [
        json.loads(line)
        for line in args.validation_jsonl.read_text().splitlines()
        if line
    ]
    selected_indexes = [
        index for index, row in enumerate(rows) if row.get("run_id") == args.run_id
    ]
    require(selected_indexes, f"no records for run_id {args.run_id}")
    trailing_rows = rows[selected_indexes[0] :]
    require(
        all(row.get("run_id") == args.run_id for row in trailing_rows),
        f"run_id {args.run_id} is not the terminal append segment",
    )
    selected_rows = [row for row in rows if row.get("run_id") == args.run_id]
    require(
        all(row.get("record_type") in VALID_RECORD_TYPES for row in selected_rows),
        f"unknown record type in run_id {args.run_id}",
    )
    validations = [
        row for row in selected_rows if row.get("record_type") == "validation"
    ]
    summaries = [row for row in selected_rows if row.get("record_type") == "summary"]
    require(validations, f"no validation records for run_id {args.run_id}")
    require(summaries, f"no summary records for run_id {args.run_id}")
    run_ids = {row.get("run_id") for row in validations + summaries}
    require(run_ids == {args.run_id}, f"invalid selected run_ids: {run_ids}")

    rounds = sorted({row["round"] for row in validations})
    require(len(rounds) >= 10, f"expected at least 10 rounds, got: {rounds}")
    require(
        rounds == list(range(1, rounds[-1] + 1)),
        f"non-contiguous rounds: {rounds}",
    )
    sequences = [row["sequence"] for row in validations]
    require(
        sequences == list(range(1, len(validations) + 1)),
        f"non-contiguous validation sequences: {sequences}",
    )

    verdicts: collections.Counter[str] = collections.Counter()
    content: collections.Counter[str] = collections.Counter()
    resolved: set[str] = set()
    expected_union: set[str] = set()
    dirty_streaks: dict[str, int] = {}
    unrecovered_dirty: set[str] = set()
    max_dirty_streak = 0

    for round_number in rounds:
        round_rows = [row for row in validations if row["round"] == round_number]
        candidates = [
            row
            for row in summaries
            if row.get("latest_round", {}).get("round") == round_number
        ]
        require(candidates, f"missing summary for round {round_number}")
        summary = candidates[-1]["latest_round"]
        expected = summary["expected_asset_ids"]
        asset_ids = [row["asset_id"] for row in round_rows]
        require(
            summary["complete"] and summary["catalog_refresh_succeeded"],
            f"incomplete or stale catalog in round {round_number}",
        )
        require(expected, f"empty expected assets in round {round_number}")
        require(
            summary["expected_asset_count"] == len(expected)
            and summary["checked_asset_count"] == len(round_rows),
            f"declared coverage count mismatch in round {round_number}",
        )
        require(
            collections.Counter(asset_ids) == collections.Counter(expected),
            f"asset coverage mismatch in round {round_number}",
        )
        require(
            not summary["missing_asset_ids"],
            f"missing assets in round {round_number}: {summary['missing_asset_ids']}",
        )
        require(
            not summary["duplicate_asset_ids"],
            f"duplicate assets in round {round_number}: {summary['duplicate_asset_ids']}",
        )
        require(
            not summary["mismatch_asset_ids"],
            f"mismatched assets in round {round_number}: {summary['mismatch_asset_ids']}",
        )
        soak = candidates[-1].get("soak", {})
        require(
            soak.get("non_resync_true_drift_count") == 0,
            f"non-resync true drift in round {round_number}: {soak}",
        )
        expected_union.update(expected)

        next_dirty_streaks: dict[str, int] = {}
        for row in round_rows:
            require(
                row["verdict"] in VALID_VERDICTS,
                f"unknown verdict in round {round_number}: {row['verdict']}",
            )
            require(
                row["content_comparison"] in VALID_CONTENT_COMPARISONS,
                (
                    f"unknown content comparison in round {round_number}: "
                    f"{row['content_comparison']}"
                ),
            )
            require(valid_catalog_retirement(row, expected),
                    f"invalid catalog retirement witness in round {round_number}: {row['asset_id']}")
            verdicts[row["verdict"]] += 1
            content[row["content_comparison"]] += 1
            require(
                not row["source_errors"],
                (
                    f"source errors in round {round_number}, asset "
                    f"{row['asset_id']}: {row['source_errors']}"
                ),
            )
            if row["content_comparison"] in {"EXACT", "REFERENCE_STALE"}:
                resolved.add(row["asset_id"])
                unrecovered_dirty.discard(row["asset_id"])
            if row["verdict"] == "VIEW_DIRTY":
                streak = dirty_streaks.get(row["asset_id"], 0) + 1
                next_dirty_streaks[row["asset_id"]] = streak
                unrecovered_dirty.add(row["asset_id"])
                max_dirty_streak = max(max_dirty_streak, streak)
                require(
                    streak <= 2,
                    (
                        f"VIEW_DIRTY persisted for {streak} rounds on asset "
                        f"{row['asset_id']} through round {round_number}"
                    ),
                )
        dirty_streaks = next_dirty_streaks

    require(verdicts["DRIFT"] == 0, f"DRIFT found: {verdicts}")
    require(verdicts["UNAVAILABLE"] == 0, f"UNAVAILABLE found: {verdicts}")
    require(content["MISMATCH"] == 0, f"content MISMATCH found: {content}")
    require(
        not unrecovered_dirty,
        f"VIEW_DIRTY not content-resolved after occurrence: {sorted(unrecovered_dirty)}",
    )
    require(
        expected_union <= resolved,
        f"assets never content-resolved: {sorted(expected_union - resolved)}",
    )

    print(
        json.dumps(
            {
                "run_id": run_ids.pop(),
                "first_round": rounds[0],
                "last_round": rounds[-1],
                "rounds_audited": len(rounds),
                "validations": len(validations),
                "verdicts": dict(verdicts),
                "content": dict(content),
                "rolling_resolved": len(resolved),
                "expected_union": len(expected_union),
                "max_consecutive_view_dirty": max_dirty_streak,
                "unrecovered_view_dirty_assets": sorted(unrecovered_dirty),
                "result": "PASS",
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    try:
        main()
    except AuditFailure as error:
        raise SystemExit(f"validator deployment gate failed: {error}") from error
