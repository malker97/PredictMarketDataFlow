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
