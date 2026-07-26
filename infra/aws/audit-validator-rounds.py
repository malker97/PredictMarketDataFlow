#!/usr/bin/env python3
"""Fail-closed audit of the first ten complete AWS validator rounds."""

from __future__ import annotations

import collections
import json
import sys
from pathlib import Path


class AuditFailure(RuntimeError):
    """A deployment-gate invariant was not satisfied."""


def require(condition: bool, message: object) -> None:
    if not condition:
        raise AuditFailure(str(message))


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(f"usage: {sys.argv[0]} VALIDATION_JSONL")

    rows = [json.loads(line) for line in Path(sys.argv[1]).read_text().splitlines() if line]
    validations = [row for row in rows if row.get("record_type") == "validation"]
    summaries = [row for row in rows if row.get("record_type") == "summary"]
    run_ids = {row.get("run_id") for row in validations + summaries}
    require(len(run_ids) == 1 and None not in run_ids, f"invalid run_ids: {run_ids}")

    rounds = sorted({row["round"] for row in validations})[:10]
    require(len(rounds) == 10, f"expected 10 rounds, got: {rounds}")
    require(
        rounds == list(range(rounds[0], rounds[0] + 10)),
        f"non-contiguous rounds: {rounds}",
    )
    selected = [row for row in validations if row["round"] in rounds]
    sequences = [row["sequence"] for row in selected]
    require(
        sequences == list(range(1, len(selected) + 1)),
        f"non-contiguous validation sequences: {sequences}",
    )

    verdicts: collections.Counter[str] = collections.Counter()
    content: collections.Counter[str] = collections.Counter()
    resolved: set[str] = set()
    expected_union: set[str] = set()

    for round_number in rounds:
        round_rows = [row for row in selected if row["round"] == round_number]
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
        expected_union.update(expected)

        for row in round_rows:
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

    require(verdicts["DRIFT"] == 0, f"DRIFT found: {verdicts}")
    require(verdicts["UNAVAILABLE"] == 0, f"UNAVAILABLE found: {verdicts}")
    require(verdicts["VIEW_DIRTY"] == 0, f"VIEW_DIRTY found: {verdicts}")
    require(content["MISMATCH"] == 0, f"content MISMATCH found: {content}")
    require(
        expected_union <= resolved,
        f"assets never content-resolved: {sorted(expected_union - resolved)}",
    )

    print(
        json.dumps(
            {
                "run_id": run_ids.pop(),
                "rounds": rounds,
                "validations": len(selected),
                "verdicts": dict(verdicts),
                "content": dict(content),
                "rolling_resolved": len(resolved),
                "expected_union": len(expected_union),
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
