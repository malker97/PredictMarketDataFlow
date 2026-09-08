#!/usr/bin/env python3
"""Regression tests for the fail-closed AWS validator deployment gate."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).with_name("audit-validator-rounds.py")


def fixture(
    *,
    run_id: str = "test-run",
    rounds: int = 10,
    dirty_rounds: set[int] | None = None,
    drift_round: int | None = None,
    non_resync_round: int | None = None,
) -> str:
    dirty_rounds = dirty_rounds or set()
    rows: list[dict[str, object]] = []
    for round_number in range(1, rounds + 1):
        asset_id = "asset-1"
        dirty = round_number in dirty_rounds
        drift = round_number == drift_round
        rows.append(
            {
                "record_type": "validation",
                "run_id": run_id,
                "round": round_number,
                "sequence": round_number,
                "asset_id": asset_id,
                "verdict": "DRIFT" if drift else "VIEW_DIRTY" if dirty else "EXACT",
                "content_comparison": (
                    "MISMATCH" if drift else "NOT_COMPARABLE" if dirty else "EXACT"
                ),
                "source_errors": ["injected"] if drift else [],
            }
        )
        rows.append(
            {
                "record_type": "summary",
                "run_id": run_id,
                "latest_round": {
                    "round": round_number,
                    "complete": True,
                    "catalog_refresh_succeeded": True,
                    "expected_asset_ids": [asset_id],
                    "expected_asset_count": 1,
                    "checked_asset_count": 1,
                    "missing_asset_ids": [],
                    "duplicate_asset_ids": [],
                    "mismatch_asset_ids": [asset_id] if drift else [],
                },
                "soak": {
                    "non_resync_true_drift_count": (
                        1 if round_number == non_resync_round else 0
                    )
                },
            }
        )
    return "".join(json.dumps(row) + "\n" for row in rows)


class ValidatorAuditTest(unittest.TestCase):
    def run_audit(
        self,
        contents: str,
        *,
        run_id: str = "test-run",
        optimized: bool = False,
    ) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as directory:
            input_path = Path(directory) / "validation.jsonl"
            input_path.write_text(contents)
            env = os.environ.copy()
            if optimized:
                env["PYTHONOPTIMIZE"] = "1"
            return subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    str(input_path),
                    "--run-id",
                    run_id,
                ],
                check=False,
                capture_output=True,
                env=env,
                text=True,
            )

    def assert_fails(self, result: subprocess.CompletedProcess[str]) -> None:
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("validator deployment gate failed", result.stderr)

    def retirement_fixture(self, *, dirty_round=None):
        rows = [json.loads(line) for line in fixture(dirty_rounds={dirty_round} if dirty_round else set()).splitlines()]
        witness_path = SCRIPT.parents[2] / "crates/pm-validator/tests/fixtures/catalog-retirement-v1.json"
        retirement = json.loads(witness_path.read_text())
        retirement["asset_id"] = "asset-1"
        retirement["catalog_retirement"]["round_catalog"]["asset_ids"] = ["asset-1"]
        rows[-2].update(retirement)
        return rows

    def test_verified_retirement_is_accounted_but_does_not_recover_dirty(self):
        rows = self.retirement_fixture()
        result = self.run_audit("".join(json.dumps(row) + "\n" for row in rows))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["verdicts"]["RACE_INCONCLUSIVE"], 1)
        rows = self.retirement_fixture(dirty_round=9)
        self.assert_fails(self.run_audit("".join(json.dumps(row) + "\n" for row in rows)))

    def test_retirement_reason_without_witness_is_rejected_by_entrypoint(self):
        rows = self.retirement_fixture()
        del rows[-2]["catalog_retirement"]
        self.assert_fails(self.run_audit("".join(json.dumps(row) + "\n" for row in rows)))

    def test_good_fixture_passes(self) -> None:
        result = self.run_audit(fixture())
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(output["result"], "PASS")
        self.assertEqual(output["rounds_audited"], 10)

    def test_explicit_run_ignores_other_appended_run(self) -> None:
        contents = fixture(run_id="old-run", drift_round=1) + fixture(run_id="new-run")
        result = self.run_audit(contents, run_id="new-run")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["run_id"], "new-run")

    def test_selected_bad_run_cannot_fall_back_to_old_pass(self) -> None:
        contents = fixture(run_id="old-run") + fixture(
            run_id="new-run", drift_round=11, rounds=11
        )
        self.assert_fails(self.run_audit(contents, run_id="new-run"))

    def test_selected_run_must_be_the_terminal_append_segment(self) -> None:
        contents = fixture(run_id="selected-run") + fixture(run_id="foreign-run")
        self.assert_fails(self.run_audit(contents, run_id="selected-run"))

    def test_unknown_and_short_runs_fail(self) -> None:
        self.assert_fails(self.run_audit(fixture(), run_id="missing-run"))
        self.assert_fails(self.run_audit(fixture(rounds=9)))

        rows = [json.loads(line) for line in fixture().splitlines()]
        rows[0] = {**rows[0], "record_type": "future-record"}
        result = self.run_audit("".join(json.dumps(row) + "\n" for row in rows))
        self.assert_fails(result)
        self.assertIn("unknown record type", result.stderr)

    def test_round_gap_sequence_gap_and_incomplete_tail_fail(self) -> None:
        rows = [json.loads(line) for line in fixture().splitlines()]
        without_round_five = [
            row
            for row in rows
            if row.get("round") != 5
            and row.get("latest_round", {}).get("round") != 5
        ]
        self.assert_fails(
            self.run_audit("".join(json.dumps(row) + "\n" for row in without_round_five))
        )

        bad_sequence = rows.copy()
        bad_sequence[0] = {**bad_sequence[0], "sequence": 2}
        self.assert_fails(
            self.run_audit("".join(json.dumps(row) + "\n" for row in bad_sequence))
        )

        without_final_summary = rows[:-1]
        self.assert_fails(
            self.run_audit(
                "".join(json.dumps(row) + "\n" for row in without_final_summary)
            )
        )

    def test_one_or_two_dirty_rounds_must_recover(self) -> None:
        for dirty_rounds in ({3}, {3, 4}, {3, 6}):
            with self.subTest(dirty_rounds=dirty_rounds):
                result = self.run_audit(fixture(dirty_rounds=dirty_rounds))
                self.assertEqual(result.returncode, 0, result.stderr)

        self.assert_fails(self.run_audit(fixture(dirty_rounds={2, 3, 4})))
        self.assert_fails(self.run_audit(fixture(dirty_rounds={10})))

    def test_late_faults_and_non_resync_drift_fail_under_optimize(self) -> None:
        self.assert_fails(
            self.run_audit(fixture(rounds=11, drift_round=11), optimized=True)
        )
        self.assert_fails(
            self.run_audit(fixture(non_resync_round=10), optimized=True)
        )

        for field, value in (
            ("verdict", "UNAVAILABLE"),
            ("content_comparison", "MISMATCH"),
            ("source_errors", ["injected"]),
            ("verdict", "FUTURE_UNKNOWN"),
            ("content_comparison", "FUTURE_UNKNOWN"),
        ):
            with self.subTest(field=field):
                rows = [json.loads(line) for line in fixture().splitlines()]
                rows[0] = {**rows[0], field: value}
                self.assert_fails(
                    self.run_audit(
                        "".join(json.dumps(row) + "\n" for row in rows),
                        optimized=True,
                    )
                )


if __name__ == "__main__":
    unittest.main()
