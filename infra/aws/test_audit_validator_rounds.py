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


def fixture(*, bad: bool) -> str:
    rows: list[dict[str, object]] = []
    for round_number in range(1, 11):
        asset_id = "asset-1"
        rows.append(
            {
                "record_type": "validation",
                "run_id": "test-run",
                "round": round_number,
                "sequence": round_number,
                "asset_id": asset_id,
                "verdict": "DRIFT" if bad else "EXACT",
                "content_comparison": "MISMATCH" if bad else "EXACT",
                "source_errors": ["injected"] if bad else [],
            }
        )
        rows.append(
            {
                "record_type": "summary",
                "run_id": "test-run",
                "latest_round": {
                    "round": round_number,
                    "complete": not bad,
                    "catalog_refresh_succeeded": True,
                    "expected_asset_ids": [asset_id],
                    "missing_asset_ids": [asset_id] if bad else [],
                    "duplicate_asset_ids": [],
                    "mismatch_asset_ids": [asset_id] if bad else [],
                },
            }
        )
    return "".join(json.dumps(row) + "\n" for row in rows)


class ValidatorAuditTest(unittest.TestCase):
    def run_audit(self, contents: str, *, optimized: bool) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as directory:
            input_path = Path(directory) / "validation.jsonl"
            input_path.write_text(contents)
            env = os.environ.copy()
            if optimized:
                env["PYTHONOPTIMIZE"] = "1"
            return subprocess.run(
                [sys.executable, str(SCRIPT), str(input_path)],
                check=False,
                capture_output=True,
                env=env,
                text=True,
            )

    def test_good_fixture_passes(self) -> None:
        result = self.run_audit(fixture(bad=False), optimized=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["result"], "PASS")

    def test_bad_fixture_fails_under_python_optimize(self) -> None:
        result = self.run_audit(fixture(bad=True), optimized=True)
        self.assertNotEqual(result.returncode, 0, result.stdout)
        self.assertIn("validator deployment gate failed", result.stderr)


if __name__ == "__main__":
    unittest.main()
