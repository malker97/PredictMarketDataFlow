#!/usr/bin/env python3
"""Exercise the real native reader and parser without services or production controls."""
import ast
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "soak-verdict.sh"
TEXT = SOURCE.read_text()
BEGIN = TEXT.index("import collections\n")
PARSER = TEXT[BEGIN:TEXT.index("\nnow_ms =", BEGIN)]
READER = {"os": os, "stat": stat, "hashlib": hashlib}
for node in ast.parse(PARSER).body:
    if isinstance(node, ast.FunctionDef) and node.name in {"snapshot_boundary", "stable_snapshot"}:
        exec(compile(ast.Module(body=[node], type_ignores=[]), str(SOURCE), "exec"), READER)

RUN = "1788852396527-1149000"
START_MS = 1788852396527
CHILD = r'''
import json, resource, sys
from pathlib import Path
if sys.platform == "linux":
    resource.setrlimit(resource.RLIMIT_AS, (192 * 1024 * 1024,) * 2)
script, raw, reference = sys.argv[1:]
text = Path(script).read_text()
begin = text.index("import collections\n")
parser = text[begin:text.index("\nnow_ms =", begin)]
sys.argv = [script, raw, reference, "2026-09-08T07:26:36Z",
            "1788852396527-1149000"] + ["not-evaluated"] * 20
state = {}
exec(compile(parser, script, "exec"), state)
print(json.dumps({
    "validations": state["window_validation_count"],
    "valid": state["valid_validation_count"],
    "sequence_contiguous": state["sequence_contiguous"],
    "latest_round": [v["round"] for v in state["latest_round_validations"]],
    "retained_events": sorted(state["validation_by_event_id"]),
    "stable": [state["validation_snapshot_stable"], state["reference_snapshot_stable"]],
    "malformed": state["malformed_record_count"],
    "reference_malformed": state["reference_malformed_record_count"],
}))
'''


class StreamingVerdict(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.raw = self.root / "validation.jsonl"
        self.reference = self.root / "reference-fork.jsonl"
        self.reference.write_text("")

    def fixture(self, count, padding=0, duplicate=False):
        with self.raw.open("w") as target:
            for sequence in range(1, count + 1):
                actual = sequence - 1 if duplicate and sequence == 3 else sequence
                json.dump({
                    "record_type": "validation", "run_id": RUN,
                    "event_id": f"{RUN}:{actual}", "sequence": actual, "round": sequence,
                    "asset_id": "asset-a", "checked_at_ms": START_MS + sequence,
                    "verdict": "EXACT", "content_comparison": "EXACT", "reason_codes": [],
                    "padding": "x" * padding,
                }, target)
                target.write("\n")
            json.dump({"record_type": "summary", "run_id": RUN,
                       "generated_at_ms": START_MS + count,
                       "latest_round": {"round": count, "expected_asset_ids": ["asset-a"]}}, target)
            target.write("\n")

    def parse(self):
        result = subprocess.run([sys.executable, "-c", CHILD, str(SOURCE),
                                 str(self.raw), str(self.reference)],
                                capture_output=True, text=True, timeout=45)
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def test_large_raw_without_proofs_does_not_retain_all_records(self):
        # More than 64MiB of valid JSON. The former read/decode/splitlines implementation
        # exceeds the Linux child's 192MiB address-space cap before completing this input.
        self.fixture(1024, padding=65536)
        self.assertGreater(self.raw.stat().st_size, 64 * 1024 * 1024)
        result = self.parse()
        self.assertEqual((result["validations"], result["valid"]), (1024, 1024))
        self.assertEqual(result["latest_round"], [1024])
        self.assertEqual(result["retained_events"], [])
        self.assertEqual(result["stable"], [True, True])
        self.assertTrue(result["sequence_contiguous"])
        self.assertEqual(result["malformed"], 0)

    def test_duplicate_unretained_event_still_fails_sequence_gate(self):
        self.fixture(8, duplicate=True)
        result = self.parse()
        self.assertEqual(result["retained_events"], [])
        self.assertFalse(result["sequence_contiguous"])

    def test_only_referenced_original_and_convergence_records_are_retained(self):
        self.fixture(8)
        # Discovery must not promote these deliberately invalid proof records to valid ones.
        self.reference.write_text(json.dumps({
            "record_type": "reference_fork_candidate", "created_at_ms": START_MS,
            "original_event_id": f"{RUN}:2",
        }) + "\n" + json.dumps({
            "record_type": "reference_fork_reconciliation", "decided_at_ms": START_MS,
            "status": "RECONCILED", "proof": {"convergence_event_id": f"{RUN}:7"},
        }) + "\n")
        result = self.parse()
        self.assertEqual(result["retained_events"], [f"{RUN}:2", f"{RUN}:7"])
        self.assertEqual(result["reference_malformed"], 2)

    def test_two_pass_reader_rejects_changed_identity_size_or_bytes(self):
        for mutation in ("append", "truncate", "replace", "rewrite", "same_identity_rewrite"):
            with self.subTest(mutation=mutation):
                self.raw.write_bytes(b'{"value":1}\n')
                boundary = READER["snapshot_boundary"](self.raw)
                self.assertEqual(list(READER["stable_snapshot"](self.raw, boundary)), ['{"value":1}\n'])
                if mutation == "append":
                    with self.raw.open("ab") as target:
                        target.write(b"{}\n")
                elif mutation == "truncate":
                    self.raw.write_bytes(b"{}\n")
                elif mutation == "replace":
                    replacement = self.root / "replacement"
                    replacement.write_bytes(b'{"value":1}\n')
                    replacement.replace(self.raw)
                else:
                    self.raw.write_bytes(b'{"value":2}\n')
                    if mutation == "same_identity_rewrite":
                        # Isolate the SHA guard even if metadata were indistinguishable.
                        boundary["identity"] = READER["snapshot_boundary"](self.raw)["identity"]
                with self.assertRaises(OSError):
                    list(READER["stable_snapshot"](self.raw, boundary))

    def test_reader_checks_tail_and_changes_during_iteration(self):
        self.raw.write_bytes(b"{}")
        with self.assertRaises(OSError):
            list(READER["stable_snapshot"](self.raw, READER["snapshot_boundary"](self.raw)))
        self.raw.write_bytes(b"{}\n{}\n")
        lines = READER["stable_snapshot"](self.raw, READER["snapshot_boundary"](self.raw))
        self.assertEqual(next(lines), "{}\n")
        self.raw.write_bytes(b"[]\n[]\n")
        with self.assertRaises(OSError):
            list(lines)


if __name__ == "__main__":
    unittest.main()
