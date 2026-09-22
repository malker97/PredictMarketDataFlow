#!/usr/bin/env python3
"""Journal3/manifest5 producer fixtures and adversarial independent native checks."""
import contextlib
import copy
import datetime
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from closed_prefix import NATIVE, SOURCE, core, refresh

FIXTURES = Path(__file__).resolve().parent / "fixtures" / "recovery-roots-v3"
CASES = ("genesis", "genesis_new_fault", "normal_quiet", "recovery_quiet", "repeat", "target", "target_missing_metadata", "target_standalone")


class RecoveryFixture:
    def __init__(self, case):
        self.temp = tempfile.TemporaryDirectory(prefix="pm-recovery-root-")
        self.root = Path(self.temp.name).resolve()
        for source in (FIXTURES / case).iterdir():
            if source.is_file():
                (self.root / source.name).write_text(source.read_text().replace("__FIXTURE_ROOT__", str(self.root)))
        self.value = json.loads((self.root / "fixture.json").read_text())
        self.refresh()

    def close(self):
        self.temp.cleanup()

    def refresh(self):
        m = self.value["proof"]["evidence_manifest"]
        for key, name in (("raw_index_range", "test-source.jsonl.index.jsonl"), ("journal_range", "test-source.reference-journal-v1.jsonl")):
            refresh(m[key], self.root / name)
        refresh(m["raw_segment_ranges"]["0"], self.root / "test-source.jsonl")

    def valid(self):
        f = self.value
        return NATIVE["reference_evidence_manifest_valid"](f["candidate"], f["proof"], f["decided_at_ms"])

    def mutate(self, case):
        f = self.value
        p, m = f["proof"], f["proof"]["evidence_manifest"]
        path = self.root / "test-source.reference-journal-v1.jsonl"
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        origin = next(r for r in rows if r["causal_seq"] == m["recovery_root"]["origin_record"]["causal_seq"])
        commit = next(r for r in rows if r["causal_seq"] == p["root_causal_seq"])
        if case == "empty_actions":
            commit["replay_actions"] = []
        elif case == "wrong_operator":
            commit["replay_actions"] = [{"kind": "begin_resync", "epoch": "0"}]
        elif case == "late_commit":
            commit["mutation_started_at_ms"] = f["candidate"]["inspection"]["outcome"]["checked_at_ms"] + 1
        elif case == "self_origin":
            commit["bootstrap_origin"] = commit["causal_seq"]
        elif case == "v2_downgrade":
            commit["schema_version"] = 2
        elif case == "fake_genesis":
            row = next(r for r in rows if r["asset_id"] == f["candidate"]["asset_id"] and origin["causal_seq"] < r["causal_seq"] < commit["causal_seq"])
            row.update(source="asset_genesis", disposition="bootstrap_origin", replay_actions=[{"kind": "pristine_empty"}])
        elif case == "nonpristine_origin":
            origin["before"]["recovery_revision"] = origin["after"]["recovery_revision"] = 1
        elif case == "missing_step":
            rows.remove(next(r for r in rows if r["source"] == "ws_price_change" and r["asset_id"] == f["candidate"]["asset_id"] and r["causal_seq"] < commit["causal_seq"]))
        elif case == "unknown_reason":
            row = next(r for r in rows if r["source"] == "ws_book" and r["asset_id"] == f["candidate"]["asset_id"])
            row["replay_actions"].append({"kind": "mark_dirty", "reason": {"UnknownDirtyReason": {"capacity": True}}})
        elif case == "precommit_candidate":
            p["candidate_causal_seq"] = p["root_causal_seq"] - 1
        elif case == "target_ordinal":
            commit["context"]["value"]["event_ordinal"] = 999
        elif case == "target_generation":
            commit["context"]["value"]["connection_generation"] += 1
        elif case == "target_missing_context":
            commit.pop("context")
        elif case in ("target_depth", "both_depths"):
            frame = json.loads(commit["context"]["value"]["frame_text"])
            frame[0]["bids"][0]["size"] = "999"
            commit["context"]["value"]["frame_text"] = json.dumps(frame, separators=(",", ":"))
            if case == "both_depths":
                m["recovery_root"]["commit_book"]["bids"][0]["size"] = "999"
        elif case == "commit_book_depth":
            m["recovery_root"]["commit_book"]["bids"][0]["size"] = "999"
        else:
            raise AssertionError(case)
        m["recovery_root"]["origin_record"] = copy.deepcopy(origin)
        m["recovery_root"]["commit_record"] = copy.deepcopy(commit)
        path.write_bytes(b"".join(json.dumps(row, separators=(",", ":")).encode() + b"\n" for row in rows))
        self.refresh()


class RecoveryRoots(unittest.TestCase):
    def fixture(self, case):
        fixture = RecoveryFixture(case)
        self.addCleanup(fixture.close)
        return fixture

    def test_all_real_producer_fixtures(self):
        for case in CASES:
            with self.subTest(case=case):
                self.assertTrue(self.fixture(case).valid())

    def test_bootstrap_and_source_mutations_fail_closed(self):
        for mutation in ("empty_actions", "wrong_operator", "late_commit", "self_origin", "v2_downgrade", "fake_genesis", "nonpristine_origin", "missing_step", "unknown_reason", "precommit_candidate"):
            with self.subTest(mutation=mutation):
                f = self.fixture("genesis")
                f.mutate(mutation)
                self.assertFalse(f.valid())

    def test_target_frame_and_commit_book_are_independently_bound(self):
        for case in ("target", "target_missing_metadata", "target_standalone"):
            for mutation in ("target_ordinal", "target_generation", "target_missing_context", "target_depth", "commit_book_depth", "both_depths", "late_commit", "empty_actions"):
                with self.subTest(case=case, mutation=mutation):
                    f = self.fixture(case)
                    f.mutate(mutation)
                    self.assertFalse(f.valid())

    def test_whole_native_projection_with_explicit_fixture_clock(self):
        for case in CASES:
            with self.subTest(case=case):
                f = self.fixture(case)
                reference = f.root / "reference-fork.jsonl"
                rows = [json.loads(row) for row in reference.read_text().splitlines()]
                for row in rows:
                    if row.get("record_type") == "reference_fork_reconciliation":
                        row["proof"] = copy.deepcopy(f.value["proof"])
                reference.write_bytes(b"".join(json.dumps(row, separators=(",", ":")).encode() + b"\n" for row in rows))
                validation = f.root / "validation.jsonl"
                raw_summary = json.loads(validation.read_text().splitlines()[-1])
                ref_summary = rows[-1]
                start = datetime.datetime.fromtimestamp(raw_summary["started_at_ms"] / 1000, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
                args = [str(validation), str(reference), start, f.value["candidate"]["run_id"], "3", "3", "active", "inactive", "active", "active", "4242", "{}", "fixture-only", "1234", "fixture-only", "0", "0", "0", "0"*64, "0", "0"*64, "0"*64, "false", "1"]
                clock = max(raw_summary["generated_at_ms"], ref_summary["generated_at_ms"], f.value["decided_at_ms"]) + 1
                state = {}
                with patch.object(sys, "argv", ["native-core", *args]), patch("time.time", return_value=clock/1000), contextlib.redirect_stdout(io.StringIO()):
                    exec(compile(core, str(SOURCE), "exec"), state)
                self.assertEqual(state["reference_malformed_record_count"], 0)
                self.assertEqual(set(state["reference_terminal_statuses"].values()), {"RECONCILED"})
                self.assertTrue(state["acceptance_v2_valid"])
                self.assertTrue(state["acceptance_v2_pass"])
                self.assertEqual(state["reasons"], ["marketdata_continuity_proof_missing_or_invalid"])


if __name__ == "__main__":
    unittest.main()
