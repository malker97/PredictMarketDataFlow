#!/usr/bin/env python3
"""Native manifest4 gates against an actual producer/Rust-verifier batch proof."""
import ast
import copy
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "soak-verdict.sh"
FIXTURE = Path(__file__).resolve().parent / "fixtures" / "closed-prefix-v1"
text = SOURCE.read_text()
begin = text.index("\nimport collections\n") + 1
core = text[begin:text.index("\nPY\n", begin)]
nodes = []
for node in ast.parse(core).body:
    if isinstance(node, (ast.Import, ast.ImportFrom, ast.FunctionDef)):
        nodes.append(node)
    elif isinstance(node, ast.Assign):
        try:
            ast.literal_eval(node.value)
        except (ValueError, TypeError):
            continue
        nodes.append(node)
NATIVE = {}
exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), "exec"), NATIVE)


def refresh(witness, path):
    payload = path.read_bytes()
    info = path.stat()
    digest = hashlib.sha256(payload).hexdigest()
    witness.update(first_device=info.st_dev, second_device=info.st_dev,
                   first_inode=info.st_ino, second_inode=info.st_ino,
                   first_file_len=len(payload), second_file_len=len(payload),
                   range_start=0, range_end_exclusive=len(payload),
                   range_records=payload.count(b"\n"),
                   first_range_sha256=digest, second_range_sha256=digest)


class ClosedPrefix(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="pm-closed-prefix-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        for path in FIXTURE.iterdir():
            if path.is_file():
                shutil.copyfile(path, self.root / path.name)
        self.fixture = json.loads((FIXTURE / "fixture.json").read_text()
                                  .replace("__FIXTURE_ROOT__", str(self.root)))
        self.refresh()
        self.assertTrue(self.valid())

    def refresh(self):
        m = self.fixture["proof"]["evidence_manifest"]
        for witness, name in ((m["raw_index_range"], "test-source.jsonl.index.jsonl"),
                              (m["journal_range"], "test-source.reference-journal-v1.jsonl"),
                              (m["raw_segment_ranges"]["0"], "test-source.jsonl")):
            refresh(witness, self.root / name)

    def valid(self, fixture=None):
        f = fixture or self.fixture
        return NATIVE["reference_evidence_manifest_valid"](f["candidate"], f["proof"], f["decided_at_ms"])

    def pair(self, fixture, mutate):
        m = fixture["proof"]["evidence_manifest"]
        mutate(m["asset_first"])
        m["asset_second"] = copy.deepcopy(m["asset_first"])

    def test_real_batch_has_more_target_events_than_physical_raw_records(self):
        m = self.fixture["proof"]["evidence_manifest"]
        self.assertEqual((m["raw_index_retained_target_records"], m["raw_index_retained_mapping_records"]), (4, 3))
        self.assertLess(m["asset_first"]["evidence"]["lineage"]["tail_causal_seq"],
                        m["asset_first"]["closed_prefix"]["prefix"]["tail_causal_seq"])

    def test_archive_boundaries_and_exact_json_types(self):
        cases = {
            "closure_clock_missing": lambda a: a["closed_prefix"]["closure"].pop("mutation_started_at_ms"),
            "closure_at_convergence": lambda a: a["closed_prefix"]["closure"].__setitem__("mutation_started_at_ms", self.fixture["proof"]["convergence_checked_at_ms"]),
            "closure_revision_float": lambda a: a["closed_prefix"]["closure"]["before"].__setitem__("recovery_revision", float(a["closed_prefix"]["closure"]["before"]["recovery_revision"])),
            "closure_incarnation_bool": lambda a: a["closed_prefix"]["closure"]["before"].__setitem__("recovery_incarnation", True),
            "anchor_schema_bool": lambda a: a["evidence"].__setitem__("schema_version", True),
            "anchor_published_before_fence": lambda a: [a[k].__setitem__("published_at_ms", a["evidence"]["ingress_fence"]["started_at_ms"] - 1) for k in ("top", "snapshot", "evidence")],
            "wrong_scope": lambda a: a["closed_prefix"].__setitem__("condition_id", "other-market"),
            "both_archive_types": lambda a: a.__setitem__("retired_archive", {}),
        }
        for name, mutate in cases.items():
            with self.subTest(name=name):
                f = copy.deepcopy(self.fixture)
                self.pair(f, mutate)
                self.assertFalse(self.valid(f))
        for schema in (3, 4.0, True):
            with self.subTest(schema=schema):
                f = copy.deepcopy(self.fixture)
                f["proof"]["evidence_manifest"]["schema_version"] = schema
                self.assertFalse(self.valid(f))

    def test_full_ws_snapshot_anchor_cannot_invent_a_shape_valid_chain(self):
        f = copy.deepcopy(self.fixture)
        m = f["proof"]["evidence_manifest"]
        anchor = m["asset_first"]["evidence"]
        chain = [{"timestamp": anchor["timestamp"], "hash": anchor["last_verified_hash"]}]
        self.pair(f, lambda a: a["snapshot"].__setitem__("verified_ws_hash_chain", chain))
        m["closed_prefix_anchor"]["verified_ws_hash_chain"] = chain
        self.assertFalse(self.valid(f))

    def test_same_frame_causal_ordinal_inversion_is_rejected(self):
        raw_path = self.root / "test-source.jsonl"
        journal_path = self.root / "test-source.reference-journal-v1.jsonl"
        raw = [json.loads(row) for row in raw_path.read_text().splitlines()]
        journal = [json.loads(row) for row in journal_path.read_text().splitlines()]
        raw[0]["payload"].reverse()
        for row in journal:
            context = row.get("context", {}).get("value", {})
            if context.get("raw", {}).get("raw_record_id") == 1:
                context["event_ordinal"] = 1 - context["event_ordinal"]
        def write(path, rows):
            path.write_bytes(b"".join(json.dumps(row, separators=(",", ":")).encode() + b"\n" for row in rows))
        write(raw_path, raw)
        write(journal_path, journal)
        index_path = self.root / "test-source.jsonl.index.jsonl"
        index = [json.loads(row) for row in index_path.read_text().splitlines()]
        for mapping, row in zip(index, raw_path.read_bytes().splitlines()):
            mapping["raw_sha1"] = hashlib.sha1(row).hexdigest()
        write(index_path, index)
        self.refresh()
        self.assertFalse(self.valid())

    def test_changed_evidence_bytes_reject_even_with_unchanged_manifest(self):
        path = self.root / "test-source.reference-journal-v1.jsonl"
        original = path.read_bytes()
        changed = original.replace(b'"condition_id":"condition-a"', b'"condition_id":"condition-b"', 1)
        self.assertNotEqual(changed, original)
        path.write_bytes(changed)
        self.assertFalse(self.valid())

    def test_post_closure_receipt_cannot_hide_an_early_observation(self):
        m = self.fixture["proof"]["evidence_manifest"]
        closed = m["asset_first"]["closed_prefix"]
        raw_path = self.root / "test-source.jsonl"
        index_path = self.root / "test-source.jsonl.index.jsonl"
        journal_path = self.root / "test-source.reference-journal-v1.jsonl"
        raw = [json.loads(row) for row in raw_path.read_text().splitlines()]
        index = [json.loads(row) for row in index_path.read_text().splitlines()]
        journal = [json.loads(row) for row in journal_path.read_text().splitlines()]
        last_id = m["raw_index_scanned_through"] + 1
        last_seq = m["journal_scanned_through"] + 1
        suffix = copy.deepcopy(next(row for row in journal if row["causal_seq"] == self.fixture["proof"]["evidence_tail_causal_seq"]))
        suffix["causal_seq"] = last_seq
        suffix["before"] = copy.deepcopy(closed["closure"]["after"])
        suffix["disposition"] = "verified_root"
        suffix["mutation_started_at_ms"] = closed["closure"]["mutation_started_at_ms"] + 1
        context = suffix["context"]["value"]
        context["raw"]["raw_record_id"] = last_id
        context["frame_ordinal"] += 1
        suffix_raw = copy.deepcopy(raw[-1])
        suffix_raw["recv_ts_us"] = (self.fixture["proof"]["convergence_checked_at_ms"] + 1) * 1000
        raw.append(suffix_raw)
        journal.append(suffix)
        mapping = copy.deepcopy(index[-1])
        mapping.update(raw_record_id=last_id, line=last_id)
        index.append(mapping)
        for asset in (m["asset_first"], m["asset_second"]):
            checkpoint = asset["closed_prefix"]["seal"]["journal"]
            checkpoint.update(accepted_causal_seq=last_seq, persisted_causal_seq=last_seq)
            checkpoint["raw"].update(accepted_record_id=last_id, persisted_record_id=last_id)
        m.update(raw_index_scanned_through=last_id, journal_scanned_through=last_seq,
                 raw_index_retained_mapping_records=m["raw_index_retained_mapping_records"] + 1,
                 raw_index_retained_target_records=m["raw_index_retained_target_records"] + 1,
                 journal_retained_target_records=m["journal_retained_target_records"] + 1)

        def write_rows():
            encode = lambda rows: b"".join(json.dumps(row, separators=(",", ":")).encode() + b"\n" for row in rows)
            raw_path.write_bytes(encode(raw))
            for mapping, line in zip(index, raw_path.read_bytes().splitlines()):
                mapping["raw_sha1"] = hashlib.sha1(line).hexdigest()
            index_path.write_bytes(encode(index))
            journal_path.write_bytes(encode(journal))
            self.refresh()

        write_rows()
        self.assertTrue(self.valid(), "a later target suffix stays outside the proved prefix")
        raw[-1]["recv_ts_us"] = self.fixture["proof"]["convergence_checked_at_ms"] * 1000
        write_rows()
        self.assertFalse(self.valid(), "causal order cannot hide a pre-convergence receipt")

    def test_second_range_read_rejects_fifo_without_blocking(self):
        path = self.root / "fifo"
        os.mkfifo(path)
        helper = "\n".join(ast.get_source_segment(core, node) for node in nodes
                           if isinstance(node, ast.FunctionDef) and node.name in ("no_symlink_components", "witnessed_lines"))
        child = "import os,stat,hashlib,json,sys\n" + helper + "\nnext(witnessed_lines(sys.argv[1], json.loads(sys.argv[2])))\n"
        witness = self.fixture["proof"]["evidence_manifest"]["journal_range"]
        result = subprocess.run([sys.executable, "-c", child, str(path), json.dumps(witness)],
                                capture_output=True, timeout=2)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn(b"evidence range identity changed", result.stderr)


if __name__ == "__main__":
    unittest.main()
