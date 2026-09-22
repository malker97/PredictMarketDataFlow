import json
import os
from pathlib import Path
import tempfile
import subprocess
import sys
import unittest
from unittest.mock import patch

import capture_prefix as capture


class CaptureTests(unittest.TestCase):
    def test_fifo_source_is_rejected_without_waiting_for_a_writer(self):
        with tempfile.TemporaryDirectory() as raw:
            fifo = Path(raw) / 'validation.jsonl'
            os.mkfifo(fifo)
            result = subprocess.run([sys.executable, '-c',
                                     'import capture_prefix,sys; capture_prefix.open_source(sys.argv[1])', str(fifo)],
                                    cwd=Path(__file__).parent, capture_output=True, timeout=2)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(b'regular file', result.stderr)

    def test_latest_failed_boundary_is_not_replaced_by_earlier_good_one(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            summaries = [
                {'record_type': 'summary', 'run_id': 'run', 'generated_at_ms': 5000,
                 'latest_round': {'completed_at_ms': 5000, 'complete': True}},
                {'record_type': 'summary', 'run_id': 'run', 'generated_at_ms': 9000,
                 'latest_round': {'completed_at_ms': 6000, 'complete': False}},
            ]
            full = ''.join(json.dumps(row) + '\n' for row in summaries).encode()
            (root / 'validation.jsonl').write_bytes(full + b'{"run_id":"run"')
            ref = {'record_type': 'reference_fork_summary', 'run_id': 'run', 'raw_summary_generated_at_ms': 9000}
            (root / 'reference-fork.jsonl').write_text(json.dumps(ref) + '\n')
            result = capture.capture(root, root / 'frozen', 'run', 1000, 7)
            self.assertFalse(result['latest_round_complete'])
            # A newly generated summary cannot extend the actual observation duration.
            self.assertFalse(result['duration_met'])
            self.assertEqual(result['raw_summary'], summaries[-1])
            self.assertEqual((root / 'frozen' / 'validation.jsonl').read_bytes(), full)
            self.assertTrue((root / 'validation.jsonl').read_bytes().endswith(b'{"run_id":"run"'))

    def test_mutated_source_never_publishes_a_capture(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            summary = {'record_type': 'summary', 'run_id': 'run', 'generated_at_ms': 5000,
                       'latest_round': {'completed_at_ms': 5000, 'complete': True}}
            path = root / 'validation.jsonl'
            path.write_text(json.dumps(summary) + '\n')
            ref = {'record_type': 'reference_fork_summary', 'run_id': 'run', 'raw_summary_generated_at_ms': 5000}
            (root / 'reference-fork.jsonl').write_text(json.dumps(ref) + '\n')
            original = capture.copy_verified_prefix

            def changed(stream, path, *args):
                if path.name == 'validation.jsonl':
                    path.write_bytes(path.read_bytes().replace(b'5000', b'6000'))
                return original(stream, path, *args)

            with patch.object(capture, 'copy_verified_prefix', side_effect=changed):
                with self.assertRaisesRegex(RuntimeError, 'prefix changed'):
                    capture.capture(root, root / 'frozen', 'run', 1000, 4)
            self.assertFalse((root / 'frozen').exists())


if __name__ == '__main__':
    unittest.main()
