import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("package_release", Path(__file__).with_name("package_release.py"))
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


class PackageTests(unittest.TestCase):
    def test_explicit_native_target_cannot_package_stale_default_output(self):
        native = "x86_64-unknown-linux-gnu"
        header = bytearray(20)
        header[:7] = b"\x7fELF\x02\x01\x01"
        header[16:18], header[18:20] = b"\x03\x00", b"\x3e\x00"
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            repo, cache = root / 'repo', root / 'cache'
            repo.mkdir()
            (repo / 'infra').mkdir()
            (repo / 'infra' / 'example').write_text('tracked source')
            (repo / 'Cargo.lock').write_text('version = 4\n')
            subprocess.run(['git', 'init', '-q', str(repo)], check=True)
            subprocess.run(['git', '-C', str(repo), 'add', '.'], check=True)
            subprocess.run(['git', '-C', str(repo), '-c', 'user.name=Fixture', '-c', 'user.email=fixture@example.invalid',
                            '-c', 'commit.gpgsign=false', 'commit', '-qm', 'fixture'], check=True)
            commit = subprocess.check_output(['git', '-C', str(repo), 'rev-parse', 'HEAD'], text=True).strip()
            (cache / 'release').mkdir(parents=True)
            for name in release.NAMES:
                path = cache / 'release' / name
                path.write_bytes(header + b'stale')
                path.chmod(0o755)
            actual_run, actual_output = subprocess.run, subprocess.check_output

            def output(cmd, **kwargs):
                if cmd == ['rustc', '-vV']:
                    return 'rustc fixture\nhost: ' + native + '\n'
                return actual_output(cmd, **kwargs)

            def run(cmd, **kwargs):
                if cmd[0] != 'cargo':
                    return actual_run(cmd, **kwargs)
                self.assertEqual(cmd[cmd.index('--target') + 1], native)
                destination = cache / native / 'release'
                destination.mkdir(parents=True)
                for name in release.NAMES:
                    path = destination / name
                    path.write_bytes(header + b'fresh native build')
                    path.chmod(0o755)
                return subprocess.CompletedProcess(cmd, 0)

            bundle = root / 'release'
            with patch.object(release.platform, 'system', return_value='Linux'), \
                    patch.object(release.platform, 'machine', return_value='x86_64'), \
                    patch.object(release.subprocess, 'run', side_effect=run), \
                    patch.object(release.subprocess, 'check_output', side_effect=output), \
                    patch.dict(os.environ, {'CARGO_BUILD_TARGET': 'aarch64-unknown-linux-gnu'}), \
                    patch.object(sys, 'argv', ['package_release.py', str(repo), commit, str(bundle), '--target-dir', str(cache)]):
                release.main()
            for name in release.NAMES:
                self.assertEqual((bundle / 'bin' / name).read_bytes(), header + b'fresh native build')
            self.assertEqual(json.loads((bundle / 'SOURCE.json').read_text())['cargo_target'], native)

    def test_wrong_platform_architecture_and_symlink_are_rejected(self):
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / "app"
            header = bytearray(20)
            header[:7] = b"\x7fELF\x02\x01\x01"
            header[16:18] = b"\x03\x00"
            header[18:20] = b"\x3e\x00"
            path.write_bytes(header)
            path.chmod(0o755)
            release.verify_elf(path, "x86_64")
            with self.assertRaises(RuntimeError):
                release.verify_elf(path, "aarch64")
            alias = Path(raw) / "alias"
            alias.symlink_to(path)
            with self.assertRaises(RuntimeError):
                release.verify_elf(alias, "x86_64")
            path.write_bytes(b"\xcf\xfa\xed\xfe" + bytes(16))
            with self.assertRaises(RuntimeError):
                release.verify_elf(path, "x86_64")

    def test_manifest_exact_inventory_and_no_overwrite(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            path = root / "SOURCE.json"
            path.write_text("original")
            release.write_manifest(root)
            expected = f"{release.digest(path)}  SOURCE.json\n"
            self.assertEqual((root / "MANIFEST.txt").read_text(), expected)
            self.assertEqual((root / "MANIFEST.sha256").read_text(), expected)
            with self.assertRaises(RuntimeError):
                release.write_manifest(root)
            self.assertEqual((root / "MANIFEST.txt").read_text(), expected)


if __name__ == "__main__":
    unittest.main()
