import contextlib
import io
from pathlib import Path
import sys
import shutil
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).parent))
import install_release as installer
from package_release import NAMES, digest, write_manifest


class InstallTests(unittest.TestCase):
    def test_partial_install_rollback_and_external_change_guard(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw).resolve()
            release = root / 'release'
            (release / 'bin').mkdir(parents=True)
            header = bytearray(20)
            header[:7] = b'\x7fELF\x02\x01\x01'
            header[16:18] = b'\x03\x00'
            header[18:20] = b'\x3e\x00'
            for name in NAMES:
                path = release / 'bin' / name
                path.write_bytes(header + name.encode())
                path.chmod(0o755)
            write_manifest(release)
            new_hashes = {name: digest(release / 'bin' / name) for name in NAMES}
            new_bytes = (release / 'bin' / NAMES[0]).read_bytes()
            current = root / 'current'
            current.symlink_to(root / 'old-release')
            old = root / 'live-old'
            old.write_bytes(b'old-binary')
            old.chmod(0o755)
            new = root / 'live-new'

            def mapping(*_):
                return {str(path): {'source': 'bin/' + name, 'after': {'sha256': new_hashes[name], 'mode': 0o755}}
                        for path, name in ((old, NAMES[0]), (new, NAMES[1]))}

            real_replace = installer.replace_file

            def interrupt(path, *args, **kwargs):
                if path == new:
                    raise OSError('simulated interruption after one replacement')
                return real_replace(path, *args, **kwargs)

            with contextlib.ExitStack() as stack:
                stack.enter_context(patch.object(installer.platform, 'machine', return_value='x86_64'))
                stack.enter_context(patch.object(installer, 'require_stopped'))
                stack.enter_context(patch.object(installer, 'check_policy'))
                stack.enter_context(patch.object(installer, 'current_link', return_value=current))
                stack.enter_context(patch.object(installer, 'installation_files', side_effect=mapping))
                stack.enter_context(patch.object(installer.subprocess, 'run'))
                stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
                with patch.object(installer, 'replace_file', side_effect=interrupt):
                    with self.assertRaises(OSError):
                        installer.install('vm', release)
                receipt, = root.glob('rollback-*')
                self.assertEqual(old.read_bytes(), new_bytes)
                self.assertFalse(new.exists())
                # The replacement package is precisely what may be broken during rollback.
                shutil.rmtree(release)
                old.write_bytes(b'unrelated-external-change')
                with self.assertRaisesRegex(RuntimeError, 'unrelated changes'):
                    installer.rollback(receipt)
                self.assertEqual(old.read_bytes(), b'unrelated-external-change')
                old.write_bytes(new_bytes)
                installer.rollback(receipt)
                self.assertEqual(old.read_bytes(), b'old-binary')
                self.assertFalse(new.exists())
                self.assertEqual(current.readlink(), root / 'old-release')

    def test_active_service_blocks_changes(self):
        with patch.object(installer, 'properties', return_value={'LoadState': 'loaded', 'ActiveState': 'active', 'MainPID': '123'}):
            with self.assertRaisesRegex(RuntimeError, 'unit not stopped'):
                installer.require_stopped('vm')

    def test_static_rollback_destinations_need_no_new_package(self):
        mapping = installer.installation_files('vm')
        self.assertIn('/usr/local/bin/pm-marketdata', mapping)
        self.assertIsNone(mapping['/usr/local/bin/pm-marketdata']['after']['sha256'])


if __name__ == '__main__':
    unittest.main()
