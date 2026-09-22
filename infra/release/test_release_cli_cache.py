"""Invoking a packaged helper must not add files to its immutable inventory."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


class ImmutableHelperTests(unittest.TestCase):
    def test_plain_python_help_keeps_the_packaged_helper_inventory_unchanged(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            names = ('package_release', 'install_release', 'bind_window', 'capture_prefix',
                     'stop_for_release', 'check_catalog', 'finalize_window')
            for name in names:
                shutil.copyfile(Path(__file__).with_name(name + '.py'), root / (name + '.py'))
            before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in root.iterdir()}
            env = dict(os.environ)
            env.pop('PYTHONDONTWRITEBYTECODE', None)
            env.pop('PYTHONPYCACHEPREFIX', None)
            for name in names:
                if name == 'capture_prefix':
                    continue  # Library-only module; each real CLI must protect its imports.
                result = subprocess.run([sys.executable, str(root / (name + '.py')), '--help'],
                                        env=env, capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual({str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest() for p in root.rglob('*') if p.is_file()}, before, name)


if __name__ == '__main__':
    unittest.main()
