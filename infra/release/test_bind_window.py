import importlib.util
from pathlib import Path
import tempfile
import unittest

spec = importlib.util.spec_from_file_location("bind_window", Path(__file__).with_name("bind_window.py"))
bind = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bind)


class BindingTests(unittest.TestCase):
    def test_duration_is_explicit_and_profile_bound(self):
        self.assertEqual(bind.window_duration("vm", "vm-canary-4h"), 14400)
        self.assertEqual(bind.window_duration("vm", "strict-24h"), 86400)
        self.assertEqual(bind.window_duration("aws", "strict-24h"), 86400)
        for profile, window in (("aws", "vm-canary-4h"), ("vm", "4h")):
            with self.assertRaises(RuntimeError):
                bind.window_duration(profile, window)

    def test_runtime_and_archive_hook_fail_closed(self):
        self.assertEqual(bind.timespan_us("1d 6h"), 108000000000)
        for value in ("infinity", "30", "30h rubbish"):
            with self.assertRaises(RuntimeError):
                bind.timespan_us(value)
        good = "{ path=/usr/bin/systemctl ; argv[]=/usr/bin/systemctl start pm-validator-archive@vm.service ; ignore_errors=no ; code=exited ; status=0/SUCCESS ; pid=42 ; start_time=[Tue 2026-09-22 12:00:00 UTC] ; stop_time=[Tue 2026-09-22 12:00:01 UTC] }"
        bind.archive_hook_record(good, "pm-validator-archive@vm.service")
        for value in (good.replace("status=0/SUCCESS", "status=1/FAILURE"), good.replace("ignore_errors=no", "ignore_errors=yes"), good + good):
            with self.assertRaises(RuntimeError):
                bind.archive_hook_record(value, "pm-validator-archive@vm.service")

    def test_control_creation_never_overwrites_or_follows_symlinks(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            path = root / "SOAK-WINDOW.json"
            bind.write_control(path, "original\n")
            with self.assertRaises(FileExistsError):
                bind.write_control(path, "replacement\n")
            self.assertEqual(path.read_text(), "original\n")
            link = root / "SOAK-START.txt"
            link.symlink_to(path)
            with self.assertRaises(FileExistsError):
                bind.write_control(link, "replacement\n")
            self.assertEqual(path.read_text(), "original\n")


if __name__ == "__main__":
    unittest.main()
