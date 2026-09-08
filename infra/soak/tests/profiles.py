#!/usr/bin/env python3
"""Exercise real entry points with no production writes or service calls."""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

SOAK = Path(__file__).resolve().parents[1]
SCRIPTS = ('bind-marketdata-continuity.sh', 'health-snapshot.sh', 'soak-verdict.sh')
ROOTS = ('/home/zhengmao/soak', '/data/polymarket/validator-vm',
         '/data/polymarket/validator-aws', '/var/lib/pm-validator-crypto-hourly',
         '/var/lib/private/pm-validator-crypto-hourly')


class Profiles(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name).resolve()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith('SOAK_')}
        self.called = self.root / 'unexpected-command'
        stubs = self.root / 'bin'
        stubs.mkdir()
        for name in ('jq', 'systemctl', 'curl', 'mktemp', 'mkdir', 'install'):
            path = stubs / name
            path.write_text(f'#!/bin/bash\nprintf "%s\\n" "$0" >> "{self.called}"\nexit 77\n')
            path.chmod(0o755)
        self.env['PATH'] = f'{stubs}:{self.env["PATH"]}'

    def run_script(self, script, args=(), **env):
        return subprocess.run(['bash', str(SOAK / script), *args],
                              env=self.env | env, text=True, capture_output=True)

    def test_exact_profile_mapping_and_vm_default(self):
        for script in SCRIPTS:
            default = self.run_script(script, ('--print-profile',))
            vm = self.run_script(script, ('--print-profile',), SOAK_PROFILE='vm')
            aws = self.run_script(script, ('--print-profile',), SOAK_PROFILE='aws')
            self.assertEqual((default.returncode, vm.returncode, aws.returncode), (0, 0, 0))
            self.assertEqual(default.stdout, vm.stdout)
            self.assertEqual(vm.stdout.splitlines(), ['profile=vm', 'root=/home/zhengmao/soak',
                'validator_unit=pm-soak-validator.service',
                'health_url=http://192.168.50.110:8080/api/v1/health'])
            self.assertEqual(aws.stdout.splitlines(), ['profile=aws', 'root=/data/polymarket/validator-aws',
                'validator_unit=pm-validator@crypto-hourly.service',
                'health_url=http://127.0.0.1:8765/api/v1/health'])
        self.assertFalse(self.called.exists())

    def test_unknown_profile_and_overrides_rejected_before_side_effects(self):
        for script in SCRIPTS:
            for mode in ('0', '1'):
                for profile in ('', 'unknown', '../aws', '/data/polymarket/validator-aws', 'AWS'):
                    result = self.run_script(script, SOAK_PROFILE=profile, SOAK_TEST_MODE=mode)
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn('SOAK_PROFILE must be vm or aws', result.stderr)
            for override in ('SOAK_ROOT', 'SOAK_RUN_ROOT', 'SOAK_HEALTH_URL', 'SOAK_START_FILE',
                             'SOAK_VALIDATOR_UNIT', 'SOAK_HEALTH_LOG_FILE', 'SOAK_VERDICT_FILE', 'SOAK_other'):
                result = self.run_script(script, SOAK_PROFILE='aws', **{override: str(self.root / 'escape')})
                self.assertNotEqual(result.returncode, 0)
                self.assertIn('override rejected', result.stderr)
            self.assertNotEqual(self.run_script(script, ('--root', str(self.root))).returncode, 0)
            for mode in ('', 'true', '2'):
                self.assertNotEqual(self.run_script(script, SOAK_TEST_MODE=mode).returncode, 0)
        self.assertNotEqual(self.run_script('install.sh', ('unknown',)).returncode, 0)
        self.assertFalse(self.called.exists())

    def test_testmode_rejects_both_production_roots_aliases_and_input_escape(self):
        fixture = dict(SOAK_TEST_MODE='1', SOAK_TEST_ROOT=str(self.root))
        for key in ('HEALTH_LOG_FILE', 'START_FILE', 'RUN_ID_FILE', 'MARKETDATA_PROOF_FILE',
                    'CONTINUITY_BREACH_FILE', 'VALIDATION_FILE', 'REFERENCE_FORK_FILE', 'VERDICT_FILE'):
            fixture[f'SOAK_{key}'] = str(self.root / key)
        for profile in ('vm', 'aws'):
            for script in SCRIPTS:
                for live in ROOTS:
                    result = self.run_script(script, **(fixture | dict(SOAK_PROFILE=profile, SOAK_TEST_ROOT=live)))
                    self.assertNotEqual(result.returncode, 0)
                for key in ('SOAK_START_FILE', 'SOAK_RUN_ID_FILE'):
                    result = self.run_script(script, **(fixture | {key: '/data/polymarket/validator-aws/SOAK-START.txt'}))
                    self.assertNotEqual(result.returncode, 0)
                link = self.root / 'alias'
                link.symlink_to('/data/polymarket/validator-aws', target_is_directory=True)
                result = self.run_script(script, **(fixture | dict(SOAK_MARKETDATA_PROOF_FILE=str(link / 'proof'))))
                link.unlink()
                self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.called.exists())

    def test_native_units_keep_binding_and_resource_boundaries(self):
        for kind, script in (('health', 'health-snapshot.sh'), ('verdict', 'soak-verdict.sh')):
            service = (SOAK / f'pm-aws-soak-{kind}.service').read_text()
            timer = (SOAK / f'pm-aws-soak-{kind}.timer').read_text()
            for line in ('Environment=SOAK_PROFILE=aws', 'SupplementaryGroups=pm-reference-audit',
                         'ProtectHome=yes', 'ProtectSystem=strict', 'AssertPathIsMountPoint=/data',
                         'ReadWritePaths=/data/polymarket/validator-aws',
                         f'ExecStart=/usr/local/libexec/pm-soak/{script}'):
                self.assertIn(line, service.splitlines())
            self.assertNotIn('/var/lib/private/pm-validator', service)
            self.assertIn(f'Unit=pm-aws-soak-{kind}.service', timer.splitlines())
        verdict = (SOAK / 'pm-aws-soak-verdict.service').read_text()
        for line in ('MemoryMax=1280M', 'OOMPolicy=stop', 'TimeoutStartSec=10min'):
            self.assertIn(line, verdict.splitlines())

    def test_install_requires_stopped_units_and_their_triggers(self):
        source = (SOAK / 'install.sh').read_text()
        for call in ('require_stopped "$validator"', 'require_stopped pm-storage.timer',
                     'require_stopped pm-storage.service'):
            self.assertLess(source.index(call), source.index('install -d'))
        start = source.index('require_stopped() {')
        end = source.index('\n}', start) + 2
        function = source[start:end]
        (self.root / 'bin' / 'systemctl').write_text('#!/bin/bash\nprintf "%s\\n" "$TEST_UNIT_STATE"\n')
        for load in ('loaded', 'not-found'):
            for unit in ('test.service', 'test.timer'):
                state = f'LoadState={load}\nActiveState=inactive\nMainPID=0'
                result = subprocess.run(['bash', '-eu', '-c', function + f'\nrequire_stopped {unit}'],
                    env=self.env | dict(TEST_UNIT_STATE=state), capture_output=True)
                self.assertEqual(result.returncode, 0)
        for state in ('', 'LoadState=error\nActiveState=inactive\nMainPID=0',
                      'LoadState=not-found\nActiveState=active\nMainPID=9',
                      'LoadState=loaded\nActiveState=activating\nMainPID=0',
                      'LoadState=loaded\nActiveState=deactivating\nMainPID=0',
                      'LoadState=loaded\nActiveState=inactive\nMainPID=9',
                      'LoadState=not-found\nActiveState=inactive'):
            result = subprocess.run(['bash', '-eu', '-c', function + '\nrequire_stopped test.service'],
                env=self.env | dict(TEST_UNIT_STATE=state), capture_output=True)
            self.assertNotEqual(result.returncode, 0, state)


if __name__ == '__main__':
    unittest.main()
