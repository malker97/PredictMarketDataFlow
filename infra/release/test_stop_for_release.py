import contextlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import stop_for_release as stop

RUN = '1500-42'
MD_INV = 'a' * 32
VD = 'pm-soak-validator.service'


def state(pid='42', invocation='b' * 32, active=True):
    return {'LoadState': 'loaded', 'ActiveState': 'active' if active else 'inactive',
            'SubState': 'running' if active else 'dead', 'MainPID': pid if active else '0',
            'InvocationID': invocation, 'NRestarts': '0', 'ExecMainStartTimestamp': 'mock-time',
            'ExecMainStartTimestampMonotonic': '1000', 'Result': 'success', 'ExecMainStatus': '0'}


def row(kind, final=False):
    return {'record_type': kind, 'run_id': RUN, 'report_kind': 'FINAL' if final else 'PERIODIC',
            'latest_round': {'complete': not final}, 'raw_drift': 16, 'unresolved': 12}


def outputs(root):
    for name, kind in (('validation.jsonl', 'summary'), ('reference-fork.jsonl', 'reference_fork_summary')):
        (root / name).write_text(json.dumps(row(kind)) + '\n')
    (root / 'SOAK-RUN-ID.txt').write_text(RUN + '\n')
    (root / 'SOAK-CONTINUITY-BREACH.json').write_text('{"old_failure":true}\n')


class StopTests(unittest.TestCase):
    def test_drain_then_stop_order_partial_final_and_full_failures_are_preserved(self):
        for old_failure in (None, 'timeout', 'missing_final'):
            with self.subTest(old_failure=old_failure), tempfile.TemporaryDirectory() as raw:
                root = Path(raw); outputs(root)
                (root/'SOAK-VERDICT.txt').write_text('old verdict')
                (root/'SOAK-VERDICT.txt.lock').mkdir()
                original = {path.name: path.read_bytes() for path in root.iterdir() if path.is_file()}
                initial = {VD: state(), stop.MD_UNIT: state('43', MD_INV), stop.DB_UNIT: state('44', 'c' * 32)}
                initial[VD]['NRestarts'] = '11'
                current = {name: dict(value) for name, value in initial.items()}
                timer_states = {name: state(active=active) for name, active in (
                    ('pm-storage.timer', True), ('pm-recording-retention@crypto-hourly.timer', False),
                    ('pm-soak-health.timer', True), ('pm-soak-verdict.timer', False))}
                current.update({name: dict(value) for name, value in timer_states.items()})
                actions = []; polls = []; timeouts = {}

                def props(name):
                    if name in current: return current[name]
                    if name == 'pm-storage.service' and polls.count(name) < 2:
                        polls.append(name); return state('90')
                    if name == 'pm-soak-verdict.service':
                        (root/'SOAK-VERDICT.txt').write_text('completed oneshot verdict')
                        (root/'SOAK-VERDICT.txt.lock').rmdir()
                    polls.append(name); return state(active=False)
                def stopping(name, timeout):
                    # Every timer state must be durably recorded before the first system action.
                    before = json.loads((root/'receipt/BEFORE.json').read_text())
                    self.assertEqual(before['timers_before'], timer_states)
                    actions.append(name)
                    timeouts[name] = timeout

                    current[name] = state(active=False)
                    if name == VD:
                        current[name].update(InvocationID='', ExecMainStartTimestamp='',
                                             ExecMainStartTimestampMonotonic='0')
                        if old_failure == 'timeout':
                            current[name]['Result'] = 'timeout'; current[name]['ExecMainStatus'] = '9'
                        elif old_failure != 'missing_final':
                            for filename, kind in (('validation.jsonl','summary'),('reference-fork.jsonl','reference_fork_summary')):
                                with (root/filename).open('a') as stream: stream.write(json.dumps(row(kind, True))+'\n')
                with contextlib.ExitStack() as stack:
                    stack.enter_context(patch.object(stop, 'profile_paths', return_value=(root,VD,'pm-soak')))
                    stack.enter_context(patch.object(stop, 'current_identity', return_value=initial))
                    stack.enter_context(patch.object(stop, 'properties', side_effect=props))
                    stack.enter_context(patch.object(stop, 'stop_unit', side_effect=stopping))
                    stack.enter_context(patch.object(stop.time, 'sleep'))
                    if old_failure:
                        message = 'did not stop normally' if old_failure == 'timeout' else 'missing normal FINAL'
                        with self.assertRaisesRegex(RuntimeError, message):
                            stop.stop('vm', RUN, MD_INV, root/'receipt')
                    else:
                        receipt = stop.stop('vm', RUN, MD_INV, root/'receipt')
                        self.assertTrue(receipt['success'])
                        self.assertFalse(receipt['acceptance_evaluated'])
                        self.assertFalse(receipt['final_records']['validation.jsonl']['latest_round']['complete'])
                self.assertGreaterEqual(polls.count('pm-storage.service'),3)
                self.assertTrue(all(name.endswith('.timer') for name in actions[:4]))
                self.assertEqual(actions[4:], [VD] if old_failure else [VD,stop.MD_UNIT,stop.DB_UNIT])
                receipt=json.loads((root/'receipt/STOP.json').read_text())
                self.assertEqual(receipt['success'], not old_failure)
                self.assertEqual(receipt['timers_before'], timer_states)
                self.assertEqual([name for name, value in receipt['timers_before'].items() if value['ActiveState']=='active'], ['pm-storage.timer','pm-soak-health.timer'])
                if not old_failure:
                    self.assertGreaterEqual(timeouts[stop.MD_UNIT],660)
                    self.assertEqual(receipt['initial'][VD]['NRestarts'], '11')
                    after = next(event['state'] for event in receipt['events'] if event.get('stopped') == VD)
                    self.assertEqual(after['NRestarts'], '0')
                    self.assertEqual(after['InvocationID'], '')

                for name, before in original.items():
                    if name == 'SOAK-VERDICT.txt':
                        self.assertEqual((root/name).read_text(), 'completed oneshot verdict')
                        continue
                    self.assertTrue((root/name).read_bytes().startswith(before))
                    if name.startswith('SOAK-'): self.assertEqual((root/name).read_bytes(),before)
                if old_failure == 'timeout': self.assertIn('timeout',receipt['error'])
                if old_failure == 'missing_final': self.assertIn('missing normal FINAL',receipt['error'])

    def test_stopped_rejects_restart_counter_increase(self):
        initial = state(); initial['NRestarts'] = '11'
        after = state(active=False); after['NRestarts'] = '12'
        with patch.object(stop, 'properties', return_value=after):
            with self.assertRaisesRegex(RuntimeError, 'restarted during stop'):
                stop.stopped(VD, initial)

    def test_stopped_requires_nonnegative_integer_counters_before_and_after(self):
        for invalid in ('-1', '1.5', '', None, 0):
            for invalid_before in (False, True):
                with self.subTest(invalid=invalid, invalid_before=invalid_before):
                    initial = state(); after = state(active=False)
                    (initial if invalid_before else after)['NRestarts'] = invalid
                    with patch.object(stop, 'properties', return_value=after):
                        with self.assertRaisesRegex(RuntimeError, 'invalid service restart counter'):
                            stop.stopped(VD, initial)

    def test_identity_refusal_makes_no_system_changes(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);outputs(root)
            with patch.object(stop,'profile_paths',return_value=(root,VD,'pm-soak')), patch.object(stop,'current_identity',side_effect=RuntimeError('wrong invocation')), patch.object(stop,'stop_unit') as action:
                with self.assertRaisesRegex(RuntimeError,'wrong invocation'): stop.stop('vm',RUN,MD_INV,root/'receipt')
                action.assert_not_called()
                self.assertFalse(json.loads((root/'receipt/STOP.json').read_text())['success'])

    def test_real_run_identity_requires_pid_invocation_lifetime_and_owned_outputs(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw).resolve();outputs(root)
            states={VD:state(),stop.MD_UNIT:state('43',MD_INV),stop.DB_UNIT:state('44','c'*32)}
            identities={(p.stat().st_dev,p.stat().st_ino) for p in (root/'validation.jsonl',root/'reference-fork.jsonl')}
            with patch.object(stop,'profile_paths',return_value=(root,VD,'pm-soak')), patch.object(stop,'properties',side_effect=lambda name:states[name]), patch.object(stop,'command',return_value='1000'), patch.object(stop,'open_identities',return_value=identities):
                self.assertEqual(stop.current_identity('vm',RUN,MD_INV),states)
                with self.assertRaisesRegex(RuntimeError,'PID differs'):stop.current_identity('vm','1500-99',MD_INV)
                with self.assertRaisesRegex(RuntimeError,'invocation differs'):stop.current_identity('vm',RUN,'d'*32)
                with self.assertRaisesRegex(RuntimeError,'startup'):stop.current_identity('vm','900-42',MD_INV)
                with patch.object(stop,'open_identities',return_value=set()):
                    with self.assertRaisesRegex(RuntimeError,'does not hold'):stop.current_identity('vm',RUN,MD_INV)

    def test_running_or_failed_oneshot_is_never_interrupted(self):
        with patch.object(stop,'properties',return_value=state('90')), patch.object(stop.time,'monotonic',return_value=6), patch.object(stop,'stop_unit') as action:
            with self.assertRaisesRegex(RuntimeError,'natural completion'):stop.wait_oneshot('pm-storage.service',5)
            action.assert_not_called()
        failed=state(active=False);failed.update(ActiveState='failed',Result='exit-code')
        with patch.object(stop,'properties',return_value=failed):
            with self.assertRaisesRegex(RuntimeError,'successfully'):stop.wait_oneshot('pm-storage.service',10)

    def test_fifo_and_symlink_controls_and_partial_final_are_refused(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);fifo=root/'SOAK-RUN-ID.txt';os.mkfifo(fifo)
            with self.assertRaisesRegex(RuntimeError,'regular file'):stop.controls(root)
            fifo.unlink();target=root/'target';target.write_text('data');(root/'SOAK-RUN-ID.txt').symlink_to(target)
            with self.assertRaises(OSError):stop.controls(root)
            target.write_text('{"report_kind":"FINAL"}')
            with self.assertRaisesRegex(RuntimeError,'partial line'):stop.last_record(target)

    def test_fd_ownership_distinguishes_writer_from_reader(self):
        with tempfile.TemporaryDirectory() as raw:
            root=Path(raw);(root/'42/fd').mkdir(parents=True);(root/'42/fdinfo').mkdir()
            for number, flags in (('7','0100001'),('8','0100000')):
                (root/'42/fd'/number).write_text('data')
                (root/'42/fdinfo'/number).write_text('flags:\t'+flags+'\n')
            original_path=Path
            with patch.object(stop,'Path',side_effect=lambda value:root/original_path(value).relative_to('/proc')):
                self.assertEqual(len(stop.open_identities('42')),2)
                self.assertEqual(len(stop.open_identities('42',writable=True)),1)

    def test_system_action_guard_is_enforced_even_when_imported(self):
        with patch.object(stop.sys,'platform','darwin'), patch.object(stop.subprocess,'run') as run:
            with self.assertRaisesRegex(RuntimeError,'actual Linux'):stop.stop_unit(VD,30)
            run.assert_not_called()


if __name__ == '__main__':unittest.main()
