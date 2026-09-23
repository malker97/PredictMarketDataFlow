#!/usr/bin/env python3
"""Freeze and audit an already-bound VM four-hour window; do not schedule or stop services.

Usage (root on the actual Linux VM):
  python3 finalize_window.py /absolute/ARM.json /absolute/new-attempt-directory

README / arming receipt contract:
ARM.json must be an exclusively created, regular, single-link, root-owned read-only
file (for example 0444), sealed before scheduling this command. Populate it from
actual probes, never from synthetic status/time overrides. Required exact fields:
  schema_version: 1, kind: "vm_canary_4h_arm", profile: "vm"
  window_path: "/home/zhengmao/soak/SOAK-WINDOW.json"
  window_sha256: SHA256 of that existing immutable binding
  host_boot_id: actual /proc/sys/kernel/random/boot_id
  armed_at_epoch_ms: actual time.time_ns() // 1_000_000 at arming
  armed_at_monotonic_ns: actual time.monotonic_ns() at arming
  unit_identity: for VD, MD and dashboard, the actual MainPID, InvocationID,
    ExecMainStartTimestampMonotonic and NRestarts strings from systemctl show.
The window must already be vm-canary-4h/14400 seconds. Its run/invocations/release
and original source inode identities stay authoritative. Schedule natively later;
this command itself creates no timer/heartbeat and never resets a failed window.

It waits at most --wait-seconds for real monotonic duration/a late summary or its
exact reference counterpart, never for quality to improve. Complete health/native
scripts run with a fresh path-only environment and real probes/clock. Native exit 0
can still be REVIEW. Success is only NATIVE_WINDOW_PASS: complete canary acceptance
remains pending the caller's catalog and metrics assessment. It is not 24h/M1 or
evidence that a zero-candidate run exercised reconciliation. All attempts retain
a sealed FINAL.json and manifest. Raw/reference originals keep running and may append.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import time

# Release inventories are immutable; local helper imports must not create bytecode.
sys.dont_write_bytecode = True

import capture_prefix as capture
from bind_window import sha
from install_release import current_link, verify_manifest, write_json
from package_release import require, sync_directory, write_manifest
from stop_for_release import (CONTROL_NAMES, DB_UNIT, IDENTITY_KEYS, MD_UNIT, controls,
                              current_identity, fingerprint, json_record, last_record,
                              profile_paths)

DURATION = 14_400
BASE_ENV = {'PATH': '/usr/sbin:/usr/bin:/sbin:/bin', 'LC_ALL': 'C', 'TZ': 'UTC'}
HELPERS = Path('/usr/local/libexec/pm-soak')
HELPER_NAMES = ('profile.sh', 'bind-marketdata-continuity.sh', 'health-snapshot.sh', 'soak-verdict.sh')
ARM_FIELDS = {'schema_version', 'kind', 'profile', 'window_path', 'window_sha256', 'host_boot_id',
              'armed_at_epoch_ms', 'armed_at_monotonic_ns', 'unit_identity'}
BREACH = 'SOAK-CONTINUITY-BREACH.json'


def uint(value, minimum=0):
    return type(value) is int and minimum <= value <= 2**64 - 1


def immutable_json(path):
    require(path.is_absolute() and path.resolve() == path, 'immutable receipt path must be canonical')
    with capture.open_source(path)[0] as stream:
        info = os.fstat(stream.fileno())
        require(info.st_uid == os.geteuid() and not stat.S_IMODE(info.st_mode) & 0o222
                and info.st_nlink == 1, 'receipt must be owned, read-only and single-link')
        data = stream.read(1024 * 1024 + 1)
    require(0 < len(data) <= 1024 * 1024 and len(data) == info.st_size, 'receipt size changed or exceeds budget')
    witness = fingerprint(path)
    require(witness['device'] == info.st_dev and witness['inode'] == info.st_ino
            and witness['bytes'] == len(data) and witness['sha256'] == hashlib.sha256(data).hexdigest(),
            'immutable receipt changed while reading')
    return json_record(data), witness


def load_plan(arm_path):
    arm, arm_witness = immutable_json(arm_path)
    require(set(arm) == ARM_FIELDS and type(arm['schema_version']) is int and arm['schema_version'] == 1
            and arm['kind'] == 'vm_canary_4h_arm' and arm['profile'] == 'vm', 'invalid arming receipt')
    root, validator, _ = profile_paths('vm')
    require(Path(arm['window_path']) == root / 'SOAK-WINDOW.json', 'arming receipt names another live root')
    window, window_witness = immutable_json(root / 'SOAK-WINDOW.json')
    require(re.fullmatch('[0-9a-f]{64}', arm['window_sha256']) and arm['window_sha256'] == window_witness['sha256'], 'bound window hash changed')
    require(type(window.get('schema_version')) is int and window['schema_version'] == 1
            and window.get('window') == 'vm-canary-4h' and window.get('profile') == 'vm'
            and type(window.get('duration_seconds')) is int and window['duration_seconds'] == DURATION
            and uint(window.get('start_ms'), 1) and uint(window.get('bound_at_ms'), window['start_ms']), 'not an already-bound VM four-hour window')
    require(isinstance(window.get('validator_run_id'), str) and re.fullmatch('[1-9][0-9]*-[1-9][0-9]*', window['validator_run_id'])
            and window['start_ms'] >= int(window['validator_run_id'].split('-', 1)[0]), 'window predates its actual run')
    require(uint(arm['armed_at_epoch_ms'], window['bound_at_ms']) and uint(arm['armed_at_monotonic_ns'], 1)
            and arm['armed_at_epoch_ms'] <= time.time_ns() // 1_000_000, 'arming clock is invalid/future')
    require(isinstance(arm['unit_identity'], dict) and set(arm['unit_identity']) == {validator, MD_UNIT, DB_UNIT}, 'arming unit set differs')
    for identity in arm['unit_identity'].values():
        require(isinstance(identity, dict) and set(identity) == set(IDENTITY_KEYS)
                and re.fullmatch('[1-9][0-9]*', identity.get('MainPID', ''))
                and re.fullmatch('[0-9a-f]{32}', identity.get('InvocationID', ''))
                and re.fullmatch('[1-9][0-9]*', identity.get('ExecMainStartTimestampMonotonic', ''))
                and re.fullmatch('[0-9]+', identity.get('NRestarts', '')), 'invalid arming unit identity')
    require(arm['unit_identity'][validator]['InvocationID'] == window['validator_invocation']
            and arm['unit_identity'][MD_UNIT]['InvocationID'] == window['marketdata_invocation'], 'arming identities differ from bound window')
    require(arm['armed_at_monotonic_ns'] >= max(int(value['ExecMainStartTimestampMonotonic']) for value in arm['unit_identity'].values()) * 1000, 'arming precedes its processes')
    return root, window, arm, arm_witness, window_witness


def collect_probe(window):
    """Read real process ownership and code; none of these values are child overrides."""
    states = current_identity('vm', window['validator_run_id'], window['marketdata_invocation'])
    root, validator, _ = profile_paths('vm')
    require(states[validator]['InvocationID'] == window['validator_invocation'], 'validator invocation changed')
    release = Path(window['release'])
    require(current_link('vm').is_symlink() and current_link('vm').resolve() == release, 'current release changed')
    verify_manifest(release)
    manifest = dict(line.split('  ', 1)[::-1] for line in (release / 'MANIFEST.txt').read_text().splitlines())
    binaries = {}
    for binary, unit in (('pm-marketdata', MD_UNIT), ('pm-validator', validator), ('pm-dashboard', DB_UNIT)):
        pid = states[unit]['MainPID']
        expected = window['binaries'][binary]
        require(uint(expected.get('pid'), 1) and str(expected['pid']) == pid, 'bound binary PID changed')
        live = sha(Path('/usr/local/bin') / binary)
        loaded = sha(Path(f'/proc/{pid}/exe'))
        require(live == loaded == expected['sha256'] == manifest['bin/' + binary], 'bound/live/process binary changed')
        binaries[binary] = {'pid': pid, 'sha256': live, 'proc_sha256': loaded}
    helpers = {name: sha(HELPERS / name) for name in HELPER_NAMES}
    require(all(value == manifest['infra/soak/' + name] for name, value in helpers.items()), 'installed helper differs from release')
    files = {}
    for name in ('validation.jsonl', 'reference-fork.jsonl'):
        with capture.open_source(root / name)[0] as stream:
            info = os.fstat(stream.fileno())
        files[name] = [info.st_dev, info.st_ino]
        require(files[name] == window['file_identity'][name], 'original run output inode changed')
    return {'units': states, 'source_files': files, 'binaries': binaries, 'helpers': helpers,
            'manifest_sha256': sha(release / 'MANIFEST.txt'),
            'boot_id': Path('/proc/sys/kernel/random/boot_id').read_text().strip(),
            'wall_ms': time.time_ns() // 1_000_000, 'monotonic_ns': time.monotonic_ns()}


def authenticate_probe(probe, arm, baseline=None):
    require(probe['boot_id'] == arm['host_boot_id'], 'host boot changed')
    for name, expected in arm['unit_identity'].items():
        require(all(probe['units'][name].get(key) == value for key, value in expected.items()), 'fixed process identity changed: ' + name)
    if baseline is not None:
        for key in ('units', 'source_files', 'binaries', 'helpers', 'manifest_sha256', 'boot_id'):
            require(probe[key] == baseline[key], 'probe changed during finalization: ' + key)


def wait_tick(deadline, reason):
    require(time.monotonic() < deadline, reason)
    time.sleep(min(1, max(0, deadline - time.monotonic())))


def capture_boundary(root, destination, run_id, start_ms, deadline, report):
    """Reuse selection/copy helpers, retaining the selected raw FD while its exact ref arrives."""
    with contextlib.ExitStack() as stack:
        while True:
            raw, info = capture.open_source(root / 'validation.jsonl')
            try:
                chosen = capture.latest_summary(raw, info.st_size, run_id, 'summary')
            except Exception:
                raw.close()
                raise
            summary = chosen['summary']; coverage = summary.get('latest_round') or {}
            completed, generated = coverage.get('completed_at_ms'), summary.get('generated_at_ms')
            bounds = uint(completed, start_ms) and uint(generated, completed)
            report['boundary_selection'] = {'raw_end_offset': chosen['end_offset'], 'raw_sha256': chosen['sha256'],
                'generated_at_ms': generated, 'completed_at_ms': completed, 'latest_round_complete': coverage.get('complete')}
            # Invalid/partial latest summaries are frozen as failures, never skipped in search of good ones.
            if not bounds or coverage.get('complete') is not True or completed - start_ms >= DURATION * 1000:
                stack.enter_context(raw)
                break
            raw.close()
            wait_tick(deadline, 'latest actual round has not reached four hours')
        require(uint(generated, 1), 'latest raw summary has an invalid timestamp')
        reference, reference_info = capture.open_source(root / 'reference-fork.jsonl')
        stack.enter_context(reference)
        while True:
            require((root / 'validation.jsonl').stat().st_ino == info.st_ino, 'raw output changed while awaiting reference')
            current = os.fstat(reference.fileno())
            try:
                selected_reference = capture.latest_summary(reference, current.st_size, run_id, 'reference_fork_summary', generated)
                reference_info = current
                break
            except RuntimeError as error:
                if str(error) != 'matching summary has not been written':
                    raise
                wait_tick(deadline, 'exact reference summary has not arrived')
        destination.mkdir()
        receipt = {'schema_version': 1, 'run_id': run_id, 'window_start_ms': start_ms, 'duration_seconds': DURATION,
            'raw_summary': summary, 'reference_summary': selected_reference['summary'],
            'duration_met': bool(bounds and completed - start_ms >= DURATION * 1000),
            'latest_round_complete': coverage.get('complete') is True, 'files': {}}
        for name, stream, initial, selected in (('validation.jsonl', raw, info, chosen), ('reference-fork.jsonl', reference, reference_info, selected_reference)):
            receipt['files'][name] = capture.copy_verified_prefix(stream, root / name, initial, selected, destination / name)
        write_json(destination / 'PREFIX.json', receipt)
        sync_directory(destination)
        return receipt


def freeze_file(source, destination, complete_lines=False):
    with capture.open_source(source)[0] as stream:
        initial = os.fstat(stream.fileno()); length = initial.st_size
        if complete_lines and length:
            offset = max(0, length - capture.MAX_LINE_BYTES - 1)
            stream.seek(offset)
            tail = stream.read(length - offset)
            require(len(tail) == length - offset, 'health history shortened during selection')
            newline = tail.rfind(b'\n')
            require(newline >= 0, 'health history has no bounded complete tail')
            length = max(0, initial.st_size - capture.MAX_LINE_BYTES - 1) + newline + 1
        stream.seek(0); remaining = length; digest = hashlib.sha256()
        while remaining:
            chunk = stream.read(min(remaining, 1024 * 1024))
            require(chunk, 'source shortened while freezing control/history')
            digest.update(chunk); remaining -= len(chunk)
        return capture.copy_verified_prefix(stream, source, initial,
            {'end_offset': length, 'sha256': digest.hexdigest()}, destination)


def child_environment(output):
    # Deliberately do not inherit os.environ, even if SOAK_TEST_MODE or BASH_ENV was injected.
    control = output / 'controls'; prefix = output / 'prefix'
    return {**BASE_ENV,
        'SOAK_TEST_MODE': '1', 'SOAK_PROFILE': 'vm', 'SOAK_TEST_ROOT': str(output),
        'SOAK_VALIDATION_FILE': str(prefix / 'validation.jsonl'),
        'SOAK_REFERENCE_FORK_FILE': str(prefix / 'reference-fork.jsonl'),
        'SOAK_VERDICT_FILE': str(output / 'SOAK-VERDICT.txt'),
        'SOAK_START_FILE': str(control / 'SOAK-START.txt'), 'SOAK_RUN_ID_FILE': str(control / 'SOAK-RUN-ID.txt'),
        'SOAK_MARKETDATA_PROOF_FILE': str(control / 'SOAK-MARKETDATA-PROOF.json'),
        'SOAK_CONTINUITY_BREACH_FILE': str(control / BREACH),
        'SOAK_VERDICT_LOCK_DIR': str(output / '.native-verdict.lock'),
        'SOAK_HEALTH_LOG_FILE': str(output / 'health-at-capture.jsonl')}


def run_child(name, environment, output, timeout):
    started = time.time_ns() // 1_000_000
    process = subprocess.Popen([str(HELPERS / name)], env=environment, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True, start_new_session=True)
    timed_out = False
    try:
        stdout, stderr = process.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        timed_out = True
        # Only our auditor process group is signalled; data-plane units are never touched.
        with contextlib.suppress(ProcessLookupError): os.killpg(process.pid, signal.SIGTERM)
        try:
            stdout, stderr = process.communicate(timeout=5)
        except subprocess.TimeoutExpired:
            with contextlib.suppress(ProcessLookupError): os.killpg(process.pid, signal.SIGKILL)
            stdout, stderr = process.communicate()
    (output / (name + '.stdout')).write_text(stdout)
    (output / (name + '.stderr')).write_text(stderr)
    return {'helper': name, 'returncode': process.returncode, 'timed_out': timed_out,
            'started_at_ms': started, 'finished_at_ms': time.time_ns() // 1_000_000}


def finalize(arm_path, output, wait_seconds=60):
    # Existing read-only helpers inherit os.environ for their system commands. Sanitize those
    # probes as well as native children; restore the importing caller's environment afterwards.
    inherited = dict(os.environ)
    try:
        os.environ.clear(); os.environ.update(BASE_ENV)
        return _finalize(arm_path, output, wait_seconds)
    finally:
        os.environ.clear(); os.environ.update(inherited)


def _finalize(arm_path, output, wait_seconds=60):
    require(type(wait_seconds) is int and 0 <= wait_seconds <= 600, 'invalid bounded wait')
    require(output.is_absolute() and output.resolve() == output and not os.path.lexists(output), 'use a new canonical attempt directory')
    live_root = profile_paths('vm')[0]
    require(not output.is_relative_to(live_root) and not live_root.is_relative_to(output), 'attempt overlaps live run root')
    output.mkdir(parents=True, mode=0o700)
    report = {'schema_version': 1, 'kind': 'vm_canary_4h_finalization', 'result': 'REVIEW',
              'scope': 'native_window_only', 'complete_canary_acceptance_pending': True,
              'duration_seconds': DURATION, 'actual_reconciliation_observed': False, 'proof_coverage': 'not_evaluated'}
    try:
        root, window, arm, arm_witness, window_witness = load_plan(arm_path)
        require(not output.is_relative_to(root) and not root.is_relative_to(output), 'attempt overlaps live run root')
        report.update(window=window, arm=arm, arming_witness=arm_witness)
        before = collect_probe(window); authenticate_probe(before, arm)
        report['probe_before'] = before
        deadline = time.monotonic() + wait_seconds
        while time.monotonic_ns() - arm['armed_at_monotonic_ns'] < DURATION * 1_000_000_000:
            wait_tick(deadline, 'four real monotonic hours have not elapsed')
        report['monotonic_elapsed_ns'] = time.monotonic_ns() - arm['armed_at_monotonic_ns']
        original_controls = controls(root)
        required = set(CONTROL_NAMES) - {BREACH}
        require(required <= set(original_controls), 'bound controls are incomplete')
        require(original_controls['SOAK-WINDOW.json'] == window_witness, 'window changed before capture')
        report['controls_before'] = original_controls
        frozen = output / 'controls'; frozen.mkdir()
        for name, witness in original_controls.items():
            item = freeze_file(root / name, frozen / name)
            require(item['prefix_sha256'] == witness['sha256'] and item['prefix_bytes'] == witness['bytes'], 'control changed while copying: ' + name)
        require((frozen / 'SOAK-RUN-ID.txt').read_text().strip() == window['validator_run_id'], 'bound run control changed')
        require((frozen / 'SOAK-START.txt').read_text().strip() == window['start'], 'bound start control changed')
        if (root / 'health-log.jsonl').exists():
            report['health_history'] = freeze_file(root / 'health-log.jsonl', output / 'health-history.jsonl', complete_lines=True)
        prefix = capture_boundary(root, output / 'prefix', window['validator_run_id'], window['start_ms'], deadline, report)
        report['prefix'] = prefix
        environment = child_environment(output); report['child_environment'] = environment
        health_run = run_child('health-snapshot.sh', environment, output, 30)
        report['health_execution'] = health_run
        require(health_run['returncode'] == 0 and not health_run['timed_out'], 'full health snapshot failed')
        health = last_record(output / 'health-at-capture.jsonl'); report['health_snapshot'] = health
        native_run = run_child('soak-verdict.sh', environment, output, 120)
        report['native_execution'] = native_run
        require(native_run['returncode'] == 0 and not native_run['timed_out'], 'full native verdict failed')
        result_lines = [line for line in (output / 'SOAK-VERDICT.txt').read_text().splitlines() if line.startswith('RESULT:')]
        report['native_result_lines'] = result_lines
        after = collect_probe(window); report['probe_after'] = after
        authenticate_probe(after, arm, before)
        require(fingerprint(arm_path) == arm_witness, 'arming receipt changed')
        require(controls(root) == original_controls, 'live controls changed or a new breach was latched')
        require(BREACH not in original_controls and not (frozen / BREACH).exists(), 'continuity breach is present')
        for name, witness in prefix['files'].items():
            source = fingerprint(root / name, witness['prefix_bytes'])
            require(source == {'device': witness['device'], 'inode': witness['inode'], 'bytes': witness['prefix_bytes'], 'sha256': witness['prefix_sha256']}, 'source prefix changed after native assessment')
            require([source['device'], source['inode']] == window['file_identity'][name], 'capture is not the bound source inode')
        if 'health_history' in report:
            item = report['health_history']; source = fingerprint(root / 'health-log.jsonl', item['prefix_bytes'])
            require(source['sha256'] == item['prefix_sha256'] and source['device'] == item['device'] and source['inode'] == item['inode'], 'health history prefix changed')
        require(prefix['duration_met'] and prefix['latest_round_complete'], 'latest actual round is incomplete or under four hours')
        require(health.get('source') == 'crypto-hourly' and 'error' not in health
                and health.get('continuity', {}).get('continuity_ok') is True, 'real health/continuity snapshot refused acceptance')
        require(len(result_lines) == 1 and result_lines[0].startswith('RESULT: PASS-SO-FAR ('), 'native result is not PASS-SO-FAR')
        counts = prefix['reference_summary'].get('counts')
        require(isinstance(counts, dict) and uint(counts.get('candidates')) and uint(counts.get('reconciled')), 'proof counts are unavailable')
        report['proof_counts'] = counts
        report['actual_reconciliation_observed'] = counts['reconciled'] > 0
        report['proof_coverage'] = 'observed_reconciliation' if counts['reconciled'] > 0 else 'uncovered_zero_reconciliations'
        report['result'] = 'NATIVE_WINDOW_PASS'
    except Exception as error:
        report['error'] = str(error)
    finally:
        report['finished_at_ms'] = time.time_ns() // 1_000_000
        for path in output.rglob('*'):
            if path.is_file() and not path.is_symlink():
                with path.open('rb') as stream: os.fsync(stream.fileno())
        for directory in sorted((path for path in output.rglob('*') if path.is_dir()),
                                key=lambda path: len(path.parts), reverse=True):
            sync_directory(directory)
        write_json(output / 'FINAL.json', report)
        write_manifest(output)
        sync_directory(output); sync_directory(output.parent)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('arming_receipt', type=Path)
    parser.add_argument('output', type=Path)
    parser.add_argument('--wait-seconds', type=int, default=60)
    args = parser.parse_args()
    require(sys.platform.startswith('linux') and os.geteuid() == 0, 'live finalization requires root on the actual Linux VM')
    report = finalize(args.arming_receipt, args.output, args.wait_seconds)
    print(json.dumps({'result': report['result'], 'scope': report['scope'],
                     'complete_canary_acceptance_pending': report['complete_canary_acceptance_pending'],
                     'proof_coverage': report['proof_coverage'], 'receipt': str(args.output / 'FINAL.json')}))
    return 0 if report['result'] == 'NATIVE_WINDOW_PASS' else 1


if __name__ == '__main__':
    raise SystemExit(main())
