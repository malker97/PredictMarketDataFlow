#!/usr/bin/env python3
"""Stop one explicitly identified local stack; never delete/archive data or restart services."""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time

# Release inventories are immutable; local helper imports must not create bytecode.
sys.dont_write_bytecode = True

from bind_window import command
from capture_prefix import MAX_LINE_BYTES, open_source
from install_release import write_json
from package_release import require, sync_directory

MD_UNIT = 'pm-marketdata@crypto-hourly.service'
DB_UNIT = 'pm-dashboard.service'
IDENTITY_KEYS = ('MainPID', 'InvocationID', 'ExecMainStartTimestampMonotonic', 'NRestarts')
CONTROL_NAMES = ('SOAK-START.txt', 'SOAK-RUN-ID.txt', 'SOAK-EARLIEST-COMPLETION.txt', 'SOAK-WINDOW.json',
                 'SOAK-MARKETDATA-PROOF.json', 'SOAK-METRICS-BASELINE.json', 'SOAK-CONTINUITY-BREACH.json')


def profile_paths(profile):
    require(profile in ('vm', 'aws'), 'unsupported profile')
    return (Path('/home/zhengmao/soak' if profile == 'vm' else '/data/polymarket/validator-aws'),
            'pm-soak-validator.service' if profile == 'vm' else 'pm-validator@crypto-hourly.service',
            'pm-soak' if profile == 'vm' else 'pm-aws-soak')


def properties(name):
    fields = ('LoadState', 'ActiveState', 'SubState', 'MainPID', 'InvocationID', 'NRestarts',
              'ExecMainStartTimestamp', 'ExecMainStartTimestampMonotonic', 'Result', 'ExecMainStatus')
    return dict(line.split('=', 1) for line in command('systemctl', 'show', name,
                *['--property=' + field for field in fields]).splitlines() if '=' in line)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, 'duplicate JSON key: ' + key)
        result[key] = value
    return result


def json_record(data):
    value = json.loads(data, object_pairs_hook=unique_object)
    require(isinstance(value, dict), 'expected a JSON object')
    return value


def first_record(path):
    with open_source(path)[0] as stream:
        line = stream.readline(MAX_LINE_BYTES + 1)
    require(line.endswith(b'\n') and len(line) <= MAX_LINE_BYTES, 'missing/bad initial run record')
    return json_record(line)


def last_record(path):
    """Read a bounded tail, accepting only a complete final JSONL record."""
    with open_source(path)[0] as stream:
        size = stream.seek(0, os.SEEK_END)
        require(size > 0, 'output is empty: ' + str(path))
        stream.seek(max(0, size - MAX_LINE_BYTES - 2))
        tail = stream.read(MAX_LINE_BYTES + 2)
    require(tail.endswith(b'\n'), 'output ended in a partial line: ' + str(path))
    line = tail[:-1].rsplit(b'\n', 1)[-1]
    require(0 < len(line) <= MAX_LINE_BYTES, 'final line exceeds the capture budget')
    return json_record(line)


def open_identities(pid, writable=False):
    found = set()
    for path in Path(f'/proc/{pid}/fd').iterdir():
        try:
            info = path.stat()
        except FileNotFoundError:
            continue
        if writable:
            try:
                fields = dict(line.split(':', 1) for line in Path(f'/proc/{pid}/fdinfo/{path.name}').read_text().splitlines() if ':' in line)
                if int(fields['flags'].strip(), 8) & os.O_ACCMODE == os.O_RDONLY:
                    continue
            except FileNotFoundError:
                continue
        if stat.S_ISREG(info.st_mode):
            found.add((info.st_dev, info.st_ino))
    return found


def running(state, label):
    require(state.get('LoadState') == 'loaded' and state.get('ActiveState') == 'active'
            and state.get('SubState') == 'running' and re.fullmatch('[1-9][0-9]*', state.get('MainPID', ''))
            and re.fullmatch('[0-9a-f]{32}', state.get('InvocationID', '')),
            'expected a running process: ' + label)


def current_identity(profile, expected_run, expected_md_invocation):
    root, validator, _ = profile_paths(profile)
    require(re.fullmatch('[1-9][0-9]*-[1-9][0-9]*', expected_run), 'expected_run must be an exact timestamp-PID')
    require(re.fullmatch('[0-9a-f]{32}', expected_md_invocation), 'expected MD invocation is invalid')
    require(root.is_dir() and root.resolve() == root, 'run root must be its real configured path')
    states = {name: properties(name) for name in (validator, MD_UNIT, DB_UNIT)}
    for name, state in states.items():
        running(state, name)
    vd = states[validator]
    require(vd['MainPID'] == expected_run.rsplit('-', 1)[1], 'validator PID differs from expected_run')
    require(states[MD_UNIT]['InvocationID'] == expected_md_invocation, 'marketdata invocation differs')
    started = int(command('date', '-u', '-d', vd['ExecMainStartTimestamp'], '+%s%3N'))
    run_started = int(expected_run.split('-', 1)[0])
    require(started <= run_started <= started + 60_000 and run_started <= time.time_ns() // 1_000_000,
            'expected_run is outside the current process startup')
    opened = open_identities(vd['MainPID'], writable=True)
    for name in ('validation.jsonl', 'reference-fork.jsonl'):
        path = root / name
        require(first_record(path).get('run_id') == expected_run, 'wrong validator run in ' + name)
        info = path.lstat()
        require((info.st_dev, info.st_ino) in opened, 'validator does not hold ' + name)
    return states


def same_running(name, initial):
    current = properties(name)
    running(current, name)
    require(all(current.get(key) == initial.get(key) for key in IDENTITY_KEYS), 'process changed: ' + name)
    return current


def fingerprint(path, prefix_bytes=None):
    with open_source(path)[0] as stream:
        before = os.fstat(stream.fileno())
        size = before.st_size if prefix_bytes is None else prefix_bytes
        require(before.st_size >= size, 'file was truncated: ' + str(path))
        digest = hashlib.sha256()
        remaining = size
        while remaining:
            chunk = stream.read(min(remaining, 1024 * 1024))
            require(chunk, 'file shrank while reading: ' + str(path))
            digest.update(chunk)
            remaining -= len(chunk)
        after = path.lstat()
        require(stat.S_ISREG(after.st_mode) and (after.st_dev, after.st_ino) == (before.st_dev, before.st_ino)
                and after.st_size >= before.st_size, 'file identity/size changed: ' + str(path))
    return {'device': before.st_dev, 'inode': before.st_ino, 'bytes': size, 'sha256': digest.hexdigest()}


def controls(root, include_reports=False):
    names = CONTROL_NAMES + (('SOAK-VERDICT.txt', 'health-log.jsonl') if include_reports else ())
    return {name: fingerprint(root / name) for name in names if os.path.lexists(root / name)}


def require_preserved(root, before):
    for name, captured in before.items():
        require(fingerprint(root / name) == captured, 'control changed: ' + name)


def stop_unit(name, timeout):
    require(sys.platform.startswith('linux') and os.geteuid() == 0, 'system actions require root on actual Linux')
    subprocess.run(['systemctl', 'stop', name], check=True, timeout=timeout)


def wait_oneshot(name, deadline):
    while True:
        state = properties(name)
        if state.get('LoadState') == 'not-found':
            require(state.get('ActiveState') == 'inactive' and state.get('MainPID', '0') == '0', 'unknown unit state: ' + name)
            return state
        require(state.get('LoadState') == 'loaded', 'unit load failed: ' + name)
        if state.get('ActiveState') in ('inactive', 'failed'):
            require(state.get('ActiveState') == 'inactive' and state.get('MainPID') == '0'
                    and state.get('Result') == 'success' and state.get('ExecMainStatus') == '0',
                    'oneshot did not complete successfully: ' + name)
            return state
        require(time.monotonic() < deadline, 'timed out waiting for natural completion: ' + name)
        time.sleep(min(1, max(0, deadline - time.monotonic())))


def stopped(name, initial):
    state = properties(name)
    require(state.get('ActiveState') == 'inactive' and state.get('MainPID') == '0'
            and state.get('Result') == 'success' and state.get('ExecMainStatus') == '0',
            'service did not stop normally (keep all evidence): ' + name + ' ' + repr(state))
    before, after = initial.get('NRestarts'), state.get('NRestarts')
    require(isinstance(before, str) and re.fullmatch('[0-9]+', before)
            and isinstance(after, str) and re.fullmatch('[0-9]+', after),
            'invalid service restart counter: ' + name)
    # systemd may reset accounting after a successful stop. This counter is not
    # post-stop identity proof; pre-stop identity and the original run's FINALs remain required.
    require(int(after) <= int(before), 'service restarted during stop: ' + name)
    return state


def stop(profile, expected_run, expected_md_invocation, output, wait_seconds=600):
    require(wait_seconds > 0, 'wait_seconds must be positive')
    output.mkdir(parents=True, exist_ok=False)
    receipt = {'schema_version': 1, 'profile': profile, 'expected_run': expected_run,
               'expected_md_invocation': expected_md_invocation, 'events': [], 'success': False,
               'acceptance_evaluated': False}
    root, validator, prefix = profile_paths(profile)
    try:
        initial = current_identity(profile, expected_run, expected_md_invocation)
        receipt['initial'] = initial
        initial_controls = controls(root)
        run_control = root / 'SOAK-RUN-ID.txt'
        if run_control.exists():
            with open_source(run_control)[0] as stream:
                require(stream.read(256).decode().strip() == expected_run, 'bound control run differs')
        receipt['controls_before'] = initial_controls
        receipt['prefixes_before'] = {name: fingerprint(root / name) for name in ('validation.jsonl', 'reference-fork.jsonl')}
        timers = ['pm-storage.timer', 'pm-recording-retention@crypto-hourly.timer'] + [f'{prefix}-{kind}.timer' for kind in ('health', 'verdict')]
        receipt['timers_before'] = {name: properties(name) for name in timers}
        write_json(output / 'BEFORE.json', receipt)
        for name in timers:
            state = properties(name)
            if state.get('LoadState') == 'loaded':
                stop_unit(name, 30)
                require(properties(name).get('ActiveState') == 'inactive', 'timer remains active: ' + name)
                receipt['events'].append({'stopped_timer': name})
            else:
                require(state.get('LoadState') == 'not-found' and state.get('ActiveState') == 'inactive', 'invalid timer: ' + name)
        deadline = time.monotonic() + wait_seconds
        oneshots = ['pm-storage.service', 'pm-recording-retention@crypto-hourly.service', f'pm-validator-archive@{profile}.service'] + [f'{prefix}-{kind}.service' for kind in ('health', 'verdict')]
        for name in oneshots:
            receipt['events'].append({'drained_oneshot': name, 'state': wait_oneshot(name, deadline)})
        require_preserved(root, initial_controls)
        frozen_controls = controls(root, include_reports=True)  # Include checker output created during drain.
        receipt['controls_after_drain'] = frozen_controls
        for name in (validator, MD_UNIT, DB_UNIT):
            same_running(name, initial[name])
        for name in (validator, MD_UNIT, DB_UNIT):
            same_running(name, initial[name])
            receipt['events'].append({'stop_requested': name, 'at': dt.datetime.now(dt.timezone.utc).isoformat()})
            stop_unit(name, 660 if name == MD_UNIT else 150 if name == validator else 180)
            receipt['events'].append({'stopped': name, 'state': stopped(name, initial[name])})
            if name == validator:
                for filename, kind in (('validation.jsonl', 'summary'), ('reference-fork.jsonl', 'reference_fork_summary')):
                    final = last_record(root / filename)
                    require(final.get('run_id') == expected_run and final.get('record_type') == kind
                            and final.get('report_kind') == 'FINAL', 'missing normal FINAL (keep all bytes): ' + filename)
                    receipt.setdefault('final_records', {})[filename] = final
                # A T3.1p stop may have complete=false. That is preserved, never promoted to PASS.
        require_preserved(root, frozen_controls)
        for name, old in receipt['prefixes_before'].items():
            require(fingerprint(root / name, old['bytes']) == old, 'run prefix changed during stop: ' + name)
        receipt['files_after'] = {name: fingerprint(root / name) for name in receipt['prefixes_before']}
        receipt['success'] = True
        return receipt
    except Exception as error:
        receipt['error'] = str(error)
        # No cleanup/reset/retry of the run is performed on any failure, including old SIGKILL exits.
        raise
    finally:
        write_json(output / 'STOP.json', receipt)
        sync_directory(output)
        sync_directory(output.parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=('vm', 'aws'))
    parser.add_argument('expected_run')
    parser.add_argument('expected_md_invocation')
    parser.add_argument('output', type=Path)
    parser.add_argument('--wait-seconds', type=int, default=600)
    args = parser.parse_args()
    require(sys.platform.startswith('linux') and os.geteuid() == 0, 'system actions require root on actual Linux')
    result = stop(args.profile, args.expected_run, args.expected_md_invocation, args.output, args.wait_seconds)
    print(json.dumps({'stopped': result['success'], 'receipt': str(args.output / 'STOP.json'), 'acceptance_evaluated': False}))


if __name__ == '__main__':
    main()
