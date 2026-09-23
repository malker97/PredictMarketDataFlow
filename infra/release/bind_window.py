#!/usr/bin/env python3
"""Bind an already-running, newly archived validator window; never start any service.
Run as root on the selected Linux target: bind_window.py vm|aws /absolute/release.
Use --window vm-canary-4h only for a separate 14400-second VM canary.
A failure after creating controls leaves them intact for review; it never resets history.
"""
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

from install_release import current_link, verify_manifest


def require(value, message):
    if not value:
        raise RuntimeError(message)


def command(*args, timeout=30, env=None):
    return subprocess.check_output(args, text=True, timeout=timeout, env=env or dict(os.environ, LC_ALL='C')).strip()


def unit(name):
    fields = ('LoadState', 'ActiveState', 'SubState', 'MainPID', 'InvocationID', 'NRestarts',
              'ExecMainStartTimestamp', 'ExecMainStartTimestampMonotonic',
              'ExecMainExitTimestampMonotonic', 'ActiveEnterTimestampMonotonic',
              'RuntimeMaxUSec', 'Result', 'ExecMainStatus', 'ExecStartPre')
    return dict(line.split('=', 1) for line in command('systemctl', 'show', name,
                *['--property=' + key for key in fields]).splitlines() if '=' in line)


def archive_hook_record(value, archive_unit):
    matches = []
    for body in re.findall(r'\{\s*([^{}]*?)\s*\}', value):
        fields = dict(part.strip().split('=', 1) for part in body.split(' ; ') if '=' in part)
        executable = fields.get('path')
        if executable in ('/bin/systemctl', '/usr/bin/systemctl') and fields.get('argv[]') == f'{executable} start {archive_unit}':
            matches.append(fields)
    require(len(matches) == 1, 'expected exactly one explicit archive ExecStartPre command')
    hook = matches[0]
    require(hook.get('ignore_errors') == 'no' and hook.get('code') == 'exited'
            and re.fullmatch(r'0(?:/(?:0|SUCCESS))?', hook.get('status', ''))
            and re.fullmatch(r'[1-9][0-9]*', hook.get('pid', '')),
            'archive ExecStartPre has no successful execution evidence')
    for name in ('start_time', 'stop_time'):
        value = hook.get(name, '')
        require(value.startswith('[') and value.endswith(']') and value != '[n/a]',
                'archive ExecStartPre execution time is unavailable')
    return hook


def file_identity(path):
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode), f'not a real regular file: {path}')
    return info.st_dev, info.st_ino


def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def timespan_us(value):
    factors = {'us': 1, 'ms': 1000, 's': 1000000, 'min': 60000000,
               'h': 3600000000, 'd': 86400000000, 'w': 604800000000}
    parts = re.findall(r'([0-9]+)(us|ms|min|s|h|d|w)', value)
    require(parts and ''.join(number + suffix for number, suffix in parts) == value.replace(' ', ''),
            f'unsupported or unbounded RuntimeMaxUSec: {value!r}')
    return sum(int(number) * factors[suffix] for number, suffix in parts)


def metrics(message):
    if isinstance(message, list):
        require(all(type(value) is int and 0 <= value <= 255 for value in message), 'invalid journald MESSAGE bytes')
        message = bytes(message).decode('utf-8')
    require(isinstance(message, str), 'invalid journald MESSAGE type')
    message = re.sub(r'\x1b\[[0-9;]*m', '', message)
    try:
        value = json.loads(message)
        fields = value.get('fields', value)
        if fields.get('event_type') == 'metrics_summary':
            body = fields['metrics']
            return json.loads(body) if isinstance(body, str) else body
    except (ValueError, TypeError, KeyError, AttributeError):
        pass
    if 'event_type="metrics_summary"' in message and ' metrics=' in message:
        return json.JSONDecoder().raw_decode(message.split(' metrics=', 1)[1])[0]
    return None


def run_prefix(path, expected=None):
    identity = file_identity(path)
    size = path.stat().st_size
    require(0 < size <= 64 * 1024 * 1024, f'expected a fresh, bounded validator output: {path}')
    with path.open('rb') as stream:
        data = stream.read(size)
    require(file_identity(path) == identity and len(data) == size, f'output changed while reading: {path}')
    lines = data.split(b'\n')[:-1]  # Only a currently-appending final partial line is omitted.
    require(lines, f'no complete output records: {path}')
    rows = [json.loads(line) for line in lines if line]
    require(rows, f'no JSON records in output: {path}')
    run_id = rows[0]['run_id']
    require(expected is None or run_id == expected, f'wrong run in {path}')
    require(all(row.get('run_id') == run_id and row.get('report_kind') != 'FINAL' for row in rows),
            f'mixed or completed run in {path}')
    return run_id, identity


def write_control(path, value):
    # Exclusive creation prevents replacing a previous START/RUN or a concurrent binder.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, 'w') as stream:
        stream.write(value)
        stream.flush()
        os.fchmod(stream.fileno(), 0o444)
        os.fsync(stream.fileno())


def sync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def window_duration(profile, window):
    if window == 'strict-24h':
        return 86400
    require(window == 'vm-canary-4h' and profile == 'vm', '4h canary is only valid for the VM profile')
    return 14400


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=('vm', 'aws'))
    parser.add_argument('release', type=Path)
    parser.add_argument('--window', choices=('strict-24h', 'vm-canary-4h'), default='strict-24h')
    args = parser.parse_args()
    duration = window_duration(args.profile, args.window)
    require(sys.platform.startswith('linux') and os.geteuid() == 0, 'run as root on the selected Linux host')
    profile, release = args.profile, args.release
    root = Path('/home/zhengmao/soak' if profile == 'vm' else '/data/polymarket/validator-aws')
    release_parent = Path('/home/zhengmao/releases' if profile == 'vm' else '/opt/polymarket/releases')
    require(root.is_dir() and not root.is_symlink() and root.resolve() == root, 'run root must be the real configured path')
    require(release.is_absolute() and release.parent == release_parent and release.resolve() == release,
            'use the exact installed release directory, not a current symlink')
    require(release.is_dir(), 'release is absent')
    require(current_link(profile).is_symlink() and current_link(profile).resolve() == release,
            'release does not match the installed current link')
    verify_manifest(release)
    validator_unit = 'pm-soak-validator.service' if profile == 'vm' else 'pm-validator@crypto-hourly.service'
    md_unit = 'pm-marketdata@crypto-hourly.service'
    archive_unit = f'pm-validator-archive@{profile}.service'
    checker_prefix = 'pm-soak' if profile == 'vm' else 'pm-aws-soak'
    for kind in ('health', 'verdict'):
        for suffix in ('timer', 'service'):
            state = unit(f'{checker_prefix}-{kind}.{suffix}')
            require(state['ActiveState'] in ('inactive', 'failed') and state.get('MainPID', '0') == '0',
                    'stop native health/verdict checkers before binding')
    require(not any(path.name.startswith('SOAK-') for path in root.iterdir()), 'control files already exist; never overwrite/rebind')
    pending = Path(f'/data/polymarket/storage-archives/PENDING-{profile}.json')
    require(not os.path.lexists(pending), 'archive transaction is pending')
    initial = {name: unit(name) for name in (md_unit, validator_unit, 'pm-dashboard.service')}
    for name, state in initial.items():
        require(state['LoadState'] == 'loaded' and state['ActiveState'] == 'active' and state['SubState'] == 'running'
                and int(state['MainPID']) > 0 and re.fullmatch('[0-9a-f]{32}', state['InvocationID']), f'not stably running: {name}')
    validator = initial[validator_unit]
    archive = unit(archive_unit)
    require(archive['ActiveState'] == 'inactive' and archive['MainPID'] == '0' and archive['Result'] == 'success'
            and archive['ExecMainStatus'] == '0', 'archive service is still active or failed')
    # A collected oneshot loses its own timestamps/InvocationID. The running validator retains
    # its actual synchronous ExecStartPre child execution, which is the completion authority.
    archive_hook = archive_hook_record(validator['ExecStartPre'], archive_unit)
    hook_start = int(command('date', '-u', '-d', archive_hook['start_time'][1:-1], '+%s'))
    hook_stop = int(command('date', '-u', '-d', archive_hook['stop_time'][1:-1], '+%s'))
    validator_start = int(command('date', '-u', '-d', validator['ExecMainStartTimestamp'], '+%s'))
    require(0 < hook_start <= hook_stop <= validator_start,
            'archive ExecStartPre did not finish before this validator process')
    md = initial[md_unit]
    deadline = int(md['ActiveEnterTimestampMonotonic']) + timespan_us(md['RuntimeMaxUSec'])
    remaining = lambda: (deadline - time.clock_gettime_ns(time.CLOCK_MONOTONIC) // 1000) / 1000000
    require(remaining() > duration, f'marketdata has no full {duration} seconds remaining before RuntimeMax')
    manifest = {}
    for line in (release / 'MANIFEST.txt').read_text().splitlines():
        match = re.fullmatch(r'([0-9a-f]{64})  (.+)', line)
        require(match and match[2] not in manifest, 'invalid or duplicate release manifest entry')
        manifest[match[2]] = match[1]
    bins = {'pm-marketdata': md_unit, 'pm-validator': validator_unit, 'pm-dashboard': 'pm-dashboard.service',
            'pm-recording-retention': 'pm-recording-retention@crypto-hourly.service'}
    binaries = {}
    for name, service in bins.items():
        expected = manifest['bin/' + name]
        release_file, live_file = release / 'bin' / name, Path('/usr/local/bin') / name
        file_identity(release_file)
        require(sha(release_file) == sha(live_file) == expected, f'release/live binary mismatch: {name}')
        state = initial.get(service) or unit(service)
        pid = int(state['MainPID'])
        if pid:
            require(sha(Path(f'/proc/{pid}/exe')) == expected, f'process binary mismatch: {name}')
        binaries[name] = {'sha256': expected, 'pid': pid, 'proc_verified': bool(pid)}
    run_id, raw_identity = run_prefix(root / 'validation.jsonl')
    require(re.fullmatch(r'[1-9][0-9]*-[1-9][0-9]*', run_id) and run_id.rsplit('-', 1)[1] == validator['MainPID'],
            'raw run id does not identify the current validator PID')
    _, reference_identity = run_prefix(root / 'reference-fork.jsonl', run_id)
    open_files = set()
    for fd in Path(f"/proc/{validator['MainPID']}/fd").iterdir():
        try:
            info = fd.stat()
            open_files.add((info.st_dev, info.st_ino))
        except FileNotFoundError:
            pass
    require({raw_identity, reference_identity} <= open_files, 'current validator does not own both run output files')
    start = command('date', '-u', '-d', validator['ExecMainStartTimestamp'], '+%Y-%m-%dT%H:%M:%SZ')
    start_ms = int(dt.datetime.fromisoformat(start.replace('Z', '+00:00')).timestamp()) * 1000
    run_ms = int(run_id.split('-', 1)[0])
    require(start_ms <= run_ms <= time.time_ns() // 1000000, 'run timestamp is outside its actual process lifetime')
    md_start_ms = int(command('date', '-u', '-d', md['ExecMainStartTimestamp'], '+%s')) * 1000
    require(md_start_ms <= start_ms, 'marketdata started after the validator window')
    baseline = None
    journal = command('journalctl', '_SYSTEMD_INVOCATION_ID=' + md['InvocationID'], '--no-pager', '-o', 'json', '--all', timeout=60)
    for line in journal.splitlines():
        record = json.loads(line)
        require(record.get('_SYSTEMD_INVOCATION_ID') == md['InvocationID'], 'journal invocation mismatch')
        value = metrics(record.get('MESSAGE', ''))
        if isinstance(value, dict) and type(value.get('generated_at_ms')) is int and md_start_ms <= value['generated_at_ms'] <= min(run_ms, start_ms):
            if baseline is None or value['generated_at_ms'] > baseline['generated_at_ms']:
                baseline = value
    require(baseline is not None, 'no pre-window metrics baseline from the current MD invocation; do not backdate one')
    earliest = dt.datetime.fromtimestamp((max(start_ms, run_ms) + 999) // 1000 + duration, dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    env = {key: value for key, value in os.environ.items() if not key.startswith('SOAK_')}
    env.update(SOAK_PROFILE=profile, SOAK_RELEASE_ID=str(release), LC_ALL='C')
    helpers = Path('/usr/local/libexec/pm-soak')
    for name in ('profile.sh', 'bind-marketdata-continuity.sh', 'health-snapshot.sh', 'soak-verdict.sh'):
        require(sha(helpers / name) == manifest['infra/soak/' + name], f'installed central helper differs from release: {name}')
    require(f'root={root}' in command(str(helpers / 'profile.sh'), '--print-profile', env=env).splitlines(), 'central profile root differs')
    stable_keys = ('MainPID', 'InvocationID', 'ExecMainStartTimestampMonotonic', 'NRestarts', 'ActiveState', 'SubState')
    def recheck():
        require(current_link(profile).is_symlink() and current_link(profile).resolve() == release,
                'installed current release changed during binding')
        verify_manifest(release)
        for name, previous in initial.items():
            current = unit(name)
            require(all(current[key] == previous[key] for key in stable_keys), f'process changed during binding: {name}')
            if name == validator_unit:
                require(current['ExecStartPre'] == previous['ExecStartPre'], 'validator archive invocation changed')
            if name == md_unit:
                require(current['RuntimeMaxUSec'] == previous['RuntimeMaxUSec'] and current['ActiveEnterTimestampMonotonic'] == previous['ActiveEnterTimestampMonotonic'], 'marketdata runtime deadline changed during binding')
        require(file_identity(root / 'validation.jsonl') == raw_identity and file_identity(root / 'reference-fork.jsonl') == reference_identity,
                'run outputs changed during binding')
        require(not os.path.lexists(pending) and remaining() > duration, 'archive/runtimemax changed during binding')
    recheck()
    values = {'SOAK-START.txt': start + '\n', 'SOAK-RUN-ID.txt': run_id + '\n',
              'SOAK-EARLIEST-COMPLETION.txt': earliest + '\n', 'SOAK-METRICS-BASELINE.json': json.dumps(baseline, sort_keys=True) + '\n'}
    values['SOAK-WINDOW.json'] = json.dumps({
        'schema_version': 1, 'window': args.window, 'duration_seconds': duration,
        'profile': profile, 'release': str(release), 'validator_run_id': run_id,
        'validator_invocation': validator['InvocationID'], 'marketdata_invocation': md['InvocationID'],
        'start': start, 'start_ms': max(start_ms, run_ms), 'earliest_completion': earliest,
        'bound_at_ms': time.time_ns() // 1000000,
        'file_identity': {'validation.jsonl': raw_identity, 'reference-fork.jsonl': reference_identity},
        'binaries': binaries,
    }, sort_keys=True) + '\n'
    for name, value in values.items():
        write_control(root / name, value)
    sync_directory(root)
    subprocess.run([str(helpers / 'bind-marketdata-continuity.sh')], env=env, check=True, timeout=120)
    recheck()
    proof = root / 'SOAK-MARKETDATA-PROOF.json'
    require(json.loads(proof.read_text())['validator_run_id'] == run_id, 'central proof bound another run')
    with proof.open('rb') as stream:
        os.fsync(stream.fileno())
    sync_directory(root)
    print(json.dumps({'profile': profile, 'release': str(release), 'root': str(root), 'run_id': run_id,
        'validator_pid': validator['MainPID'], 'validator_invocation': validator['InvocationID'], 'start': start,
        'earliest_completion': earliest, 'marketdata_invocation': md['InvocationID'], 'runtime_remaining_seconds': remaining(),
        'baseline_generated_at_ms': baseline['generated_at_ms'], 'binaries': binaries, 'archive_hook': archive_hook,
        'controls_sha256': {name: sha(root / name) for name in (*values, proof.name)},
        'window': args.window, 'duration_seconds': duration, 'health_verdict_started': False}, sort_keys=True))


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as error:
        raise SystemExit(f'window binding refused; retain any created controls for review: {error}')
