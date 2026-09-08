#!/usr/bin/env python3
"""Retire stopped validator runs; reclaim only explicitly sealed project archives."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import stat
import subprocess
import time
import uuid

BASE = Path('/data/polymarket')
POOL = BASE / 'storage-archives'
FIELDS = ('st_dev', 'st_ino', 'st_size', 'st_mtime_ns')


def safe_directory(path, create=False):
    if not path.is_relative_to(BASE) or '..' in path.parts:
        raise ValueError('directory escapes project storage')
    current = path
    while current != BASE.parent:
        if current.is_symlink():
            raise ValueError(f'symlink in storage path: {current}')
        current = current.parent
    if create:
        path.mkdir(mode=0o700, exist_ok=True)
    if not path.is_dir() or path.stat().st_dev != BASE.stat().st_dev:
        raise ValueError(f'unsafe storage directory: {path}')
    if path == POOL and path.stat().st_uid != os.geteuid():
        raise ValueError('archive pool belongs to another user')


def identity(path):
    value = path.lstat()
    if not stat.S_ISREG(value.st_mode) or value.st_nlink != 1:
        raise ValueError(f'not a private regular file: {path}')
    return {key: getattr(value, key) for key in FIELDS}


def files(root):
    safe_directory(root)
    result = {}
    for directory, children, names in os.walk(root, followlinks=False):
        for name in children:
            path = Path(directory) / name
            if path.is_symlink() or not path.is_dir():
                raise ValueError(f'unsafe directory: {path}')
        for name in names:
            path = Path(directory) / name
            result[str(path.relative_to(root))] = identity(path)
    return result


def write_json(path, value):
    write_text(path, json.dumps(value, sort_keys=True) + '\n')


def write_text(path, value):
    temporary = path.with_name(path.name + '.tmp')
    if temporary.exists() or temporary.is_symlink():
        previous = identity(temporary)
        if temporary.stat().st_uid != os.geteuid():
            raise ValueError('control temporary belongs to another user')
        assert_no_open_files({temporary.name: previous})
        temporary.unlink()
    with temporary.open('x') as output:
        output.write(value)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)
    sync_directory(path.parent)


def sync_directory(path):
    directory = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def assert_no_open_files(entries):
    wanted = {(row['st_dev'], row['st_ino']) for row in entries.values()}
    for process in Path('/proc').iterdir():
        if not process.name.isdigit():
            continue
        try:
            descriptors = list((process / 'fd').iterdir())
        except FileNotFoundError:
            continue
        for descriptor in descriptors:
            try:
                value = descriptor.stat()
            except FileNotFoundError:
                continue
            if (value.st_dev, value.st_ino) in wanted:
                raise ValueError(f'archive still open by process {process.name}')


def seal(group, kind, outcome):
    if group.is_symlink() or group.parent != POOL or not group.is_dir():
        raise ValueError('archive must be a direct, real child of the archive pool')
    safe_directory(POOL)
    safe_directory(group)
    entries = files(group / 'payload')
    if not entries:
        raise ValueError('empty archive')
    if any(row['st_dev'] != BASE.stat().st_dev for row in entries.values()):
        raise ValueError('archive payload is on another filesystem')
    assert_no_open_files(entries)
    for name in entries:
        with (group / 'payload' / name).open('rb') as stream:
            os.fsync(stream.fileno())
    for directory, _, _ in os.walk(group / 'payload', topdown=False):
        sync_directory(directory)
    # Root-only pool isolates the stopped dataset; original epoch manifests are never rewritten.
    os.chmod(group, 0o700)
    write_json(group / 'SEALED.json', {
        'schema_version': 1, 'kind': kind, 'outcome': outcome,
        'sealed_at_ns': time.time_ns(),
        'last_payload_write_ns': max(row['st_mtime_ns'] for row in entries.values()),
        'files': entries,
    })


def last_record(path):
    try:
        with path.open('rb') as stream:
            stream.seek(max(0, path.stat().st_size - 8 * 1024 * 1024))
            lines = stream.read().splitlines()
        return json.loads(lines[-1]) if lines else {}
    except (OSError, ValueError):
        return {}


def archive_run(profile):
    active = BASE / f'validator-{profile}'
    safe_directory(POOL)
    safe_directory(active)
    pending = POOL / f'PENDING-{profile}.json'
    if pending.exists() or pending.is_symlink():
        identity(pending)
        transaction = json.loads(pending.read_text())
    else:
        names = [p.name for p in active.iterdir() if
                 p.name in ('validation.jsonl', 'reference-fork.jsonl', 'health-log.jsonl')
                 or p.name.startswith('SOAK-')]
        if not names:
            return
        entries = {name: identity(active / name) for name in names}
        assert_no_open_files(entries)
        transaction = {'group': f'run-{profile}-{time.time_ns()}-{uuid.uuid4().hex[:8]}',
                       'files': entries}
        write_json(pending, transaction)
    group = POOL / transaction['group']
    if group.parent != POOL or not group.name.startswith(f'run-{profile}-'):
        raise ValueError('invalid pending archive path')
    payload = group / 'payload'
    safe_directory(group, create=True)
    safe_directory(payload, create=True)
    for name, expected in transaction['files'].items():
        if Path(name).name != name:
            raise ValueError('invalid pending filename')
        source, target = active / name, payload / name
        if source.exists() and target.exists():
            raise ValueError('both sides of archive rename exist')
        current = source if source.exists() else target
        if identity(current) != expected:
            raise ValueError(f'run changed during archive: {name}')
        assert_no_open_files({name: expected})
        if current == source:
            os.rename(source, target)
    sync_directory(active)
    sync_directory(payload)
    if not (group / 'SEALED.json').exists():
        raw, proof = (last_record(payload / name) for name in
                      ('validation.jsonl', 'reference-fork.jsonl'))
        complete = (raw.get('report_kind') == proof.get('report_kind') == 'FINAL'
                    and bool(raw.get('run_id')) and raw.get('run_id') == proof.get('run_id'))
        seal(group, 'validator_run', 'complete' if complete else 'interrupted')
    pending.unlink()
    sync_directory(POOL)
    print(json.dumps({'archived_run': group.name}))


def usage(path):
    value = os.statvfs(path)
    used = value.f_blocks - value.f_bfree
    denominator = used + value.f_bavail
    if denominator <= 0:
        raise ValueError('invalid filesystem capacity')
    return (used * 100 + denominator - 1) // denominator, value.f_bavail * value.f_frsize


def remove_group(group, manifest):
    expected = manifest['files']
    if any(row['st_dev'] != BASE.stat().st_dev for row in expected.values()):
        raise ValueError('archive payload filesystem changed')
    resuming = group.name.startswith('.deleting-')
    actual = ({} if resuming and not (group / 'payload').exists()
              else files(group / 'payload'))
    if ((not resuming and actual != expected)
            or any(name not in expected or expected[name] != value for name, value in actual.items())):
        raise ValueError(f'sealed archive changed: {group}')
    assert_no_open_files(actual)
    receipts = POOL / 'receipts'
    safe_directory(receipts, create=True)
    receipt = receipts / (group.name.removeprefix('.deleting-') + '.json')
    if receipt.exists():
        identity(receipt)
        previous = json.loads(receipt.read_text())
        if previous.get('reason') != 'disk_pressure' or previous.get('manifest') != manifest:
            raise ValueError('deletion receipt conflicts with the sealed archive')
    elif resuming:
        raise ValueError('partial deletion has no durable receipt')
    else:
        write_json(receipt, {'decided_at_ns': time.time_ns(), 'reason': 'disk_pressure',
                             'manifest': manifest})
    if not resuming:
        target = POOL / ('.deleting-' + group.name)
        os.rename(group, target)
        sync_directory(POOL)
        group = target
    for name, expected in actual.items():
        path = group / 'payload' / name
        if identity(path) != expected:
            raise ValueError(f'archive changed before deletion: {path}')
        path.unlink()
    for directory, _, _ in os.walk(group / 'payload', topdown=False):
        Path(directory).rmdir()
    (group / 'SEALED.json').unlink()
    group.rmdir()
    sync_directory(POOL)


def prune_archives(capacity=usage, now_ns=None, armed=False):
    now_ns = time.time_ns() if now_ns is None else now_ns
    before, available = capacity(BASE)
    candidates = []
    for group in POOL.iterdir():
        if not group.is_dir() or group.is_symlink() or (group / 'PIN').exists():
            continue
        marker = group / 'SEALED.json'
        if not marker.is_file() or marker.is_symlink():
            continue
        manifest = json.loads(marker.read_text())
        if (manifest.get('schema_version') != 1 or not isinstance(manifest.get('files'), dict)
                or type(manifest.get('last_payload_write_ns')) is not int):
            raise ValueError(f'invalid sealed archive: {group}')
        contents = set(p.name for p in group.iterdir())
        if contents != {'payload', 'SEALED.json'} and not (
                group.name.startswith('.deleting-') and contents == {'SEALED.json'}):
            raise ValueError(f'unregistered archive contents: {group}')
        age = now_ns - manifest['last_payload_write_ns']
        if group.name.startswith('.deleting-') or age >= 86400 * 1_000_000_000:
            candidates.append((manifest['last_payload_write_ns'], group, manifest))
    pressure = armed or before >= 75 or any(g.name.startswith('.deleting-') for _, g, _ in candidates)
    after, deleted = before, []
    for _, group, manifest in sorted(candidates):
        if not group.name.startswith('.deleting-') and (not pressure or after <= 70):
            continue
        remove_group(group, manifest)
        deleted.append(group.name)
        after, new_available = capacity(BASE)
        if after > 70 and new_available <= available:
            raise ValueError('archive deletion made no filesystem space available; stopped')
        available = new_available
    report = {'checked_at_ns': time.time_ns(), 'before_percent': before,
              'after_percent': after, 'pressure_triggered': pressure, 'deleted': deleted,
              'target_reached': after <= 70 if pressure else True}
    print(json.dumps(report))
    return report


def require_root_mount():
    if os.geteuid() != 0 or not os.path.ismount('/data'):
        raise ValueError('requires root and the /data mount')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest='command', required=True)
    sub.add_parser('prune')
    prepare = sub.add_parser('prepare-run')
    prepare.add_argument('--profile', choices=('vm', 'aws'), required=True)
    register = sub.add_parser('seal')
    register.add_argument('--group', required=True)
    register.add_argument('--kind', choices=('historical_recording', 'validator_run'), required=True)
    register.add_argument('--outcome', choices=('closed', 'incomplete', 'legacy', 'interrupted', 'complete'), required=True)
    args = parser.parse_args()
    require_root_mount()
    safe_directory(POOL, create=True)
    os.chmod(POOL, 0o700)
    with (POOL / '.lock').open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if args.command == 'prepare-run':
            prefix = 'pm-soak' if args.profile == 'vm' else 'pm-aws-soak'
            subprocess.run(['systemctl', 'stop', f'{prefix}-health.timer', f'{prefix}-verdict.timer',
                            f'{prefix}-health.service', f'{prefix}-verdict.service'], check=True)
            archive_run(args.profile)
        elif args.command == 'seal':
            seal(POOL / args.group, args.kind, args.outcome)
        else:
            # A single timer owns both workers; no simultaneous pressure decisions.
            native_unit = 'pm-recording-retention@crypto-hourly.service'
            # A previous controller may have exited while its separate oneshot kept running.
            state = dict(line.split('=', 1) for line in subprocess.check_output(
                ['systemctl', 'show', native_unit, '-p', 'ActiveState', '-p', 'MainPID'],
                text=True).splitlines())
            if state['ActiveState'] in ('activating', 'deactivating') or state['MainPID'] != '0':
                subprocess.run(['systemctl', 'start', native_unit], check=False)
            status_path = Path('/var/lib/pm-storage/status.json')
            previous = json.loads(status_path.read_text()) if status_path.exists() else {}
            data_armed = previous.get('data_pressure_armed', False) or usage(BASE)[0] >= 75
            root_armed = previous.get('root_pressure_armed', False) or usage(Path('/'))[0] >= 75
            status_path.parent.mkdir(exist_ok=True)
            write_json(status_path, {'checked_at_ns': time.time_ns(), 'phase': 'running',
                                     'data_pressure_armed': data_armed,
                                     'root_pressure_armed': root_armed})
            archive_report = prune_archives(armed=data_armed)
            if root_armed:
                subprocess.run(['journalctl', '--rotate', '--vacuum-size=256M'], check=True)
                subprocess.run(['logrotate', '/etc/logrotate.conf'], check=True)
            # 75 starts a new episode. Within that episode, the existing high-watermark knob
            # at low+1 resumes native cleanup above 70, even if an earlier pass stopped at 72.
            resume = archive_report['pressure_triggered'] and not archive_report['target_reached']
            write_text(Path('/run/pm-storage-retention.env'),
                       f'PM_RETENTION_HIGH_PERCENT={71 if resume else 75}\n')
            native_started_ms = time.time_ns() // 1_000_000
            result = subprocess.run(['systemctl', 'start', native_unit])
            native_path = Path('/var/lib/pm-recording-retention/crypto-hourly/status.json')
            native = json.loads(native_path.read_text()) if native_path.exists() else {}
            if (native.get('source') != 'crypto-hourly'
                    or native.get('root') != '/var/lib/pm-reference-evidence'
                    or native.get('checked_at_ms', 0) < native_started_ms):
                native = {}
            report = {'checked_at_ns': time.time_ns(), 'phase': 'finished',
                      'root_percent': usage(Path('/'))[0],
                      'data_percent': usage(BASE)[0], 'retention_exit': result.returncode}
            report['data_pressure_armed'] = ((archive_report['pressure_triggered']
                                              or native.get('disk_pressure_triggered', False))
                                             and report['data_percent'] > 70)
            if not report['data_pressure_armed']:
                write_text(Path('/run/pm-storage-retention.env'), 'PM_RETENTION_HIGH_PERCENT=75\n')
            report['root_pressure_armed'] = root_armed and report['root_percent'] > 70
            write_json(status_path, report)
            print(json.dumps(report))
            if (result.returncode or report['root_percent'] >= 75
                    or report['data_percent'] >= 75 or report['data_pressure_armed']
                    or report['root_pressure_armed']):
                raise SystemExit(1)


if __name__ == '__main__':
    main()
