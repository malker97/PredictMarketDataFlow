#!/usr/bin/env python3
"""Install or roll back a verified four-binary release while changed services are stopped.

The receipt lists every destination before any replacement. Rollback accepts only
the recorded old/new bytes, restores only those files, and never touches run data.
Neither action starts services. Existing application and 75% retention policy stay bound.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import stat
import subprocess
import sys
import tempfile

# Release inventories are immutable; local helper imports must not create bytecode.
sys.dont_write_bytecode = True

from package_release import NAMES, digest, require, verify_elf, sync_directory, sync_tree


def properties(name):
    result = subprocess.check_output([
        'systemctl', 'show', name, '-p', 'LoadState', '-p', 'ActiveState', '-p', 'MainPID'
    ], text=True)
    return dict(line.split('=', 1) for line in result.splitlines())


def require_stopped(profile):
    validator = 'pm-soak-validator.service' if profile == 'vm' else 'pm-validator@crypto-hourly.service'
    prefix = 'pm-soak' if profile == 'vm' else 'pm-aws-soak'
    units = [validator, 'pm-marketdata@crypto-hourly.service', 'pm-dashboard.service',
             'pm-recording-retention@crypto-hourly.service', 'pm-recording-retention@crypto-hourly.timer',
             'pm-storage.service', 'pm-storage.timer', f'pm-validator-archive@{profile}.service']
    units += [f'{prefix}-{kind}.{suffix}' for kind in ('health', 'verdict') for suffix in ('service', 'timer')]
    for name in units:
        value = properties(name)
        require(value.get('LoadState') in ('loaded', 'not-found')
                and value.get('ActiveState') in ('inactive', 'failed')
                and (name.endswith('.timer') or value.get('MainPID') == '0'), f'unit not stopped: {name}')


def file_state(path):
    if not os.path.lexists(path):
        return None
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode), f'not a real regular file: {path}')
    return {'sha256': digest(path), 'mode': stat.S_IMODE(info.st_mode)}


def file_owner(path):
    if not os.path.lexists(path):
        return None
    info = path.lstat()
    require(stat.S_ISREG(info.st_mode), f'not a real regular file: {path}')
    return [info.st_uid, info.st_gid]


def verify_manifest(release):
    require(release.is_absolute() and release.resolve() == release and release.is_dir(), 'use the real absolute release path')
    text = (release / 'MANIFEST.txt').read_text()
    require(text == (release / 'MANIFEST.sha256').read_text(), 'manifest copies differ')
    expected = {}
    for line in text.splitlines():
        checksum, name = line.split('  ', 1)
        path = release / name
        require(len(checksum) == 64 and all(c in '0123456789abcdef' for c in checksum)
                and name not in expected and path.resolve().is_relative_to(release)
                and not path.is_symlink() and path.is_file(), 'invalid manifest entry')
        require(digest(path) == checksum, 'release hash mismatch: ' + name)
        expected[name] = checksum
    require(not any(path.is_symlink() for path in release.rglob('*')), 'release contains a symlink')
    actual = {str(path.relative_to(release)) for path in release.rglob('*') if path.is_file()}
    require(actual == set(expected) | {'MANIFEST.txt', 'MANIFEST.sha256'}, 'release inventory differs')
    for name in NAMES:
        verify_elf(release / 'bin' / name, platform.machine())


def installation_files(profile, release=None):
    entries = {}

    def add(source, target, mode=0o644):
        if release is not None:
            path = release / source
            require(path.is_file() and not path.is_symlink(), 'release file missing: ' + source)
        entries[target] = {'source': source, 'after': {'sha256': digest(path) if release is not None else None, 'mode': mode}}

    for name in NAMES:
        add('bin/' + name, '/usr/local/bin/' + name, 0o755)
    add('infra/systemd/pm-reference-audit.sysusers.conf', '/etc/sysusers.d/pm-reference-audit.conf')
    add('infra/systemd/pm-reference-evidence.tmpfiles.conf', '/etc/tmpfiles.d/pm-reference-evidence.conf')
    for name in ('pm-marketdata@.service', 'pm-dashboard.service', 'pm-recording-retention@.service', 'pm-recording-retention@.timer'):
        add('infra/systemd/' + name, '/etc/systemd/system/' + name)
    if profile == 'vm':
        add('infra/soak/pm-soak-validator.service', '/etc/systemd/system/pm-soak-validator.service')
    else:
        add('infra/systemd/pm-validator@.service', '/etc/systemd/system/pm-validator@.service')
    for source, target in (('collect-deployment-evidence.sh', 'pm-collect-deployment-evidence'),
                           ('audit-validator-rounds.py', 'pm-audit-validator-rounds')):
        add('infra/aws/' + source, '/usr/local/libexec/' + target, 0o755)
    for name in ('profile.sh', 'bind-marketdata-continuity.sh', 'health-snapshot.sh', 'soak-verdict.sh'):
        add('infra/soak/' + name, '/usr/local/libexec/pm-soak/' + name, 0o755)
        if profile == 'vm':
            add('infra/soak/' + name, '/home/zhengmao/soak/' + name, 0o755)
    add('infra/storage/pm-storage.py', '/usr/local/libexec/pm-storage.py', 0o755)
    for kind in ('health', 'verdict'):
        if profile == 'aws':
            for suffix in ('service', 'timer'):
                name = f'pm-aws-soak-{kind}.{suffix}'
                add('infra/soak/' + name, '/etc/systemd/system/' + name)
        else:
            name = f'/etc/systemd/system/pm-soak-{kind}.service.d/native-profile.conf'
            helper = 'health-snapshot.sh' if kind == 'health' else 'soak-verdict.sh'
            content = f'[Service]\nEnvironment=SOAK_PROFILE=vm\nExecStart=\nExecStart=/usr/local/libexec/pm-soak/{helper}\n'
            entries[name] = {'content': content, 'after': {'sha256': hashlib.sha256(content.encode()).hexdigest(), 'mode': 0o644}}
    return entries


def check_policy(profile, release):
    directory = 'infra/soak' if profile == 'vm' else 'infra/aws/host'
    for source, target in (('crypto-hourly-marketdata.env', '/etc/pm-marketdata/crypto-hourly.env'),
                           ('crypto-hourly-validator.env', '/etc/pm-validator/crypto-hourly.env'),
                           ('dashboard.env', '/etc/pm-dashboard/dashboard.env')):
        require(Path(target).read_bytes() == (release / directory / source).read_bytes(), 'application config drift: ' + target)
    require('PM_RETENTION_MODE=--apply' in Path('/etc/pm-recording-retention/crypto-hourly.env').read_text().splitlines(), 'retention apply policy differs')
    for path in ('/data', '/var/lib/pm-reference-evidence'):
        subprocess.run(['mountpoint', '-q', path], check=True)


def write_json(path, value):
    with path.open('x') as stream:
        json.dump(value, stream, indent=2)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())
    sync_directory(path.parent)


def replace_file(path, source, mode, content=None, owner=None):
    missing = []
    parent = path.parent
    while not parent.exists():
        missing.append(parent)
        parent = parent.parent
    path.parent.mkdir(parents=True, exist_ok=True)
    for parent in reversed(missing):
        sync_directory(parent.parent)
    fd, temporary = tempfile.mkstemp(prefix='.pm-release-', dir=path.parent)
    try:
        with os.fdopen(fd, 'wb') as stream:
            if content is None:
                with source.open('rb') as original:
                    shutil.copyfileobj(original, stream)
            else:
                stream.write(content.encode())
            stream.flush()
            if owner is not None:
                os.fchown(stream.fileno(), *owner)
            os.fchmod(stream.fileno(), mode)
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        sync_directory(path.parent)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def current_link(profile):
    return Path('/home/zhengmao/releases/current' if profile == 'vm' else '/opt/polymarket/current')


def replace_link(path, target):
    temporary = path.with_name('current.new-' + str(os.getpid()))
    temporary.symlink_to(target)
    os.replace(temporary, path)
    sync_directory(path.parent)


def install(profile, release):
    verify_manifest(release)
    check_policy(profile, release)
    require_stopped(profile)
    current = current_link(profile)
    require(current.is_symlink(), 'current release link is absent')
    entries = installation_files(profile, release)
    for raw, entry in entries.items():
        entry['before'] = file_state(Path(raw))
        entry['owner_before'] = file_owner(Path(raw))
        entry['owner_after'] = entry['owner_before'] or [os.geteuid(), os.getegid()]
    rollback = Path(tempfile.mkdtemp(prefix='rollback-' + dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '-', dir=release.parent))
    for raw, entry in entries.items():
        if entry['before'] is not None:
            target = rollback / 'files' / raw.lstrip('/')
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(raw, target)
            require(file_state(target) == entry['before'], 'backup changed during copy: ' + raw)
    receipt = {'schema_version': 1, 'profile': profile, 'release': str(release),
               'previous_current': os.readlink(current), 'files': entries}
    write_json(rollback / 'PLAN.json', receipt)
    sync_tree(rollback)
    sync_directory(rollback.parent)
    print(json.dumps({'prepared_rollback': str(rollback)}), flush=True)
    for raw, entry in entries.items():
        path = Path(raw)
        require(file_state(path) == entry['before'] and file_owner(path) == entry['owner_before'], 'destination changed before install: ' + raw)
        replace_file(path, release / entry['source'] if 'source' in entry else None, entry['after']['mode'], entry.get('content'), entry['owner_after'])
    subprocess.run(['systemd-sysusers', '/etc/sysusers.d/pm-reference-audit.conf'], check=True)
    subprocess.run(['systemd-tmpfiles', '--create', '/etc/tmpfiles.d/pm-reference-evidence.conf'], check=True)
    subprocess.run(['systemctl', 'daemon-reload'], check=True)
    validator = 'pm-soak-validator.service' if profile == 'vm' else 'pm-validator@crypto-hourly.service'
    prefix = 'pm-soak' if profile == 'vm' else 'pm-aws-soak'
    subprocess.run(['systemd-analyze', 'verify', 'pm-marketdata@crypto-hourly.service', validator,
                    'pm-dashboard.service', f'{prefix}-health.service', f'{prefix}-verdict.service'], check=True)
    check_policy(profile, release)
    require_stopped(profile)
    for raw, entry in entries.items():
        require(file_state(Path(raw)) == entry['after'] and file_owner(Path(raw)) == entry['owner_after'], 'installed file differs: ' + raw)
    require(current.is_symlink() and os.readlink(current) == receipt['previous_current'], 'current link changed during install')
    replace_link(current, release)
    write_json(rollback / 'INSTALLED.json', {'release': str(release), 'at': dt.datetime.now(dt.timezone.utc).isoformat()})
    print(json.dumps({'installed': str(release), 'rollback': str(rollback), 'services_started': False}))


def rollback(directory):
    require(directory.is_absolute() and directory.resolve() == directory, 'use the real rollback directory')
    receipt = json.loads((directory / 'PLAN.json').read_text())
    require(receipt.get('schema_version') == 1 and receipt.get('profile') in ('vm', 'aws'), 'invalid rollback receipt')
    profile = receipt['profile']
    release = Path(receipt['release'])
    require(directory.parent == release.parent and directory.name.startswith('rollback-'), 'rollback scope differs')
    # A failed/corrupt release must not be needed to restore the last good copy.
    # The static profile map bounds destinations; the durable receipt bounds old/new bytes.
    expected = installation_files(profile)
    require(set(receipt['files']) == set(expected), 'rollback destinations differ')
    require_stopped(profile)
    current = current_link(profile)
    require(current.is_symlink() and os.readlink(current) in (receipt['previous_current'], str(release)), 'current link changed')
    for raw, entry in receipt['files'].items():
        require(entry['after']['mode'] == expected[raw]['after']['mode']
                and len(entry['after']['sha256']) == 64
                and all(c in '0123456789abcdef' for c in entry['after']['sha256']), 'invalid installed-file receipt: ' + raw)
        require(file_state(Path(raw)) in (entry['before'], entry['after']), 'destination has unrelated changes: ' + raw)
        require(file_owner(Path(raw)) in (entry['owner_before'], entry['owner_after']), 'destination ownership changed: ' + raw)
        if entry['before'] is not None:
            require(file_state(directory / 'files' / raw.lstrip('/')) == entry['before'], 'rollback backup differs: ' + raw)
    for raw, entry in receipt['files'].items():
        path = Path(raw)
        if entry['before'] is None:
            if path.exists():
                path.unlink()
                sync_directory(path.parent)
        else:
            replace_file(path, directory / 'files' / raw.lstrip('/'), entry['before']['mode'], owner=entry['owner_before'])
    subprocess.run(['systemctl', 'daemon-reload'], check=True)
    for raw, entry in receipt['files'].items():
        require(file_state(Path(raw)) == entry['before'] and file_owner(Path(raw)) == entry['owner_before'], 'restored file differs: ' + raw)
    replace_link(current, receipt['previous_current'])
    print(json.dumps({'rolled_back': str(directory), 'restored_release': receipt['previous_current'], 'services_started': False}))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='action', required=True)
    start = commands.add_parser('install')
    start.add_argument('profile', choices=('vm', 'aws'))
    start.add_argument('release', type=Path)
    undo = commands.add_parser('rollback')
    undo.add_argument('receipt', type=Path)
    args = parser.parse_args()
    require(os.geteuid() == 0 and platform.system() == 'Linux' and platform.machine() in ('x86_64', 'aarch64'), 'run as root on the native Linux host')
    if args.action == 'install':
        install(args.profile, args.release)
    else:
        rollback(args.receipt)


if __name__ == '__main__':
    main()
