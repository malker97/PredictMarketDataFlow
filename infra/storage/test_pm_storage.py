#!/usr/bin/env python3
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import time

spec = importlib.util.spec_from_file_location('storage', Path(__file__).with_name('pm-storage.py'))
m = importlib.util.module_from_spec(spec)
spec.loader.exec_module(m)
original_open_check = m.assert_no_open_files
m.assert_no_open_files = lambda entries: None
now = time.time_ns()


def group(name, age=90000):
    root = m.POOL / name
    (root / 'payload').mkdir(parents=True)
    path = root / 'payload' / 'raw.jsonl'
    path.write_text('original evidence\n')
    os.utime(path, ns=(now - age * 10**9, now - age * 10**9))
    m.seal(root, 'historical_recording', 'incomplete')
    return root


def fails(call):
    try:
        call()
    except (ValueError, FileNotFoundError):
        return
    raise AssertionError('unsafe operation succeeded')


with tempfile.TemporaryDirectory() as temporary:
    m.BASE = Path(temporary)
    m.POOL = m.BASE / 'storage-archives'
    m.POOL.mkdir()
    first, second, third = [group(name, age) for name, age in [('old1', 100000), ('old2', 95000), ('old3', 90000)]]
    recent = group('recent', 600)
    pinned = group('pinned', 200000)
    (pinned / 'PIN').touch()
    untouched = m.prune_archives(lambda _: (74, 100), now)
    assert not untouched['deleted'] and first.exists()
    samples = iter([(75, 100), (72, 200), (70, 300)])
    result = m.prune_archives(lambda _: next(samples), now)
    assert result['deleted'] == ['old1', 'old2'] and result['target_reached']
    assert recent.exists() and pinned.exists() and third.exists()
    # Changed payload is rejected before deletion; open descriptors also block retirement.
    (third / 'payload' / 'raw.jsonl').write_text('changed\n')
    fails(lambda: m.prune_archives(lambda _: (80, 10), now))
    assert third.exists()
    (third / 'payload' / 'raw.jsonl').unlink()
    (third / 'payload').rmdir()
    (third / 'payload').symlink_to(recent / 'payload', target_is_directory=True)
    fails(lambda: m.prune_archives(lambda _: (80, 10), now))
    assert (recent / 'payload' / 'raw.jsonl').exists()
    # A partial deletion resumes only the original, unchanged file set.
    partial = group('partial', 100000)
    deleting = m.POOL / '.deleting-partial'
    manifest = json.loads((partial / 'SEALED.json').read_text())
    m.write_json(m.POOL / 'receipts' / 'partial.json', {'reason': 'disk_pressure', 'manifest': manifest})
    partial.rename(deleting)
    (deleting / 'payload' / 'raw.jsonl').unlink()
    (deleting / 'payload').rmdir()
    m.remove_group(deleting, json.loads((deleting / 'SEALED.json').read_text()))
    assert not deleting.exists()
    orphan = group('orphan', 100000)
    orphan.rename(m.POOL / '.deleting-orphan')
    orphan = m.POOL / '.deleting-orphan'
    fails(lambda: m.remove_group(orphan, json.loads((orphan / 'SEALED.json').read_text())))
    assert orphan.exists()
    control = m.POOL / 'status.json'
    control.with_name('status.json.tmp').write_text('interrupted control write')
    m.write_json(control, {'recovered': True})
    assert json.loads(control.read_text()) == {'recovered': True}
    # Full run rotation keeps helpers and archives matching FINALs and all control sidecars.
    active = m.BASE / 'validator-vm'
    active.mkdir()
    for name in ('validation.jsonl', 'reference-fork.jsonl'):
        (active / name).write_text(json.dumps({'run_id': 'one', 'report_kind': 'FINAL'}) + '\n')
    (active / 'SOAK-RUN-ID.txt').write_text('one\n')
    (active / 'helper.sh').write_text('kept')
    m.archive_run('vm')
    sealed = next(m.POOL.glob('run-vm-*/SEALED.json'))
    assert json.loads(sealed.read_text())['outcome'] == 'complete'
    assert list(active.iterdir()) == [active / 'helper.sh']
    m.archive_run('vm')
    assert len(list(m.POOL.glob('run-vm-*'))) == 1
    # Failed runs are honestly labeled interrupted; unsealed staging directories cannot be GC'd.
    (active / 'validation.jsonl').write_text('{truncated')
    m.archive_run('vm')
    assert any(json.loads(p.read_text())['outcome'] == 'interrupted' for p in m.POOL.glob('run-vm-*/SEALED.json'))
    group_open = group('open-check')
    m.assert_no_open_files = lambda entries: (_ for _ in ()).throw(ValueError('still open'))
    fails(lambda: m.remove_group(group_open, json.loads((group_open / 'SEALED.json').read_text())))
    assert group_open.exists()
print('storage checks passed: pressure, age/pin, mutation/symlink/open-FD, interrupted deletion, whole-run rotation')

# The timer must remember an unmet 70% target even after an earlier pass falls below 75%.
with tempfile.TemporaryDirectory() as temporary:
    import sys
    from types import SimpleNamespace
    from unittest.mock import patch
    m.BASE = Path(temporary)
    m.POOL = m.BASE / 'storage-archives'
    m.POOL.mkdir()
    m.assert_no_open_files = lambda entries: None
    first = group('cycle-one')
    state = [1]
    status = m.BASE / 'status' / 'status.json'
    real_prune, real_path = m.prune_archives, m.Path
    def capacity(path):
        if path == m.BASE:
            if state[0] == 1:
                return (75, 100) if first.exists() else (72, 200)
            return (72, 200) if (m.POOL / 'cycle-two').exists() else (70, 300)
        return 20, 1000
    def mapped_path(value):
        if str(value) == '/var/lib/pm-storage/status.json':
            return status
        if str(value) == '/run/pm-storage-retention.env':
            return m.BASE / 'retention.env'
        return real_path(value)
    with patch.object(m, 'Path', mapped_path), patch.object(m, 'usage', capacity), \
            patch.object(m, 'prune_archives', lambda **kw: real_prune(capacity=capacity, **kw)), \
            patch.object(m, 'require_root_mount', lambda: None), \
            patch.object(m.subprocess, 'run', lambda *a, **kw: SimpleNamespace(returncode=0)), \
            patch.object(m.subprocess, 'check_output', lambda *a, **kw: 'ActiveState=inactive\nMainPID=0\n'), \
            patch.object(sys, 'argv', ['pm-storage.py', 'prune']):
        try:
            m.main()
        except SystemExit as error:
            assert error.code == 1
        else:
            raise AssertionError('unmet pressure target passed')
        assert json.loads(status.read_text())['data_pressure_armed']
        assert (m.BASE / 'retention.env').read_text() == 'PM_RETENTION_HIGH_PERCENT=71\n'
        state[0] = 2
        group('cycle-two')
        m.main()
        assert not json.loads(status.read_text())['data_pressure_armed']
        assert json.loads(status.read_text())['data_percent'] == 70
        assert (m.BASE / 'retention.env').read_text() == 'PM_RETENTION_HIGH_PERCENT=75\n'
print('timer pressure latch persists across 75 -> 72 -> 70 passes')

# Reject preexisting directory aliases before moving logs or writing deletion receipts.
with tempfile.TemporaryDirectory() as temporary, tempfile.TemporaryDirectory() as outside:
    m.BASE = Path(temporary)
    m.POOL = m.BASE / 'storage-archives'
    m.POOL.mkdir()
    active = m.BASE / 'validator-vm'
    active.mkdir()
    raw = active / 'validation.jsonl'
    raw.write_text('untouched')
    target = m.POOL / 'run-vm-symlink-check'
    target.mkdir()
    (target / 'payload').symlink_to(outside, target_is_directory=True)
    m.write_json(m.POOL / 'PENDING-vm.json', {'group': target.name,
                 'files': {'validation.jsonl': m.identity(raw)}})
    fails(lambda: m.archive_run('vm'))
    assert raw.read_text() == 'untouched' and list(Path(outside).iterdir()) == []
    protected = group('receipt-symlink-check')
    (m.POOL / 'receipts').symlink_to(outside, target_is_directory=True)
    fails(lambda: m.remove_group(protected, json.loads((protected / 'SEALED.json').read_text())))
    assert (protected / 'payload' / 'raw.jsonl').exists() and list(Path(outside).iterdir()) == []
print('directory aliases rejected before any log move or receipt write')

# Both profiles stop their own checks before moving START/RUN/proof and logs.
# A failed stop leaves the run untouched and propagates the systemctl error.
with tempfile.TemporaryDirectory() as temporary:
    m.BASE = Path(temporary)
    m.POOL = m.BASE / 'storage-archives'
    for profile, prefix in (('vm', 'pm-soak'), ('aws', 'pm-aws-soak')):
        events = []
        expected = ['systemctl', 'stop', f'{prefix}-health.timer', f'{prefix}-verdict.timer',
                    f'{prefix}-health.service', f'{prefix}-verdict.service']
        with patch.object(m, 'require_root_mount', lambda: None), \
                patch.object(m, 'archive_run', lambda p: events.append(('archive', p))), \
                patch.object(m.subprocess, 'run', lambda cmd, **kw: events.append(('stop', cmd, kw))), \
                patch.object(sys, 'argv', ['pm-storage.py', 'prepare-run', '--profile', profile]):
            m.main()
        assert events == [('stop', expected, {'check': True}), ('archive', profile)]
        events.clear()
        with patch.object(m, 'require_root_mount', lambda: None), \
                patch.object(m, 'archive_run', lambda p: events.append(('archive', p))), \
                patch.object(m.subprocess, 'run', side_effect=m.subprocess.CalledProcessError(1, expected)), \
                patch.object(sys, 'argv', ['pm-storage.py', 'prepare-run', '--profile', profile]):
            try:
                m.main()
            except m.subprocess.CalledProcessError:
                pass
            else:
                raise AssertionError('failed check stop allowed archival')
        assert events == []
print('VM/AWS archive stops matching native checks first; failure prevents archival')
