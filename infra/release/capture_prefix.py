"""Freeze matching, unchanged raw/reference prefixes at the latest raw summary.

The caller separately freezes actual service/continuity witnesses and runs the
native auditors on these bytes. No quality decision is inferred from summaries.
"""
import contextlib
import hashlib
import json
import os
from pathlib import Path
import stat
import tempfile

from package_release import require, sync_directory

MAX_LINE_BYTES = 16 * 1024 * 1024


def open_source(path):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    stream = os.fdopen(fd, 'rb')
    info = os.fstat(stream.fileno())
    if not stat.S_ISREG(info.st_mode):
        stream.close()
        raise RuntimeError('source must be a regular file')
    return stream, info


def latest_summary(stream, size, run_id, kind, raw_generated_at_ms=None):
    stream.seek(0)
    consumed = 0
    digest = hashlib.sha256()
    selected = None
    while consumed < size:
        line = stream.readline(min(size - consumed, MAX_LINE_BYTES + 1))
        require(line, 'source shrank while selecting a boundary')
        require(len(line) <= MAX_LINE_BYTES, 'source line exceeds the capture budget')
        consumed += len(line)
        if not line.endswith(b'\n'):
            require(consumed == size, 'incomplete line before captured EOF')
            break
        digest.update(line)
        record = json.loads(line)
        require(record.get('run_id') == run_id, 'mixed run in source')
        if record.get('record_type') != kind:
            continue
        if raw_generated_at_ms is not None and record.get('raw_summary_generated_at_ms') != raw_generated_at_ms:
            continue
        selected = {'end_offset': consumed, 'sha256': digest.hexdigest(), 'summary': record}
    require(selected is not None, 'matching summary has not been written')
    return selected


def copy_verified_prefix(stream, path, initial, selected, destination):
    now = path.lstat()
    require((now.st_dev, now.st_ino) == (initial.st_dev, initial.st_ino)
            and now.st_size >= initial.st_size, 'source identity/length changed')
    stream.seek(0)
    remaining = selected['end_offset']
    digest = hashlib.sha256()
    with destination.open('xb') as output:
        while remaining:
            chunk = stream.read(min(remaining, 1024 * 1024))
            require(chunk, 'source truncated while copying')
            output.write(chunk)
            digest.update(chunk)
            remaining -= len(chunk)
        output.flush()
        os.fsync(output.fileno())
    now = path.lstat()
    require((now.st_dev, now.st_ino) == (initial.st_dev, initial.st_ino)
            and now.st_size >= initial.st_size and digest.hexdigest() == selected['sha256'],
            'source prefix changed between selection and copy')
    return {'device': initial.st_dev, 'inode': initial.st_ino, 'captured_file_size': initial.st_size,
            'prefix_bytes': selected['end_offset'], 'prefix_sha256': selected['sha256']}


def capture(root, output, run_id, window_start_ms, duration_seconds):
    require(type(window_start_ms) is int and window_start_ms > 0
            and type(duration_seconds) is int and duration_seconds > 0, 'invalid window bounds')
    require(not os.path.lexists(output), 'capture output already exists')
    output.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.ExitStack() as stack:
        raw, raw_info = open_source(root / 'validation.jsonl')
        stack.enter_context(raw)
        reference, reference_info = open_source(root / 'reference-fork.jsonl')
        stack.enter_context(reference)
        chosen = latest_summary(raw, raw_info.st_size, run_id, 'summary')
        raw_summary = chosen['summary']
        reference_chosen = latest_summary(reference, reference_info.st_size, run_id,
                                          'reference_fork_summary', raw_summary['generated_at_ms'])
        coverage = raw_summary.get('latest_round') or {}
        completed_at = coverage.get('completed_at_ms')
        generated_at = raw_summary.get('generated_at_ms')
        bounds_valid = type(completed_at) is int and type(generated_at) is int and window_start_ms <= completed_at <= generated_at
        receipt = {'schema_version': 1, 'run_id': run_id, 'window_start_ms': window_start_ms,
                   'duration_seconds': duration_seconds, 'raw_summary': raw_summary,
                   'reference_summary': reference_chosen['summary'],
                   'duration_met': bounds_valid and completed_at - window_start_ms >= duration_seconds * 1000,
                   'latest_round_complete': coverage.get('complete') is True,
                   'files': {}}
        with tempfile.TemporaryDirectory(prefix='.pm-capture-', dir=output.parent) as temporary:
            bundle = Path(temporary) / 'payload'
            bundle.mkdir()
            for name, stream, info, selected in (
                    ('validation.jsonl', raw, raw_info, chosen),
                    ('reference-fork.jsonl', reference, reference_info, reference_chosen)):
                receipt['files'][name] = copy_verified_prefix(stream, root / name, info, selected, bundle / name)
            with (bundle / 'PREFIX.json').open('x') as stream:
                json.dump(receipt, stream, indent=2)
                stream.write('\n')
                stream.flush()
                os.fsync(stream.fileno())
            sync_directory(bundle)
            require(not os.path.lexists(output), 'capture output appeared concurrently')
            os.rename(bundle, output)
            sync_directory(output.parent)
        return receipt
