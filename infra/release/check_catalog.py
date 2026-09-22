#!/usr/bin/env python3
"""Read-only comparison and current-producer proof-readiness gate; never a proof verdict."""
import argparse
import datetime as dt
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import urllib.parse
import urllib.request

# Release inventories are immutable; local helper imports must not create bytecode.
sys.dont_write_bytecode = True

from capture_prefix import open_source

from install_release import write_json
from package_release import require, sync_directory
from stop_for_release import (MD_UNIT, current_identity, json_record, last_record,
                              open_identities, profile_paths, same_running, unique_object)

SOURCE = 'crypto-hourly'
COLLECTOR = '/usr/local/libexec/pm-collect-deployment-evidence'
MAX_RESPONSE_BYTES = 16 * 1024 * 1024


def uint(value, minimum=0):
    return type(value) is int and minimum <= value <= 2**64 - 1


def fresh(value, at, limit):
    return uint(value, 1) and value <= at and at - value <= limit


def http_get(base, path):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(base + path, timeout=20) as response:
        data = response.read(MAX_RESPONSE_BYTES + 1)
    require(len(data) <= MAX_RESPONSE_BYTES, 'dashboard response exceeds the read budget')
    return json_record(data)


def redis_read(url, *args):
    require(args and args[0] in ('GET', 'MGET', 'ROLE'), 'only read-only Redis commands are allowed')
    require(urllib.parse.urlsplit(url).password is None, 'use REDISCLI_AUTH rather than putting a password in the Redis URL')
    completed = subprocess.run(['redis-cli', '--json', '-u', url, *args], capture_output=True, text=True, timeout=5, check=True)
    require(len(completed.stdout.encode()) <= MAX_RESPONSE_BYTES, 'Redis response exceeds the read budget')
    return json.loads(completed.stdout, object_pairs_hook=unique_object)


def comparison_gate(asset, comparison):
    subprocess.run([COLLECTOR, '--validate-comparison', asset], input=json.dumps(comparison),
                   text=True, check=True, timeout=5, stdout=subprocess.DEVNULL)


def catalog_membership(catalog):
    require(type(catalog.get('schema_version')) is int and catalog['schema_version'] == 2
            and catalog.get('source') == SOURCE and isinstance(catalog.get('markets'), list), 'invalid catalog schema/source')
    assets = {}
    for market in catalog['markets']:
        condition = market.get('condition_id')
        require(isinstance(condition, str) and condition, 'catalog condition is absent')
        for outcome in market['outcomes']:
            asset = outcome.get('asset_id')
            require(isinstance(asset, str) and re.fullmatch('[0-9]+', asset) and asset not in assets, 'invalid/duplicate catalog asset')
            assets[asset] = condition
    require(assets, 'catalog has no assets')
    return assets


def gate_token(gate, at, freshness_ms):
    require(type(gate.get('schema_version')) is int and gate['schema_version'] == 1
            and gate.get('source') == SOURCE and gate.get('state') == 'ready'
            and gate.get('writers_healthy') is True
            and isinstance(gate.get('producer_instance_id'), str)
            and re.fullmatch('[0-9a-f]{32}', gate['producer_instance_id'])
            and uint(gate.get('global_invalidation_epoch')) and uint(gate.get('raw_gap_epoch'))
            and fresh(gate.get('published_at_ms'), at, freshness_ms), 'source proof gate is not current Ready')
    return tuple(gate[k] for k in ('producer_instance_id', 'global_invalidation_epoch', 'raw_gap_epoch', 'writers_healthy', 'state'))


def source_snapshot(url, output, label, now_ms, freshness_ms):
    role = redis_read(url, 'ROLE')
    require(isinstance(role, list) and role and role[0] in ('master', 'primary'), 'Redis is not primary')
    values = redis_read(url, 'MGET', 'pm:v2:producer-epoch:' + SOURCE,
                        'pm:v2:reference-evidence-health:' + SOURCE, 'pm:v2:catalog:' + SOURCE)
    require(isinstance(values, list) and len(values) == 3 and all(isinstance(value, str) for value in values), 'source keys are missing')
    epoch, gate, catalog = values[0], json_record(values[1]), json_record(values[2])
    require(re.fullmatch('[1-9][0-9]*', epoch) and int(epoch) <= 2**64 - 1, 'producer epoch is invalid')
    observed = now_ms()
    result = {'epoch': int(epoch), 'gate': gate, 'catalog': catalog, 'read_at_ms': observed, 'role': role[0]}
    write_json(output / f'{label}-source.json', result)
    gate_token(gate, observed, freshness_ms)
    require(fresh(catalog.get('published_at_ms'), observed, 150_000), 'Redis catalog is stale/future')
    catalog_membership(catalog)
    return result


def synced_state(state, token, timestamp=None, digest=None):
    require(isinstance(state, dict) and isinstance(state.get('sync_state'), dict)
            and state['sync_state'].get('kind') == 'synced'
            and uint(state.get('recovery_incarnation')) and uint(state.get('recovery_revision'))
            and state['recovery_incarnation'] == token['incarnation'] and state['recovery_revision'] == token['revision'], 'lineage state/token is not verified')
    digest = state.get('last_verified_hash') if digest is None else digest
    require(isinstance(digest, str) and re.fullmatch('[0-9a-f]{40}', digest)
            and state.get('calculated_hash') == state.get('last_verified_hash') == state['sync_state'].get('last_verified_hash') == digest
            and isinstance(state.get('timestamp'), str) and re.fullmatch('[0-9]+', state['timestamp'])
            and (timestamp is None or state['timestamp'] == timestamp), 'lineage state hash/time is inconsistent')


def lineage_addresses(lineage, causal_checkpoint, raw_checkpoint):
    """Validate addresses as addresses, without turning a journal commit into a raw receipt."""
    root, tail, maximum = (lineage.get(key) for key in ('root_causal_seq', 'tail_causal_seq', 'max_raw_record_id'))
    require(uint(causal_checkpoint) and uint(raw_checkpoint)
            and uint(root, 1) and uint(tail, root) and tail <= causal_checkpoint,
            'lineage exceeds its durable causal checkpoint')
    raw_root, raw_tail = lineage.get('root_raw_record_id'), lineage.get('tail_raw_record_id')
    has_input, has_dependency = 'root_input' in lineage, 'replay_dependency' in lineage
    require(has_input == has_dependency, 'root_input and replay_dependency must be paired')
    if not has_input:
        require(uint(maximum, 1) and maximum <= raw_checkpoint
                and uint(raw_root, 1) and uint(raw_tail, raw_root) and raw_tail <= maximum,
                'legacy lineage needs ordered positive raw root/tail IDs')
        return
    address, dependency = lineage['root_input'], lineage['replay_dependency']
    require(isinstance(address, dict) and isinstance(dependency, dict)
            and set(dependency) == {'origin_causal_seq', 'min_raw_record_id'}
            and uint(dependency.get('origin_causal_seq'), 1) and dependency['origin_causal_seq'] <= root,
            'invalid replay dependency origin')
    if address.get('kind') == 'main_raw':
        require(set(address) == {'kind', 'raw_record_id'} and uint(address.get('raw_record_id'), 1)
                and uint(raw_root, 1) and address['raw_record_id'] == raw_root,
                'main_raw root must name its actual raw receipt')
    elif address.get('kind') == 'journal_commit':
        require(set(address) == {'kind', 'causal_seq'} and uint(address.get('causal_seq'), 1)
                and address['causal_seq'] == root and raw_root is None,
                'journal_commit root must name the actual causal root without a raw placeholder')
    else:
        raise RuntimeError('unknown root_input kind')
    minimum = dependency.get('min_raw_record_id')
    if minimum is None or maximum is None:
        # Exact ReferenceLineageDescriptor::is_journal_only predicate. The publisher still
        # fences the global raw writer/ingress separately; unrelated global raw IDs are not
        # dependencies of this root and must never be substituted into it.
        require(minimum is None and maximum is None and address['kind'] == 'journal_commit'
                and dependency['origin_causal_seq'] == root and raw_root is None and raw_tail is None,
                'half-empty or non-standalone raw-free dependency')
        return
    require(uint(minimum, 1) and uint(maximum, minimum) and maximum <= raw_checkpoint,
            'raw dependencies exceed their durable checkpoint')
    require(raw_root is None or minimum <= raw_root <= maximum,
            'root raw address is outside the dependency range')
    require(raw_tail is None or (uint(raw_tail, 1) and minimum <= raw_tail <= maximum),
            'tail raw address is outside the dependency range')


def asset_ready(asset, condition, documents, comparison, before, at, publication_ms):
    require(isinstance(documents, list) and len(documents) == 4 and all(isinstance(value, str) for value in documents), 'live top/snapshot/evidence/lifecycle is missing: ' + asset)
    top, snapshot, evidence = [json_record(value) for value in documents[:3]]
    producer, epoch = before['gate']['producer_instance_id'], before['epoch']
    version, published = evidence.get('view_version'), evidence.get('published_at_ms')
    require(uint(version, 1) and fresh(published, at, publication_ms), 'asset evidence is stale/future: ' + asset)
    require(documents[3] == f'{epoch}:{version}:{producer}', 'asset lifecycle belongs to another producer/version: ' + asset)
    for doc, schema in ((top, 2), (snapshot, 2), (evidence, 1)):
        require(type(doc.get('schema_version')) is int and doc['schema_version'] == schema
                and doc.get('asset_id') == asset and doc.get('condition_id') == condition
                and uint(doc.get('view_version'), 1) and doc['view_version'] == version
                and uint(doc.get('published_at_ms'), 1) and doc['published_at_ms'] == published,
                'asset document identity/version mismatch: ' + asset)
    require(top.get('sync_state') == snapshot.get('sync_state') == 'Synced'
            and top.get('timestamp') == snapshot.get('timestamp') == evidence.get('timestamp')
            and top.get('last_verified_hash') == snapshot.get('last_verified_hash') == evidence.get('last_verified_hash'),
            'asset documents do not describe the same verified book: ' + asset)
    require(evidence.get('producer_instance_id') == producer
            and uint(evidence.get('global_invalidation_epoch'))
            and evidence['global_invalidation_epoch'] == before['gate']['global_invalidation_epoch'], 'asset evidence has old producer/gate authority: ' + asset)
    lineage, journal, fence, token = (evidence[key] for key in ('lineage', 'journal', 'ingress_fence', 'recovery_token'))
    require(lineage.get('status') == {'kind': 'complete'} and lineage.get('lineage_truncated') is False
            and lineage.get('run_id') == producer
            and all(uint(lineage.get(key), low) for key, low in (('connection_generation', 0), ('root_causal_seq', 1), ('tail_causal_seq', 1), ('raw_gap_epoch', 0)))
            and lineage['raw_gap_epoch'] == before['gate']['raw_gap_epoch'], 'asset has no complete positive root: ' + asset)
    require(uint(token.get('incarnation')) and uint(token.get('revision')), 'invalid recovery token')
    synced_state(lineage['root_state'], token)
    synced_state(lineage['tail_state'], token, evidence['timestamp'], evidence['last_verified_hash'])
    raw = journal['raw']
    require(journal.get('run_id') == raw.get('run_id') == producer
            and journal.get('writer_alive') is True and raw.get('writer_alive') is True
            and all(uint(journal.get(key)) for key in ('accepted_causal_seq', 'persisted_causal_seq'))
            and all(uint(raw.get(key)) for key in ('accepted_record_id', 'persisted_record_id', 'ingress_started_seq', 'ingress_completed_seq', 'gap_epoch'))
            and journal['accepted_causal_seq'] == journal['persisted_causal_seq']
            and raw['accepted_record_id'] == raw['persisted_record_id']
            and raw['gap_epoch'] == lineage['raw_gap_epoch']
            and uint(fence.get('started_at_ms'), 1) and fence['started_at_ms'] <= published
            and uint(fence.get('ingress_seq')) and raw['ingress_started_seq'] == raw['ingress_completed_seq'] == fence['ingress_seq'],
            'asset evidence is not a durable Ready checkpoint: ' + asset)
    lineage_addresses(lineage, journal['persisted_causal_seq'], raw['persisted_record_id'])
    require(comparison.get('view_reference_producer_instance_id') == producer
            and uint(comparison.get('view_reference_root_causal_seq'), 1)
            and comparison['view_reference_root_causal_seq'] == lineage['root_causal_seq'], 'comparison lacks the current positive root locator: ' + asset)
    require(isinstance(snapshot.get('bids'), list) and isinstance(snapshot.get('asks'), list)
            and top.get('best_bid') == (snapshot['bids'] or [None])[0]
            and top.get('best_ask') == (snapshot['asks'] or [None])[0], 'materialized depth/top is inconsistent')
    return evidence


def owned_producer_files(evidence, md_pid):
    """Current source gate must name the run whose journal/index this MD process holds."""
    opened = open_identities(md_pid, writable=True)
    journal = evidence['journal']
    journal_path, index_path, base_path = (Path(journal['path']), Path(journal['raw']['index_path']), Path(journal['raw']['base_path']))
    require(journal_path.name == SOURCE + '.reference-journal-v1.jsonl'
            and index_path.name == SOURCE + '.jsonl.index.jsonl' and base_path.name == SOURCE + '.jsonl'
            and journal_path.parent == index_path.parent == base_path.parent, 'producer writer paths do not match this source')
    for raw in (journal['path'], journal['raw']['index_path']):
        path = Path(raw)
        require(path.is_absolute() and path.resolve() == path, 'producer evidence path is not canonical')
        with open_source(path)[0] as stream:
            info = os.fstat(stream.fileno())
        require((info.st_dev, info.st_ino) in opened, 'current MD does not own the evidence writer file')
    # A persisted checkpoint has at least one complete record. The full tail is not a proof replay.
    require(last_record(Path(journal['path'])).get('run_id') == evidence['producer_instance_id'], 'journal tail belongs to another producer')
    return {'journal': journal['path'], 'index': journal['raw']['index_path'], 'producer_instance_id': evidence['producer_instance_id']}


def check(profile, expected_run, expected_md_invocation, output, redis_url='redis://127.0.0.1:6379/', gate_freshness_ms=90_000, publication_ms=150_000):
    require(gate_freshness_ms > 0 and publication_ms > 0, 'freshness must be positive')
    output.mkdir(parents=True, exist_ok=False)
    report = {'schema_version': 1, 'profile': profile, 'expected_run': expected_run,
              'expected_md_invocation': expected_md_invocation, 'comparison_pass': False,
              'proof_readiness_pass': False, 'actual_reconciliation_proven': False,
              'reconciliation_coverage': 'not_evaluated', 'assets': []}
    now_ms = lambda: time.time_ns() // 1_000_000
    base = 'http://192.168.50.110:8080' if profile == 'vm' else 'http://127.0.0.1:8765'
    try:
        states = current_identity(profile, expected_run, expected_md_invocation)
        report['initial'] = states
        before = source_snapshot(redis_url, output, 'before', now_ms, gate_freshness_ms)
        members = catalog_membership(before['catalog'])
        health = http_get(base, '/api/v1/health')
        write_json(output / 'health.json', health)
        require(health.get('source') == SOURCE and type(health.get('asset_count')) is int and health['asset_count'] == len(members), 'dashboard health/catalog size differs')
        components = health['components']
        require(components['discovery']['state'] == 'healthy'
                and all(components['market_ws'].get(key) is True or components['market_ws'].get(key) == 'true' for key in ('connected', 'subscribed', 'stable')),
                'market/discovery health is not ready')
        book = components['orderbook_validation']
        require(book['state'] == 'healthy' and all(str(book.get(key)) == '0' for key in ('dirty', 'pending', 'resyncing'))
                and str(book.get('synced')) == str(len(members)), 'catalog is not entirely Synced')
        catalog = http_get(base, '/api/v1/catalog')
        write_json(output / 'before-dashboard-catalog.json', catalog)
        require(catalog_membership(catalog) == members, 'dashboard membership differs from Redis catalog')
        owned = {}
        for asset, condition in sorted(members.items()):
            comparison = http_get(base, '/api/v1/assets/' + urllib.parse.quote(asset, safe='') + '/comparison')
            write_json(output / f'{asset}-comparison.json', comparison)
            comparison_gate(asset, comparison)
            prefix = f'pm:v2:{{asset:{asset}}}:'
            documents = redis_read(redis_url, 'MGET', *(prefix + suffix for suffix in ('top', 'snapshot', 'reference-evidence', 'lifecycle-revision')))
            write_json(output / f'{asset}-live-documents.json', documents)
            evidence = asset_ready(asset, condition, documents, comparison, before, now_ms(), publication_ms)
            key = (evidence['journal']['path'], evidence['journal']['raw']['index_path'])
            if key not in owned:
                owned[key] = owned_producer_files(evidence, states[MD_UNIT]['MainPID'])
            report['assets'].append({'asset_id': asset, 'root_causal_seq': evidence['lineage']['root_causal_seq'], 'root_input': evidence['lineage'].get('root_input'), 'replay_dependency': evidence['lineage'].get('replay_dependency'), 'view_version': evidence['view_version'], 'verdict': comparison['outcome']['verdict']})
        after = source_snapshot(redis_url, output, 'after', now_ms, gate_freshness_ms)
        require(before['epoch'] == after['epoch']
                and gate_token(before['gate'], before['read_at_ms'], gate_freshness_ms) == gate_token(after['gate'], after['read_at_ms'], gate_freshness_ms)
                and before['gate']['published_at_ms'] <= after['gate']['published_at_ms']
                and before['catalog']['published_at_ms'] <= after['catalog']['published_at_ms']
                and catalog_membership(after['catalog']) == members, 'producer/source gate/catalog changed during check')
        final_catalog = http_get(base, '/api/v1/catalog')
        write_json(output / 'after-dashboard-catalog.json', final_catalog)
        require(catalog_membership(final_catalog) == members, 'dashboard catalog changed during check')
        for name, state in states.items():
            same_running(name, state)
        report['producer_instance_id'] = before['gate']['producer_instance_id']
        report['owned_producer_files'] = list(owned.values())
        report['comparison_pass'] = True
        report['proof_readiness_pass'] = True
        return report
    except Exception as error:
        report['error'] = str(error)
        raise
    finally:
        write_json(output / 'CATALOG.json', report)
        sync_directory(output)
        sync_directory(output.parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=('vm', 'aws'))
    parser.add_argument('expected_run')
    parser.add_argument('expected_md_invocation')
    parser.add_argument('output', type=Path)
    parser.add_argument('--redis-url', default='redis://127.0.0.1:6379/')
    parser.add_argument('--gate-freshness-ms', type=int, default=90_000)
    parser.add_argument('--publication-freshness-ms', type=int, default=150_000)
    args = parser.parse_args()
    require(sys.platform.startswith('linux') and os.geteuid() == 0, 'read local process evidence as root on actual Linux')
    result = check(args.profile, args.expected_run, args.expected_md_invocation, args.output,
                   args.redis_url, args.gate_freshness_ms, args.publication_freshness_ms)
    print(json.dumps(result))


if __name__ == '__main__':
    main()
