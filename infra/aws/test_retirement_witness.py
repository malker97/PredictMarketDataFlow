#!/usr/bin/env python3
"""Exercise the exact standalone consumer checks against the Rust serialization fixture."""
import copy
import json
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
START = '# BEGIN CATALOG RETIREMENT V1'
END = '# END CATALOG RETIREMENT V1'


def load_validator(path):
    source = path.read_text()
    code = source[source.index(START):source.index(END)]
    namespace = {}
    exec(code, namespace)
    return code, namespace['valid_catalog_retirement']


class RetirementWitnessTests(unittest.TestCase):
    def setUp(self):
        self.record = json.loads((ROOT / 'crates/pm-validator/tests/fixtures/catalog-retirement-v1.json').read_text())
        first, self.validate = load_validator(ROOT / 'infra/aws/audit-validator-rounds.py')
        second, _ = load_validator(ROOT / 'infra/soak/soak-verdict.sh')
        self.assertEqual(first, second, 'standalone security checks must remain identical')

    def test_verified_retirement_keeps_expected_and_not_comparable(self):
        self.assertTrue(self.validate(self.record, ['a', 'b']))
        self.assertFalse(self.validate(self.record, ['b']))
        self.assertEqual(self.record['content_comparison'], 'NOT_COMPARABLE')

    def test_legacy_unavailable_is_unchanged(self):
        del self.record['catalog_retirement']
        self.record.update(verdict='UNAVAILABLE', reason_codes=['redis_top_missing'])
        self.assertTrue(self.validate(self.record, ['a', 'b']))
        self.assertEqual(self.record['verdict'], 'UNAVAILABLE')

    def test_wire_integer_ranges_match_rust(self):
        cases = json.loads((ROOT / 'crates/pm-validator/tests/fixtures/catalog-retirement-invalid-integers.json').read_text())
        for case in cases:
            with self.subTest(case=case['name']):
                record = copy.deepcopy(self.record)
                for pointer, value in case['changes'].items():
                    target = record
                    parts = pointer.lstrip('/').split('/')
                    for part in parts[:-1]:
                        target = target[part]
                    target[parts[-1]] = value
                self.assertFalse(self.validate(record, ['a', 'b']))

    def test_unproven_or_forged_retirement_claims_fail(self):
        cases = [
            ('catalog_retirement', None),
            ('catalog_retirement.schema_version', True),
            ('catalog_retirement.schema_version', 2),
            ('catalog_retirement.first.lifecycle_pttl_ms', -1),
            ('catalog_retirement.second.lifecycle_pttl_ms', -2),
            ('catalog_retirement.first.lifecycle_token', None),
            ('catalog_retirement.second.lifecycle_token', '3:8:producer-1'),
            ('catalog_retirement.second.live_keys_absent', False),
            ('catalog_retirement.identity_after.epoch_before', 4),
            ('catalog_retirement.identity_after.gate.producer_instance_id', 'other'),
            ('catalog_retirement.identity_after.gate.state', 'invalid'),
            ('catalog_retirement.catalog_after.asset_ids', ['a', 'b']),
            ('catalog_retirement.catalog_after.source', 'other'),
            ('catalog_retirement.catalog_after.published_at_ms', 100009),
            ('catalog_retirement.catalog_after.read_at_ms', 100011),
            ('catalog_retirement.original_source_errors', []),
            ('checked_at_ms', 100005),
            ('publication_freshness_limit_ms', 1),
            ('verdict', 'EXACT'),
            ('content_comparison', 'EXACT'),
            ('reason_codes', []),
            ('reason_codes', None),
            ('source_errors', [{'source': 'REST', 'stage': 'get_book', 'message': 'failed'}]),
        ]
        for path, value in cases:
            with self.subTest(path=path, value=value):
                record = copy.deepcopy(self.record)
                target = record
                parts = path.split('.')
                for part in parts[:-1]:
                    target = target[part]
                target[parts[-1]] = value
                self.assertFalse(self.validate(record, ['a', 'b']))


if __name__ == '__main__':
    unittest.main()
