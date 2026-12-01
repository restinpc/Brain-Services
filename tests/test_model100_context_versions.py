import copy
import unittest
from shared.model100_context_versions import compatible_schema, resolve_generations


class Versions(unittest.TestCase):
    def setUp(self):
        self.schema = {'feature_order': ['a', 'b'], 'config': {'mode': 'RESEARCH'},
                       'rich_contract': {'max_bytes': 524288, 'groups': ['news', 'price'], 'availability': 'ASOF'}}

    def record(self, name, parent=None, schema=None):
        return dict(dataset_version=name, schema_json=schema or self.schema,
                    status_json={'enabled': True, 'history_source_version': parent})

    def test_capacity_only_is_compatible(self):
        new = copy.deepcopy(self.schema)
        new['rich_contract']['max_bytes'] = None
        self.assertTrue(compatible_schema(self.schema, new))

    def test_reordered_fields_rejected(self):
        new = copy.deepcopy(self.schema)
        new['feature_order'].reverse()
        self.assertFalse(compatible_schema(self.schema, new))

    def test_clock_policy_rejected(self):
        new = copy.deepcopy(self.schema)
        new['rich_contract']['availability'] = 'FUTURE'
        self.assertFalse(compatible_schema(self.schema, new))

    def test_latest_and_complete_lineage(self):
        records = [self.record('v1'), self.record('v2', 'v1')]
        self.assertEqual([r['dataset_version'] for r in resolve_generations(records)], ['v2', 'v1'])

    def test_missing_parent_rejected(self):
        with self.assertRaisesRegex(ValueError, 'PARENT_MISSING'):
            resolve_generations([self.record('v2', 'v1')])

    def test_cycle_rejected(self):
        with self.assertRaisesRegex(ValueError, 'CYCLE'):
            resolve_generations([self.record('v1', 'v2'), self.record('v2', 'v1')])

    def test_incompatible_generation_never_activated(self):
        bad = copy.deepcopy(self.schema)
        bad['feature_order'] = ['different']
        rows = [self.record('v1'), self.record('v2', schema=bad)]
        self.assertEqual(resolve_generations(rows, pinned_schema=self.schema)[0]['dataset_version'], 'v1')

    def test_incompatible_parent_rejected(self):
        bad = copy.deepcopy(self.schema)
        bad['config']['mode'] = 'STRICT_ASOF'
        with self.assertRaisesRegex(ValueError, 'LINEAGE_FEATURE_CONTRACT_CHANGED'):
            resolve_generations([self.record('v1', schema=bad), self.record('v2', 'v1')])
