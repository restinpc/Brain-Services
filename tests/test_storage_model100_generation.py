import copy
import unittest
from shared.model100_h1_features import canonical,digest
from shared.storage_model100_generation import generation_record


class GenerationTests(unittest.TestCase):
    def setUp(self):
        self.contract={'version':'original','max_bytes':None}
        schema={'feature_order':['unchanged'],'rich_contract':self.contract}
        self.previous=dict(dataset_version='model100-h1-v2full-native-20261201e',mode='RESEARCH',
            schema_hash=digest(schema),schema_json=canonical(schema),builder_version='original',
            builder_code_sha256='a'*64,status_json=canonical(dict(enabled=True,bootstrap_end_utc='2026-12-01T19:00:00+00:00',historical_revision='original',lanes={'live':{'inserted':3}})))
        self.dataset='model100-h1-v2full-native-20261216-storage-v1'
    def build(self,registry=None):
        return generation_record(self.previous,registry or [self.previous],self.dataset,'b'*64,self.contract)
    def test_exact_schema_and_parent_unchanged(self):
        import json
        old=copy.deepcopy(self.previous);record=self.build();state=json.loads(record['status_json'])
        self.assertEqual(self.previous,old)
        self.assertEqual(record['schema_json'],old['schema_json'])
        self.assertEqual(record['schema_hash'],old['schema_hash'])
        self.assertEqual(state['historical_revision'],'original')
        self.assertEqual(state['history_source_version'],old['dataset_version'])
        self.assertEqual(state['lanes'],{})
        self.assertEqual(record['builder_code_sha256'],'b'*64)
    def test_changed_feature_contract_rejected(self):
        self.contract=dict(version='different')
        with self.assertRaisesRegex(ValueError,'STORAGE_FEATURE'):self.build()
    def test_missing_parent_chain_rejected(self):
        import json
        state=json.loads(self.previous['status_json']);state['history_source_version']='missing'
        self.previous['status_json']=canonical(state)
        with self.assertRaisesRegex(ValueError,'PARENT_MISSING'):self.build()
    def test_existing_generation_never_overwritten(self):
        old=self.build()
        with self.assertRaisesRegex(ValueError,'ALREADY_REGISTERED'):self.build([self.previous,old])
    def test_invalid_hash_rejected(self):
        with self.assertRaisesRegex(ValueError,'INVALID_BUILDER_SHA'):
            generation_record(self.previous,[self.previous],self.dataset,'new',[self.contract])


if __name__=='__main__':unittest.main()
