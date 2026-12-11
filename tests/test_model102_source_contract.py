import importlib.util,sys,unittest
from pathlib import Path
from types import SimpleNamespace
ROOT=Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'102'),str(ROOT/'shared')]
spec=importlib.util.spec_from_file_location('model102_source_test',ROOT/'102/model.py')
model=importlib.util.module_from_spec(spec);spec.loader.exec_module(model)

class SourceContract(unittest.TestCase):
 def test_config_owns_source_query_and_causal_identity(self):
  self.assertEqual(model.DATASET_ENGINE,'super')
  self.assertEqual(model.DATASET_QUERY,model.CFG['dataset']['query'])
  self.assertIn('FROM brain.brain_calendar b',model.DATASET_QUERY)
  self.assertIn('FROM vlad.brain_calendar',model.DATASET_QUERY)
  self.assertIn('i.known_from<=b.FullDate',model.DATASET_QUERY)
  self.assertIn('HAVING COUNT(DISTINCT EventId)=1',model.DATASET_QUERY)
  self.assertIn('LEFT JOIN',model.DATASET_QUERY)
  self.assertNotIn('b.Id AS event_id',model.DATASET_QUERY)
 def test_missing_identity_is_explicit_not_fabricated_or_removed(self):
  rows=[{'event_id':10,'event_identity_status':'ASOF_CANONICAL_CATALOG'},
        {'event_id':None,'event_identity_status':'SOURCE_EVENT_ID_UNAVAILABLE'}]
  result=model.MODEL_INIT_READINESS(SimpleNamespace(dataset=rows))
  self.assertTrue(result['ready']);self.assertEqual(result['source_rows'],2)
  self.assertEqual(result['resolved_event_identity_rows'],1)
  self.assertEqual(result['unresolved_event_identity_rows'],1)
  self.assertIsNone(rows[1]['event_id'])
 def test_empty_or_unresolved_only_source_fails_readiness(self):
  for rows in ([],[{'event_id':None}]):
   self.assertFalse(model.MODEL_INIT_READINESS(SimpleNamespace(dataset=rows))['ready'])
