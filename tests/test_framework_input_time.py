import unittest
from datetime import datetime,timezone
from shared.brain_framework import model_input_cutoff

class InputTime(unittest.TestCase):
 def cfg(self,frame='H1',semantics='bar_open',zone='UTC'):
  return {'input_time':{'sources':{'native':dict(timeframe=frame,timezone=zone,timestamp_semantics=semantics,context_semantics='bar_close')}}}
 def test_no_contract_preserves_legacy_object_and_clock(self):
  value=datetime(2026,1,1,4,12,34)
  self.assertIs(model_input_cutoff(value,'legacy',config={}),value)
 def test_hourly_open_to_close(self):
  self.assertEqual(model_input_cutoff(datetime(2026,1,1,4),'native',config=self.cfg()),datetime(2026,1,1,5,tzinfo=timezone.utc))
 def test_daily_uses_existing_framework_timeframe(self):
  self.assertEqual(model_input_cutoff(datetime(2026,1,1),'native',config=self.cfg('D1')),datetime(2026,1,2,tzinfo=timezone.utc))
 def test_closed_source_has_no_second_shift(self):
  self.assertEqual(model_input_cutoff(datetime(2026,1,1,4),'native',config=self.cfg(semantics='bar_close')),datetime(2026,1,1,4,tzinfo=timezone.utc))
 def test_source_timezone_is_explicit(self):
  self.assertEqual(model_input_cutoff(datetime(2026,1,1,4),'native',config=self.cfg(zone='Europe/Moscow')),datetime(2026,1,1,2,tzinfo=timezone.utc))
 def test_source_contracts_do_not_mix(self):
  with self.assertRaisesRegex(ValueError,'SOURCE_NOT_CONFIGURED'):model_input_cutoff(datetime(2026,1,1),'yahoo',config=self.cfg())
 def test_unaligned_and_unsupported_fail_closed(self):
  with self.assertRaisesRegex(ValueError,'UNALIGNED'):model_input_cutoff(datetime(2026,1,1,0,1),'native',config=self.cfg())
  with self.assertRaisesRegex(ValueError,'TIMEFRAME'):model_input_cutoff(datetime(2026,1,1),'native',config=self.cfg('H2'))
 def test_ambiguous_and_missing_local_dst_hours_rejected(self):
  for dt in (datetime(2026,3,8,2),datetime(2026,11,1,1)):
   with self.assertRaisesRegex(ValueError,'LOCAL_CLOCK'):model_input_cutoff(dt,'native',config=self.cfg(zone='America/New_York'))
