import copy
import unittest
from shared.model100_h1_features import Config, FeatureBuilder, clock
from shared.model100_rich_context import V2FeatureBuilder, RichContextBuilder, contract, unpack
from shared.model100_native_prices import native_schema, apply_native_prices, NativePriceFeatureBuilder
from shared.model100_context_versions import compatible_schema

class NativePrices(unittest.TestCase):
    def fixture(self, mode='RESEARCH'):
        data={'prices':[], 'capture_mode':mode}
        cfg=Config(mode=mode,groups=('price',))
        schema=FeatureBuilder(data,cfg).schema
        schema['rich_contract']=contract()
        rows=[dict(id=12,date='2026-11-15T22:00:00+00:00',open=1.1,close=1.11,max=1.12,min=1.09)]
        return data,cfg,schema,rows

    def test_yahoo_absent_native_closed_price_is_usable(self):
        data,cfg,schema,rows=self.fixture()
        b=NativePriceFeatureBuilder(apply_native_prices(data,rows),cfg,native_schema(schema))
        r=b.build_at('2026-11-15T23:00:00+00:00')
        self.assertEqual(r['features']['price.stale'],0)
        self.assertEqual(r['features']['price.close'],1.11)
        self.assertEqual(r['provenance']['price']['provider'],'BRAIN_EURUSD')
        g=unpack(RichContextBuilder(b,{'yahoo_prices':[]},groups=('price',)).build_at(r['timestamp']))['groups']['price']
        self.assertEqual(g['provider'],'BRAIN_EURUSD')
        self.assertEqual(len(g['h1_sequence']),1)
        self.assertEqual(g['auxiliary_yahoo']['h1_sequence'],[])

    def test_open_or_future_bar_is_never_admitted(self):
        data,cfg,schema,rows=self.fixture()
        b=NativePriceFeatureBuilder(apply_native_prices(data,rows),cfg,native_schema(schema))
        for at in ('2026-11-15T21:00:00+00:00','2026-11-15T22:00:00+00:00'):
            self.assertIsNone(b.build_at(at)['features']['price.close'])
        self.assertEqual(b.build_at('2026-11-16T01:00:00+00:00')['features']['price.stale'],1)

    def test_strict_does_not_invent_receipt_vintage(self):
        data,cfg,schema,rows=self.fixture('STRICT_ASOF')
        b=NativePriceFeatureBuilder(apply_native_prices(data,rows),cfg,native_schema(schema))
        self.assertIsNone(b.build_at('2026-11-15T23:00:00+00:00')['features']['price.close'])
        self.assertEqual(b.diagnostics['price_version_clock_unverified'],1)

    def test_version_is_incompatible_but_feature_order_unchanged(self):
        data,cfg,schema,rows=self.fixture()
        new=native_schema(schema)
        self.assertFalse(compatible_schema(schema,new))
        self.assertEqual(schema['feature_order'],new['feature_order'])
        self.assertNotIn('primary_price',schema['input_contracts'])

    def test_closed_clock_across_weekend_is_not_next_observed_bar(self):
        from shared.brain_framework import model_input_cutoff
        cfg={'input_time':{'sources':{'brain':{'timeframe':'H1','timezone':'UTC','timestamp_semantics':'bar_open','context_semantics':'bar_close'}}}}
        self.assertEqual(model_input_cutoff(clock('2026-11-13T23:00:00+00:00'),'brain',config=cfg),clock('2026-11-14T00:00:00+00:00'))

    def test_yahoo_cannot_replace_or_blend_native_price(self):
        data,cfg,schema,rows=self.fixture()
        yahoo=[dict(date=rows[0]['date'],open=1.5,close=1.6,max=1.7,min=1.4)]
        b=NativePriceFeatureBuilder(apply_native_prices({**data,'prices':yahoo},rows),cfg,native_schema(schema))
        self.assertEqual(b.build_at('2026-11-15T23:00:00+00:00')['features']['price.close'],1.11)
        old=V2FeatureBuilder({**data,'prices':yahoo},cfg,schema)
        self.assertEqual(old.build_at('2026-11-15T23:00:00+00:00')['features']['price.close'],1.6)
        self.assertEqual(old.build_at('2026-11-15T23:00:00+00:00')['provenance']['price']['provider'],'YAHOO_EURUSD')

    def test_auxiliary_index_reused_with_identical_context_values(self):
        data,cfg,schema,rows=self.fixture()
        yahoo=[dict(date=rows[0]['date'],open=1.5,close=1.6,max=1.7,min=1.4)]
        base=NativePriceFeatureBuilder(apply_native_prices(data,rows),cfg,native_schema(schema))
        rich=RichContextBuilder(base,{'yahoo_prices':yahoo},groups=('price',))
        auxiliary=rich.auxiliary_price_builder
        cutoff='2026-11-15T23:00:00+00:00'
        first=unpack(rich.build_at(cutoff))
        self.assertIs(rich.auxiliary_price_builder,auxiliary)
        self.assertEqual(first,unpack(rich.build_at(cutoff)))
        expected=RichContextBuilder(FeatureBuilder({'prices':yahoo},cfg),groups=('price',))._price(clock(cutoff))
        self.assertEqual(first['groups']['price']['auxiliary_yahoo'],expected)


    def test_exact_native_duplicates_keep_all_ids_without_blending(self):
        from shared.model100_native_prices import capture_native_prices
        class Cursor:
            def execute(self,*a): pass
            def fetchall(self): return self.rows
            def close(self): pass
        class DB:
            def cursor(self,**kw): return cursor
        _,_,_,rows=self.fixture()
        rows[0]['date']=clock(rows[0]['date'])
        cursor=Cursor();cursor.rows=[rows[0],{**rows[0],'id':13}]
        got=capture_native_prices(DB(),rows[0]['date'],rows[0]['date'])
        self.assertEqual(len(got),1)
        self.assertEqual(got[0]['duplicate_native_candle_ids'],[12,13])
        self.assertEqual(got[0]['close'],rows[0]['close'])
        cursor.rows=[rows[0],{**rows[0],'id':13,'close':1.99}]
        with self.assertRaisesRegex(ValueError,'CONFLICTING_NATIVE_PRICE_HOUR'):
            capture_native_prices(DB(),rows[0]['date'],rows[0]['date'])
