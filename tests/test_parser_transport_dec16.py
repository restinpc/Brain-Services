"""Provider migration and complete-indicator writes; no live credentials or DB."""
from datetime import date,datetime,timedelta,timezone
import io,math,os,time,unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import Mock,patch
from test_parser_schema_bootstrap import definitions

class TransportTests(unittest.TestCase):
    def test_btc_new_readonly_api_retains_values_units_and_requested_window(self):
        start=datetime.now(timezone.utc).date()-timedelta(days=20);end=start+timedelta(days=2)
        stamp=int(datetime.combine(start,datetime.min.time(),timezone.utc).timestamp())
        for field,unit,value in [('n-transactions','Transactions',575522),('output-volume','BTC',1518825.28291231),('transaction-fees','BTC',3.14696911)]:
            http=Mock();http.post.return_value.json.return_value={'status':'ok','period':'day','unit':unit,'values':[{'x':stamp,'y':value}]}
            ns=dict(datetime=datetime,timezone=timezone,date=date)
            definitions('onchain.py',{'fetch_public','utc_day'},ns)
            self.assertEqual(list(ns['fetch_public'](http,SimpleNamespace(feed='blockchain',field=field),start,end)),[(start,value)])
            args,kw=http.post.call_args
            self.assertTrue(args[0].endswith('/explorer-gateway-kt/charts/'+field))
            self.assertGreaterEqual(int(kw['json']['timespan'][:-1]),20)
            self.assertIs(kw['json']['sampled'],False)
            http.post.return_value.json.return_value['period']='hour'
            with self.assertRaises(ValueError):list(ns['fetch_public'](http,SimpleNamespace(feed='blockchain',field=field),start,end))

    def alpha_ns(self):
        ns=dict(wait_http_slot=Mock(),os=os,time=time,math=math,datetime=datetime,requests=Mock(),ALPHA_API_KEY='fixture-only',_LAST_AV_CALL_TS=0,_MIN_AV_INTERVAL_SEC=12.2,
                DATASETS={'fixture':{'indicators':['SMA','EMA','RSI','BBANDS']}},ensure_table=Mock(),get_latest_date=Mock(return_value=None),mysql=Mock(),DB_CONFIG={})
        definitions('Alpha_Vantage.py',{'fetch_indicator','process'},ns)
        return ns

    def test_alpha_proxy_keeps_same_query_and_tls_defaults(self):
        ns=self.alpha_ns();ns['requests'].get.return_value.json.return_value={'Technical Analysis: SMA':{'2026-12-15':{'SMA':'1.234'}}}
        with patch.dict(os.environ,{'HTTP_PROXY_HOST':'proxy.test','HTTP_PROXY_PORT':'3128'}):
            result=ns['fetch_indicator']({'type':'forex','from_currency':'EUR','to_currency':'USD'},'SMA')
        call=ns['requests'].get.call_args.kwargs
        self.assertEqual(call['proxies']['https'],'http://proxy.test:3128')
        self.assertEqual(call['params']['apikey'],'fixture-only')
        self.assertNotIn('verify',call)
        self.assertEqual(result['2026-12-15']['SMA'],'1.234')

    def test_alpha_every_retry_uses_shared_pacing_and_failed_fetch_stops(self):
        ns=self.alpha_ns();ns['time']=Mock()
        ns['requests'].get.return_value.json.return_value={'Information':'rate limit'}
        with redirect_stdout(io.StringIO()):
            self.assertEqual(ns['fetch_indicator']({'type':'crypto','symbol':'BTC','market':'USD'},'SMA'),{})
        self.assertEqual(ns['wait_http_slot'].call_count,3)
        ns['wait_http_slot'].assert_called_with('alphavantage',12.2)
        ns['fetch_indicator']=Mock(return_value={})
        with redirect_stdout(io.StringIO()),self.assertRaisesRegex(RuntimeError,'ALPHA_PARTIAL'):
            ns['process']('fixture')
        self.assertEqual(ns['fetch_indicator'].call_count,1)
        ns['mysql'].connector.connect.assert_not_called()

    def test_alpha_missing_indicator_or_row_never_writes_zero(self):
        for missing in ('indicator','row'):
            ns=self.alpha_ns();day='2026-12-15'
            data=[{day:{'SMA':'1.2'}},{day:{'EMA':'1.3'}},{day:{'EMA':'1.4'}},{day:{'RSI':'0'}},{day:{'Real Middle Band':'1.1','Real Upper Band':'1.5','Real Lower Band':'1.0'}}]
            if missing=='indicator':data[-1]={}
            else:del data[-1][day]['Real Upper Band']
            ns['fetch_indicator']=Mock(side_effect=data)
            with redirect_stdout(io.StringIO()),self.assertRaisesRegex(RuntimeError,'ALPHA_'):ns['process']('fixture')
            ns['mysql'].connector.connect.assert_not_called()

    def test_alpha_complete_provider_zero_and_precision_preserved(self):
        ns=self.alpha_ns();day='2026-12-15'
        ns['fetch_indicator']=Mock(side_effect=[{day:{'SMA':'1.234567890123'}},{day:{'EMA':'1.3'}},{day:{'EMA':'1.4'}},{day:{'RSI':'0'}},{day:{'Real Middle Band':'1.1','Real Upper Band':'1.5','Real Lower Band':'1.0'}}])
        with redirect_stdout(io.StringIO()):ns['process']('fixture')
        rows=ns['mysql'].connector.connect.return_value.cursor.return_value.executemany.call_args.args[1]
        self.assertEqual(rows[0],(date(2026,12,15),1.234567890123,1.3,1.4,0.0,1.1,1.5,1.0))
        ns['mysql'].connector.connect.return_value.commit.assert_called_once()

if __name__=='__main__':unittest.main()
