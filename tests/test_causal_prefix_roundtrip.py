"""Exercise the real Framework /values, fill-worker and Init key closures offline."""
import asyncio
import ast
import datetime as dt
import json
import pathlib
import sys
import tempfile
import types
import unittest
from contextlib import asynccontextmanager
from unittest.mock import patch

# Linux-only service locking is not reached by this unit; keep the test runnable
# on Windows while replacing that import boundary, never production code.
if sys.platform=='win32':
    sys.modules.setdefault("fcntl", types.SimpleNamespace(flock=lambda *a, **k: None,
        LOCK_EX=1, LOCK_NB=2, LOCK_UN=8))
sys.modules.setdefault("dotenv", types.SimpleNamespace(load_dotenv=lambda *a, **k: None))
sys.modules.setdefault("requests", types.SimpleNamespace(post=lambda *a, **k: None))

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "shared"))
import brain_framework as bf
import cache_helper as ch
import service_init as si
from brain_framework import SnapshotDatasetPoller
from brain_eml.init_batch import capture, still_current


class Result:
    def __init__(self, rows=(), scalar=None): self.rows, self.scalar = list(rows), scalar
    def fetchall(self): return self.rows
    def fetchone(self): return self.rows[0] if self.rows else None
    def scalar_one(self): return self.scalar
    def mappings(self): return self
    def all(self): return self.rows


class FakeEngine:
    """Minimal async SQL boundary: count query and the real cache SELECT/INSERT."""
    def __init__(self, store):
        self.store = store
        self.source_count = 2
        self.url = types.SimpleNamespace(host="mock-db.invalid", port=3306)
        self.sync_engine = types.SimpleNamespace(pool=types.SimpleNamespace())
    async def execute(self, query, params=None):
        sql, params = str(query), params or {}
        if "SELECT COUNT(*) FROM (" in sql: return Result(scalar=self.source_count)
        if "SELECT result_json FROM" in sql:
            row=next((r for r in self.store if (r["url"],r["pair"],r["day"],r["dv"],r["ph"]) ==
                (params.get("url"),params.get("pair"),params.get("day"),params.get("dv"),params.get("ph"))),None)
            return Result([(row["rj"],)] if row else [])
        if sql.lstrip().startswith("SELECT params_hash, date_val, params_json"):
            rows = [r for r in self.store if r["url"] == params.get("url")
                and r["pair"] == params.get("pair") and r["day"] == params.get("day")
                and (params.get("df") is None or r["dv"] >= params["df"])
                and (params.get("dt") is None or r["dv"] <= params["dt"])]
            return Result((r["ph"], r["dv"], r["pj"]) for r in rows)
        if sql.lstrip().startswith("INSERT IGNORE INTO"):
            for p in params:
                if not any((r["url"],r["pair"],r["day"],r["dv"],r["ph"]) ==
                    (p["url"],p["pair"],p["day"],p["dv"],p["ph"]) for r in self.store):
                    self.store.append(dict(url=p["url"],pair=p["pair"],day=p["day"],
                        dv=p["dv"],ph=p["ph"],pj=p["pj"],rj=p["rj"]))
            return Result()
        return Result()
    @asynccontextmanager
    async def connect(self): yield self
    @asynccontextmanager
    async def begin(self): yield self


class CausalPrefixRoundTrip(unittest.TestCase):
    def test_fill_values_and_init_read_share_date_prefix_keys(self):
        asyncio.run(self._exercise())

    def test_real_102_readiness_and_manifest_keep_complete_historical_prefix(self):
        asyncio.run(self._exercise(test_plan=True))

    async def _exercise(self, test_plan=False):
        cache_rows=[]; engine=FakeEngine(cache_rows); captured={}
        with tempfile.TemporaryDirectory() as td:
            service_dir=pathlib.Path(td); model_path=service_dir/"model.py"
            model_path.write_text("# isolated fixture\n",encoding="utf-8")
            (service_dir/"config.toml").write_text('''
[service]
id=9102
port=9102
name="test"
[dataset]
table="events"
dynamic_sync=true
filter_by_date=true
date_field="date"
[cache]
date_from="2026-11-01"
fresh_lag_days=14
types_range=[0]
var_range=[0]
param_range=["P0"]
''',encoding="utf-8")
            model=types.ModuleType("roundtrip_model"); model.__file__=str(model_path)
            model.SERVICE_ID=9102; model.PORT=9102; model.NODE_NAME="isolated-test"
            model.FRAMEWORK_OPTIONS={"dataset":{"snapshot_identity":"causal_prefix",
                "snapshot_asof":"request_date","snapshot_availability":"full_date_assumed",
                "date_field":"date"}}
            model.MODEL_CACHE_VERSION="roundtrip-v1"
            model.model=lambda **kw: {"n": float(len(kw["dataset"]))}
            readiness_views=[]
            if test_plan:
                # Execute the actual unchanged source-specific hook, without
                # importing the solver or changing its durable code identity.
                tree=ast.parse((ROOT/"102"/"model.py").read_text(encoding="utf-8"))
                hook=next(n for n in tree.body if isinstance(n,ast.FunctionDef)
                          and n.name=="MODEL_INIT_READINESS")
                scope={"np":bf.np}
                exec(compile(ast.Module(body=[hook],type_ignores=[]),"actual102-readiness","exec"),scope)
                rate_hook=next(n for n in tree.body if isinstance(n,ast.FunctionDef)
                               and n.name=="_rate_arrays")
                exec(compile(ast.Module(body=[rate_hook],type_ignores=[]),"actual102-rate-arrays","exec"),scope)
                def readiness(state,init_config=None):
                    readiness_views.append(state)
                    return scope["MODEL_INIT_READINESS"](state,init_config)
                model.MODEL_INIT_READINESS=readiness
            sys.modules[model.__name__]=model

            def capture_install(app,sid,plan,compute,cache_read,prepare_cache=None):
                captured.update(plan=plan,compute=compute,cache_read=cache_read,prepare=prepare_cache)
            original_install_framework=si.install_framework
            def capture_framework(app,state,module,values,*args,**kwargs):
                captured.update(state=state,values=values,start_fill=kwargs.get("start_fill") or args[-1])
                return original_install_framework(app,state,module,values,*args,**kwargs)
            with patch.object(si,"install",capture_install), \
                 patch.object(si,"install_framework",capture_framework), \
                 patch.object(bf,"build_engines",lambda:(engine,engine,engine)), \
                 patch.object(bf,"build_cache_engine",lambda:engine), \
                 patch("socket.socket",MockSocket):
                app=bf.build_app(model)
            s=captured["state"];s.engine_vlad=s.engine_brain=s.engine_super=s.engine_cache=engine
            s.cache_writer=True;s.compute_worker=True;s.reverse_store=None;s._cache_table="cache_test"
            s.service_url="http://localhost:9102";s.last_reload=dt.datetime.now()
            s.dynamic_status={};s.dynamic_cache_stale=False;s.weight_codes=[];s.ctx_index={};s.url_map={};s._label_cache={}
            dates=[dt.datetime(2026,11,1),dt.datetime(2026,11,2)]
            events=[{"id":1,"event_id":1,"date":dates[0],"value":"old"},{"id":2,"event_id":2,"date":dates[1],"value":"same"}]
            s.dataset=events; bf._build_dataset_index(s)
            poller=SnapshotDatasetPoller(engine,"SELECT * FROM events",table="events",date_alias="date")
            poller.contract.primary_key="id";poller._rows={r["id"]:r for r in events}
            poller._groups=SnapshotDatasetPoller._groups_for(events);s.dynamic_poller=poller
            table="brain_rates_eur_usd"; candles=[{"date":d,"open":1.0,"close":1.0,"max":1.1,"min":.9} for d in dates]
            s.global_rates={table:candles};s.global_rates_dates={table:dates};s.last_rates_refresh={table:dt.datetime.now()}
            s.np_rates={};s.rates={};s.candle_ranges={};s.last_candles={};s.extremums={};s.avg_range={}
            s.fill_status={};s.fill_cancel=asyncio.Event();s.last_simple_rate_dt=None

            def commit_rows(rows):
                stats={"applied":1,"inserted":0,"updated":0,"deleted":0}
                poller._pending=({r["id"]:r for r in rows},SnapshotDatasetPoller._groups_for(rows),{},stats)
                poller.commit();s.dataset=list(rows);bf._build_dataset_index(s)
                engine.source_count=len(rows)
            async def no_refresh(*a,**k): return None
            async def values_cached(**kw):
                ph=ch.cache_hash(kw["extra_params"]); dv=dt.datetime.fromisoformat(kw["date"])
                row=next((r for r in cache_rows if (r["url"],r["pair"],r["day"],r["dv"],r["ph"])==
                    (kw["service_url"],kw["pair"],kw["day"],dv,ph)),None)
                if row: return {"status":"ok","payLoad":ch._rj_decode(row["rj"])}
                result=await kw["compute_fn"](); payload=result.get("payLoad",{})
                cache_rows.append(dict(url=kw["service_url"],pair=kw["pair"],day=kw["day"],dv=dv,
                    ph=ph,pj=json.dumps(kw["extra_params"]),rj=ch._rj_encode(payload)))
                return result
            async def cache_get(_engine,url,pair,day,date,ph,_table):
                row=next((r for r in cache_rows if (r["url"],r["pair"],r["day"],r["dv"],r["ph"])==
                    (url,pair,day,date,ph)),None)
                return ch._rj_decode(row["rj"]) if row else None
            with patch.object(bf,"_refresh_rates",no_refresh),patch.object(bf,"_refresh_simple_rates",no_refresh), \
                 patch.object(bf,"cached_values",values_cached),patch.object(ch,"_cache_get",cache_get), \
                 patch.object(bf,"log",lambda *a,**k:None),patch("socket.socket",MockSocket):
                cfg={"config_sha":"fixed","date_from":"2026-11-02 00:00:00",
                     "date_to":"2026-11-02 23:59:59","pairs":[1],"days":[0]}
                if test_plan:
                    initial_plan=await captured["plan"](cfg)
                    self.assertEqual(initial_plan["identity"]["extra"]["source_rows"],2)
                    self.assertEqual(len(initial_plan["tasks"]),1)
                    view=readiness_views[-1]
                    self.assertIsNot(view,s)
                    self.assertEqual(len(view.dataset),2) # includes pre-date_from history
                    with self.assertRaises(TypeError): view.dataset[0]["value"]="mutated"
                    self.assertEqual(events[0]["value"],"old")
                    model.USE_EML_VALUES=True
                    model.SETTINGS={"backend":"sparse_numba","training_bars":0,
                                    "state_cache_directory":"isolated-unused"}
                    model._rate_arrays=scope["_rate_arrays"]
                    s.np_rates[table]={"dates_ns":[int(d.timestamp()) for d in dates],
                                       "open":[1.,1.],"close":[1.,1.]}
                    snapshot=capture(model,s,initial_plan["tasks"],lambda *_:table)
                    self.assertTrue(still_current(snapshot,s))
                    self.assertFalse(snapshot.rates[(1,0)][0].flags.writeable)
                started=await captured["start_fill"]('1','0',dates[0].strftime("%Y-%m-%d %H:%M:%S"),
                    dates[-1].strftime("%Y-%m-%d %H:%M:%S"),8)
                self.assertEqual(started['status'],'ok')
                await s.fill_task
                self.assertEqual(s.fill_status['errors'],0)
                task={"type":0,"var":0,"param":"P0","pair":1,"day":0,
                    "date":dates[1].strftime("%Y-%m-%d %H:%M:%S")}
                init_hit=await captured["cache_read"](task)
                before=len(cache_rows)
                await captured["values"](**task)
                self.assertEqual(len(cache_rows),before)  # /values hit writer row
                self.assertEqual(init_hit,ch._rj_decode(next(r["rj"] for r in cache_rows if r["dv"]==dates[1])))

                commit_rows(events+[{"id":3,"event_id":3,"date":dt.datetime(2026,11,3),"value":"future"}])
                if test_plan:
                    future_plan=await captured["plan"](cfg)
                    self.assertEqual(initial_plan["identity"],future_plan["identity"])
                    self.assertEqual(future_plan["summary"]["source_rows"],3)
                    self.assertEqual(len(s.dataset),3)
                    self.assertTrue(still_current(snapshot,s))
                    engine.source_count=4
                    with self.assertRaisesRegex(Exception,"Dataset completeness mismatch"):
                        await captured["plan"](cfg)
                    engine.source_count=3
                self.assertIsNotNone(await captured["cache_read"](task))  # future append preserves prefix
                before=len(cache_rows);await captured["values"](**task);self.assertEqual(len(cache_rows),before)

                commit_rows([dict(events[0],value="edited"),events[1],{"id":3,"event_id":3,"date":dt.datetime(2026,11,3),"value":"future"}])
                if test_plan:
                    past_plan=await captured["plan"](cfg)
                    self.assertNotEqual(initial_plan["identity"],past_plan["identity"])
                    self.assertFalse(still_current(snapshot,s))
                    s.ctx_index={("new-aux",):1}
                    aux_plan=await captured["plan"](cfg)
                    self.assertNotEqual(past_plan["identity"],aux_plan["identity"])
                self.assertIsNone(await captured["cache_read"](task))
                before=len(cache_rows);await captured["values"](**task);self.assertEqual(len(cache_rows),before+1)


class MockSocket:
    def __init__(self,*a,**k): pass
    def __enter__(self): return self
    def __exit__(self,*a): pass
    def connect(self,*a): pass
    def getsockname(self): return ("127.0.0.1",40000)


if __name__ == "__main__": unittest.main(verbosity=2)
