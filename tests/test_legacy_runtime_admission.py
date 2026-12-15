"""Actual legacy bodies and Framework coordination; no app imports or transport."""
import ast
import asyncio
import bisect
import concurrent.futures as cf
import copy
from collections import defaultdict
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import functools
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import numpy as np

ROOT = Path(__file__).resolve().parents[1]
MODELS = (28, 31, 33, 34)


def functions(source, names=None, *, namespace=None):
    tree = ast.parse(source)
    selected = []
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            if names is not None and node.name not in names:
                continue
            node.decorator_list = []
            selected.append(node)
    ns = dict(namespace or {})
    exec(compile(ast.Module(body=selected, type_ignores=[]), '<actual source>', 'exec',
                 flags=__import__('__future__').annotations.compiler_flag), ns)
    return ns


def framework():
    return functions((ROOT/'shared'/'brain_framework.py').read_text(encoding='utf-8-sig'),
                     {'_AsyncRWGate', '_RuntimeCoordinator', '_env_int', '_retry_service_admission'},
                     namespace=dict(asyncio=asyncio, _cf=cf, os=os, _time=time,
                                    asynccontextmanager=asynccontextmanager))


def legacy(model, *, limit=2):
    shared = framework()
    coord = shared['_RuntimeCoordinator'](model, model_limit=limit)
    ns = dict(shared, _RUNTIME=coord, _STATE_GATE=shared['_AsyncRWGate'](),
              time=time, asyncio=asyncio, os=os, datetime=datetime, timedelta=timedelta,
              _LAST_RATES_REFRESH={}, functools=functools,
              Query=lambda default=None, **kw: default)
    return functions((ROOT/str(model)/'server.py').read_text(encoding='utf-8-sig'),
                     {'_run_cpu', 'preload_all_data', '_refresh_rates_if_needed',
                      'compute_batch', '_compute_batch_cpu', 'lifespan'}, namespace=ns)


async def until(predicate):
    async def poll():
        while not predicate():
            await asyncio.sleep(.001)
    await asyncio.wait_for(poll(), 3)


def math_fixture(model, day, *, source=None):
    """Small synthetic history, including a future row which must remain unused."""
    source = source or (ROOT/str(model)/'server.py').read_text(encoding='utf-8-sig')
    ns = dict(np=np, bisect=bisect, defaultdict=defaultdict, datetime=datetime,
              timedelta=timedelta, os=os, re=re, asyncio=asyncio, functools=functools,
              Query=lambda default=None, **kw: default, log=lambda *a, **k: None)
    nodes = []
    for node in ast.parse(source).body:
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            names = [name.id for target in targets for name in ast.walk(target) if isinstance(name, ast.Name)]
            if names and all(re.fullmatch(r'[A-Z_][A-Z_0-9]*', name) for name in names):
                if not any(name in {'_RUNTIME', '_STATE_GATE', '_MODEL_LIMIT', '_MODEL_LIMIT_SOURCE'} for name in names):
                    nodes.append(node)
    exec(compile(ast.Module(body=nodes, type_ignores=[]), '<actual constants>', 'exec',
                 flags=__import__('__future__').annotations.compiler_flag), ns)
    ns = functions(source, namespace=ns)
    target = datetime(2025, 1, 20)
    unit = timedelta(days=1) if day else timedelta(hours=1)
    dates = [target + unit*i for i in range(-150, 3)]
    rates = {d: ((i % 5)-2)/100 for i, d in enumerate(dates)}
    ranges = {d: 1+(i % 3)/5 for i, d in enumerate(dates)}
    table = ns['get_rates_table_name'](1, day)
    ns['GLOBAL_RATES'] = {table: rates}
    ns['GLOBAL_CANDLE_RANGES'] = {table: ranges}
    ns['GLOBAL_AVG_RANGE'] = {table: 1.1}
    ns['GLOBAL_EXTREMUMS'] = {table: {'min': set(dates[::2]), 'max': set(dates[1::2])}}
    ns['GLOBAL_LAST_CANDLES'] = {table: [(d, i % 2 == 0) for i, d in enumerate(dates)]}
    history = [target-unit*100, target-unit*90, target]
    if model == 28:
        key = (1, 'UP', 'BEAT', 'UP')
        ns['GLOBAL_CTX_INDEX'] = {key: {'occurrence_count': 3}}
        ns['GLOBAL_HISTORY'] = {1: history}
        ns['GLOBAL_CALENDAR'] = {d: [{'EventId': 1, 'Importance': 2, 'event_date': d,
                                     'actual': 3., 'forecast': 2., 'previous': 1.}] for d in history}
        ns['_CAL_SORTED_DATES'] = history
        ns['_CAL_SORTED_DATA'] = [ns['GLOBAL_CALENDAR'][d] for d in history]
    elif model == 33:
        key = (1, 'USD', 'high', 'BEAT', 'UP', 'NONE')
        ns['GLOBAL_CAL_CTX_INDEX'] = {key: {'occurrence_count': 3}}
        ns['GLOBAL_CAL_CTX_HIST'] = {key: history}
        ns['GLOBAL_CAL_BY_DT'] = {target: [key]}
        ns['_CAL_SORTED_DATES'], ns['_CAL_SORTED_DATA'] = [target], [[key]]
    else:
        context = ('UP', 'ABOVE', 'UP') + (('HIGH', 'MID') if model == 34 else ())
        key = ('EURUSD',) + context
        ns['GLOBAL_CTX_INDEX'] = {key: {'occurrence_count': 3}}
        ns['GLOBAL_MKT_CTX_HIST'] = {key: history}
        ns['GLOBAL_MKT_CONTEXT'] = {('EURUSD', target): context}
        ns['GLOBAL_MKT_OBS_DTS'] = {target: {'EURUSD'}}
        ns['GLOBAL_MKT_BY_INSTR'] = {'EURUSD': [(d, 1+i/10000) for i,d in enumerate(dates)]}
        ns['_MKT_SORTED_DATES'] = [target]
        if model == 31:
            ns['_build_numpy_arrays']()
    return ns, target, unit


class LegacyRuntimeTests(unittest.IsolatedAsyncioTestCase):
    def test_launcher_one_process_is_independent_of_database_priority(self):
        class NoDatabase:
            def __getattribute__(self, name):
                raise AssertionError('launcher must not query service workers or model priority')
        for model in MODELS:
            source = (ROOT/str(model)/'server.py').read_text(encoding='utf-8-sig')
            tree = ast.parse(source)
            main = next(node for node in tree.body if isinstance(node, ast.If)
                        and ast.unparse(node.test) == "__name__ == '__main__'")
            code = compile(ast.Module(body=main.body, type_ignores=[]), '<actual launcher>', 'exec')
            for setting in (None, '0', '1'):
                with self.subTest(model=model, setting=setting):
                    calls = []
                    env = {} if setting is None else dict(WORKERS=setting, WEB_CONCURRENCY=setting)
                    ns = dict(os=os, engine_super=NoDatabase(), SERVICE_ID=model, PORT=8000+model,
                              priority=10, MODE='PROD', NODE_NAME='fixture',
                              log=lambda *a, **k: None,
                              send_error_trace=lambda *a, **k: self.fail('unexpected launcher error'),
                              uvicorn=SimpleNamespace(run=lambda *a, **k: calls.append((a, k))))
                    with patch.dict(os.environ, env, clear=True):
                        exec(code, ns)
                    self.assertEqual(len(calls), 1)
                    self.assertEqual(calls[0][1]['workers'], 1)
            for variable in ('WORKERS', 'WEB_CONCURRENCY'):
                with self.subTest(model=model, conflict=variable):
                    calls = []
                    ns = dict(os=os, uvicorn=SimpleNamespace(run=lambda *a, **k: calls.append(k)))
                    with patch.dict(os.environ, {variable: '10'}, clear=True):
                        with self.assertRaisesRegex(RuntimeError,
                                'LEGACY_SERVICE_SINGLE_PROCESS_REQUIRED: '+variable+'>1'):
                            exec(code, ns)
                    self.assertEqual(calls, [])

    async def test_batch_keeps_one_generation_and_one_slot_for_all_dates(self):
        for model in (31,34):
            with self.subTest(model=model):
                ns=legacy(model,limit=2)
                entered,release=threading.Event(),threading.Event()
                generation=[1]
                def cpu(pair,day,date,**kwargs):
                    if date=='first':
                        entered.set()
                        if not release.wait(5):
                            raise RuntimeError('fixture release missing')
                    return {'generation':generation[0]}
                async def refresh(table): pass
                async def reload_data(): generation[0]=2
                ns.update(_compute_cpu_only=cpu,_refresh_rates_if_needed=refresh,
                          _preload_all_data_unlocked=reload_data,
                          get_rates_table_name=lambda *a:'h',NODE_NAME='fixture',
                          log=lambda *a,**k:None)
                batch=asyncio.create_task(ns['compute_batch'](pair=1,day=0,dates=['first','second'],type=1,var=0))
                writer=None
                try:
                    await until(entered.is_set)
                    self.assertEqual(ns['_RUNTIME'].model_active,1)
                    writer=asyncio.create_task(ns['preload_all_data']())
                    await until(lambda:ns['_STATE_GATE'].snapshot()['waiting_writers']==1)
                    release.set()
                    self.assertEqual(await batch,{'first':{'generation':1},'second':{'generation':1}})
                    await writer
                    self.assertEqual(await ns['compute_batch'](pair=1,day=0,dates=['third'],type=1,var=0),{'third':{'generation':2}})
                finally:
                    release.set()
                    await asyncio.gather(batch,*([writer] if writer else []),return_exceptions=True)
                    ns['_RUNTIME'].shutdown()

    def test_real_modules_import_with_shared_capacity_api_and_no_transport(self):
        # A feature branch may test the integrator's prepared shared API without
        # copying or editing the other owner's files. CI uses this tree normally.
        shared = Path(os.getenv('BRAIN_TEST_SHARED_DIR', str(ROOT/'shared'))).resolve()
        script = r'''
import importlib.util, json, os, sys, types
from pathlib import Path
root, shared = map(Path, sys.argv[1:])
def load(name, path):
    spec=importlib.util.spec_from_file_location(name,path)
    module=importlib.util.module_from_spec(spec);sys.modules[name]=module
    spec.loader.exec_module(module);return module
def forbidden(*args, **kwargs):
    raise AssertionError('test forbids all production transport and service startup')
requests=types.ModuleType('requests')
requests.get=requests.post=requests.request=forbidden
sys.modules['requests']=requests
uvicorn=types.ModuleType('uvicorn');uvicorn.run=forbidden
sys.modules['uvicorn']=uvicorn
# Cache helper imports this annotation only; connection machinery is forbidden.
sql_async=types.ModuleType('sqlalchemy.ext.asyncio')
sql_async.AsyncEngine=type('AsyncEngine',(),{})
sys.modules['sqlalchemy.ext.asyncio']=sql_async
sys.path.insert(0,str(shared))
common=load('common',shared/'common.py')
assert callable(common.write_service_capacity) and callable(common.remove_service_capacity)
class Engine:
    connect=begin=forbidden
common.build_engines=lambda:(Engine(),Engine(),Engine())
common.log=common.send_error_trace=lambda *a,**kw:None
load('brain_framework',shared/'brain_framework.py')
result=[]
for model in (28,31,33,34):
    module=load('legacy_fixture_'+str(model),root/str(model)/'server.py')
    assert module._RUNTIME.model_limit==2
    assert len(module.app.routes)>3
    result.append(dict(model=model,limit=module._RUNTIME.model_limit,port=module.PORT))
    module._RUNTIME.shutdown()
print(json.dumps(result))
'''
        with tempfile.TemporaryDirectory() as isolated:
            env = dict(os.environ, HOME=isolated, USERPROFILE=isolated,
                       NUMBA_CACHE_DIR=isolated, NUMBA_DISABLE_JIT='1',
                       MODEL_COMPUTE_CONCURRENCY='2', PYTHONDONTWRITEBYTECODE='1')
            run = subprocess.run([sys.executable, '-B', '-c', script, str(ROOT), str(shared)],
                                 env=env, text=True, capture_output=True, timeout=30)
        self.assertEqual(run.returncode, 0, run.stderr[-2500:])
        self.assertEqual([x['model'] for x in json.loads(run.stdout)], list(MODELS))

    async def test_actual_math_reads_stay_on_one_reload_generation(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns, target, unit = math_fixture(model, 0)
                wiring = legacy(model)
                for name in ('_RUNTIME', '_STATE_GATE', '_retry_service_admission'):
                    ns[name] = wiring[name]
                ns.update(time=time)
                fn = ns['_compute_cpu_only' if model==34 else '_calculate_pure_memory_cpu']
                requests = [(1, 0, (target+unit*i).strftime('%Y-%m-%d %H:%M:%S'), 1, 2) for i in (0,1)]
                expected = [fn(*args) for args in requests]
                self.assertTrue(any(expected))
                entered, release = threading.Event(), threading.Event()
                counter = [0]
                lock = threading.Lock()
                original_factor = ns['get_modification_factor']
                def stop_before_read(pair):
                    with lock:
                        counter[0] += 1
                        if counter[0] == 2:
                            entered.set()
                    if not release.wait(5):
                        raise RuntimeError('fixture release missing')
                    return original_factor(pair)
                ns['get_modification_factor'] = stop_before_read
                async def reload_data():
                    for rates in ns['GLOBAL_RATES'].values():
                        for date in rates:
                            rates[date] *= 3
                ns['_preload_all_data_unlocked'] = reload_data
                tasks = [asyncio.create_task(ns['_run_cpu'](fn, *args)) for args in requests]
                writer = None
                try:
                    await until(entered.is_set)
                    writer = asyncio.create_task(ns['preload_all_data']())
                    await until(lambda: ns['_STATE_GATE'].snapshot()['waiting_writers']==1)
                    release.set()
                    self.assertEqual(await asyncio.gather(*tasks), expected)
                    await writer
                    ns['get_modification_factor'] = original_factor
                    self.assertNotEqual([fn(*args) for args in requests], expected)
                finally:
                    release.set()
                    await asyncio.gather(*tasks, *([writer] if writer else []), return_exceptions=True)
                    ns['_RUNTIME'].shutdown()

    async def test_lifespan_publishes_actual_pool_limit_and_removes_owned_metadata(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns = legacy(model, limit=3)
                events = []
                async def preload():
                    events.append('preloaded')
                async def background():
                    try:
                        await asyncio.Event().wait()
                    finally:
                        events.append('background_stopped')
                class Engine:
                    async def dispose(self):
                        events.append('disposed')
                def publish(service_id, port, model_limit, **kwargs):
                    events.append(('published', service_id, port, model_limit, kwargs))
                    return 'owned-fixture-path'
                async def stop_capacity(task, service_id):
                    events.append(('removed', task))
                ns.update(stop_service_capacity=stop_capacity, preload_all_data=preload, background_reload_data=background,
                          schedule_service_capacity=publish,
                          remove_service_capacity=lambda p: events.append(('removed', p)),
                          SERVICE_ID=model, PORT=8000+model, NODE_NAME='fixture',
                          log=lambda *a, **k: None,
                          engine_vlad=Engine(), engine_brain=Engine(), engine_super=Engine())
                try:
                    async with asynccontextmanager(ns['lifespan'])(None):
                        await asyncio.sleep(0)
                        self.assertEqual(events[:2], ['preloaded', ('published', model, 8000+model, 3,
                                          {'model_queue_limit': ns['_RUNTIME'].model_queue_limit,
                                           'framework_version': 'legacy+shared-coordinator'})])
                    self.assertLess(events.index(('removed', 'owned-fixture-path')), events.index('background_stopped'))
                    self.assertEqual(events.count('disposed'), 3)
                finally:
                    ns['_RUNTIME'].shutdown()

    async def test_saved_prechange_math_fixtures(self):
        fixtures = json.loads((ROOT/'tests'/'fixtures'/'legacy_runtime_math_7c42263.json').read_text())
        for case in fixtures['cases']:
            model, day = case['model'], case['day']
            with self.subTest(model=model, day=day, offset=case['offset'], type=case['type'], var=case['var'], entry=case['entry']):
                ns, target, unit = math_fixture(model, day)
                fn = ns['_compute_cpu_only' if case['entry']=='optimized' else '_calculate_pure_memory_cpu']
                result = fn(1, day, (target+unit*case['offset']).strftime('%Y-%m-%d %H:%M:%S'), case['type'], case['var'])
                self.assertEqual(result, case['payload'])

    async def test_different_requests_overlap_but_reload_waits(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns = legacy(model)
                release = threading.Event()
                entered = [threading.Event(), threading.Event()]
                data = [1, 2]
                seen = []
                async def reload_data():
                    data[:] = [7, 8]
                ns['_preload_all_data_unlocked'] = reload_data
                def cpu(index):
                    before = tuple(data)
                    entered[index].set()
                    if not release.wait(5):
                        raise RuntimeError('fixture release missing')
                    seen.append((before, tuple(data)))
                    return before[index]
                calls = [asyncio.create_task(ns['_run_cpu'](cpu, i)) for i in range(2)]
                writer = None
                try:
                    await until(lambda: all(e.is_set() for e in entered))
                    self.assertEqual(ns['_RUNTIME'].model_active, 2)
                    # The event loop remains able to admit the writer while CPU is busy.
                    writer = asyncio.create_task(ns['preload_all_data']())
                    await until(lambda: ns['_STATE_GATE'].snapshot()['waiting_writers'] == 1)
                    self.assertEqual(data, [1, 2])
                    release.set()
                    self.assertEqual(await asyncio.gather(*calls), [1, 2])
                    await writer
                    self.assertEqual(seen, [((1, 2), (1, 2))] * 2)
                    self.assertEqual(data, [7, 8])
                    self.assertFalse(any(ns['_STATE_GATE'].snapshot().values()))
                finally:
                    release.set()
                    await asyncio.gather(*calls, *([writer] if writer else []), return_exceptions=True)
                    ns['_RUNTIME'].shutdown()

    async def test_cancellation_keeps_snapshot_and_capacity_until_thread_finishes(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns = legacy(model, limit=1)
                entered, release = threading.Event(), threading.Event()
                changed = []
                def cpu():
                    entered.set()
                    if not release.wait(5):
                        raise RuntimeError('fixture release missing')
                    return 1
                async def reload_data():
                    changed.append(True)
                ns['_preload_all_data_unlocked'] = reload_data
                call = asyncio.create_task(ns['_run_cpu'](cpu))
                writer = None
                try:
                    await until(entered.is_set)
                    call.cancel()
                    await asyncio.sleep(0)
                    call.cancel()
                    writer = asyncio.create_task(ns['preload_all_data']())
                    await until(lambda: ns['_STATE_GATE'].snapshot()['waiting_writers'] == 1)
                    self.assertEqual(ns['_RUNTIME'].model_active, 1)
                    self.assertEqual(changed, [])
                    release.set()
                    result = await asyncio.gather(call, return_exceptions=True)
                    self.assertIsInstance(result[0], asyncio.CancelledError)
                    await writer
                    self.assertEqual(changed, [True])
                    self.assertEqual(ns['_RUNTIME'].model_active, 0)
                finally:
                    release.set()
                    await asyncio.gather(call, *([writer] if writer else []), return_exceptions=True)
                    ns['_RUNTIME'].shutdown()

    async def test_queued_admission_does_not_pin_old_generation(self):
        with patch.dict(os.environ, {'MODEL_COMPUTE_QUEUE': '0'}):
            for model in MODELS:
                with self.subTest(model=model):
                    ns = legacy(model, limit=1)
                    entered, release = threading.Event(), threading.Event()
                    data = [1]
                    def first():
                        entered.set()
                        if not release.wait(5):
                            raise RuntimeError('fixture release missing')
                        return data[0]
                    async def reload_data():
                        data[0] = 2
                    ns['_preload_all_data_unlocked'] = reload_data
                    a = asyncio.create_task(ns['_run_cpu'](first))
                    tasks = [a]
                    try:
                        await until(entered.is_set)
                        b = asyncio.create_task(ns['_run_cpu'](lambda: data[0]))
                        tasks.append(b)
                        await until(lambda: ns['_RUNTIME'].model_rejected > 0)
                        writer = asyncio.create_task(ns['preload_all_data']())
                        tasks.append(writer)
                        await until(lambda: ns['_STATE_GATE'].snapshot()['waiting_writers'] == 1)
                        self.assertEqual(ns['_STATE_GATE'].snapshot()['readers'], 1)
                        release.set()
                        self.assertEqual(await a, 1)
                        await writer
                        self.assertEqual(await b, 2)
                    finally:
                        release.set()
                        await asyncio.gather(*tasks, return_exceptions=True)
                        ns['_RUNTIME'].shutdown()

    async def test_fresh_refresh_does_not_queue_writer(self):
        for model in MODELS:
            with self.subTest(model=model):
                ns = legacy(model)
                ns['_LAST_RATES_REFRESH']['h'] = datetime.now()
                async def unexpected(table):
                    self.fail('fresh refresh performed SQL')
                ns['_refresh_rates_unlocked'] = unexpected
                token = await ns['_STATE_GATE'].acquire_read()
                try:
                    await asyncio.wait_for(ns['_refresh_rates_if_needed']('h'), .5)
                    self.assertEqual(ns['_STATE_GATE'].snapshot()['waiting_writers'], 0)
                finally:
                    await ns['_STATE_GATE'].release_read(token)
                    ns['_RUNTIME'].shutdown()

    async def test_batch_larger_than_capacity_keeps_all_results(self):
        for model in (31, 34):
            with self.subTest(model=model):
                ns = legacy(model, limit=2)
                ns.update(get_rates_table_name=lambda *a: 'h', log=lambda *a, **k: None,
                          NODE_NAME='fixture', _compute_cpu_only=lambda p,d,date,**kw: {'fixture': date})
                async def refresh(table):
                    pass
                ns['_refresh_rates_if_needed'] = refresh
                dates = [str(n) for n in range(9)]
                try:
                    result = await asyncio.wait_for(ns['compute_batch'](pair=1, day=0, dates=dates, type=1, var=0), 6)
                    self.assertEqual(result, {d: {'fixture': d} for d in dates})
                    self.assertEqual(ns['_RUNTIME'].model_active, 0)
                finally:
                    ns['_RUNTIME'].shutdown()


if __name__ == '__main__':
    unittest.main()
