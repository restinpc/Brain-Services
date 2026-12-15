"""Model89 pure enrichment offload: exact SQL payloads and real pipeline ownership."""
import ast
import asyncio
from contextlib import asynccontextmanager
from datetime import datetime,timedelta
import hashlib
import importlib.util
import math
from pathlib import Path
import struct
import sys
import threading
import time
from types import SimpleNamespace
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
import request_runtime

spec=importlib.util.spec_from_file_location('model89_patterns_for_test',ROOT/'89/patterns.py')
patterns=importlib.util.module_from_spec(spec);sys.modules[spec.name]=patterns;spec.loader.exec_module(patterns)


def corpus(count=220):
    start=datetime(2026,1,1)
    return [(start+timedelta(hours=i),100+math.sin(i/9)*3+i*.001,
             100+math.cos(i/11)*2+i*.001,104+math.sin(i/9)*3+i*.001,
             96+math.cos(i/11)*2+i*.001)for i in range(count)]


def binary(value):
    if isinstance(value,float):return ('float64',struct.pack('!d',value).hex())
    if isinstance(value,datetime):return ('datetime',value.isoformat())
    if isinstance(value,dict):return [(k,binary(v))for k,v in value.items()]
    if isinstance(value,(list,tuple)):return [binary(v)for v in value]
    return value


class Engine:
    def __init__(self):self.thread=threading.get_ident();self.payloads=[];self.events=[];self.fail_commit=False
    def assert_loop(self):
        if threading.get_ident()!=self.thread:raise AssertionError('SQL crossed thread boundary')
    @asynccontextmanager
    async def begin(self):
        self.assert_loop();self.events.append('begin')
        yield self
        if self.fail_commit:raise RuntimeError('COMMIT outcome unknown')
        self.events.append('commit')
    @asynccontextmanager
    async def connect(self):
        self.assert_loop();yield self
    async def execute(self,statement,params=None):
        self.assert_loop();await asyncio.sleep(0)
        if 'GET_LOCK' in statement:self.events.append('acquire')
        elif 'RELEASE_LOCK' in statement:self.events.append('release')
        else:self.payloads.append((statement,params))
        return SimpleNamespace(scalar_one_or_none=lambda:1)
    async def commit(self):self.assert_loop()
    async def invalidate(self):raise AssertionError('Unexpected connection invalidation')


def model(candidate=True,rows=None,scan=None):
    path=ROOT/'89/model.py'if candidate else ROOT/'tests/fixtures/model89/model-f52a445.py'
    source=path.read_text(encoding='utf-8-sig') # Missing baseline is a failure, never SKIP.
    tree=ast.parse(source)
    names={'_as_datetime','_detect_source_rows','enrich_dataset'}
    nodes=[n for n in tree.body if getattr(n,'name',None)in names]
    sources={'table_'+str(i):'source_'+str(i)for i in range(6)}
    ns=dict(datetime=datetime,RATES_SOURCES=sources,FIGURE_CATALOG=patterns.FIGURE_CATALOG,
            scan_ohlc=scan or patterns.scan_ohlc,run_worker=request_runtime.run_worker,
            get_service_config=lambda:{'dataset':{'enriched_table':'isolated_model89'}},
            _SELECTED_CACHE={'keep':'old'},_RESULT_CACHE={'keep':'old'})
    async def load(brain,vlad,table):
        brain.assert_loop();vlad.assert_loop();await asyncio.sleep(0)
        return list(rows if rows is not None else corpus())
    ns['_load_ohlc']=load
    # Keep actual SQL text/string semantics without constructing a real engine.
    import types
    from unittest.mock import patch
    fake=types.ModuleType('sqlalchemy');fake.text=lambda s:s
    ns['_sql_patch']=patch.dict(sys.modules,{'sqlalchemy':fake})
    exec(compile(ast.Module(body=nodes,type_ignores=[]),str(path),'exec'),ns)
    return ns


def rebuild(ns,engine):
    tree=ast.parse((ROOT/'shared/brain_framework.py').read_text(encoding='utf-8-sig'))
    serial=next(n for n in tree.body if getattr(n,'name',None)=='_run_serialized_dataset_pipeline')
    method=next(n for n in ast.walk(tree)if getattr(n,'name',None)=='_do_rebuild')
    scope=dict(asyncio=asyncio,hashlib=hashlib,text=lambda x:x,
               _rebuild_lock=asyncio.Lock(),_snapshot_check_lock=asyncio.Lock(),
               s=SimpleNamespace(ENRICHED_TABLE='isolated_model89',compute_worker=True,engine_vlad=engine),
               _do_rebuild_locked=lambda:ns['enrich_dataset'](engine,engine))
    exec(compile(ast.Module(body=[serial,method],type_ignores=[]),'actual rebuild and session lock','exec'),scope)
    return scope['_do_rebuild']


class Model89Enrichment(unittest.IsolatedAsyncioTestCase):
    async def test_exact_baseline_payload_order_statistics_and_float64_bits(self):
        outcomes=[]
        for candidate in (False,True):
            ns=model(candidate);e=Engine()
            with ns['_sql_patch']:result=await ns['enrich_dataset'](e,e)
            outcomes.append(binary((result,e.payloads)))
        self.assertEqual(*outcomes)

    async def test_empty_history_retains_exact_existing_contract(self):
        outcomes=[]
        for candidate in (False,True):
            ns=model(candidate,rows=[]);e=Engine()
            with ns['_sql_patch']:outcomes.append(binary((await ns['enrich_dataset'](e,e),e.payloads)))
        self.assertEqual(*outcomes)

    async def test_cpu_runs_off_loop_sql_remains_on_loop(self):
        threads=[];loop_thread=threading.get_ident()
        def scan(*args):threads.append(threading.get_ident());return patterns.scan_ohlc(*args)
        ns=model(scan=scan);e=Engine()
        with ns['_sql_patch']:await rebuild(ns,e)()
        self.assertEqual(len(threads),6);self.assertTrue(all(t!=loop_thread for t in threads))
        self.assertEqual(e.events.count('acquire'),1);self.assertEqual(e.events.count('release'),1)

    async def test_cancel_during_native_work_retains_session_lock_until_exit(self):
        entered=threading.Event();release=threading.Event();finished=threading.Event()
        def scan(*args):
            entered.set()
            try:
                if not release.wait(3):raise AssertionError('worker did not drain')
                return []
            finally:finished.set()
        ns=model(scan=scan);e=Engine();fn=rebuild(ns,e)
        with ns['_sql_patch']:
            task=asyncio.create_task(fn())
            try:
                for _ in range(200):
                    if entered.is_set():break
                    await asyncio.sleep(.005)
                self.assertTrue(entered.is_set());task.cancel();await asyncio.sleep(.02);task.cancel();await asyncio.sleep(.02)
                self.assertFalse(task.done());self.assertNotIn('release',e.events);self.assertEqual(e.payloads,[])
            finally:
                release.set();await asyncio.gather(task,return_exceptions=True)
        self.assertTrue(task.cancelled());self.assertTrue(finished.is_set())
        self.assertEqual(e.events,['acquire','release']);self.assertEqual(ns['_RESULT_CACHE'],{'keep':'old'})

    async def test_detector_failure_does_not_publish_or_clear_good_state(self):
        def fail(*args):raise ValueError('detector failure')
        ns=model(scan=fail);e=Engine()
        with ns['_sql_patch']:
            with self.assertRaisesRegex(ValueError,'detector failure'):await rebuild(ns,e)()
        self.assertEqual(e.payloads,[]);self.assertEqual(e.events,['acquire','release'])
        self.assertEqual(ns['_SELECTED_CACHE'],{'keep':'old'});self.assertEqual(ns['_RESULT_CACHE'],{'keep':'old'})

    async def test_nine_rebuilds_remain_serialized(self):
        active=0;maximum=0;guard=threading.Lock()
        def scan(*args):
            nonlocal active,maximum
            with guard:active+=1;maximum=max(maximum,active)
            try:time.sleep(.002);return []
            finally:
                with guard:active-=1
        ns=model(scan=scan);e=Engine();fn=rebuild(ns,e)
        with ns['_sql_patch']:await asyncio.gather(*(fn()for _ in range(9)))
        self.assertEqual(maximum,1);self.assertEqual(e.events.count('acquire'),9);self.assertEqual(e.events.count('release'),9)
        self.assertEqual(e.events.count('commit'),9)

    async def test_commit_failure_is_propagated_without_local_retry(self):
        ns=model(rows=[]);e=Engine();e.fail_commit=True
        with ns['_sql_patch']:
            with self.assertRaisesRegex(RuntimeError,'COMMIT outcome unknown'):await rebuild(ns,e)()
        self.assertEqual(e.events.count('begin'),1);self.assertEqual(e.events.count('release'),1)
        self.assertEqual(ns['_RESULT_CACHE'],{'keep':'old'})

    async def test_nine_http_clients_remain_responsive_during_real_detection(self):
        # IsolatedAsyncioTestCase forces debug=True. Measure the unchanged 1s
        # production latency contract without debug traceback/logging overhead;
        # all other ownership/cancellation tests retain the default debug mode.
        loop=asyncio.get_running_loop();original_debug=loop.get_debug();loop.set_debug(False)
        entered=threading.Event()
        def scan(*args):entered.set();return patterns.scan_ohlc(*args)
        ns=model(rows=corpus(1300),scan=scan);e=Engine()
        handlers=set();server_writers=set();client_writers=set();clients=[]
        async def handler(reader,writer):
            owner=asyncio.current_task();handlers.add(owner);server_writers.add(writer)
            try:
                await reader.readuntil(b'\r\n\r\n');writer.write(b'HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK')
                await writer.drain()
            finally:
                writer.close();await writer.wait_closed();handlers.discard(owner)
        server=await asyncio.start_server(handler,'127.0.0.1',0);port=server.sockets[0].getsockname()[1]
        async def request():
            writer=None;start=time.perf_counter()
            try:
                reader,writer=await asyncio.open_connection('127.0.0.1',port);client_writers.add(writer)
                writer.write(b'GET / HTTP/1.1\r\nHost: localhost\r\n\r\n');await writer.drain()
                data=await reader.read();self.assertIn(b'200 OK',data)
                return time.perf_counter()-start
            finally:
                if writer is not None:writer.close();await writer.wait_closed()
        with ns['_sql_patch']:
            task=asyncio.create_task(rebuild(ns,e)())
            try:
                for _ in range(200):
                    if entered.is_set():break
                    await asyncio.sleep(.005)
                self.assertTrue(entered.is_set());self.assertFalse(task.done())
                clients=[asyncio.create_task(request())for _ in range(9)]
                latencies=await asyncio.wait_for(asyncio.gather(*clients),1)
                self.assertLess(max(latencies),1)
                print({'model89_http_clients':9,'max_seconds':max(latencies),'real_detector':True,'loop_debug':loop.get_debug()})
            finally:
                try:
                    for client in clients:
                        if not client.done():client.cancel()
                    await asyncio.gather(*clients,return_exceptions=True)
                    server.close();await server.wait_closed()
                    for writer in server_writers:writer.close()
                    if handlers:await asyncio.gather(*handlers,return_exceptions=True)
                    await task
                    self.assertTrue(all(client.done()for client in clients))
                    self.assertTrue(all(writer.is_closing()for writer in server_writers|client_writers))
                finally:loop.set_debug(original_debug)


if __name__=='__main__':unittest.main(verbosity=2)
