"""Actual Model104 lifespan + shared publisher/PHP; SQL and child data mocked.

Four real process contracts are not four full production-model/data startups.
"""
import ast
import httpx
import asyncio
import contextlib
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock
from urllib.request import urlopen

import test_capacity_lifecycle as contracts

ROOT = Path(__file__).resolve().parents[1]


def actual(directory, node, port, fail_start=False):
    c = contracts.common(Path(directory))
    # Distinct primary/legacy paths exercise the production alias owner guard.
    legacy = Path(directory) / 'legacy'
    legacy.mkdir(exist_ok=True)
    c.service_capacity_legacy_path = lambda model: str(legacy / f'brain_python_service_{model}.json')
    def inodes(model, limit, **kwargs):
        return c._actual_service_admission_inodes(model, limit, directory=directory,
                    legacy_directory=legacy, create=kwargs.get('create', False))
    c.service_admission_inodes = inodes
    events = []

    class Engine:
        def __init__(self, server_id):
            self.server_id = server_id
            self.dispose = AsyncMock()

        @contextlib.asynccontextmanager
        async def connect(self):
            yield self

        async def execute(self, query, params=None):
            query = str(query)
            if fail_start:
                raise RuntimeError('isolated startup fault')
            assert query.startswith(('SELECT ', 'DESCRIBE ')), query
            events.append(query)
            rows = []
            if 'id, url' in query:
                rows = [(86, 'http://fixture86'), (95, 'http://fixture95')]
            elif 'DESCRIBE' in query:
                rows = [('type',)]
            elif 'id, static' in query:
                rows = [(86, True), (95, True)]
            elif 'SELECT url' in query:
                rows = [(f'http://localhost:{port}',)]
            elif 'SELECT version' in query:
                rows = [(1,)]
            return SimpleNamespace(scalar_one=lambda: self.server_id,
                                   fetchall=lambda: rows,
                                   fetchone=lambda: rows[0] if rows else None)

    engines = [Engine(1 if node == 1 else node), Engine(1), Engine(1), Engine(1)]
    client = SimpleNamespace(aclose=AsyncMock())
    prepare = AsyncMock(side_effect=lambda *args: events.append('cache ready'))
    workers = AsyncMock(return_value=1 if node == 1 else 10)
    ns = dict(asynccontextmanager=contextlib.asynccontextmanager,
              FastAPI=object, httpx=SimpleNamespace(AsyncClient=lambda **kwargs: client, Limits=httpx.Limits),
              HTTP_TIMEOUT=30, engine_vlad=engines[0], engine_cache=engines[1],
              engine_super=engines[2], engine_brain=engines[3], text=lambda x: x,
              CHILD_MODEL_IDS=[86, 95], CHILD_MODEL_BACKENDS={},
              _normalize_backend=lambda x: x, NODE_NAME='isolated104',
              MODE='prod', MONOLITH_PHP_SH='fixture', MONOLITH_CACHE_SCRIPT='fixture',
              PORT=port, SERVICE_ID=104, log=Mock(), ensure_cache_table=prepare,
              resolve_workers=workers, schedule_service_capacity=c.schedule_service_capacity,
              stop_service_capacity=c.stop_service_capacity,
              service_capacity_ready=c.service_capacity_ready,
              service_capacity_identity=c.service_capacity_identity, os=os)
    tree = ast.parse((ROOT / '104/server.py').read_text(encoding='utf-8'))
    selected = [n for n in tree.body if isinstance(n, ast.AsyncFunctionDef)
                and n.name in ('lifespan', 'get_metadata')]
    for n in selected:
        if n.name == 'get_metadata':
            n.decorator_list = []
    exec(compile(ast.Module(body=selected, type_ignores=[]), 'actual104-lifecycle', 'exec'), ns)
    return ns, c, engines, client, events


def worker(directory, node):
    from fastapi import FastAPI
    import uvicorn
    with socket.socket() as reserve:
        reserve.bind(('127.0.0.1', 0))
        port = reserve.getsockname()[1]
    ns, c, _, _, _ = actual(directory, node, port)
    app = FastAPI(lifespan=ns['lifespan'])
    ns['app'] = app
    app.get('/')(ns['get_metadata'])
    server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=port,
                                         log_level='critical', access_log=False))

    async def announce():
        while not c.service_capacity_ready(getattr(app.state, 'capacity_task', None)):
            await asyncio.sleep(.01)
        print(json.dumps({'pid': os.getpid(), 'port': port}), flush=True)

    original = ns['schedule_service_capacity']
    def schedule(*args, **kwargs):
        task = original(*args, **kwargs)
        asyncio.create_task(announce())
        return task
    ns['schedule_service_capacity'] = schedule
    def stop():
        sys.stdin.readline()
        server.should_exit = True
    threading.Thread(target=stop, daemon=True).start()
    server.run()


if len(sys.argv) > 1 and sys.argv[1] == '--worker':
    worker(sys.argv[2], int(sys.argv[3]))
    sys.exit(0)


class CompositeCapacityTests(unittest.TestCase):
    setUp = contracts.CapacityLifecycleTests.setUp
    php = contracts.CapacityLifecycleTests.php

    def test_exact_baseline_preserves_unchanged_compute_and_weight_functions(self):
        baseline = Path(os.environ['BRAIN_COMPOSITE104_BASELINE_ROOT'])
        def functions(root):
            tree = ast.parse((root / '104/server.py').read_text(encoding='utf-8'))
            return {n.name: ast.dump(n, include_attributes=False) for n in tree.body
                    if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
                    # Transport/error boundaries changed deliberately; regression tests
                    # cover these two functions, including success FP64 parity.
                    # The local monolith callback uses canonical URL + private auth;
                    # its request/payload contract has dedicated tests.
                    and n.name not in ('lifespan', 'get_metadata', '_compute_composite', 'get_values',
                                       '_fetch_one_monolith_values')}
        self.assertGreaterEqual(len(functions(baseline)), 7)
        self.assertEqual(functions(baseline), functions(ROOT))

    def test_failed_start_never_publishes_capacity(self):
        async def run():
            ns, _, _, _, _ = actual(self.lab, 2, self.port, fail_start=True)
            app = SimpleNamespace(state=SimpleNamespace())
            with self.assertRaisesRegex(RuntimeError, 'startup fault'):
                async with ns['lifespan'](app):
                    self.fail('failed startup yielded')
            self.assertFalse(hasattr(app.state, 'capacity_task'))
            self.assertFalse((self.lab / 'brain_python_service_104.json').exists())
        asyncio.run(run())

    def test_cancellation_cleans_metadata_and_all_engines(self):
        async def run():
            ns, c, engines, client, events = actual(self.lab, 1, self.port)
            app = SimpleNamespace(state=SimpleNamespace())
            ns['app'] = app
            with self.assertRaises(asyncio.CancelledError):
                async with ns['lifespan'](app):
                    self.assertIn('cache ready', events)
                    for _ in range(100):
                        if c.service_capacity_ready(app.state.capacity_task):
                            break
                        await asyncio.sleep(.01)
                    self.assertTrue(c.service_capacity_ready(app.state.capacity_task))
                    raise asyncio.CancelledError()
            self.assertFalse((self.lab / 'brain_python_service_104.json').exists())
            client.aclose.assert_awaited_once()
            for engine in engines:
                engine.dispose.assert_awaited_once()
        asyncio.run(run())

    def test_four_nodes_actual_lifespan_http_php_and_shutdown(self):
        for node in range(1, 5):
            with self.subTest(node=node):
                self.assertEqual(self.php(model=104), 'waiting')
                p = subprocess.Popen([sys.executable, __file__, '--worker', str(self.lab), str(node)],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     stderr=subprocess.PIPE, text=True)
                try:
                    import select
                    self.assertTrue(select.select([p.stdout], [], [], 10)[0], 'startup did not finish')
                    line = p.stdout.readline()
                    self.assertTrue(line, 'worker exited before publication')
                    ready = json.loads(line)
                    with urlopen(f'http://127.0.0.1:{ready["port"]}/', timeout=5) as response:
                        metadata = json.load(response)['metadata']
                    payload = json.loads((self.lab / 'brain_python_service_104.json').read_text())
                    for key in ('pid', 'generation', 'pid_start_ticks', 'boot_id', 'schema_version'):
                        self.assertEqual(metadata[key], payload[key])
                    self.assertEqual(metadata['service_id'], 104)
                    self.assertTrue(metadata['capacity_ready'])
                    self.assertEqual(payload['model_compute_concurrency'], 1 if node == 1 else 10)
                    legacy = self.lab / 'legacy' / 'brain_python_service_104.json'
                    self.assertEqual((legacy.stat().st_dev, legacy.stat().st_ino),
                                     ((self.lab / 'brain_python_service_104.json').stat().st_dev,
                                      (self.lab / 'brain_python_service_104.json').stat().st_ino))
                    self.assertEqual(metadata['init_cache_client'], node != 1)
                    self.assertEqual(self.php(model=104, port=ready['port']), 'admitted')
                    p.communicate('\n', timeout=10)
                    self.assertEqual(p.returncode, 0)
                finally:
                    if p.poll() is None:
                        p.communicate('\n', timeout=10)
                self.assertFalse((self.lab / 'brain_python_service_104.json').exists())
                self.assertEqual(self.php(model=104, port=ready['port']), 'waiting')

    def test_priority_does_not_multiply_pid_bound_capacity_owners(self):
        from unittest.mock import patch
        baseline = Path(os.environ['BRAIN_COMPOSITE104_BASELINE_ROOT'])
        def boot(root):
            tree = ast.parse((root / '104/server.py').read_text(encoding='utf-8'))
            main = next(n for n in tree.body if isinstance(n, ast.If)
                        and isinstance(n.test, ast.Compare)
                        and isinstance(n.test.left, ast.Name) and n.test.left.id == '__name__')
            scope = dict(os=os, uvicorn=SimpleNamespace(run=Mock()), log=Mock(),
                         send_error_trace=Mock(), MODE='prod', NODE_NAME='fixture',
                         PORT=8966, engine_super=object(), SERVICE_ID=104,
                         resolve_workers=AsyncMock(return_value=10))
            exec(compile(ast.Module(body=main.body, type_ignores=[]), 'actual104-main', 'exec'), scope)
            return scope
        with patch.dict(os.environ, {'WORKERS': '0'}, clear=True):
            old = boot(baseline)
            self.assertEqual(old['uvicorn'].run.call_args.kwargs['workers'], 10)
            new = boot(ROOT)
            self.assertEqual(new['uvicorn'].run.call_args.kwargs['workers'], 1)
            new['resolve_workers'].assert_not_awaited()
        for setting in ('WORKERS', 'WEB_CONCURRENCY'):
            with self.subTest(setting=setting), patch.dict(os.environ, {setting: '2'}, clear=True):
                with self.assertRaisesRegex(RuntimeError, 'COMPOSITE_SERVICE_SINGLE_PROCESS_REQUIRED'):
                    boot(ROOT)

    def test_second_live_publisher_is_rejected_by_real_legacy_alias_guard(self):
        import multiprocessing
        _, c, _, _, _ = actual(self.lab, 2, self.port)
        path = Path(c.write_service_capacity(104, self.port, 10))
        original = json.loads(path.read_text())
        ctx = multiprocessing.get_context('fork')
        read, write = ctx.Pipe(duplex=False)
        def publish_again():
            try:
                c.write_service_capacity(104, self.port, 10)
                write.send('unexpected publication')
            except ValueError as error:
                write.send(str(error))
            finally:
                write.close()
        child = ctx.Process(target=publish_again)
        child.start()
        try:
            self.assertTrue(read.poll(5))
            self.assertEqual(read.recv(), 'Foreign live legacy capacity owner')
            child.join(5)
            self.assertEqual(child.exitcode, 0)
            self.assertEqual(json.loads((self.lab / 'legacy' / path.name).read_text()), original)
            self.assertFalse(path.exists(), 'failed competing publication cannot leave ready metadata')
            self.assertEqual(self.php(model=104), 'waiting')
        finally:
            read.close()
            write.close()
            child.join(5)


if __name__ == '__main__':
    unittest.main()
