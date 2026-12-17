"""Actual custom lifespans retain disconnected cache work through publication."""
import ast
import asyncio
from contextlib import asynccontextmanager
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'shared'))
from request_runtime import BoundedSingleFlight


class CustomShutdown(unittest.IsolatedAsyncioTestCase):
    async def test_retained_work_finishes_before_executor_and_database_close(self):
        for model in ('33', '34'):
            with self.subTest(model=model):
                events = []
                entered, release = asyncio.Event(), asyncio.Event()
                cache, computation = BoundedSingleFlight(), BoundedSingleFlight()

                async def compute():
                    entered.set()
                    await release.wait()
                    events.append('compute')
                    return 0.123456789012345

                async def publish():
                    result = await computation.run('model', compute)
                    events.append('cache-write')
                    return result

                observer = asyncio.create_task(cache.run('cache', publish))
                await entered.wait()
                observer.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await observer
                self.assertEqual(len(cache.tasks), 1)

                async def preload():
                    pass

                async def background_reload():
                    await asyncio.Event().wait()

                async def stop_capacity(*args):
                    events.append('capacity-stop')

                def shutdown():
                    self.assertIn('cache-write', events)
                    self.assertFalse(cache.tasks)
                    self.assertFalse(computation.tasks)
                    events.append('shutdown')

                class Engine:
                    async def dispose(self):
                        self.assert_closed_after_publication()

                    def assert_closed_after_publication(self):
                        if 'cache-write' not in events or 'shutdown' not in events:
                            raise AssertionError('database closed before publication')
                        events.append('dispose')

                tree = ast.parse((ROOT / model / 'server.py').read_text(encoding='utf-8'))
                function = next(n for n in tree.body if isinstance(n, ast.AsyncFunctionDef) and n.name == 'lifespan')
                scope = dict(asynccontextmanager=asynccontextmanager, FastAPI=object,
                             asyncio=asyncio, preload_all_data=preload,
                             schedule_service_capacity=lambda *a, **k: object(),
                             stop_service_capacity=stop_capacity,
                             background_reload_data=background_reload,
                             drain_singleflight=cache.drain,
                             _RUNTIME=SimpleNamespace(model_limit=1, model_queue_limit=1,
                                                      drain=computation.drain, shutdown=shutdown),
                             SERVICE_ID=int(model), PORT=8890, NODE_NAME='isolated',
                             log=lambda *a, **k: None,
                             engine_vlad=Engine(), engine_brain=Engine(), engine_super=Engine())
                exec(compile(ast.Module(body=[function], type_ignores=[]), '<actual custom lifespan>', 'exec'), scope)
                lifespan = scope['lifespan'](None)
                await lifespan.__aenter__()
                closing = asyncio.create_task(lifespan.__aexit__(None, None, None))
                for _ in range(4):
                    await asyncio.sleep(0)
                self.assertFalse(closing.done())
                self.assertNotIn('shutdown', events)
                release.set()
                await closing
                self.assertLess(events.index('cache-write'), events.index('shutdown'))
                self.assertEqual(events.count('dispose'), 3)


if __name__ == '__main__':
    unittest.main()
