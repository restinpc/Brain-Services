"""Exercise the exact cleanup owner without SQL or application initialization."""
import ast
import asyncio
from pathlib import Path
import time
import unittest
from types import SimpleNamespace

SOURCE = Path(__file__).resolve().parents[1] / 'shared/db_runtime.py'
TREE = ast.parse(SOURCE.read_text(encoding='utf-8-sig'))
FUNCTION = next(n for n in TREE.body if isinstance(n, ast.AsyncFunctionDef) and n.name == '_finish_cleanup')
NAMESPACE = {'asyncio': asyncio}
exec(compile(ast.Module(body=[FUNCTION], type_ignores=[]), str(SOURCE), 'exec'), NAMESPACE)
finish_cleanup = NAMESPACE['_finish_cleanup']


class Driver:
    __module__ = 'aiomysql.connection'
    def __init__(self):
        self.closes = 0
        self.borrowed_again = False
        self.closed_reused_connection = False
        self.closed = asyncio.Event()

    def close(self):
        self.closes += 1
        self.closed_reused_connection |= self.borrowed_again
        self.closed.set()


class CleanupCompletionRace(unittest.IsolatedAsyncioTestCase):
    async def test_nested_closed_owner_cannot_close_a_reborrowed_driver(self):
        driver = Driver()
        owner = SimpleNamespace(closed=False, invalidated=False)

        async def cleanup():
            owner.closed = True
            driver.borrowed_again = True
            # The inner close finished; its outer async manager is pending.
            await asyncio.sleep(.02)
            return 'released'

        result = await finish_cleanup(cleanup(), driver, timeout=.005, connection=owner)
        self.assertEqual(result, 'released')
        self.assertEqual(driver.closes, 0)
        self.assertFalse(driver.closed_reused_connection)

    async def test_invalidated_owner_does_not_close_a_released_driver(self):
        driver = Driver()
        owner = SimpleNamespace(closed=False, invalidated=True)

        async def cleanup():
            await asyncio.sleep(.02)

        await finish_cleanup(cleanup(), driver, timeout=.005, connection=owner)
        self.assertEqual(driver.closes, 0)

    async def test_pending_owned_cleanup_still_expires(self):
        driver = Driver()
        owner = SimpleNamespace(closed=False, invalidated=False)

        async def cleanup():
            await driver.closed.wait()
            raise ConnectionError('unacknowledged commit')

        with self.assertRaisesRegex(RuntimeError, '^DB_CLEANUP_TIMEOUT:'):
            await finish_cleanup(cleanup(), driver, timeout=.005, connection=owner)
        self.assertEqual(driver.closes, 1)

    async def test_completed_success_is_not_reclassified_after_loop_delay(self):
        driver = Driver()
        sentinel = object()

        async def cleanup():
            # Return the connection, then another ready callback delays only
            # observer notification. No DB work remains when the timer runs.
            driver.borrowed_again = True
            asyncio.get_running_loop().call_soon(time.sleep, .04)
            return sentinel

        result = await finish_cleanup(cleanup(), driver, timeout=.005)
        self.assertIs(result, sentinel)
        self.assertEqual(driver.closes, 0)
        self.assertFalse(driver.closed_reused_connection)

    async def test_completed_failure_preserves_its_original_exception(self):
        driver = Driver()
        original = ValueError('cleanup already failed')

        async def cleanup():
            asyncio.get_running_loop().call_soon(time.sleep, .04)
            raise original

        with self.assertRaises(ValueError) as caught:
            await finish_cleanup(cleanup(), driver, timeout=.005)
        self.assertIs(caught.exception, original)
        self.assertEqual(driver.closes, 0)

    async def test_pending_cleanup_still_closes_socket_and_reports_uncertain_outcome(self):
        driver = Driver()

        async def cleanup():
            await driver.closed.wait()
            raise ConnectionError('socket closed before commit acknowledgement')

        with self.assertRaisesRegex(RuntimeError, '^DB_CLEANUP_TIMEOUT:'):
            await finish_cleanup(cleanup(), driver, timeout=.005)
        self.assertEqual(driver.closes, 1)

    async def test_repeated_cancellation_keeps_pending_cleanup_owned(self):
        driver = Driver()
        entered, release = asyncio.Event(), asyncio.Event()

        async def cleanup():
            entered.set()
            await release.wait()

        owner = asyncio.create_task(finish_cleanup(cleanup(), driver, timeout=1))
        await entered.wait()
        owner.cancel()
        await asyncio.sleep(0)
        owner.cancel()
        await asyncio.sleep(0)
        self.assertFalse(owner.done())
        self.assertEqual(driver.closes, 0)
        release.set()
        with self.assertRaises(asyncio.CancelledError):
            await owner
        self.assertEqual(driver.closes, 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
