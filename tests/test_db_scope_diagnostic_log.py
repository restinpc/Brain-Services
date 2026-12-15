"""DB phase evidence survives callers that only log str(error)."""
import json
from pathlib import Path
import sys
from types import SimpleNamespace
import unittest

from sqlalchemy.engine import URL

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'shared'))
from db_runtime import _scope_error


class DiagnosticLog(unittest.IsolatedAsyncioTestCase):
    def engine(self):
        return SimpleNamespace(
            url=URL.create('mysql+aiomysql', username='private-fixture-user',
                           password='private-fixture-password', host='127.0.0.1',
                           port=3307, database='synthetic'),
            sync_engine=SimpleNamespace(pool=SimpleNamespace(size=lambda: 3,
                                                            checkedout=lambda: 1)))

    async def test_each_phase_survives_str_only_error_logging(self):
        for phase in ('pool_checkout', 'tcp_connect', 'server_greeting',
                      'authentication', 'session_init', 'pre_ping',
                      'checkout_or_handshake'):
            with self.subTest(phase=phase), self.assertLogs('db_runtime', 'WARNING') as logs:
                error = _scope_error(self.engine(), 'DB_CONNECT_ACQUIRE_TIMEOUT', phase)
            self.assertEqual(str(error), 'DB_CONNECT_ACQUIRE_TIMEOUT')
            self.assertEqual(len(logs.records), 1)
            message = logs.records[0].getMessage()
            self.assertEqual(message, str(error) + ' ' + error.__notes__[0])
            context = json.loads(message.split(' DB_SCOPE_CONTEXT ', 1)[1])
            self.assertEqual(context['phase'], phase)
            self.assertEqual(context['pool_size'], 3)
            self.assertEqual(context['checked_out'], 1)

    async def test_safe_fields_only_no_url_credentials_or_sql(self):
        with self.assertLogs('db_runtime', 'WARNING') as logs:
            _scope_error(self.engine(), 'DB_QUERY_TIMEOUT', 'query')
        message = logs.records[0].getMessage()
        context = json.loads(message.split(' DB_SCOPE_CONTEXT ', 1)[1])
        self.assertEqual(set(context), {'phase', 'host', 'port', 'database',
                                      'hostname', 'pid', 'event_loop',
                                      'pool_size', 'checked_out'})
        self.assertEqual(context['host'], '127.0.0.1')
        self.assertEqual(context['port'], 3307)
        for secret in ('private-fixture-user', 'private-fixture-password',
                       'mysql+aiomysql', 'SELECT', 'params'):
            self.assertNotIn(secret, message)

    async def test_unavailable_pool_metrics_do_not_replace_original_error(self):
        def unavailable():
            raise RuntimeError('private-driver-details')
        engine = self.engine()
        engine.sync_engine.pool = SimpleNamespace(size=unavailable, checkedout=unavailable)
        with self.assertLogs('db_runtime', 'WARNING') as logs:
            error = _scope_error(engine, 'DB_CONNECT_ACQUIRE_TIMEOUT', 'pre_ping')
        self.assertEqual(str(error), 'DB_CONNECT_ACQUIRE_TIMEOUT')
        self.assertNotIn('private-driver-details', logs.records[0].getMessage())
        context = json.loads(error.__notes__[0].split(' ', 1)[1])
        self.assertNotIn('pool_size', context)
        self.assertNotIn('checked_out', context)


if __name__ == '__main__':
    unittest.main()
