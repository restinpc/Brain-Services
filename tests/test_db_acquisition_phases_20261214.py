"""Acquire phase notes use traceback identities, never SQL/credentials/locals."""
import asyncio
from pathlib import Path
import sys
import unittest

sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from db_runtime import _acquisition_phase


def failure(module, name, nested=None):
    # Real Python traceback, with the same driver frame identities. The sentinel
    # resembles confidential SQL and must never be copied into an error note.
    namespace={'__name__':module,'nested':nested,'asyncio':asyncio}
    exec(compile('def '+name+'():\n    confidential="DO_NOT_EXPOSE"\n    if nested is not None: nested()\n    raise asyncio.CancelledError()\n','phase-fixture','exec'),namespace)
    return namespace[name]


class AcquisitionPhases(unittest.TestCase):
    def phase(self, call):
        try: call()
        except asyncio.CancelledError as cancelled:
            try: raise TimeoutError() from cancelled
            except TimeoutError as timeout: return _acquisition_phase(timeout)

    def test_pool_checkout_is_not_a_tcp_connection(self):
        self.assertEqual(self.phase(failure('sqlalchemy.pool.impl','_do_get')),'pool_checkout')

    def test_deepest_active_phase_wins_over_pool_wrapper(self):
        for module,name,expected in [
            ('asyncio.base_events','create_connection','tcp_connect'),
            ('aiomysql.connection','_get_server_information','server_greeting'),
            ('aiomysql.connection','_request_authentication','authentication'),
            ('aiomysql.connection','ping','pre_ping'),
            ('sqlalchemy.dialects.mysql.mysqldb','on_connect','session_init')]:
            with self.subTest(phase=expected):
                wrapped=failure('sqlalchemy.pool.impl','_do_get',failure(module,name))
                self.assertEqual(self.phase(wrapped),expected)

    def test_unknown_frames_and_exception_cycles_stay_unknown(self):
        self.assertEqual(self.phase(failure('application','get_connection')),'checkout_or_handshake')
        error=TimeoutError();error.__cause__=error
        self.assertEqual(_acquisition_phase(error),'checkout_or_handshake')


if __name__=='__main__':unittest.main()
