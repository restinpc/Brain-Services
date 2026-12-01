import os
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
PREFIX = (ROOT / 'server.py').read_text().split('import model\n', 1)[0].replace('load_dotenv()', 'None')

class StartupContract(unittest.TestCase):
    def run_prefix(self, env):
        with patch.dict(os.environ, env, clear=True):
            exec(compile(PREFIX, str(ROOT / 'server.py'), 'exec'), {'__file__': str(ROOT / 'server.py')})
            return dict(os.environ)

    def test_standard_start_without_approval(self):
        env = self.run_prefix({'SUPER_HOST': '127.0.0.1', 'SUPER_USER': 'reader', 'SUPER_PASSWORD': 'test-only'})
        self.assertNotIn('EURUSD_NATIVE_ALLOW_START', env)
        self.assertEqual(env['EURUSD_READ_USER'], 'reader')
        for key in ('MODEL100_SCHEMA_FILE', 'MODEL100_ANALOG_INDEX_FILE'):
            self.assertTrue(Path(env[key]).is_file())

    def test_identity_mismatch_still_rejected(self):
        with self.assertRaisesRegex(RuntimeError, 'CONFIG_DATASET_IDENTITY_MISMATCH'):
            self.run_prefix({'MODEL100_MODE': 'WRONG'})

    def test_explicit_reader_preserved(self):
        env = self.run_prefix({'MODEL100_CANONICAL_READER': 'custom:reader'})
        self.assertEqual(env['MODEL100_CANONICAL_READER'], 'custom:reader')

if __name__ == '__main__':
    unittest.main()
