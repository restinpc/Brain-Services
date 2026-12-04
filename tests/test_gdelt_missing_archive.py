"""A broken frontier archive must neither erase a gap nor starve older repairs."""
import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from requests import Response
from requests.exceptions import HTTPError

spec = importlib.util.spec_from_file_location('gdelt_pending', Path(__file__).resolve().parents[1]/'parser/GDELT.py')
gdelt = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gdelt)


class MissingArchiveTest(unittest.TestCase):
    def test_partial_pass_repairs_other_units_and_keeps_nonzero_result(self):
        with TemporaryDirectory() as tmp:
            manifest = Path(tmp)/'manifest'; manifest.write_text('fixture')
            args = SimpleNamespace(manifest_file=manifest, manifest_cache=None, start=None, end=None,
                                   streams='gkg', recent_hours=24, max_units=2, archive_dir=None)
            entries = [dict(stamp=f'2026120418{i}00', url=f'https://fixture/{i}', md5='x', kind='gkg') for i in range(3)]
            consumed = []
            sink = SimpleNamespace(completed=lambda unit: False, consume=lambda unit, rows: consumed.append(unit[1]))
            response = Response(); response.status_code = 404
            def download(session, url, path):
                if url == 'https://fixture/2': raise HTTPError(response=response)
            with patch.object(gdelt, 'manifest_entries', return_value=entries), patch.object(gdelt, 'download', side_effect=download), \
                 patch.object(gdelt, 'verify_file'), patch.object(gdelt, 'archive_rows', return_value=[]):
                with self.assertRaisesRegex(RuntimeError, 'GDELT_ARCHIVES_UNAVAILABLE:https://fixture/2'):
                    gdelt.process(args, sink)
            self.assertEqual(consumed, ['https://fixture/1'])


if __name__ == '__main__': unittest.main()
