"""Cached live runs reuse the bounded manifest range before full fallback."""
import importlib.util
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace, ModuleType
import unittest
from unittest.mock import patch

spec=importlib.util.spec_from_file_location('gdelt_cached_index',Path(__file__).resolve().parents[1]/'parser'/'GDELT.py')
w=importlib.util.module_from_spec(spec);spec.loader.exec_module(w)

class CachedIndexTest(unittest.TestCase):
    def run_case(self,recent,range_ok):
        exceptions=ModuleType('requests.exceptions');exceptions.HTTPError=type('HTTPError',(Exception,),{})
        with TemporaryDirectory() as tmp:
            index=Path(tmp)/'index'
            args=SimpleNamespace(manifest_file=None,manifest_cache=index,manifest_cache_max_age=900,
                                 recent_hours=recent,start=None,end=None,streams='gkg',max_units=8,archive_dir=None)
            entry=dict(stamp='20261214103000',url='https://fixture/archive.zip',md5='x',kind='gkg')
            sink=SimpleNamespace(completed=lambda unit:True)
            def bounded(session,path,start):
                if range_ok:path.write_text('bounded manifest')
                return range_ok
            def full(session,url,path):path.write_text('full manifest')
            with patch.dict('sys.modules',{'requests.exceptions':exceptions}),patch.object(w,'http_session'), \
                 patch.object(w,'download_recent_index',side_effect=bounded) as part, \
                 patch.object(w,'download',side_effect=full) as download, \
                 patch.object(w,'manifest_entries',return_value=[entry]):
                w.process(args,sink)
            self.assertEqual(part.call_count,1 if recent else 0)
            self.assertEqual(download.call_count,0 if recent and range_ok else 1)
            self.assertEqual(index.read_text(),'bounded manifest' if recent and range_ok else 'full manifest')
            self.assertFalse(index.with_suffix('.part').exists())
    def test_recent_cached_run_uses_bounded_range(self):self.run_case(24,True)
    def test_incomplete_or_unsupported_range_retains_full_fallback(self):self.run_case(24,False)
    def test_historical_cache_still_uses_full_manifest(self):self.run_case(0,True)

if __name__=='__main__':unittest.main()
