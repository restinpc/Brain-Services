"""Optional socket transport leaves production TCP configuration untouched."""
import os,sys,unittest
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
import common
class EngineTests(unittest.TestCase):
    def test_explicit_sockets_all_pools_including_cache(self):
        env={p+'_'+k:v for p in ('DB','MASTER','SUPER') for k,v in
            {'SOCKET':'/brain/labs/details-example/mysql.sock','USER':'lab','PASSWORD':'a@b:c','NAME':'brain'}.items()}
        urls=[]
        with patch.dict(os.environ,env,clear=True),patch('sqlalchemy.ext.asyncio.create_async_engine',side_effect=lambda u,**kw:urls.append(u) or u):
            common.build_engines();common.build_cache_engine()
        self.assertEqual(4,len(urls))
        for u in urls:self.assertEqual('/brain/labs/details-example/mysql.sock',u.query['unix_socket']);self.assertEqual('a@b:c',u.password);self.assertIsNone(u.host)
    def test_tcp_legacy_urls_unchanged(self):
        env={p+'_'+k:v for p in ('DB','MASTER','SUPER') for k,v in
            {'HOST':'127.0.0.1','PORT':'3306','USER':'lab','PASSWORD':'x','NAME':'brain'}.items()}
        with patch.dict(os.environ,env,clear=True),patch('sqlalchemy.ext.asyncio.create_async_engine',side_effect=lambda u,**kw:u):
            self.assertEqual(('mysql+aiomysql://lab:x@127.0.0.1:3306/brain',)*3,common.build_engines())
            self.assertEqual('mysql+aiomysql://lab:x@127.0.0.1:3306/brain',common.build_cache_engine())
if __name__=='__main__':unittest.main()
