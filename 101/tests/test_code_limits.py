import importlib.util, unittest
from pathlib import Path
p=Path(__file__).parent/'test_model100.py'
spec=importlib.util.spec_from_file_location('test_model100',p)
m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
from model100_core import EXPERIMENTS
from model100_store import install_provider

class TestPhpCodeSchema(unittest.TestCase):
    def test_codes_fit_php_varchar50(self):
        import os,json,tempfile
        with tempfile.TemporaryDirectory() as d:
            schema=Path(d)/'schema.json';schema.write_text(json.dumps({'feature_order':m.fixture_names()}))
            os.environ['MODEL100_SCHEMA_FILE']=str(schema)
            install_provider(lambda at,mode,version:m.row())
            import model
            from event_layers import Supplement
            model.install_supplement(Supplement())
            from unittest.mock import patch
            from types import SimpleNamespace
            os.environ["MODEL100_ANALOG_INDEX_FILE"]="mock"
            patcher=patch.object(model,"_analog_index",lambda *a:SimpleNamespace(signal=lambda *a,**k:None));patcher.start()
            try:
                for p,t,v in EXPERIMENTS.values():
                    for code in model.model([],[],m.T,param=p,type=t,var=v):
                        self.assertLessEqual(len(code),50,code)
            finally:
                patcher.stop();install_provider(None);os.environ.pop("MODEL100_ANALOG_INDEX_FILE",None)

if __name__=='__main__':unittest.main()
