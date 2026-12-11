import ast
from pathlib import Path
import tomllib
import unittest

ROOT=Path(__file__).resolve().parents[1]

class ServiceBindTests(unittest.TestCase):
    def test_registered_config_allows_existing_node_transport(self):
        cfg=tomllib.loads((ROOT/'101/config.toml').read_text())
        self.assertEqual(cfg['service']['host'],'0.0.0.0')
        self.assertEqual(cfg['service']['port'],8964)

    def test_host_comes_from_shared_loaded_configuration(self):
        tree=ast.parse((ROOT/'101/server.py').read_text())
        call=next(n for n in ast.walk(tree) if isinstance(n,ast.Call) and isinstance(n.func,ast.Attribute) and n.func.attr=='run' and isinstance(n.func.value,ast.Name) and n.func.value.id=='uvicorn')
        host=next(k.value for k in call.keywords if k.arg=='host')
        code=compile(ast.Expression(host),'<bind-config>','eval')
        self.assertEqual(eval(code,{'cfg':{}}),'0.0.0.0')
        self.assertEqual(eval(code,{'cfg':{'service':{'host':'127.0.0.1'}}}),'127.0.0.1')

if __name__=='__main__':unittest.main()
