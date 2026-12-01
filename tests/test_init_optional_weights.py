import ast
import asyncio
import types
import unittest
from pathlib import Path
from fastapi import HTTPException

class OptionalWeights(unittest.TestCase):
    def check(self, table, codes):
        tree = ast.parse((Path(__file__).parents[1] / 'shared/service_init.py').read_text())
        outer = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'install_framework')
        plan = next(n for n in outer.body if isinstance(n, ast.AsyncFunctionDef) and n.name == 'plan')
        plan.body = plan.body[:2]
        env = {'s': types.SimpleNamespace(last_reload=True, WEIGHTS_TABLE=table, weight_codes=codes), 'HTTPException': HTTPException}
        exec(compile(ast.fix_missing_locations(ast.Module(body=[plan], type_ignores=[])), '<readiness>', 'exec'), env)
        asyncio.run(env['plan']({}))

    def test_no_dictionary_configured(self):
        self.check(None, [])

    def test_configured_dictionary_must_be_loaded(self):
        with self.assertRaises(HTTPException):
            self.check('model_weights', [])

    def test_loaded_dictionary(self):
        self.check('model_weights', ['code'])
