import ast, json, pathlib, sys, tempfile, unittest

SOURCE = pathlib.Path(__file__).resolve().parents[1] / 'shared' / 'brain_framework.py'
module = ast.parse(SOURCE.read_text())
function = next(n for n in module.body if isinstance(n, ast.FunctionDef) and n.name == '_load_service_config')
namespace = {'_sys_cfg': sys, '_json_cfg': json, 'log': lambda *a, **k: None}
exec(compile(ast.Module(body=[function], type_ignores=[]), str(SOURCE), 'exec'), namespace)
load = namespace['_load_service_config']

class LocalConfigTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.temp.name)
        (self.root / 'config.toml').write_text('[ml]\nenabled=true\nstep=0.1\nextremum_limit=50\n[runtime]\nmodel_compute_concurrency=8\n')
    def tearDown(self): self.temp.cleanup()
    def test_existing_defaults_unchanged(self):
        self.assertEqual(load(str(self.root))['ml'], {'enabled': True, 'step': 0.1, 'extremum_limit': 50})
    def test_host_deltas_preserve_other_fields(self):
        (self.root / 'config.local.json').write_text(json.dumps({'ml': {'enabled': False, 'extremum_limit': 8}, 'runtime': {'model_compute_concurrency': 1}}))
        result = load(str(self.root))
        self.assertEqual(result['ml'], {'enabled': False, 'step': 0.1, 'extremum_limit': 8})
        self.assertEqual(result['runtime']['model_compute_concurrency'], 1)
    def test_false_zero_and_empty_are_preserved(self):
        (self.root / 'config.local.json').write_text('{"ml":{"step":0,"param":"","enabled":false}}')
        result = load(str(self.root))['ml']
        self.assertEqual((result['step'], result['param'], result['enabled']), (0, '', False))
    def test_removed_host_setting_stays_absent(self):
        (self.root / 'config.local.json').write_text('{"ml":{"extremum_limit":null}}')
        self.assertNotIn('extremum_limit', load(str(self.root))['ml'])
    def test_invalid_host_json_fails_closed(self):
        (self.root / 'config.local.json').write_text('{broken')
        with self.assertRaises(ValueError): load(str(self.root))
    def test_non_object_host_json_fails_closed(self):
        (self.root / 'config.local.json').write_text('[]')
        with self.assertRaises(ValueError): load(str(self.root))
    def test_json_base_remains_supported(self):
        (self.root / 'config.toml').unlink()
        (self.root / 'config.json').write_text('{"ml":{"enabled":true,"step":0.1}}')
        (self.root / 'config.local.json').write_text('{"ml":{"enabled":false}}')
        self.assertEqual(load(str(self.root))['ml'], {'enabled': False, 'step': 0.1})

if __name__ == '__main__': unittest.main(verbosity=2)
