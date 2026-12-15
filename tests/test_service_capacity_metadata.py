"""Actual shared publisher and coordinator policy; no HTTP/DB/service bootstrap."""
import ast
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, mock_open, patch

from test_init_cache_client import actual

ROOT=Path(__file__).resolve().parents[1]
tree=ast.parse((ROOT/'shared/common.py').read_text(encoding='utf-8'))
names={'service_capacity_legacy_path','publish_service_capacity_alias','publish_service_capacity_payload','service_admission_inodes','auto_model_compute_limit','service_capacity_path','write_service_capacity','remove_service_capacity'}
ns=dict(os=os,json=json)
IDENTITY=dict(schema_version=2,pid_start_ticks='123',boot_id='fixture',generation='a'*64)
ns['service_capacity_identity']=lambda *args:dict(IDENTITY)
exec(compile(ast.Module(body=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names],type_ignores=[]),'actual-common-capacity','exec'),ns)


class CapacityMetadataTests(unittest.TestCase):
    def test_production_path_is_shared_while_dev_retains_tmp(self):
        with patch.dict(os.environ,{'MODE':'prod'},clear=True):
            self.assertEqual(ns['service_capacity_path'](80),'/var/lib/brain-model-lifecycle/brain_python_service_80.json')
        with patch.dict(os.environ,{'MODE':'dev'},clear=True):
            self.assertEqual(ns['service_capacity_path'](80),'/tmp/brain_python_service_80.json')

    def test_http_budget_published_only_after_validation(self):
        expected=dict(service_id=80,port=8942,pid=os.getpid(),framework_version='legacy',model_compute_concurrency=2,http_inflight_limit=10,model_queue_limit=8,values_request_timeout=900,readiness='ready',**IDENTITY)
        opened=mock_open(read_data=json.dumps(expected))
        with patch.dict(ns,open=opened),patch.object(os,'fsync'),patch.object(os,'replace'),patch.object(os,'fchmod',create=True):
            ns['write_service_capacity'](80,8942,2,http_inflight_limit=10,model_queue_limit=8,values_request_timeout=900)
        payload=json.loads(''.join(c.args[0] for c in opened().write.call_args_list))
        self.assertEqual(payload['values_request_timeout'],900)
        for invalid in (0,-1,float('nan'),float('inf'),3601):
            opened=Mock()
            with patch.dict(ns,open=opened),self.assertRaises(ValueError):
                ns['write_service_capacity'](80,8942,2,values_request_timeout=invalid)
            opened.assert_not_called()

    def test_auto_policy_and_strict_state_remain_general(self):
        with patch.dict(os.environ,{},clear=True),patch.object(os,'sched_getaffinity',return_value=set(range(112)),create=True):
            self.assertEqual(ns['auto_model_compute_limit'](),28)
            scope=actual(['_env_int','_auto_model_compute_limit','_resolve_model_compute_limit'],os=os,auto_model_compute_limit=ns['auto_model_compute_limit'])
            for model in (80,102,28,31,33,34):
                self.assertEqual(scope['_resolve_model_compute_limit'](SimpleNamespace(),0),(28,'auto-cpu'))
            self.assertEqual(scope['_resolve_model_compute_limit'](SimpleNamespace(MODEL_THREAD_SAFE=False),0),(1,'strict-model-state'))
            with patch.dict(os.environ,{'MODEL_COMPUTE_CONCURRENCY':'7'}):
                self.assertEqual(scope['_resolve_model_compute_limit'](SimpleNamespace(),0),(7,'env'))

    def test_atomic_payload_matches_php_abi_and_override(self):
        expected=dict(service_id=31,port=8894,pid=1234,framework_version='legacy',model_compute_concurrency=28,http_inflight_limit=8,model_queue_limit=2,readiness='ready',**IDENTITY)
        opened=mock_open(read_data=json.dumps(expected));replace=Mock();mode=Mock()
        with patch.dict(ns,open=opened),patch.object(os,'getpid',return_value=1234),patch.object(os,'fsync') as sync,patch.object(os,'replace',replace),patch.object(os,'fchmod',mode,create=True):
            path=ns['write_service_capacity'](31,8894,28,http_inflight_limit=8,model_queue_limit=2)
        payload=json.loads(''.join(c.args[0] for c in opened().write.call_args_list))
        self.assertEqual(payload,expected)
        self.assertEqual(path,'/tmp/brain_python_service_31.json')
        replace.assert_called_once_with(path+'.1234.tmp',path)
        mode.assert_called_once_with(opened().fileno(),0o644);sync.assert_called_once()

    def test_old_worker_cannot_remove_replacement_file(self):
        for owner,removed in ((1234,True),(5678,False)):
            with patch.dict(ns,open=mock_open(read_data=json.dumps({'pid':owner}))),patch.object(os,'getpid',return_value=1234),patch.object(os,'unlink') as unlink:
                ns['remove_service_capacity']('/tmp/brain_python_service_31.json')
                self.assertEqual(unlink.called,removed)

    def test_invalid_capacity_never_opens_file(self):
        for values in ((0,8894,28),(31,0,28),(31,8894,0)):
            opened=Mock()
            with patch.dict(ns,open=opened),self.assertRaises(ValueError):
                ns['write_service_capacity'](*values)
            opened.assert_not_called()


if __name__=='__main__':unittest.main()
