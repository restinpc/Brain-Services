import io
import json
import unittest
from unittest.mock import patch
from tools.model100_storage_rollout import application_hashes


def response(value):return io.BytesIO(json.dumps(value).encode())


class ApplicationProofTests(unittest.TestCase):
    def test_hashes_actual_payload_ignores_volatile_details(self):
        replies=[]
        for i in range(4):
            replies.extend([response(dict(status='ok',metadata=dict(pid=i,compute_worker=False))),response(dict(status='ok',payLoad={'signal':-0.0},details=[str(i)]))])
        with patch('tools.model100_storage_rollout.urllib.request.urlopen',side_effect=replies):
            result=application_hashes(['http://fixture']*4,'2026-01-01 00:00:00')
        self.assertEqual(len(result),4)
        self.assertEqual(len({r['payload_sha256'] for r in result}),1)

    def test_changed_float_sign_rejected(self):
        replies=[]
        for value in (0.0,-0.0):
            replies.extend([response(dict(status='ok',metadata={})),response(dict(status='ok',payLoad={'signal':value}))])
        with patch('tools.model100_storage_rollout.urllib.request.urlopen',side_effect=replies):
            with self.assertRaisesRegex(RuntimeError,'NODE_APPLICATION_RESULTS_DIFFER'):
                application_hashes(['http://fixture']*2,'2026-01-01 00:00:00')

    def test_empty_or_unready_cannot_certify_success(self):
        with patch('tools.model100_storage_rollout.urllib.request.urlopen',return_value=response(dict(status='ok',metadata=dict(compute_worker=True,np_built=False)))):
            with self.assertRaisesRegex(RuntimeError,'COMPUTE_DATA_NOT_READY'):
                application_hashes(['http://fixture'],'2026-01-01 00:00:00')
        with patch('tools.model100_storage_rollout.urllib.request.urlopen',side_effect=[response(dict(status='ok',metadata={})),response(dict(status='ok',payLoad={}))]):
            with self.assertRaisesRegex(RuntimeError,'NONEMPTY_APPLICATION_VALUES_REQUIRED'):
                application_hashes(['http://fixture'],'2026-01-01 00:00:00')
