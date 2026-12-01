"""Standard Brain service entry point; uses existing Brain Framework."""
from __future__ import annotations
import os
import sys
from dotenv import load_dotenv
load_dotenv()
_shared=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','shared')
sys.path.insert(1,_shared)
import tomllib
from pathlib import Path
cfg = tomllib.loads(Path(__file__).with_name('config.toml').read_text(encoding='utf8'))
service = cfg['service']
if service['id'] <= 0 or service['id'] == 100 or not 1 <= service['port'] <= 65535:
    raise RuntimeError('UNREGISTERED_MODEL: choose an audited free service ID and port')
if os.getenv('EURUSD_NATIVE_ALLOW_START') != '1':
    raise RuntimeError('CANDIDATE_ONLY: complete admission and explicit startup approval')
if os.getenv('MODEL100_DATASET_VERSION') != cfg['model100']['dataset_version'] or os.getenv('MODEL100_MODE') != cfg['model100']['mode']:
    raise RuntimeError('CONFIG_DATASET_IDENTITY_MISMATCH')
for key in ('MODEL100_CANONICAL_READER','MODEL100_SCHEMA_FILE','MODEL100_ANALOG_INDEX_FILE','EURUSD_NATIVE_SUPPLEMENT_PROVIDER'):
    if not os.getenv(key):raise RuntimeError('MISSING_RUNTIME_CONTRACT:'+key)
import model
from brain_framework import build_app, get_service_config
app=build_app(model)
if __name__=='__main__':
    import uvicorn
    cfg=get_service_config() or {}
    uvicorn.run('server:app', host='127.0.0.1',
                port=int((cfg.get('service') or {}).get('port',8960)), reload=False)
