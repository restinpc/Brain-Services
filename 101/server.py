"""Standard Brain service entry point; uses existing Brain Framework."""
from __future__ import annotations
import os
import sys
from dotenv import load_dotenv
load_dotenv()
_shared=os.path.join(os.path.dirname(os.path.abspath(__file__)),'..','shared')
sys.path.insert(1,_shared)
sys.path.insert(2,os.path.abspath(os.path.join(_shared,'..')))
import tomllib
from pathlib import Path
cfg = tomllib.loads(Path(__file__).with_name('config.toml').read_text(encoding='utf8'))
service = cfg['service']
# Standard deployment uses the existing Framework SUPER connection and the
# bundled, pinned V2 schema. Explicit overrides still undergo identity checks.
_defaults = {
    'MODEL100_DATASET_VERSION': cfg['model100']['dataset_version'],
    'MODEL100_MODE': cfg['model100']['mode'],
    'MODEL101_CONTEXT_CLOCK': cfg['model100']['context_clock'],
    'MODEL100_ANALOG_DATASET_VERSION': cfg['model100']['analog_dataset_version'],
    'MODEL100_CANONICAL_READER': 'brain_reader:get_context',
    'MODEL100_SCHEMA_FILE': str(Path(__file__).with_name(
        cfg['model100']['schema_file'])),
    'MODEL100_ANALOG_INDEX_FILE': str(Path(__file__).with_name('analogs') / 'full_analogs_09b.jsonl.gz'),
    'EURUSD_NATIVE_SUPPLEMENT_PROVIDER': 'brain_reader:supplementary_snapshot',
}
for key, value in _defaults.items():
    os.environ.setdefault(key, value)
for target, source in [('EURUSD_READ_HOST', 'SUPER_HOST'), ('EURUSD_READ_PORT', 'SUPER_PORT'),
                       ('EURUSD_READ_USER', 'SUPER_USER'), ('EURUSD_READ_PASSWORD', 'SUPER_PASSWORD')]:
    if source in os.environ:
        os.environ.setdefault(target, os.environ[source])
if service['id'] <= 0 or service['id'] == 100 or not 1 <= service['port'] <= 65535:
    raise RuntimeError('UNREGISTERED_MODEL: choose an audited free service ID and port')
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
