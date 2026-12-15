# Frozen from Brain-Services ceef880eb29289beec2d55f9af34391bf278f5ea
# shared/brain_eml/init_batch.py Git blob a536472a6d5fefb02ff630ee01b4dd0f305e0b57
from pathlib import Path
import tomllib

RUNTIME_KEYS=frozenset(('init_optimized','init_workers','init_snapshot_mib','init_per_worker_mib','init_pool_memory_mib','init_host_reserve_mib'))

def runtime_settings(model):
    # Separate operational TOML preserves the old MODEL_CACHE_VERSION, which
    # hashes config.toml and model.py byte-for-byte. Existing valid checkpoints
    # remain usable without aliasing or re-keying them.
    if not getattr(model,'USE_EML_VALUES',False):return {}
    path=Path(model.__file__).with_name('eml_init.toml')
    if not path.is_file():return {}
    cfg=tomllib.loads(path.read_text(encoding='utf-8')).get('eml',{})
    if not isinstance(cfg,dict) or set(cfg)-RUNTIME_KEYS or type(cfg.get('init_optimized',False)) is not bool:
        raise ValueError('invalid EML Init runtime configuration')
    for key,value in cfg.items():
        if key!='init_optimized' and (type(value) is not int or value<1):raise ValueError('invalid EML Init option '+key)
    return cfg
