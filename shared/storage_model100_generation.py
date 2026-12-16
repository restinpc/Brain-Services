"""Prepare a new immutable writer generation; never re-pin an old code hash."""
import copy
import re
from .model100_h1_features import digest,clock,canonical
from .model100_feature_store import parsed
from .model100_context_versions import resolve_generations


def generation_record(previous,registry,dataset,code_sha256,rich_contract):
    if not isinstance(dataset,str) or not re.fullmatch(r'model100-h1-v2full-[A-Za-z0-9_-]{1,44}',dataset):
        raise ValueError('INVALID_STORAGE_GENERATION')
    if dataset<=previous['dataset_version']:raise ValueError('GENERATION_MUST_ADVANCE')
    if not re.fullmatch('[0-9a-f]{64}',code_sha256):raise ValueError('INVALID_BUILDER_SHA')
    schema=parsed(previous['schema_json']);state=copy.deepcopy(parsed(previous['status_json']) or {})
    if digest(schema)!=previous['schema_hash']:raise ValueError('REGISTRY_SCHEMA_HASH_MISMATCH')
    if schema.get('rich_contract')!=rich_contract:raise ValueError('STORAGE_FEATURE_CONTRACT_CHANGED')
    if state.get('enabled') is False:raise ValueError('DISABLED_PARENT_GENERATION')
    if not clock(state.get('bootstrap_end_utc')):raise ValueError('BOOTSTRAP_BOUNDARY_REQUIRED')
    state.update(history_source_version=previous['dataset_version'],enabled=True,lanes={})
    state.pop('last_lane',None)
    record={k:previous[k] for k in ('mode','schema_hash','schema_json','builder_version')}
    record.update(dataset_version=dataset,builder_code_sha256=code_sha256,
                  last_run_at_utc=None,last_status='STORAGE_GENERATION_PREPARED',status_json=canonical(state))
    if any(r['dataset_version']==dataset and r['mode']==record['mode'] for r in registry):
        raise ValueError('IMMUTABLE_GENERATION_ALREADY_REGISTERED')
    # Validate the complete chain, including schema compatibility and cycles.
    resolve_generations([r for r in registry if r['mode']==record['mode']]+[record],dataset,schema)
    return record
