"""Resolve immutable V2 generations without changing their identities or payloads."""
import copy
import json


def parsed(value):
    return json.loads(value) if isinstance(value, (str, bytes)) else value


def compatible_schema(left, right):
    # Transport capacity is not a feature definition. All other fields, order,
    # clocks, aggregation policies, groups and missing-value rules must match.
    left, right = copy.deepcopy(left), copy.deepcopy(right)
    for schema in (left, right):
        schema.get('rich_contract', {}).pop('max_bytes', None)
    return left == right


def resolve_generations(records, requested='AUTO_COMPATIBLE', pinned_schema=None):
    rows = {}
    for record in records:
        row = dict(record)
        row['schema'] = parsed(row['schema_json'])
        row['state'] = parsed(row.get('status_json')) or {}
        rows[row['dataset_version']] = row
    if requested == 'AUTO_COMPATIBLE':
        candidates = [r for r in rows.values()
                      if r['state'].get('enabled') is not False
                      and (pinned_schema is None or compatible_schema(r['schema'], pinned_schema))]
        if not candidates:
            raise ValueError('NO_COMPATIBLE_V2_GENERATION')
        requested = max(candidates, key=lambda r: r['dataset_version'])['dataset_version']
    if requested not in rows:
        raise ValueError('V2_GENERATION_NOT_REGISTERED')
    root = rows[requested]
    if pinned_schema is not None and not compatible_schema(root['schema'], pinned_schema):
        raise ValueError('V2_FEATURE_CONTRACT_CHANGED')
    chain, seen = [], set()
    while requested:
        if requested in seen:
            raise ValueError('V2_LINEAGE_CYCLE')
        seen.add(requested)
        if requested not in rows:
            raise ValueError('V2_LINEAGE_PARENT_MISSING')
        row = rows[requested]
        if not compatible_schema(row['schema'], root['schema']):
            raise ValueError('V2_LINEAGE_FEATURE_CONTRACT_CHANGED')
        chain.append(row)
        requested = row['state'].get('history_source_version')
    return chain
