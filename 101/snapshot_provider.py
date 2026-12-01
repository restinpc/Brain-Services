"""Read-only provider for verified exported data; no DB writes, no fitting.
Use immutable snapshots for local preflight. Production requires a fresh B1 reader.
"""
import os,json
from pathlib import Path
from collections import Counter
from export_contract import Context as VerifiedContext, rows, utc, ContractError
from model100_core import Context
from event_layers import Supplement,regime,before_hour

class ExportProvider:
    def __init__(self, feature_file, schema_dir, version, mode, *, quarantine=False):
        self.version,self.mode=version,mode
        self.schema=json.loads(Path(schema_dir,f'{version}_{mode}.json').read_text(encoding='utf8'))
        self.index={};self.rejected=Counter();self.rejected_cutoffs=[]
        # For sample/local use; full matrix needs an indexed on-disk reader, not RAM.
        for raw in rows(feature_file):
            if raw['dataset_version']!=version or raw['mode']!=mode:continue
            try:
                c=VerifiedContext.from_export(raw,self.schema)
            except (ContractError,ValueError,TypeError,KeyError) as e:
                if not quarantine:raise
                reason=type(e).__name__+':'+str(e);self.rejected[reason]+=1;self.rejected_cutoffs.append((raw.get('cutoff_utc'),reason));continue
            if c.cutoff in self.index:raise ContractError('DUPLICATE_CUTOFF')
            self.index[c.cutoff]=c
    def __call__(self,at,mode,version):
        if (mode,version)!=(self.mode,self.version):raise ContractError('EXPORT_IDENTITY')
        c=self.index.get(utc(at))
        if c is None:return None
        values=[c.values[k] for k in self.schema['feature_order']]
        return dict(verified=True,cutoff_utc=c.cutoff,mode=mode,dataset_version=version,
                    schema_hash=c.schema_hash,feature_values=values,missing_masks=[int(v is None) for v in values],rich_context=c.groups)
    def regime_before(self,at):
        r=self(before_hour(at),self.mode,self.version)
        if not r:return None
        return regime(Context(utc(r['cutoff_utc']),r['mode'],r['dataset_version'],r['schema_hash'],tuple(r['feature_values']),tuple(r['missing_masks']),tuple(self.schema['feature_order']),r['rich_context']))

def load_supplement(data_dir,provider=None,*,research_vintage=False):
    p=Path(data_dir)
    def read(name):
        f=p/(name+'.jsonl.gz');return rows(f) if f.is_file() else ()
    return Supplement(read('vlad_reaction_labels'),read('vlad_market_surprise'),read('vlad_mt_rates_h1'),read('calendar_certified_vintages'),getattr(provider,'regime_before',None),research_vintage=research_vintage)
