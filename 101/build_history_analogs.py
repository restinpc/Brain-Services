"""Build native news analog index from one fully SHA-verified history index.
Re-verifies raw records on read by default; all target returns come from exact
adjacent closed H1 contexts. No artificial labels or model fitting.
"""
import argparse,os,json,hashlib,sqlite3,zlib
from pathlib import Path
from history_index import DiskProvider
from model100_store import install_provider,read_context
from model100_analogs import build_from_contexts,save_index
from model100_core import Context
from export_contract import utc

def main():
 p=argparse.ArgumentParser();p.add_argument('--index',required=True);p.add_argument('--version',required=True);p.add_argument('--mode',required=True,choices=['RESEARCH','STRICT_ASOF']);p.add_argument('--schema',required=True);p.add_argument('--output',required=True);p.add_argument('--verified-index-sha256',help='Optional trust only the exact already-verified local index bytes, avoiding duplicate expensive row SHA checks.');a=p.parse_args()
 provider=DiskProvider(a.index,a.schema,a.version,a.mode)
 os.environ.update(MODEL100_MODE=a.mode,MODEL100_DATASET_VERSION=a.version,MODEL100_SCHEMA_FILE=a.schema)
 if a.verified_index_sha256:
  with open(a.index,'rb') as f:actual=hashlib.file_digest(f,'sha256').hexdigest()
  if actual!=a.verified_index_sha256:raise RuntimeError('INDEX_FILE_SHA_MISMATCH')
  # The same immutable index has already admitted each row using every original hash.
  # Decode only needed groups, do not claim independent re-verification of these bytes.
  try:
   from orjson import loads
  except ImportError:loads=json.loads
  names=tuple(provider.schema['feature_order']);sel={name:names.index(name) for name in ('price.close','price.stale')};cnt=0
  def contexts():
   nonlocal cnt
   for at,blob in provider.db.execute('SELECT cutoff,blob FROM ctx ORDER BY cutoff'):
    r=loads(zlib.decompress(blob));v=loads(r['feature_values']) if isinstance(r['feature_values'],str) else r['feature_values'];groups=loads(r['rich_context']) if isinstance(r['rich_context'],str) else r['rich_context'];values=[None]*len(names)
    for k,i in sel.items():values[i]=float.fromhex(v[i]) if isinstance(v[i],str) else v[i]
    cnt+=1
    if cnt%2000==0:print('verified index rows decoded',cnt,flush=True)
    yield Context(utc(at),a.mode,a.version,r['schema_hash'],tuple(values),tuple(int(x is None) for x in values),names,{'news':groups['groups']['news']})
  seq=contexts()
 else:
  install_provider(provider);seq=(read_context(t) for t in provider.dates())
 idx=build_from_contexts(seq);r=save_index(idx,Path(a.output));r['source_verified_index_sha256']=a.verified_index_sha256;r['index_source_meta']=provider.meta
 Path(a.output+'.build.json').write_text(json.dumps(r,indent=2));print(r,flush=True)
if __name__=='__main__':main()
