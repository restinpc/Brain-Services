from pathlib import Path
import hashlib
import re
EXPECTED='08f5438820bf1b9636c33f02ad1164612c0c7bcf'
def git_blob(data):return hashlib.sha1(b'blob '+str(len(data)).encode()+b'\0'+data).hexdigest()
def generate(source):
    if git_blob(source)!=EXPECTED:raise ValueError('unsupported engine.py; inspect newer solver first')
    s=source.decode(); body=s[s.index('@njit(cache=True, nogil=True, fastmath=False)\ndef _kernel_impl'):s.index('\n@dataclass(frozen=True)\nclass State:')]
    body=body.replace('def _kernel_impl(', 'def _prefix_impl(',1).replace('Z, ids, cap):','Z, ids, cap, stops, captures, snapshot_budget):',1)
    body=body.replace('    for r in range(t):','''    capture_i=0
    used=0
    for r in range(t+1):
        if capture_i<len(stops) and r==stops[capture_i]:
            ptr,idx,val=freeze_columns(W,n)
            used += ptr.nbytes+idx.nbytes+val.nbytes+16*n+256
            if used>snapshot_budget:
                return W,M,ids,n,attempts,accepted,growth,3
            captures.append((r,ptr,idx,val,M[:n].copy(),ids[:n].copy(),attempts,accepted,growth))
            capture_i+=1
        if r==t:break''',1)
    stream=body.replace('def _prefix_impl(', 'def _prefix_stream(',1).replace('stops, captures, snapshot_budget):','stops, snapshot_budget):',1)
    stream=stream.replace('    used=0\n','').replace('            used += ptr.nbytes+idx.nbytes+val.nbytes+16*n+256\n            if used>snapshot_budget:\n                return W,M,ids,n,attempts,accepted,growth,3\n            captures.append((r,ptr,idx,val,M[:n].copy(),ids[:n].copy(),attempts,accepted,growth))','            if ptr.nbytes+idx.nbytes+val.nbytes+16*n+256>snapshot_budget:\n                raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")\n            yield (r,ptr,idx,val,M[:n].copy(),ids[:n].copy(),attempts,accepted,growth)')
    stream=re.sub(r'return W, *M, *ids, *n, *attempts, *accepted, *growth, *(?:1|2|limit)', 'raise RuntimeError("EML_PREFIX_RESOURCE_LIMIT")', stream)
    stream=stream.replace('return W,M,ids,n,attempts,accepted,growth,0','return')
    return '"""Generated from Brain-Services 0c686c2; only prefix capture added."""\nimport numpy as np\nfrom numba import njit\nfrom .engine import reward, EPS\nfrom .storage import matrix_get, matrix_set, row_indices, growth_peak, grow_matrices, freeze_columns\n\n'+body+'\n'+stream
if __name__=='__main__':
    root=Path(__file__).parent
    (root/'shared/brain_eml/prefix_solver.py').write_text(generate((root/'baseline/brain_eml/engine.py').read_bytes()))
