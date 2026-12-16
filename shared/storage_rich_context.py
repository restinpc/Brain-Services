"""Lossless Model100 object factoring with compiled byte templates.

Unlike the recursive experiment this assembles canonical JSON bytes directly,
parses the completed context once, and checks original context/group hashes.
An optional byte-bounded immutable blob LRU makes warm/cold costs explicit.
"""
from collections import OrderedDict
import hashlib
import json
if __package__:
    from .model100_h1_features import canonical,digest
    from .storage_payloads import StorageConflict
else:
    from model100_h1_features import canonical,digest
    from storage_payloads import StorageConflict


def _template(value,records):
    chunks=[]
    def literal(raw):
        if chunks and chunks[-1][0]=='l':chunks[-1][1]+=raw
        else:chunks.append(['l',raw])
    def walk(x):
        if isinstance(x,list):
            literal('[')
            for i,item in enumerate(x):
                if i:literal(',')
                if isinstance(item,dict):
                    core={k:v for k,v in item.items() if k!='age_hours'}
                    raw=canonical(core).encode()
                    if len(raw)>=160:
                        sha=hashlib.sha256(raw).hexdigest()
                        if sha in records and records[sha]!=raw:raise StorageConflict('RICH_RECORD_COLLISION')
                        records[sha]=raw
                        # Compile the exact insertion offset once, never parse each
                        # immutable record again while rebuilding adjacent contexts.
                        before={k:v for k,v in core.items() if k<'age_hours'}
                        offset=len(canonical(before).encode())-1
                        chunks.append(['r',sha,'age_hours' in item,canonical(item.get('age_hours')),
                                       offset,bool(before),any(k>'age_hours' for k in core)])
                        continue
                walk(item)
            literal(']')
        elif isinstance(x,dict):
            literal('{')
            for i,k in enumerate(sorted(x)):
                if i:literal(',')
                literal(canonical(k)+':');walk(x[k])
            literal('}')
        else:literal(canonical(x))
    walk(value)
    return chunks


def _render(chunks,records,split_cache=None):
    out=[]
    for token in chunks:
        if token[0]=='l':out.append(token[1].encode());continue
        if token[0]!='r':raise StorageConflict('RICH_TEMPLATE_TOKEN')
        _,identity,has_age,age,offset,before,after=token;raw=records[identity]
        if not has_age:out.append(raw);continue
        if not 1<=offset<len(raw):raise StorageConflict('RICH_RECORD_OFFSET')
        out.append(raw[:offset]+(b',' if before else b'')+b'"age_hours":'+age.encode()+
                   (b',' if not before and after else b'')+raw[offset:])
    return b''.join(out)


class RichContextStore:
    def __init__(self,payload_store,*,cache_bytes=0):
        self.payloads=payload_store
        self.cache_limit=cache_bytes
        self.cache=OrderedDict();self.cache_size=0

    def clear_cache(self):
        self.cache.clear();self.cache_size=0

    def _blobs(self,ids):
        ids=list(dict.fromkeys(ids));missing=[i for i in ids if i not in self.cache]
        loaded=self.payloads.read_blobs(missing)
        out={i:self.cache[i] for i in ids if i in self.cache};out.update(loaded)
        for i in ids:
            if i in self.cache:self.cache.move_to_end(i)
        for i,raw in loaded.items():
            if len(raw)>self.cache_limit:continue
            while self.cache and self.cache_size+len(raw)>self.cache_limit:
                _,removed=self.cache.popitem(last=False);self.cache_size-=len(removed)
            self.cache[i]=raw;self.cache_size+=len(raw)
        return out

    def write_many(self,rows):
        """rows: (logical identity, original metadata, canonical rich object)."""
        rows=list(rows)
        if len(rows)>144:raise ValueError('RICH_WRITE_BATCH_LIMIT')
        records={};contexts=[];total=0
        for key,meta,rich in rows:
            if set(rich['groups'])!=set(rich['group_sha256']):raise ValueError('RICH_GROUP_MAP')
            for group,value in rich['groups'].items():
                if digest(value)!=rich['group_sha256'][group]:raise StorageConflict('RICH_GROUP_SHA')
            total+=len(canonical(rich).encode())
            if total>128*1024**2:raise ValueError('RICH_WRITE_BYTE_LIMIT')
            contexts.append((key,meta,rich,{g:_template(value,records) for g,value in rich['groups'].items()}))
        hashes=list(records)
        ids=self.payloads.put_blobs(records.values());record_ids=dict(zip(hashes,ids))
        templates=[]
        for _,_,_,groups in contexts:
            for chunks in groups.values():
                for t in chunks:
                    if t[0]=='r':t[1]=record_ids[t[1]]
                templates.append(canonical(chunks).encode())
        template_ids=iter(self.payloads.put_blobs(templates))
        for key,meta,rich,groups in contexts:
            header={k:v for k,v in rich.items() if k!='groups'}
            manifest={'version':2,'header':header,'rich_sha256':digest(rich),
                      'groups':{g:next(template_ids) for g in groups}}
            self.payloads.put('model100-rich-v1',key,meta,canonical(manifest).encode())

    def read_many(self,keys,groups=None,*,with_proofs=False):
        rows=self.payloads.get_many('model100-rich-v1',keys)
        manifests=[json.loads(row[1]) if row else None for row in rows]
        selected=[]
        for manifest in manifests:
            if manifest is None:selected.append(None);continue
            if manifest['version']!=2:raise StorageConflict('RICH_MANIFEST_VERSION')
            names=list(manifest['groups']) if groups is None else list(groups)
            if set(names)-set(manifest['groups']):raise ValueError('UNKNOWN_RICH_GROUP')
            selected.append({g:manifest['groups'][g] for g in names})
        raw=self._blobs([i for ref in selected if ref is not None for i in ref.values()])
        templates={i:json.loads(body) for i,body in raw.items()}
        records=self._blobs([t[1] for chunks in templates.values() for t in chunks if t[0]=='r'])
        splits={};rendered={i:_render(chunks,records,splits) for i,chunks in templates.items()}
        out=[]
        for row,manifest,refs in zip(rows,manifests,selected):
            if row is None:out.append(None);continue
            header=manifest['header'];resolved={}
            for g,i in refs.items():
                if hashlib.sha256(rendered[i]).hexdigest()!=header['group_sha256'][g]:
                    raise StorageConflict('RICH_GROUP_READ_SHA')
                resolved[g]=rendered[i]
            fields_raw={k:canonical(value).encode() for k,value in header.items()}
            fields_raw['groups']=b'{'+b','.join(canonical(k).encode()+b':'+resolved[k] for k in sorted(resolved))+b'}'
            body=b'{'+b','.join(canonical(k).encode()+b':'+fields_raw[k] for k in sorted(fields_raw))+b'}'
            if groups is None or set(groups)==set(manifest['groups']):
                if hashlib.sha256(body).hexdigest()!=manifest['rich_sha256']:raise StorageConflict('RICH_CONTEXT_READ_SHA')
            value=(row[0],json.loads(body))
            out.append(value+(manifest['rich_sha256'],) if with_proofs else value)
        return out
