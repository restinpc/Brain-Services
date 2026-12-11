"""Bounded source hydration through existing dataset engines, off trade path."""
import re
from .contracts import EvidenceError


def identifier(value):
    if not isinstance(value,str) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',value):
        raise EvidenceError('invalid configured source identifier')
    return '`'+value+'`'


async def hydrate(rows,spec,engines):
    lookups=spec.get('lookups',[])
    if not lookups:return rows
    from sqlalchemy import text,bindparam
    result=[dict(row) for row in rows]
    for lookup in lookups:
        selected=[row for row in result if not lookup.get('selector_field') or row.get(lookup['selector_field'])==lookup['selector_value']]
        ids=sorted({int(row[lookup['foreign_key']]) for row in selected})
        columns=lookup.get('columns',{'title':'title','text':'text'})
        if not isinstance(columns,dict) or len(columns)>8:raise EvidenceError('source projection budget')
        table=identifier(lookup['table']);pk=identifier(lookup.get('id_column','id'))
        if lookup.get('schema'):table=identifier(lookup['schema'])+'.'+table
        projection=','.join(identifier(source)+' AS '+identifier(target) for target,source in columns.items())
        engine=engines[lookup.get('engine','vlad')];by_id={}
        for offset in range(0,len(ids),500):
            stmt=text('SELECT '+pk+' AS source_key,'+projection+' FROM '+table+' WHERE '+pk+' IN :ids').bindparams(bindparam('ids',expanding=True))
            async with engine.connect() as conn:
                records=(await conn.execute(stmt,{'ids':ids[offset:offset+500]})).mappings().all()
            for record in records:
                by_id[int(record['source_key'])]={k:(v[:int(spec.get('text_chars',1800))] if isinstance(v,str) else v) for k,v in record.items() if k!='source_key'}
        for row in selected:row.update(by_id.get(int(row[lookup['foreign_key']]),{}))
    return result
