"""Verify representative source membership with the EXISTING frozen NLP.

No fitting, extra NLP model, training-state edits or LLM calls. A changed article
cannot silently inherit its old group. Verification is version cached off-path.
It certifies representative membership, not original ML training participation.
"""
import asyncio
import hashlib
import io
from brain_explanations.contracts import digest,EvidenceError

_artifact=None
_artifact_sha=None


async def records(dataset,*,engines,previous):
    import model
    import joblib
    from sqlalchemy import text
    from brain_framework import get_service_config
    global _artifact,_artifact_sha
    config=get_service_config() or {};cfg=model._nlp_cfg();signature=model._signature(cfg)
    table=str(config.get('dataset',{}).get('enriched_table') or 'vlad_news_algo_events')+'_artifact'
    from brain_explanations.projection import identifier
    async with engines['vlad'].connect() as conn:
        row=(await conn.execute(text('SELECT signature,sha256 FROM '+identifier(table)+" WHERE artifact_key='main'"))).first()
    if not row or str(row[0])!=signature:raise EvidenceError('frozen NLP version unavailable')
    sha=str(row[1])
    if sha!=_artifact_sha:
        async with engines['vlad'].connect() as conn:
            blob_row=(await conn.execute(text('SELECT blob_data FROM '+identifier(table)+" WHERE artifact_key='main' AND signature=:signature AND sha256=:sha"),{'signature':signature,'sha':sha})).first()
        if not blob_row:raise EvidenceError('frozen artifact changed during read')
        blob=bytes(blob_row[0])
        if hashlib.sha256(blob).hexdigest()!=sha:raise EvidenceError('frozen NLP artifact checksum')
        _artifact=await asyncio.to_thread(joblib.load,io.BytesIO(blob));_artifact_sha=sha
    result=[dict(r) for r in dataset];pending=[]
    for row in result:
        identity=digest([row.get('title'),row.get('text'),row.get('event_type'),sha])
        old=previous.get('vlad_news_algo_events:'+str(row.get('id')),{}).get('cells',{})
        if old.get('source_content_sha256')==identity:
            row['source_membership_status']=old.get('source_membership_status')
        else:pending.append(row)
        row['source_content_sha256']=identity;row['frozen_nlp_sha256']=sha
        row['source_membership_role']='representative_not_proven_training_observation'
    for offset in range(0,len(pending),64):
        batch=pending[offset:offset+64]
        _,labels,_,topics,_=await asyncio.to_thread(model._transform_rows,batch,_artifact,cfg)
        for i,row in enumerate(batch):
            group=f't{int(topics[i]):02d}|e{int(labels[i]):02d}'
            row['source_membership_status']='verified_frozen_transform' if group==row.get('event_type') else 'source_revision_mismatch'
    return result
