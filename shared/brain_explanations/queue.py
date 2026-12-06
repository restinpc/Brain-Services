"""One typed job per logical saved decision, using the existing Brain SQL pool.

No DDL at runtime. MySQL 5.7-compatible CAS leases, immutable input, bounded
attempts. A worker that loses its lease cannot commit or release another owner.
"""
import json
import uuid
from .contracts import EvidenceError, canonical, digest, signal_key, decision_identity

TABLE='brain.brain_signal_explanation'


class Queue:
    def __init__(self, engine, *, writer=False, producer=None, outbox_engine=None, lease_seconds=180, max_attempts=3, target_signal_ids=None):
        self.target_signal_ids=None if target_signal_ids is None else frozenset(int(x) for x in target_signal_ids)
        self.engine=engine;self.writer=writer;self.lease_seconds=lease_seconds;self.max_attempts=max_attempts
        self.producer=writer if producer is None else producer;self.outbox_engine=outbox_engine or engine

    def require_writer(self):
        if not self.writer:raise EvidenceError('children cannot enqueue or generate')

    def require_producer(self):
        if not self.producer:raise EvidenceError('only B1 may generate shared explanations')

    async def enqueue(self,evidence,port,*,trade_history_id=None):
        """The same durable job for Predict and trade; no invented trade row."""
        self.require_writer()
        if self.target_signal_ids is not None and evidence.get('signal',{}).get('signal_id') not in self.target_signal_ids:
            raise EvidenceError('signal outside explanation rollout targets')
        from sqlalchemy import text
        encoded=canonical(evidence)
        if len(encoded)>2097152:raise EvidenceError('decision evidence budget')
        document=json.loads(encoded);identity=decision_identity(document)
        document['signal']['decision_fingerprint']=identity
        key=signal_key(document['signal']);sha=digest(document)
        if type(port) is not int or not (1024<=port<=65535 or (port==0 and document['signal'].get('published_history_id'))):raise EvidenceError('invalid evidence service port')
        async with self.engine.begin() as conn:
            await conn.execute(text('INSERT INTO '+TABLE+' (signal_key,trade_history_id,service_port,identity_sha256,evidence_sha256,evidence,status,next_attempt_at) VALUES (:key,:id,:port,:identity,:sha,:raw,\'pending\',UTC_TIMESTAMP(6)) ON DUPLICATE KEY UPDATE signal_key=signal_key'),
                {'key':key,'id':trade_history_id,'port':port,'identity':identity,'sha':sha,'raw':canonical(document).decode()})
            saved=(await conn.execute(text('SELECT identity_sha256,service_port FROM '+TABLE+' WHERE signal_key=:key'),{'key':key})).first()
            if not saved or saved[0]!=identity or saved[1]!=port:raise EvidenceError('decision identity collision')
            if trade_history_id is not None:
                await conn.execute(text('UPDATE '+TABLE+' SET trade_history_id=COALESCE(trade_history_id,:id) WHERE signal_key=:key'),{'id':trade_history_id,'key':key})
        return key

    async def ingest(self, port, limit=4):
        self.require_writer()
        from sqlalchemy import text
        async with self.outbox_engine.connect() as conn:
            rows=(await conn.execute(text('SELECT id,explanation_evidence FROM brain.brain_trade_history WHERE explanation_port=:port AND explanation_pending=1 ORDER BY id LIMIT :limit'),{'port':port,'limit':min(16,max(1,limit))})).all()
        for history_id,raw in rows:
            try:
                document=json.loads(raw)
                if port==0:document['signal']['published_history_id']=int(history_id)
                key=await self.enqueue(document,port,trade_history_id=history_id);pending=0
            except (ValueError,TypeError,KeyError):
                key=None;pending=2
            # Canonical commit precedes local acknowledgement. A lost response
            # retries the same immutable identity; no distributed transaction.
            async with self.outbox_engine.begin() as local:
                await local.execute(text('UPDATE brain.brain_trade_history SET explanation_pending=:pending,explanation_key=:key WHERE id=:id AND explanation_pending=1'),{'pending':pending,'key':key,'id':history_id})
        return len(rows)

    async def claim(self, port):
        self.require_producer()
        from sqlalchemy import text
        token=uuid.uuid4().hex
        async with self.engine.begin() as conn:
            row=(await conn.execute(text('SELECT signal_key FROM '+TABLE+' WHERE service_port=:port AND ((status=\'pending\' AND next_attempt_at<=UTC_TIMESTAMP(6)) OR (status=\'leased\' AND lease_until<UTC_TIMESTAMP(6))) ORDER BY created_at,signal_key LIMIT 1'),{'port':port})).first()
            if not row:return None
            changed=await conn.execute(text('UPDATE '+TABLE+' SET status=\'leased\',lease_token=:token,lease_until=TIMESTAMPADD(SECOND,:lease,UTC_TIMESTAMP(6)),attempts=attempts+1 WHERE signal_key=:key AND ((status=\'pending\' AND next_attempt_at<=UTC_TIMESTAMP(6)) OR (status=\'leased\' AND lease_until<UTC_TIMESTAMP(6)))'),
                {'token':token,'lease':self.lease_seconds,'key':row[0]})
            if changed.rowcount!=1:return None
            result=(await conn.execute(text('SELECT signal_key,evidence,evidence_sha256,attempts FROM '+TABLE+' WHERE signal_key=:key AND lease_token=:token'),{'key':row[0],'token':token})).first()
        key,raw,sha,attempts=result;evidence=json.loads(raw)
        if digest(evidence)!=sha:raise EvidenceError('queue input hash mismatch')
        return {'key':key,'token':token,'evidence':evidence,'attempts':attempts}

    async def complete(self, job, result):
        self.require_producer()
        from sqlalchemy import text
        raw=canonical(result)
        if len(raw)>2097152:raise EvidenceError('result budget exceeded')
        async with self.engine.begin() as conn:
            change=await conn.execute(text('UPDATE '+TABLE+' SET status=\'ready\',result=:raw,result_sha256=:sha,lease_token=NULL,lease_until=NULL,completed_at=UTC_TIMESTAMP(6) WHERE signal_key=:key AND status=\'leased\' AND lease_token=:token AND lease_until>=UTC_TIMESTAMP(6)'),
                {'raw':raw.decode(),'sha':digest(result),'key':job['key'],'token':job['token']})
            return change.rowcount==1

    async def retry(self,job,error):
        self.require_producer()
        from sqlalchemy import text
        async with self.engine.begin() as conn:
            # Error class only. Never persist URLs, driver diagnostics or secrets.
            change=await conn.execute(text('UPDATE '+TABLE+' SET status=\'pending\',lease_token=NULL,lease_until=NULL,next_attempt_at=TIMESTAMPADD(SECOND,:delay,UTC_TIMESTAMP(6)),last_error=:error WHERE signal_key=:key AND lease_token=:token AND lease_until>=UTC_TIMESTAMP(6)'),
                {'delay':min(1800,30*2**min(job['attempts'],5)),'error':type(error).__name__[:64],'key':job['key'],'token':job['token']})
            return change.rowcount==1
