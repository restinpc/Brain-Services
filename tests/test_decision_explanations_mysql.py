"""Explicit isolated MySQL integration. Refuses any non-loopback/test port.

Run with BRAIN_EXPLANATION_TEST_MYSQL=mysql+aiomysql://root@127.0.0.1:33641/brain
Never uses production transport or Framework credentials.
"""
import asyncio
import json
import os
from pathlib import Path
import sys
import unittest
from urllib.parse import urlparse
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'shared'))
from brain_explanations.contracts import canonical,digest,EvidenceError
from brain_explanations.store import ArtifactStore
from brain_explanations.queue import Queue
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from explanation_lab import checked_dsn,check_database
DSN=checked_dsn()


@unittest.skipUnless(DSN,'explicit isolated MySQL DSN required')
class MySQLTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.engine=create_async_engine(DSN)
        await check_database(self.engine)
        async with self.engine.begin() as conn:
            for table in ('brain_signal_explanation','brain_trade_history','brain_explanation_artifact'):
                await conn.execute(text('DELETE FROM brain.'+table))

    async def asyncTearDown(self):await self.engine.dispose()

    async def seed(self,count=1):
        evidence={'signal':{'pair':1,'day':0,'model':999,'signal_id':1,'bar_date':'2026-01-01T00:00:00Z',
            'generation':'a'*64,'score':-1,'instrument':'EUR/USD','decision_at':'2026-01-01T00:00:00Z'},
            'trace_reconciled':True,'components':[]}
        async with self.engine.begin() as conn:
            for _ in range(count):
                await conn.execute(text('INSERT INTO brain.brain_trade_history (explanation_evidence,explanation_port,explanation_pending) VALUES (:raw,8942,1)'),{'raw':canonical(evidence).decode()})
        return evidence

    async def test_published_rows_are_distinct_and_retry_is_idempotent(self):
        await self.seed(2)
        async with self.engine.begin() as conn:
            await conn.execute(text('UPDATE brain.brain_trade_history SET explanation_port=0'))
        queue=Queue(self.engine,writer=True)
        await asyncio.gather(queue.ingest(0),queue.ingest(0))
        async with self.engine.connect() as conn:
            self.assertEqual(2,(await conn.execute(text('SELECT COUNT(*) FROM brain.brain_signal_explanation'))).scalar())
        job=await queue.claim(0)
        self.assertIsNotNone(job['evidence']['signal']['published_history_id'])
        self.assertTrue(await queue.complete(job,{'text':'Saved publication comment'}))
        self.assertEqual(0,await queue.ingest(0))

    async def test_immutable_artifact(self):
        store=ArtifactStore(self.engine,writer=True)
        key=await store.put('test','same',{'one':1});self.assertEqual({'one':1},await store.get(key))
        self.assertEqual(key,await store.put('test','same',{'one':1}))
        with self.assertRaises(EvidenceError):await store.put('test','same',{'one':2})
        with self.assertRaises(EvidenceError):await ArtifactStore(self.engine).put('x','y',{})

    async def test_corrupted_artifact_rejected(self):
        store=ArtifactStore(self.engine,writer=True);key=await store.put('test','a',{'x':1})
        async with self.engine.begin() as conn:await conn.execute(text('UPDATE brain.brain_explanation_artifact SET payload=:bad WHERE artifact_key=:key'),{'bad':b'bad','key':key})
        with self.assertRaises(Exception):await store.get(key)

    async def test_deduplicated_logical_decision(self):
        await self.seed(4);queue=Queue(self.engine,writer=True)
        await asyncio.gather(queue.ingest(8942),queue.ingest(8942))
        async with self.engine.connect() as conn:
            self.assertEqual(1,(await conn.execute(text('SELECT COUNT(*) FROM brain.brain_signal_explanation'))).scalar())
            self.assertEqual(4,(await conn.execute(text('SELECT COUNT(*) FROM brain.brain_trade_history WHERE explanation_pending=0'))).scalar())

    async def test_competing_leases(self):
        await self.seed();queue=Queue(self.engine,writer=True);await queue.ingest(8942)
        jobs=await asyncio.gather(*(queue.claim(8942) for _ in range(4)))
        actual=[j for j in jobs if j];self.assertEqual(1,len(actual))
        result={'text':'Комментарий'}
        self.assertFalse(await queue.complete({**actual[0],'token':'wrong'},result))
        self.assertTrue(await queue.complete(actual[0],result))
        self.assertFalse(await queue.complete(actual[0],result))
        self.assertIsNone(await queue.claim(8942))

    async def test_expired_worker_cannot_commit(self):
        await self.seed();queue=Queue(self.engine,writer=True);await queue.ingest(8942);old=await queue.claim(8942)
        async with self.engine.begin() as conn:await conn.execute(text('UPDATE brain.brain_signal_explanation SET lease_until=TIMESTAMPADD(SECOND,-1,UTC_TIMESTAMP(6))'))
        new=await queue.claim(8942);self.assertNotEqual(old['token'],new['token'])
        self.assertFalse(await queue.complete(old,{'old':1}));self.assertTrue(await queue.complete(new,{'new':1}))

    async def test_child_cannot_write(self):
        queue=Queue(self.engine,writer=False)
        for action in (queue.ingest(8942),queue.claim(8942)):
            with self.assertRaises(EvidenceError):await action

    async def test_retry_backoff(self):
        await self.seed();q=Queue(self.engine,writer=True);await q.ingest(8942);job=await q.claim(8942)
        self.assertTrue(await q.retry(job,TimeoutError()))
        self.assertIsNone(await q.claim(8942))
        async with self.engine.connect() as conn:
            row=(await conn.execute(text('SELECT attempts,last_error FROM brain.brain_signal_explanation'))).first()
            self.assertEqual((1,'TimeoutError'),tuple(row))


if __name__=='__main__':unittest.main()
