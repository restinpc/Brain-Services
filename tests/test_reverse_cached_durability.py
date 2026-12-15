"""Exercise actual persistence control flow without a database or ML dependencies."""
import ast
import asyncio
import datetime
import pathlib
import unittest
from unittest.mock import AsyncMock
import __future__

SOURCE=pathlib.Path(__file__).resolve().parents[1]/'shared/reverse_learning.py'
tree=ast.parse(SOURCE.read_text(encoding='utf-8'))
original=next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=='ReverseStore')
methods=[n for n in original.body if isinstance(n,ast.AsyncFunctionDef) and n.name in ('train_and_save','maybe_retrain')]
unit=ast.fix_missing_locations(ast.Module(body=[ast.ClassDef(name='Probe',bases=[],keywords=[],body=methods,decorator_list=[])],type_ignores=[]))

class DurabilityTests(unittest.IsolatedAsyncioTestCase):
    def setup_probe(self,cached=True):
        dt=datetime.datetime(2025,1,21,2)
        trainer=AsyncMock(return_value=({'x':1.23456789012345},.97,2,50,cached))
        ns={'asyncio':asyncio,'is_connection_error':lambda error:getattr(error,'transport_failure',False),'datetime':datetime.datetime,'train_at_date':trainer,'train_prebuilt_records':trainer,
            'collect_extremums_back':lambda *a,**k:[(dt,1)],'collect_extremums_forward':lambda *a,**k:[(dt,1)],
            '_seq_codes_cache':{},'_SEQ_CODES_CACHE_MAX':512,'_train_at_date_cache':{},
            '_build_records_from_seq_codes':lambda **k:[object()],'total_precision':lambda *a,**k:.1}
        exec(compile(unit,str(SOURCE),'exec',flags=__future__.annotations.compiler_flag),ns)
        obj=ns['Probe']();obj._universe_cache={};obj.load_universe=AsyncMock(return_value=None)
        obj.reserve_slot=AsyncMock(return_value=True);obj.save_universe=AsyncMock();obj.finish_slot=AsyncMock()
        async def lock(*a):return asyncio.Lock()
        obj._get_train_lock=lock
        args=dict(pair=1,day_flag=0,control_date=dt,params_hash='a'*32,np_simple_rates={},active_codes_at=AsyncMock(return_value=['x']))
        return obj,trainer,args

    async def test_train_and_save_cached_result_is_durable_and_finishes(self):
        obj,trainer,args=self.setup_probe()
        result=await obj.train_and_save(**args)
        self.assertEqual(result,({'x':1.23456789012345},.97))
        self.assertEqual(obj.save_universe.await_count,1)
        self.assertEqual(obj.save_universe.await_args.kwargs['universe'],result[0])
        self.assertEqual(obj.finish_slot.await_args.kwargs['state'],'done')

    async def test_train_and_save_uncached_result_unchanged(self):
        obj,trainer,args=self.setup_probe(False)
        await obj.train_and_save(**args)
        self.assertEqual(obj.save_universe.await_count,1)
        self.assertEqual(obj.finish_slot.await_args.kwargs['state'],'done')

    async def test_fill_cache_keeps_no_database_writes(self):
        for method in ('train_and_save','maybe_retrain'):
            obj,trainer,args=self.setup_probe()
            await getattr(obj,method)(**args,skip_db_writes=True)
            obj.reserve_slot.assert_not_awaited();obj.save_universe.assert_not_awaited();obj.finish_slot.assert_not_awaited()

    async def test_maybe_retrain_cache_hit_persists_owned_result(self):
        obj,trainer,args=self.setup_probe()
        result=await obj.maybe_retrain(**args)
        self.assertEqual(result,({'x':1.23456789012345},.97))
        self.assertEqual(obj.save_universe.await_count,1)
        self.assertEqual(obj.finish_slot.await_args.kwargs['state'],'done')

    async def test_persistence_failure_cannot_finish_done(self):
        for method in ('train_and_save','maybe_retrain'):
            obj,trainer,args=self.setup_probe();obj.save_universe.side_effect=RuntimeError('disk failure')
            with self.assertRaisesRegex(RuntimeError,'disk failure'):await getattr(obj,method)(**args)
            self.assertEqual(obj.finish_slot.await_args.kwargs['state'],'failed')

    async def test_live_reservation_is_not_stolen(self):
        for method in ('train_and_save','maybe_retrain'):
            obj,trainer,args=self.setup_probe();obj.reserve_slot.return_value=False
            with self.assertRaisesRegex(RuntimeError,'ML_TRAINING_PENDING'):await getattr(obj,method)(**args)
            trainer.assert_not_awaited();obj.save_universe.assert_not_awaited();obj.finish_slot.assert_not_awaited()


    async def test_uncertain_universe_commit_does_not_write_failed_or_repeat_training(self):
        for method in ('train_and_save','maybe_retrain'):
            with self.subTest(method=method):
                obj,trainer,args=self.setup_probe()
                durable=({'x':1.23456789012345},.97)
                async def committed(**kwargs):
                    obj.load_universe.return_value=durable
                    raise RuntimeError('DB_CLEANUP_TIMEOUT: transaction outcome must be read back; do not replay writes')
                obj.save_universe.side_effect=committed
                with self.assertRaisesRegex(RuntimeError,'DB_CLEANUP_TIMEOUT'):
                    await getattr(obj,method)(**args)
                obj.finish_slot.assert_not_awaited()
                obj.reserve_slot.return_value=False
                result=await getattr(obj,method)(**args)
                self.assertEqual(result,durable)
                self.assertEqual(trainer.await_count,1)
                self.assertEqual(obj.save_universe.await_count,1)

    async def test_finish_commit_failure_never_overwrites_job_with_failed(self):
        for method in ('train_and_save','maybe_retrain'):
            for error in (RuntimeError('DB_CLEANUP_TIMEOUT: uncertain COMMIT'),RuntimeError('status SQL failed')):
                with self.subTest(method=method,error=str(error)):
                    obj,trainer,args=self.setup_probe()
                    states=[]
                    async def finish(**kwargs):
                        states.append(kwargs['state'])
                        raise error
                    obj.finish_slot.side_effect=finish
                    with self.assertRaises(RuntimeError):await getattr(obj,method)(**args)
                    self.assertEqual(states,['done'])
                    self.assertEqual(obj.save_universe.await_count,1)

    async def test_cancelled_publication_does_not_issue_another_status_write(self):
        for method in ('train_and_save','maybe_retrain'):
            with self.subTest(method=method):
                obj,trainer,args=self.setup_probe()
                obj.save_universe.side_effect=asyncio.CancelledError()
                with self.assertRaises(asyncio.CancelledError):await getattr(obj,method)(**args)
                obj.finish_slot.assert_not_awaited()

    async def test_lost_transport_during_publication_requires_readback(self):
        for method in ('train_and_save','maybe_retrain'):
            with self.subTest(method=method):
                obj,trainer,args=self.setup_probe()
                error=ConnectionError('acknowledgement lost');error.transport_failure=True
                obj.save_universe.side_effect=error
                with self.assertRaises(ConnectionError):await getattr(obj,method)(**args)
                obj.finish_slot.assert_not_awaited()

    async def test_training_failure_still_releases_owned_reservation(self):
        for method in ('train_and_save','maybe_retrain'):
            for error in (ValueError('bad input'),asyncio.CancelledError()):
                with self.subTest(method=method,error=type(error).__name__):
                    obj,trainer,args=self.setup_probe();trainer.side_effect=error
                    with self.assertRaises(type(error)):await getattr(obj,method)(**args)
                    obj.save_universe.assert_not_awaited()
                    self.assertEqual(obj.finish_slot.await_count,1)
                    self.assertEqual(obj.finish_slot.await_args.kwargs['state'],'failed')

    async def test_reporting_failure_does_not_reverse_committed_completion(self):
        for method in ('train_and_save','maybe_retrain'):
            with self.subTest(method=method):
                obj,trainer,args=self.setup_probe()
                def report(message):
                    if 'ml-train' in message:raise ValueError('reporter failed')
                with self.assertRaisesRegex(ValueError,'reporter failed'):
                    await getattr(obj,method)(**args,log_fn=report)
                self.assertEqual(obj.finish_slot.await_count,1)
                self.assertEqual(obj.finish_slot.await_args.kwargs['state'],'done')

if __name__=='__main__':unittest.main()
