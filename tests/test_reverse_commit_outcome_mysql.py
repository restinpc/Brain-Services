"""Real isolated commits plus acknowledgement faults in both publication paths.

No production connection or real training input is used. Deterministic trainer
fixtures isolate publication ownership from neural mathematics.
"""
import asyncio
from datetime import datetime
import json
import os
from pathlib import Path
import sys
from unittest.mock import AsyncMock, patch
import uuid


def main():
    socket=os.environ.get('BRAIN_FLOAT_TEST_SOCKET','')
    if not socket.startswith('/tmp/'):
        raise RuntimeError('EXPLICIT_ISOLATED_MYSQL_SOCKET_REQUIRED')
    import pymysql
    control=pymysql.connect(user='root',unix_socket=socket,autocommit=True)
    with control.cursor() as q:
        q.execute('SELECT @@server_uuid,@@skip_networking,@@log_bin')
        identity=q.fetchone()
        if identity[0]!='47ab8db2-f599-11f1-9d40-b083fe2f5e41' or identity[1:]!=(1,0):
            raise RuntimeError('EXPECTED_OFFLINE_LAB_REQUIRED')
        database='brain_reverse_outcome_'+uuid.uuid4().hex
        q.execute('CREATE DATABASE `'+database+'`')
    control.close()
    sys.path[:0]=[str(Path(__file__).resolve().parents[1]/'shared'),str(Path(__file__).parent)]
    from sqlalchemy import text
    from sqlalchemy.engine import URL
    from sqlalchemy.ext.asyncio import create_async_engine
    import reverse_learning as rl
    from test_reverse_cached_durability import DurabilityTests

    async def exercise():
        engine=create_async_engine(URL.create('mysql+aiomysql',username='root',database=database,
            query={'unix_socket':socket}),pool_size=2,max_overflow=0,pool_pre_ping=True)
        checks=[]
        try:
            for index,(method,phase) in enumerate((m,p) for m in ('train_and_save','maybe_retrain')
                                                 for p in ('universe','completion')):
                store=rl.ReverseStore(engine,port=8942)
                await store.ensure_tables()
                # Reuse the accepted exact-method fixture for deterministic ML
                # inputs; all database methods below are the real ReverseStore.
                probe,trainer,args=DurabilityTests().setup_probe()
                args['control_date']=datetime(2025,1,21,2,index)
                for name in ('reserve_slot','save_universe','finish_slot','load_universe'):
                    setattr(probe,name,getattr(store,name))
                save=probe.save_universe
                finish=probe.finish_slot
                states=[]
                async def publish(**kwargs):
                    await save(**kwargs)
                    if phase=='universe':
                        raise RuntimeError('DB_CLEANUP_TIMEOUT: lost universe COMMIT acknowledgement')
                async def complete(**kwargs):
                    states.append(kwargs['state'])
                    await finish(**kwargs)
                    if phase=='completion' and kwargs['state']=='done':
                        raise RuntimeError('DB_CLEANUP_TIMEOUT: lost completion COMMIT acknowledgement')
                probe.save_universe=publish
                probe.finish_slot=complete
                try:
                    await getattr(probe,method)(**args)
                except RuntimeError as error:
                    assert str(error).startswith('DB_CLEANUP_TIMEOUT:'),str(error)
                else:
                    raise AssertionError('ACKNOWLEDGEMENT_FAULT_NOT_PROPAGATED')
                # A fresh connection proves durable state independently of the
                # in-memory universe cache and of the injected observer error.
                async with engine.connect() as conn:
                    job=(await conn.execute(text('SELECT state FROM `'+store.jobs_table+'` '
                        'WHERE control_date=:date'),{'date':args['control_date']})).scalar_one()
                    row=(await conn.execute(text('SELECT universe_json,precision_val FROM `'+store.universe_table+'` '
                        'WHERE control_date=:date'),{'date':args['control_date']})).one()
                assert job==('running' if phase=='universe' else 'done'),(method,phase,job,states)
                assert states==([] if phase=='universe' else ['done']),(method,phase,states)
                # Use the real store reader with its cache cleared only in this
                # test object, not any production process or SQL cache.
                store._universe_cache.clear()
                loaded=await store.load_universe(pair=args['pair'],day_flag=args['day_flag'],
                    control_date=args['control_date'],params_hash=args['params_hash'])
                # The existing save_universe ABI rounds JSON weights to six
                # decimals before compression. This patch does not change it.
                assert loaded==({'x':1.234568},.97),(method,phase,loaded)
                assert trainer.await_count==1
                checks.append({'method':method,'fault_after_commit':phase,'durable_job':job,
                               'status_writes':states,'universe_readback_exact':True})
            assert engine.sync_engine.pool.checkedout()==0
            print(json.dumps({'status':'PASS','checks':checks,'pool_checkedout':0,
                              'isolated_uuid':identity[0],'production_database_connections':0}))
        finally:
            await engine.dispose()
    asyncio.run(exercise())


if __name__=='__main__':main()
