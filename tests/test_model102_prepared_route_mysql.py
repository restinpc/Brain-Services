"""Synthetic PHP -> HTTP proxy -> EML -> private checkpoints/socket MySQL.

No production endpoint/configuration/history. Requires an explicit offline test
socket and BRAIN_SERVER_TEST_ROOT. Exit/failure is never converted to a skip.
"""
import asyncio,json,os,pathlib,secrets,socket,sys,tempfile,threading
from types import SimpleNamespace
ROOT=pathlib.Path(__file__).resolve().parents[1]
sys.path[:0]=[str(ROOT/'shared'),str(ROOT/'tests')]

async def main():
    import pymysql,uvicorn
    from fastapi import FastAPI,Request
    from sqlalchemy import text
    from sqlalchemy.engine import URL
    from sqlalchemy.ext.asyncio import create_async_engine
    import cache_helper,request_runtime
    from brain_eml import prepared_runtime
    from test_model102_parallel_state import Model102ParallelTests
    from test_request_runtime_20261213 import framework
    dbsocket=os.environ.get('BRAIN_FLOAT_TEST_SOCKET','')
    assert dbsocket.startswith('/tmp/'),'Explicit isolated socket required'
    core=pathlib.Path(os.environ['BRAIN_SERVER_TEST_ROOT'])/'public_html/engine/core'
    control=pymysql.connect(user='root',unix_socket=dbsocket,autocommit=True)
    with control.cursor() as cursor:
        cursor.execute('SELECT @@skip_networking,@@log_bin');assert cursor.fetchone()==(1,0)
    schema='brain_eml_route_lab_'+secrets.token_hex(5)
    with control.cursor() as cursor:cursor.execute('CREATE DATABASE `'+schema+'`')
    fixture=Model102ParallelTests();fixture.setUp()
    fixture.patches[0].stop() # Use actual checkpoint I/O in this private directory.
    lab=tempfile.TemporaryDirectory(prefix='brain-eml-route-');directory=pathlib.Path(lab.name)
    report=pathlib.Path(os.environ['HOME'])/('route-evidence-'+directory.name)
    report.mkdir(mode=0o700)
    model=fixture.m
    model.SETTINGS.update(backend='sparse_numba',max_memory_mib=64,
        state_cache_directory=str(directory/'checkpoints'),state_cache_min_free_mib=0)
    metrics=dict(computations=0,checkpoint_writes=0,publications=0)
    engine=create_async_engine(URL.create('mysql+aiomysql',username='root',database=schema,
        query={'unix_socket':dbsocket}),pool_size=3,max_overflow=0,pool_pre_ping=True)
    coordinators=[framework()['_RuntimeCoordinator'](980102,model_limit=2) for _ in range(2)]
    servers=[];tasks=[];owned_php=set();observer=None;hold=threading.Event();hold.set();entered=threading.Event()
    try:
        jobs=[(73,0,'0'),(97,1,'1')]
        expected={j:model.model([],fixture.dataset,fixture.dates[j[0]],var=j[1],param=j[2],dataset_index=fixture.di) for j in jobs}
        model._STATES.clear()
        old_count=len(list((directory/'checkpoints').glob('*.npz')))
        metadata=prepared_runtime.install(model);assert metadata is not None
        oldsave=model.StateCheckpoints._save
        def save(checkpoints,*args):
            assert checkpoints.root==directory/'checkpoints'
            oldsave(checkpoints,*args);metrics['checkpoint_writes']+=1
        model.StateCheckpoints._save=save
        await cache_helper.ensure_cache_table(engine)
        ports=[]
        for _ in range(2):
            with socket.socket() as reserve:reserve.bind(('127.0.0.1',0));ports.append(reserve.getsockname()[1])
        proxy_state=SimpleNamespace(cache_upstream_url=f'http://127.0.0.1:{ports[0]}',
            CACHE_UPSTREAM_TIMEOUT=900,runtime_coordinator=coordinators[1])
        async def compute(hour,var,param):
            metrics['computations']+=1
            def fit():
                entered.set()
                assert hold.wait(5)
                return model.model([],fixture.dataset,fixture.dates[hour],var=var,param=param,dataset_index=fixture.di)
            result=await coordinators[0].run_model(fit)
            metrics['publications']+=1
            return result
        for index in range(2):
            app=FastAPI()
            from test_model102_middleware_disconnect import install_model102_middleware
            install_model102_middleware(app,model)
            def endpoint(owner):
                @request_runtime.request_budget(lambda error:None,timeout=900,work_timeout=900)
                async def values(request:Request,date:str,var:int=0,param:str='0',pair:int=1,day:int=0,type:int=0,_cache_hop:int=0):
                    from datetime import datetime
                    hour=int((datetime.fromisoformat(date)-fixture.start).total_seconds()//3600)
                    if not owner:
                        payload=await framework()['_proxy_values_to_brain1'](proxy_state,pair=pair,day=day,date=date,calc_type=type,calc_var=var,param=param)
                        return {'status':'ok','payLoad':payload}
                    return await cache_helper.cached_values(engine,'model102-synthetic-lab',pair,day,date,
                        dict(type=type,var=var,param=param),lambda:compute(hour,var,param))
                return values
            app.add_api_route('/values',endpoint(index==0),methods=['GET'])
            service=uvicorn.Server(uvicorn.Config(app,host='127.0.0.1',port=ports[index],log_level='error',access_log=False))
            servers.append(service);tasks.append(asyncio.create_task(service.serve()))
        while not all(s.started for s in servers):
            assert not any(t.done() for t in tasks),'Isolated HTTP startup failed'
            await asyncio.sleep(.01)
        async def observe_tasks():
            while True:
                await asyncio.sleep(2)
                stacks=[]
                for task in asyncio.all_tasks():
                    chain=[];current=task.get_coro()
                    while current is not None:
                        frame=getattr(current,'cr_frame',getattr(current,'gi_frame',None))
                        if frame is not None:chain.append([pathlib.Path(frame.f_code.co_filename).name,frame.f_code.co_name,frame.f_lineno])
                        current=getattr(current,'cr_await',getattr(current,'gi_yieldfrom',None))
                    stacks.append(dict(name=task.get_name(),cancelling=task.cancelling(),chain=chain))
                (report/'async-stacks.json').write_text(json.dumps(stacks))
        observer=asyncio.create_task(observe_tasks())
        print(json.dumps({'stage':'route_ready','lab':str(directory),'evidence':str(report),'ports':ports}),flush=True)
        # Actual PHP admission and cURL; relocate only its temporary-file ABI.
        source=(core/'neuronet_python.php').read_text()
        source=source[source.index('public static function service_capacity('):]
        source=source[:source.index('//------------------------------------------------------------------------------',source.index('public function service_json_request('))]
        source=source.replace("'/tmp/brain_",repr(str(directory))[:-1]+"/brain_")
        (directory/'lifecycle').mkdir();php=directory/'probe.php'
        php.write_text("<?php\nclass BrainSyncRoleBootstrap {static function active(){return true;}static function modelLifecycleDirectory(){return "+repr(str(directory/'lifecycle'))+";}}\nclass BrainDependencySample {static function record(...$args){}} class engine {static function log(...$args){}}\nrequire_once "+repr(str(core/'BrainServiceAdmissionTimeout.php'))+";\nclass Probe {public $neuronetId=980102;protected static $id=980102;"+source.replace('__DIR__',repr(str(core)))+"}\necho json_encode((new Probe)->service_json_request($argv[1]));")
        capacity=dict(service_id=980102,pid=os.getpid(),port=ports[1],http_inflight_limit=int(os.environ.get('BRAIN_EML_ROUTE_TEST_PHP_LIMIT','10')),model_compute_concurrency=2,model_queue_limit=8,values_request_timeout=900)
        (directory/'brain_python_service_980102.json').write_text(json.dumps(capacity))
        async def php_request(job):
            from urllib.parse import urlencode
            task=asyncio.current_task();owned_php.add(task)
            try:
                hour,var,param=job
                url=f'http://127.0.0.1:{ports[1]}/values?'+urlencode(dict(pair=1,day=0,date=fixture.dates[hour].isoformat(),type=0,var=var,param=param))
                process=await asyncio.create_subprocess_exec('php',str(php),url,stdout=asyncio.subprocess.PIPE,stderr=asyncio.subprocess.PIPE)
                out,error=await process.communicate();assert process.returncode==0,error.decode()
                answer=json.loads(out);assert answer['status']=='ok',answer
                return answer['payLoad']
            finally:owned_php.discard(task)
        for job in jobs:
            cold=await php_request(job);warm=await php_request(job)
            encoded=cache_helper._rj_decode(cache_helper._rj_encode(expected[job]))
            assert cold==expected[job] and warm==encoded
        assert metrics['checkpoint_writes']==0,'Old generation checkpoints were needlessly rebuilt'
        assert len(list((directory/'checkpoints').glob('*.npz')))==old_count
        before=metrics.copy();cold_jobs=[(73,0,'2'),(97,1,'2')]
        answers=await asyncio.gather(*(php_request(cold_jobs[i%2]) for i in range(9)))
        assert all(answers) and metrics['computations']-before['computations']==2
        assert metrics['checkpoint_writes']==2 and metrics['publications']-before['publications']==2
        # A short HTTP observer cannot cancel useful shared training/publication.
        import httpx
        async with httpx.AsyncClient(trust_env=False,timeout=5) as client:
            for position,job in enumerate([(73,1,'0'),(97,0,'0')]):
                hour,var,param=job;before=metrics.copy();entered.clear();hold.clear()
                query=dict(pair=1,day=0,date=fixture.dates[hour].isoformat(),type=0,var=var,param=param)
                caller=asyncio.create_task(client.get(f'http://127.0.0.1:{ports[1]}/values',params=query,
                    headers={'X-Brain-Timeout':'.3'}))
                start=asyncio.get_running_loop().time()
                while not entered.is_set():
                    assert asyncio.get_running_loop().time()-start<2,'Cancelled observer never reached training'
                    await asyncio.sleep(.001)
                response=await caller
                assert response.json()['error']=='SERVICE_REQUEST_DEADLINE',response.text
                assert metrics['publications']==before['publications']
                assert coordinators[0].model_active==1
                follower=asyncio.create_task(php_request(job)) if position==0 else None
                await asyncio.sleep(.02);hold.set()
                if follower is not None:assert await follower
                # Last-observer departure also retains useful work. Read back
                # durable SQL before a later request; never replay the write.
                while True:
                    async with engine.connect() as connection:
                        current=(await connection.execute(text('SELECT COUNT(*) FROM vlad_values_cache'))).scalar_one()
                    if current==5+position:break
                    assert asyncio.get_running_loop().time()-start<5,'Retained work did not publish'
                    await asyncio.sleep(.005)
                assert await php_request(job)
                assert metrics['computations']-before['computations']==1
                assert metrics['checkpoint_writes']-before['checkpoint_writes']==1
                assert metrics['publications']-before['publications']==1
            # Actual TCP disconnect, rather than only a short HTTP budget.
            # Retain the useful upstream request until its one publication,
            # then prove the real upstream socket and leases have closed.
            def upstream_sockets():
                owned=set()
                for fd in pathlib.Path('/proc/self/fd').iterdir():
                    try:target=os.readlink(fd)
                    except OSError:continue
                    if target.startswith('socket:['):owned.add(target[8:-1])
                count=0
                for line in pathlib.Path('/proc/self/net/tcp').read_text().splitlines()[1:]:
                    fields=line.split()
                    if fields[3]=='01' and int(fields[1].rsplit(':',1)[1],16)==ports[0] and fields[9] in owned:count+=1
                return count
            job=(97,0,'1');hour,var,param=job;before=metrics.copy();entered.clear();hold.clear()
            query=dict(pair=1,day=0,date=fixture.dates[hour].isoformat(),type=0,var=var,param=param)
            caller=asyncio.create_task(client.get(f'http://127.0.0.1:{ports[1]}/values',params=query))
            start=asyncio.get_running_loop().time()
            while not entered.is_set():
                assert asyncio.get_running_loop().time()-start<2;await asyncio.sleep(.001)
            self_socket_during=upstream_sockets();assert self_socket_during>=1
            caller.cancel()
            try:await caller
            except asyncio.CancelledError:pass
            else:raise AssertionError('TCP observer did not cancel')
            while coordinators[1].snapshot()['singleflight']['waiters']:
                assert asyncio.get_running_loop().time()-start<2;await asyncio.sleep(.01)
            assert coordinators[1].snapshot()['singleflight']['keys']==1
            assert coordinators[0].model_active==1 and metrics['publications']==before['publications']
            follower=asyncio.create_task(php_request(job));await asyncio.sleep(.02);hold.set()
            assert await follower
            while upstream_sockets():
                assert asyncio.get_running_loop().time()-start<5;await asyncio.sleep(.005)
            assert metrics['computations']-before['computations']==1
            assert metrics['checkpoint_writes']-before['checkpoint_writes']==1
            assert metrics['publications']-before['publications']==1
            metrics['cancelled_tcp_upstream_sockets_during']=self_socket_during
            metrics['cancelled_tcp_upstream_sockets_after']=upstream_sockets()
        async with engine.connect() as connection:
            rows=(await connection.execute(text('SELECT COUNT(*) FROM vlad_values_cache'))).scalar_one()
        assert rows==7
        assert all(c.model_active==c.model_waiting==c.proxy_active==c.proxy_waiting==0 for c in coordinators)
        assert model._STATE_FLIGHTS=={} and engine.sync_engine.pool.checkedout()==0
        assert metadata()['native_prediction_signatures']>0
        print(json.dumps(dict(status='PASS',clients=9,cold_keys=2,sql_cache_rows=rows,
            metrics=metrics,existing_checkpoint_readback=True,native=metadata(),production_writes=0)))
    finally:
        hold.set()
        if observer is not None:observer.cancel();await asyncio.gather(observer,return_exceptions=True)
        # A failed client must not make the fixture shut its upstream underneath
        # other still-owned PHP requests. Drain them before stopping listeners.
        if owned_php:await asyncio.gather(*tuple(owned_php),return_exceptions=True)
        await cache_helper.drain_singleflight()
        for coordinator in coordinators:await coordinator.drain();coordinator.shutdown()
        for service in servers:service.should_exit=True
        if tasks:await asyncio.gather(*tasks,return_exceptions=True)
        await engine.dispose()
        if 'oldsave' in locals():model.StateCheckpoints._save=oldsave
        fixture.doCleanups();lab.cleanup()
        with control.cursor() as cursor:cursor.execute('DROP DATABASE `'+schema+'`')
        control.close()

if __name__=='__main__':asyncio.run(main())
