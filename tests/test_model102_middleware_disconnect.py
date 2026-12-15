"""Actual Model102 middleware and TCP disconnect; no production DB or weights."""
import ast
import asyncio
from contextlib import asynccontextmanager
import json
from pathlib import Path
import socket
import sys
import threading
from types import SimpleNamespace
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'shared'))
import request_runtime as runtime


def install_model102_middleware(app,model):
    from fastapi.responses import JSONResponse
    tree=ast.parse((ROOT/'102/server.py').read_text(encoding='utf-8-sig'))
    from fastapi import Request
    from starlette.datastructures import Headers
    nodes=[n for n in tree.body if getattr(n,'name',None) in ('eml_details','_EMLDetailsMiddleware')]
    namespace=dict(model=model,json=json,JSONResponse=JSONResponse,Request=Request,Headers=Headers)
    exec(compile(ast.Module(body=nodes,type_ignores=[]),'<actual Model102 middleware>','exec'),namespace)
    app.add_middleware(namespace['_EMLDetailsMiddleware'])
    return namespace


@asynccontextmanager
async def listener(app):
    import uvicorn
    with socket.socket() as reserve:
        reserve.bind(('127.0.0.1',0));port=reserve.getsockname()[1]
    server=uvicorn.Server(uvicorn.Config(app,host='127.0.0.1',port=port,
        log_level='critical',access_log=False))
    task=asyncio.create_task(server.serve())
    try:
        while not server.started:
            if task.done():await task
            await asyncio.sleep(.001)
        yield f'http://127.0.0.1:{port}'
    finally:
        server.should_exit=True
        await asyncio.wait_for(task,5)


class Model102MiddlewareDisconnectTests(unittest.IsolatedAsyncioTestCase):
    async def test_exact_previous_formatter_wire_bytes_and_validation(self):
        import copy
        from fastapi import FastAPI,Request
        from fastapi.responses import JSONResponse
        from urllib.parse import urlencode
        model=SimpleNamespace(parse_params=lambda *args:(0,0,0),
            CFG={'cache':{'types_range':[0,1]}},USE_EML_VALUES=True,
            MODEL_CACHE_VERSION='existing-generation',
            SETTINGS={'backend':'sparse_numba','availability':'known','training_bars':0})
        namespace=install_model102_middleware(FastAPI(),model)
        old=dict(model=model,json=json,JSONResponse=JSONResponse)
        path=ROOT/'tests/fixtures/model102_eml_details_ceef.py'
        exec(compile(path.read_text(),str(path),'exec'),old)
        for enabled in (False,True):
            model.USE_EML_VALUES=enabled
            for path,data,query in [('/',{'status':'ok','metadata':{}},{}),
                    ('/values',{'status':'ok','payLoad':{}},{}),
                    ('/values',{'status':'ok','payLoad':{'z':-1e100,'a':1.,'b':-0.}},dict(var='1',type='0',param='2')),
                    ('/values',{'status':'error','error':'unchanged'},{}),
                    ('/values',[1,2],{})]:
                request=Request(dict(type='http',method='GET',path=path,headers=[],query_string=urlencode(query).encode()))
                async def response(_):
                    wire=JSONResponse(copy.deepcopy(data),status_code=202,headers={'x-proof':'same'})
                    async def chunks():yield wire.body
                    wire.body_iterator=chunks()
                    return wire
                before=await old['eml_details'](request,response)
                after=JSONResponse(namespace['eml_details'](copy.deepcopy(data),path,request.query_params),
                    status_code=202,headers={'x-proof':'same'})
                self.assertEqual((before.status_code,before.raw_headers,before.body),
                                 (after.status_code,after.raw_headers,after.body))
        async def inner(scope,receive,send):
            raise AssertionError('Invalid query reached inner application')
        adapter=namespace['_EMLDetailsMiddleware'](inner)
        for query in ('pair=2','day=3','type=bad'):
            if query=='type=bad':model.parse_params=lambda *args:(_ for _ in ()).throw(ValueError('invalid params'))
            messages=[]
            async def send(message):messages.append(message)
            async def receive():return {'type':'http.disconnect'}
            await adapter(dict(type='http',method='GET',path='/values',headers=[],query_string=query.encode()),receive,send)
            self.assertEqual(messages[0]['status'],200)
            self.assertEqual(json.loads(messages[1]['body'])['status'],'error')

    async def test_real_socket_detaches_observers_but_retains_one_useful_fit_and_leases(self):
        import httpx
        from fastapi import FastAPI,Request
        from test_legacy_runtime_admission import framework,until
        shared=framework();gate=shared['_AsyncRWGate']()
        coordinator=shared['_RuntimeCoordinator'](102,model_limit=1)
        group=runtime.BoundedSingleFlight(work_timeout=900)
        release=threading.Event();entered=threading.Event();published=[];cached={}
        app=FastAPI()
        model=SimpleNamespace(parse_params=lambda *args:(0,0,0),
            CFG={'cache':{'types_range':[0,1]}},USE_EML_VALUES=True)
        install_model102_middleware(app,model)
        observers=0
        async def compute():
            async with gate.read():
                def native():
                    entered.set()
                    if not release.wait(5):raise RuntimeError('test release missing')
                    return 42.
                result=await coordinator.run_model(native)
                published.append(result);cached['key']=result
                return result
        async def values(request:Request):
            nonlocal observers
            observers+=1
            try:
                result=cached.get('key')
                if result is None:result=await group.run('same-key',compute)
                return {'status':'ok','payLoad':{'answer':result}}
            finally:observers-=1
        # Concrete annotations are resolved before FastAPI sees the decorator.
        values.__annotations__['request']=Request
        app.add_api_route('/values',runtime.request_budget(lambda error:None,
            timeout=900,work_timeout=900)(values),methods=['GET'])
        try:
            async with listener(app) as url:
                async with httpx.AsyncClient(trust_env=False,timeout=.08) as client:
                    calls=[asyncio.create_task(client.get(url+'/values')) for _ in range(3)]
                    await until(entered.is_set)
                    answers=await asyncio.gather(*calls,return_exceptions=True)
                    self.assertTrue(all(isinstance(x,httpx.ReadTimeout) for x in answers))
                await until(lambda:observers==0 and sum(group.waiters.values())==0)
                self.assertEqual((coordinator.model_active,gate._readers),(1,1))
                self.assertEqual(len(group.tasks),1)
                self.assertEqual(published,[])
                self.assertFalse(any('watch_disconnect' in getattr(t.get_coro(),'__qualname__','')
                    for t in asyncio.all_tasks()))
                async with httpx.AsyncClient(trust_env=False,timeout=3) as client:
                    retry=asyncio.create_task(client.get(url+'/values'))
                    await until(lambda:sum(group.waiters.values())==1)
                    release.set();answer=await retry
                    self.assertEqual(answer.json()['payLoad'],{'answer':42.})
                    warm=await client.get(url+'/values')
                    self.assertEqual(warm.json()['payLoad'],{'answer':42.})
                self.assertEqual(published,[42.])
                self.assertEqual((coordinator.model_active,gate._readers,observers),(0,0,0))
                self.assertFalse(group.tasks)
        finally:
            release.set();await group.drain();coordinator.shutdown()

    async def test_fast_responses_and_generic_body_endpoints_leave_no_watchers(self):
        import httpx
        from fastapi import FastAPI,Request
        app=FastAPI()
        model=SimpleNamespace(parse_params=lambda *args:(0,0,0),
            CFG={'cache':{'types_range':[0,1]}},USE_EML_VALUES=True)
        install_model102_middleware(app,model)
        async def values(request:Request):
            await asyncio.sleep(.01)
            return {'status':'ok','payLoad':{'a':1.}}
        values.__annotations__['request']=Request
        app.add_api_route('/values',runtime.request_budget(lambda error:None,
            timeout=900,work_timeout=900)(values),methods=['GET'])
        async def body(request:Request):
            return {'body':(await request.body()).decode()}
        body.__annotations__['request']=Request
        app.add_api_route('/body',runtime.request_budget(lambda error:None,
            timeout=900,work_timeout=900)(body),methods=['POST'])
        async with listener(app) as url:
            async with httpx.AsyncClient(trust_env=False,timeout=3) as client:
                for _ in range(3):
                    answers=await asyncio.gather(*[client.get(url+'/values') for _ in range(9)])
                    self.assertTrue(all(x.json()['payLoad']=={'a':1.} for x in answers))
                answer=await client.post(url+'/body',content='unchanged body')
                self.assertEqual(answer.json(),{'body':'unchanged body'})
            self.assertFalse(any('watch_disconnect' in getattr(t.get_coro(),'__qualname__','')
                for t in asyncio.all_tasks()))


if __name__=='__main__':unittest.main()
