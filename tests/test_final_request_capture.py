"""Final-decision capture is orthogonal to model math and task concurrency."""
import asyncio
from types import SimpleNamespace
import pytest
import sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"shared"))
from brain_explanations.contracts import Config, EvidenceError
from brain_explanations.provenance import final_request, final_requested, active, emit
from brain_explanations.runtime import Runtime


def async_test(function):
    from functools import wraps
    @wraps(function)
    def run():return asyncio.run(function())
    return run


def runtime(mode='final'):
    state=SimpleNamespace(USE_ML_VALUES=False,PORT=9999)
    result=Runtime(state,{'explanations':{'enabled':True,'capture_mode':mode}},None)
    result.captured=[]
    result.observed=lambda *args,**kwargs:result.captured.append((args,kwargs))
    return result


def test_capture_configuration_rejects_unknown_mode():
    assert Config.parse({}).capture_mode=='final'
    with pytest.raises(EvidenceError):Config.parse({'explanations':{'capture_mode':'selected_model'}})


@async_test
async def test_final_only_calls_exact_same_provider_once_and_keeps_bits():
    rt=runtime();calls=[]
    async def compute():
        calls.append(active());emit({'kind':'test'})
        return {'x':float.fromhex('0x1.0000000000001p+0')}
    @final_request
    async def endpoint(_explain=False):
        return await rt.capture_call([1,0,'2026-01-01',0,0,''],'r',compute)
    plain=await endpoint();captured=await endpoint(_explain=True)
    assert calls==[False,True]
    assert plain['x'].hex()==captured['x'].hex()
    assert len(rt.captured)==1 and rt.captured[0][0][3].events==[{'kind':'test'}]
    assert not active() and not final_requested()


@async_test
async def test_parallel_requests_and_executor_do_not_leak_capture_scope():
    rt=runtime();ready=asyncio.Event();seen=[]
    async def compute():
        await ready.wait()
        value=await asyncio.to_thread(lambda:(active(),final_requested()))
        seen.append(value);return {'x':1.0}
    @final_request
    async def endpoint(_explain=False):
        return await rt.capture_call([],None,compute)
    a=asyncio.create_task(endpoint(_explain=True));b=asyncio.create_task(endpoint())
    await asyncio.sleep(0);ready.set();await asyncio.gather(a,b)
    assert sorted(seen)==[(False,False),(True,True)]
    assert len(rt.captured)==1
    assert not final_requested()


@async_test
async def test_cancellation_restores_context_and_captures_no_partial_result():
    rt=runtime()
    @final_request
    async def endpoint(_explain=False):
        async def fail():raise asyncio.CancelledError()
        return await rt.capture_call([],None,fail)
    with pytest.raises(asyncio.CancelledError):await endpoint(_explain=True)
    assert not final_requested() and not active() and not rt.captured


@async_test
async def test_explicit_all_mode_retains_diagnostic_capture():
    rt=runtime('all')
    async def compute():assert active();return {'x':1.0}
    await rt.capture_call([],None,compute)
    assert len(rt.captured)==1
