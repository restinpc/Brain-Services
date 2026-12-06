"""Regression: a durable cache write must not be reported as successful."""
import asyncio
import sys
import types
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, patch
import pytest
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'shared'))
import cache_helper as ch


def test_failed_cache_commit_is_propagated():
    class Engine:
        @asynccontextmanager
        async def begin(self):
            yield self
            raise RuntimeError('commit failed')
        async def execute(self, *_):
            pass
    async def run():
        with patch.object(ch, 'get_db_sem', AsyncMock(return_value=asyncio.Semaphore(1))):
            with pytest.raises(RuntimeError, match='commit failed'):
                await ch._cache_set(Engine(), 'test', 1, 0, datetime(2026, 1, 1), {}, 'hash', {'a': 1})
    asyncio.run(run())


def test_late_miss_rechecks_durable_cache_before_recomputing():
    async def run():
        compute = AsyncMock(side_effect=AssertionError('duplicate compute'))
        common = types.SimpleNamespace(ok_response=lambda x: {'status':'ok','payLoad':x}, err_response=lambda x: {'status':'error','error':x})
        with patch.dict(sys.modules, {'common':common}), patch.object(ch, '_cache_get', AsyncMock(side_effect=[None, {'a':1}])), patch.object(ch, '_cache_set', AsyncMock()) as write:
            result = await ch.cached_values(None, 'test', 1, 0, '2026-01-01 00:00:00', {}, compute, singleflight=False)
            assert result['payLoad']=={'a':1}
            compute.assert_not_awaited()
            write.assert_not_awaited()
    asyncio.run(run())
