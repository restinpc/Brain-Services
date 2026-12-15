"""Request budgets and bounded exact-key work; no model/data transformations."""
import asyncio
from contextvars import ContextVar, copy_context
from functools import wraps
import inspect
import math
import os
import time
import threading
from contextlib import contextmanager

_DEADLINE = ContextVar('brain_request_deadline', default=None)
_CANCEL_EVENT = ContextVar('brain_request_cancel', default=None)
_SHARED_WORK = ContextVar('brain_shared_work_budget', default=False)
_WORK_LIMIT = ContextVar('brain_shared_work_limit', default=None)


def positive_budget(value, name, maximum=None):
    value = float(value)
    if not math.isfinite(value) or value <= 0 or (maximum is not None and value > maximum):
        raise ValueError(f'{name} must be finite, positive and within its configured limit')
    return value


def request_seconds():
    value = float(os.getenv('VALUES_REQUEST_TIMEOUT', '60'))
    if not math.isfinite(value) or not 0 < value <= 3600:
        raise ValueError('VALUES_REQUEST_TIMEOUT must be positive and at most 3600 seconds')
    return value


def work_seconds(default=None):
    """Use the model policy in a request/leader; preserve background policies."""
    value = _WORK_LIMIT.get()
    return default if value is None else value


def remaining(default=None):
    """Apply an explicit operation limit and, only inside a request, its deadline.

    Background work without a request has no implicit /values time limit.
    asyncio's timeout/wait_for accept None for that case.
    """
    check_deadline()
    deadline = _DEADLINE.get()
    value = None if default is None else float(default)
    if deadline is not None:
        left = deadline - time.monotonic()
        value = left if value is None else min(value, left)
    if value is not None and value <= 0:
        raise RuntimeError('SERVICE_REQUEST_DEADLINE')
    return value


def check_deadline():
    """Cooperative checkpoints for Python CPU loops running in worker threads."""
    deadline = _DEADLINE.get()
    event = _CANCEL_EVENT.get()
    if event is not None and event.is_set():
        raise RuntimeError('SERVICE_REQUEST_CANCELLED')
    if deadline is not None and time.monotonic() >= deadline:
        raise RuntimeError('SERVICE_REQUEST_DEADLINE')


def cancel_worker():
    event = _CANCEL_EVENT.get()
    if event is not None:
        event.set()


class SharedWorkerBudget:
    """Subscriber ownership for an existing synchronous shared calculation.

    This creates no worker or queue. A cancelled caller cannot poison another
    caller of the same Future; once all subscribers leave, the work drains.
    """
    def __init__(self):
        work_limit = _WORK_LIMIT.get()
        self.deadline = (_DEADLINE.get() if _SHARED_WORK.get() else
                         time.monotonic() + (work_limit if work_limit is not None else request_seconds())
                         if _DEADLINE.get() is not None else None)
        self.lock = threading.Lock()
        self.subscribers = {}
        self.draining = False

    def _active(self):
        now = time.monotonic()
        return any((deadline is None or now < deadline)
                   and (event is None or not event.is_set())
                   for deadline, event in self.subscribers.values())

    def join(self):
        subscriber = object()
        with self.lock:
            if self.subscribers and not self._active():
                self.draining = True
            if self.draining:
                raise RuntimeError('SERVICE_SHARED_WORK_DRAINING')
            self.subscribers[subscriber] = (_DEADLINE.get(), _CANCEL_EVENT.get())
        return subscriber

    def leave(self, subscriber):
        with self.lock:
            self.subscribers.pop(subscriber, None)
            if not self._active():
                self.draining = True

    def is_set(self):
        with self.lock:
            if not self._active():
                self.draining = True
            return self.draining

    @contextmanager
    def activate(self):
        deadline_token = _DEADLINE.set(self.deadline)
        cancel_token = _CANCEL_EVENT.set(self)
        try:
            check_deadline()
            yield
        finally:
            _CANCEL_EVENT.reset(cancel_token)
            _DEADLINE.reset(deadline_token)


async def run_worker(executor, function, *args, **kwargs):
    """Keep the caller's capacity/read lease until its native thread exits."""
    context = copy_context()
    def invoke():
        check_deadline()
        result = function(*args, **kwargs)
        try:
            check_deadline()
        except BaseException:
            if inspect.iscoroutine(result):
                result.close()
            raise
        return result
    future = asyncio.get_running_loop().run_in_executor(executor, lambda: context.run(invoke))
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        cancel_worker()
        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not future.cancelled():
            if future.exception() is None and inspect.iscoroutine(future.result()):
                future.result().close()
        raise


async def invoke_callback(function):
    # Calling a sync factory on the event loop before to_thread() defeats the
    # offload. Await coroutine factories directly; offload actual sync work.
    result = await function() if inspect.iscoroutinefunction(function) else await run_worker(None, function)
    return await result if inspect.isawaitable(result) else result


def request_budget(on_timeout, *, timeout=None, work_timeout=None):
    def decorate(function):
        @wraps(function)
        async def bounded(*args, **kwargs):
            from common import err_response
            request = kwargs.get('request')
            limit = request_seconds() if timeout is None else positive_budget(timeout() if callable(timeout) else timeout, 'HTTP budget', 3600)
            work_limit = limit if work_timeout is None else positive_budget(work_timeout() if callable(work_timeout) else work_timeout, 'shared work budget', 3600)
            shared_call = _SHARED_WORK.get()
            if shared_call:
                # An internal decorated call is part of the useful calculation,
                # not a new HTTP observer. It may tighten its model-work policy
                # but must not reintroduce a short client's HTTP deadline.
                parent_limit = _WORK_LIMIT.get()
                if work_timeout is None:
                    work_limit = parent_limit
                else:
                    work_limit = min(parent_limit, work_limit) if parent_limit is not None else work_limit
                limit = work_limit
            header = getattr(request,'headers',{}).get('x-brain-timeout')
            if header is not None and not shared_call:
                try:
                    supplied = float(header)
                    if not math.isfinite(supplied) or supplied <= 0:
                        raise ValueError()
                    limit = min(limit, supplied)
                except (TypeError, ValueError):
                    error = RuntimeError('SERVICE_REQUEST_BUDGET_INVALID')
                    on_timeout(error)
                    return err_response(str(error))
            deadline = time.monotonic() + limit if limit is not None else None
            previous = _DEADLINE.get()
            effective = (min(previous, deadline) if previous is not None and deadline is not None else
                         previous if deadline is None else deadline)
            token = _DEADLINE.set(effective)
            cancel_event = _CANCEL_EVENT.get() if shared_call else threading.Event()
            cancel_token = _CANCEL_EVENT.set(cancel_event)
            work_token = _WORK_LIMIT.set(work_limit)
            parent = asyncio.current_task()
            watcher_stopped = False
            async def watch_disconnect():
                while not watcher_stopped:
                    disconnected = await request.is_disconnected()
                    # The peek owns a cancelling scope; a collision may consume
                    # Task.cancel(). Cleanup must also have explicit ownership,
                    # and a late disconnect must not cancel a finished result.
                    if watcher_stopped:
                        return
                    if disconnected:
                        parent.cancel()
                        return
                    await asyncio.sleep(.1)
            watcher = asyncio.create_task(watch_disconnect()) if request is not None and not shared_call else None
            budget = None
            try:
                budget = asyncio.timeout(remaining())
                async with budget:
                    return await function(*args, **kwargs)
            except TimeoutError as cause:
                error = RuntimeError('SERVICE_REQUEST_DEADLINE' if budget.expired() else 'SERVICE_OPERATION_TIMEOUT')
                error.__cause__ = cause
                on_timeout(error)
                return err_response(str(error))
            finally:
                watcher_stopped = True
                if not shared_call:
                    cancel_event.set()
                if watcher is not None:
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)
                _DEADLINE.reset(token)
                _CANCEL_EVENT.reset(cancel_token)
                _WORK_LIMIT.reset(work_token)
        # FastAPI resolves postponed annotations against a decorator's globals.
        # Preserve concrete original annotations (including injected Request).
        bounded.__signature__ = inspect.signature(function, eval_str=True)
        return bounded
    return decorate


class BoundedSingleFlight:
    """Bound leaders and followers, retaining a key until its worker really exits.

    HTTP observers may disappear while an admitted calculation remains useful.
    Such work keeps its key and capacity until completion or its own deadline;
    a subsequent observer joins the same calculation, including publication.
    Explicitly disposable work can opt into cancellation on the last observer.
    """
    def __init__(self, *, tasks=None, max_keys=64, max_waiters=256,
                 retain_on_disconnect=True, work_timeout=None):
        if max_keys < 1 or max_waiters < 1:
            raise ValueError('singleflight limits must be positive')
        self.tasks = {} if tasks is None else tasks
        self.waiters = {}
        self.cancel_events = {}
        self.max_keys, self.max_waiters = max_keys, max_waiters
        self.total_waiters = 0
        if work_timeout is not None and (not math.isfinite(work_timeout) or work_timeout <= 0):
            raise ValueError('shared work timeout must be finite and positive')
        self.retain_on_disconnect = bool(retain_on_disconnect)
        self.work_timeout = work_timeout
        self.closing = False

    def snapshot(self):
        return dict(keys=len(self.tasks), waiters=self.total_waiters,
                    draining_keys=sum(bool(task.cancelling()) for task in self.tasks.values()),
                    key_limit=self.max_keys, waiter_limit=self.max_waiters)

    async def run(self, key, factory):
        check_deadline()
        if self.closing:
            raise RuntimeError('SERVICE_SINGLEFLIGHT_CLOSING')
        # No await between checking capacity and registering ownership.
        task = self.tasks.get(key)
        if self.total_waiters >= self.max_waiters:
            raise RuntimeError('SERVICE_SINGLEFLIGHT_OVERLOADED')
        if task is None:
            if len(self.tasks) >= self.max_keys:
                raise RuntimeError('SERVICE_SINGLEFLIGHT_OVERLOADED')
            cancel_event = threading.Event()
            # A shared calculation owns its budget. The first waiter's shorter
            # HTTP deadline belongs only to that waiter, not later subscribers.
            # Background flights retain their explicit operation policies.
            work_limit = self.work_timeout
            if work_limit is None:
                work_limit = _WORK_LIMIT.get()
            parent_work_deadline = _DEADLINE.get() if _SHARED_WORK.get() else None
            if work_limit is None and not _SHARED_WORK.get() and _DEADLINE.get() is not None:
                work_limit = request_seconds()
            work_deadline = time.monotonic() + work_limit if work_limit is not None else None
            if parent_work_deadline is not None:
                work_deadline = (parent_work_deadline if work_deadline is None else
                                 min(parent_work_deadline, work_deadline))
            async def invoke():
                # This signal belongs to the shared leader, not the first HTTP
                # waiter. A disconnected follower cannot poison another waiter.
                token = _CANCEL_EVENT.set(cancel_event)
                deadline_token = _DEADLINE.set(work_deadline)
                shared_token = _SHARED_WORK.set(True)
                try:
                    async with asyncio.timeout(remaining()):
                        return await factory()
                finally:
                    _SHARED_WORK.reset(shared_token)
                    _DEADLINE.reset(deadline_token)
                    _CANCEL_EVENT.reset(token)
            task = asyncio.create_task(invoke())
            self.tasks[key] = task
            self.cancel_events[task] = cancel_event

            def cleanup(done):
                if self.tasks.get(key) is done:
                    self.tasks.pop(key, None)
                self.cancel_events.pop(done, None)
                if not done.cancelled():
                    done.exception()
            task.add_done_callback(cleanup)
        elif task.cancelling():
            # A native worker may still be unwinding. Never start a duplicate.
            raise RuntimeError('SERVICE_SINGLEFLIGHT_DRAINING')
        self.total_waiters += 1
        self.waiters[task] = self.waiters.get(task, 0) + 1
        try:
            # Validate before constructing shield's outer Future: if remaining()
            # raises, that unobserved Future could later report a lost exception.
            waiter_timeout = remaining()
            return await asyncio.wait_for(asyncio.shield(task), waiter_timeout)
        except TimeoutError as error:
            code = 'SERVICE_OPERATION_TIMEOUT' if task.done() and not task.cancelled() else 'SERVICE_REQUEST_DEADLINE'
            raise RuntimeError(code) from error
        finally:
            self.total_waiters -= 1
            count = self.waiters[task] - 1
            if count:
                self.waiters[task] = count
            else:
                self.waiters.pop(task, None)
                if not task.done() and not self.retain_on_disconnect:
                    event = self.cancel_events.get(task)
                    if event is not None: event.set()
                    task.cancel()

    async def drain(self):
        """Stop admission and finish retained leaders before closing their DBs.

        Cancelling the lifecycle observer must not cancel native work or release
        its leases early. Its cancellation is re-raised once ownership ends.
        """
        self.closing = True
        cancelled = None
        while self.tasks:
            pending = asyncio.gather(*list(self.tasks.values()), return_exceptions=True)
            while not pending.done():
                try:
                    await asyncio.shield(pending)
                except asyncio.CancelledError as error:
                    cancelled = error
            pending.result()
            # Done callbacks release the exact keys and retrieve exceptions.
            await asyncio.sleep(0)
        if cancelled is not None:
            raise cancelled


class UpstreamCircuit:
    def __init__(self, threshold=3, cooldown=15.0):
        self.threshold, self.cooldown = threshold, cooldown
        self.failures = 0
        self.open_until = 0.0
        self.probing = False

    def snapshot(self):
        return dict(failures=self.failures, probing=self.probing,
                    open_seconds=max(0.0, self.open_until-time.monotonic()))

    async def run(self, factory):
        if time.monotonic() < self.open_until or self.probing:
            raise RuntimeError('CACHE_UPSTREAM_CIRCUIT_OPEN')
        probe = self.failures >= self.threshold
        if probe:
            self.probing = True
        try:
            result = await factory()
        except Exception as error:
            reason = str(error)
            unavailable = reason.startswith(('CACHE_UPSTREAM_CONNECT_', 'CACHE_UPSTREAM_READ_', 'CACHE_UPSTREAM_TRANSPORT_', 'CACHE_UPSTREAM_REQUEST_TIMEOUT'))
            if reason.startswith('CACHE_UPSTREAM_HTTP_ERROR status='):
                status = int(reason.rsplit('=',1)[1])
                unavailable = status == 429 or status >= 500
            if unavailable:
                self.failures += 1
                if self.failures >= self.threshold:
                    self.open_until = time.monotonic() + self.cooldown
            raise
        else:
            self.failures = 0
            self.open_until = 0.0
            return result
        finally:
            if probe:
                self.probing = False
