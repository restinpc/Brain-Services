"""Bounded independent fits on B1 only."""
from concurrent.futures import ThreadPoolExecutor, wait, FIRST_COMPLETED
from pathlib import Path
import os
import threading
from queue import Empty

def available_mib():
    available=None
    try:
        for line in Path('/proc/meminfo').read_text().splitlines():
            if line.startswith('MemAvailable:'):available=int(line.split()[1])//1024;break
    except OSError:pass
    try:
        limit=Path('/sys/fs/cgroup/memory.max').read_text().strip()
        if limit!='max':
            headroom=max(0,(int(limit)-int(Path('/sys/fs/cgroup/memory.current').read_text()))//1024**2)
            available=headroom if available is None else min(available,headroom)
    except (OSError,ValueError):pass
    return available

def cpu_capacity():
    try:n=len(os.sched_getaffinity(0))
    except AttributeError:n=os.cpu_count() or 1
    try:
        quota,period=Path('/sys/fs/cgroup/cpu.max').read_text().split()
        if quota!='max':n=min(n,max(1,int(quota)//int(period)))
    except (OSError,ValueError):pass
    return n

def admission(*, cache_writer,max_workers=32,per_fit_mib,memory_budget_mib,reserve_mib=1024,cpu_limit=None,available=None):
    if cache_writer is not True:raise PermissionError('EML computation is allowed on B1 cache writer only')
    if not 1<=max_workers<=32 or per_fit_mib<=0 or memory_budget_mib<=0 or reserve_mib<0:raise ValueError('invalid EML pool budget')
    if available is None:available=available_mib()
    if available is None:raise RuntimeError('cannot determine memory availability')
    cpu=cpu_capacity() if cpu_limit is None else cpu_limit
    n=min(max_workers,cpu,int(min(memory_budget_mib,max(0,available-reserve_mib))//per_fit_mib))
    if n<1:raise MemoryError('EML worker admission refused; preserve host reserve')
    return n

class B1Pool:
    """Admission is an estimate, not a hard RSS cap. Bound queued results too."""
    _lease=threading.Lock()
    def __init__(self,**settings):self.settings=settings;self.workers=admission(**settings)
    def run(self,jobs,fn,*,events=None):
        if not self._lease.acquire(blocking=False):raise RuntimeError('EML B1 pool already running')
        try:
            with ThreadPoolExecutor(max_workers=self.workers,thread_name_prefix='eml-b1') as pool:
                it=iter(jobs); pending={}; it_pending=[]
                def fill():
                    while len(pending)<self.workers:
                        try:job=it_pending.pop() if it_pending else next(it)
                        except StopIteration:break
                        # Recheck real headroom between fits while Brain keeps
                        # running. Initial admission alone cannot protect against
                        # a later increase in unrelated production memory use.
                        free=self.settings.get('available')
                        if free is None:free=available_mib()
                        required=self.settings.get('reserve_mib',1024)+self.settings['per_fit_mib']
                        if free is None or free<required:
                            # Do not consume a job that was not submitted.
                            if not pending:raise MemoryError('EML worker admission refused; preserve host reserve')
                            it_pending.append(job)
                            break
                        pending[pool.submit(fn,job)]=job
                fill()
                try:
                    while pending:
                        done,_=wait(tuple(pending),timeout=.1 if events is not None else None,return_when=FIRST_COMPLETED)
                        if events is not None:
                            while True:
                                try:ready=events.get_nowait()
                                except Empty:break
                                yield None,ready
                        for f in done:
                            job=pending.pop(f)
                            yield job,f.result()
                        fill()
                    if events is not None:
                        while True:
                            try:ready=events.get_nowait()
                            except Empty:break
                            yield None,ready
                finally:
                    for f in pending:f.cancel()
        finally:self._lease.release()
