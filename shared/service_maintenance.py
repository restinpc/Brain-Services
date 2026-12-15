"""Per-model restart barrier on Brain-Server's existing lifecycle inode.

No signals, process launches, Git operations or automatic recovery. The caller
must hold this barrier across its separately authorized stop/start procedure.
An incomplete attempt leaves admission closed even after the caller crashes.
"""
import fcntl
import errno
import json
import math
import os
from pathlib import Path
import re
import stat
import time

from common import service_capacity_identity, service_port_listening, service_admission_inodes, publish_service_capacity_payload


class ModelMaintenance:
    def __init__(self, model, operation_id, directory='/var/lib/brain-model-lifecycle',
                 *, http_inflight_limit=None, admission_directory='/tmp', drain_timeout=None):
        self.model = int(model)
        if self.model < 1 or not re.fullmatch(r'[A-Za-z0-9_-]{1,96}', operation_id):
            raise ValueError('Explicit model and stable operation_id required')
        self.operation_id = operation_id
        self.directory = Path(directory)
        self.handle = None
        if http_inflight_limit is not None:
            if type(http_inflight_limit) is not int or not 1<=http_inflight_limit<=4096:
                raise ValueError('Verified PHP admission limit required')
            if drain_timeout is None or not math.isfinite(float(drain_timeout)) or float(drain_timeout)<=0:
                raise ValueError('Explicit finite drain budget required')
        self.http_limit=http_inflight_limit
        self.admission_directory=Path(admission_directory)
        self.drain_timeout=None if drain_timeout is None else float(drain_timeout)
        self.admission_handles=[]

    def _wait_lock(self, handle, deadline):
        while True:
            if deadline is not None and time.monotonic()>=deadline:
                raise TimeoutError('Model admission/lifecycle drain did not complete')
            try:
                fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
                return
            except OSError as error:
                if error.errno not in (errno.EACCES,errno.EAGAIN):raise
                if deadline is None:raise
                left=deadline-time.monotonic()
                if left<=0:raise TimeoutError('Model admission/lifecycle drain did not complete') from error
                time.sleep(min(.01,left))

    def _close_admission(self, deadline):
        directory=self.admission_directory
        if directory.is_symlink() or directory.resolve()!=directory or not directory.is_dir():
            raise ValueError('Invalid existing admission directory')
        # These are the existing PHP HTTP slots, not a second lock namespace.
        # Ordered acquisition also serializes controllers on slot zero. New PHP
        # callers defer through their normal busy/rollback path as slots drain.
        for index in range(self.http_limit):
            path=directory/f'brain_py_admission_{self.model}_{index}.lock'
            try:
                fd=os.open(path,os.O_RDWR|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW|os.O_CLOEXEC|os.O_NONBLOCK,0o644)
                os.fchmod(fd,0o644)  # Only an inode created by this controller.
            except FileExistsError:
                fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC|os.O_NONBLOCK)
            handle=os.fdopen(fd,'rb')
            try:
                if not stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
                    raise ValueError('Admission slot must be a regular inode')
                self._wait_lock(handle,deadline)
            except BaseException:
                handle.close();raise
            self.admission_handles.append(handle)

    def _release_admission(self):
        error=None
        while self.admission_handles:
            try:self.admission_handles.pop().close()
            except BaseException as failure:
                if error is None:error=failure
        if error is not None:raise error

    def __enter__(self):
        if self.directory.is_symlink() or self.directory.resolve() != self.directory or not self.directory.is_dir():
            raise ValueError('Invalid lifecycle directory')
        path = self.directory / f'{self.model}.lock'
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o644)
        handle = os.fdopen(fd, 'r+', encoding='utf-8')
        try:
            deadline=None if self.http_limit is None else time.monotonic()+self.drain_timeout
            if self.http_limit is not None:self._close_admission(deadline)
            # Never stop Python before all PHP training/HTTP shared leases drain.
            # Busy models can be retried; they do not hold up unrelated models.
            self._wait_lock(handle,deadline)
            raw = handle.read(4097)
            state = json.loads(raw) if raw else None
            if state is not None:
                if (state.get('contract') != 'brain-python-maintenance-v1'
                        or state.get('model_id') != self.model
                        or state.get('phase') not in ('open', 'closed')):
                    raise ValueError('Unknown lifecycle state requires reconciliation')
                if state['phase'] == 'closed' and state.get('operation_id') != self.operation_id:
                    raise ValueError('Foreign incomplete operation requires reconciliation')
            self.handle = handle
            self._write('closed')
            return self
        except BaseException:
            self.handle = None
            try:handle.close()
            finally:self._release_admission()
            raise

    def _write(self, phase, **fields):
        if self.handle is None:
            raise RuntimeError('Owned lifecycle EX lease required')
        payload = dict(contract='brain-python-maintenance-v1', model_id=self.model,
                       operation_id=self.operation_id, phase=phase, **fields)
        raw = json.dumps(payload, separators=(',', ':'))
        self.handle.seek(0)
        self.handle.write(raw)
        self.handle.truncate()
        self.handle.flush()
        os.fsync(self.handle.fileno())

    def verified_open(self, capacity_path, *, pid, birth, port, readiness, legacy_rollback=False, namespace_rollback=False):
        """Keep EX until file/OS incarnation and the caller's API smoke agree.

        readiness proves the expected Git/runtime version and data readiness,
        not merely HTTP 200. legacy_rollback is an explicit rollback operation,
        never automatic fallback after an invalid schema-2 publication.
        """
        if self.handle is None:
            raise RuntimeError('Owned lifecycle EX lease required')
        path = Path(capacity_path)
        if path.is_symlink() or not path.is_file():
            raise ValueError('Capacity file must be a regular inode')
        data = json.loads(path.read_text(encoding='utf-8'))
        identity = service_capacity_identity(self.model, port, pid)
        if type(namespace_rollback) is not bool:
            raise ValueError('Explicit namespace rollback policy must be boolean')
        if not namespace_rollback and data.get('admission_contract')!='shared-inode-v1':
            raise ValueError('Old namespace requires explicit verified rollback bridge')
        if type(legacy_rollback) is not bool:
            raise ValueError('Explicit rollback policy must be boolean')
        if legacy_rollback:
            if any(k in data for k in ('schema_version','readiness','generation','pid_start_ticks','boot_id')):
                raise ValueError('Rollback requires the exact unversioned producer ABI')
        elif (data.get('readiness') != 'ready' or any(data.get(k) != v for k,v in identity.items())):
            raise ValueError('Capacity incarnation/schema mismatch')
        if (data.get('service_id') != self.model or data.get('pid') != pid
                or data.get('port') != port or str(birth) != identity['pid_start_ticks']
                or type(data.get('http_inflight_limit')) is not int or data['http_inflight_limit'] < 1
                or type(data.get('model_compute_concurrency')) is not int or data['model_compute_concurrency'] < 1
                or type(data.get('model_queue_limit')) is not int or data['model_queue_limit'] < 0):
            raise ValueError('Capacity incarnation/schema mismatch')
        integer_fields=('service_id','pid','port') if legacy_rollback else ('schema_version','service_id','pid','port')
        if any(type(data.get(k)) is not int for k in integer_fields):
            raise ValueError('Capacity integer schema mismatch')
        if data.get('admission_contract')=='shared-inode-v1':
            service_admission_inodes(self.model,data['http_inflight_limit'],directory=self.directory)
        if not service_port_listening(port, pid):
            raise ValueError('Capacity process does not own its listener')
        if readiness() is not True:
            raise ValueError('API/data readiness not proved')
        # Recheck after the API smoke; a process replacement cannot pass on an
        # earlier proof, and a concurrent metadata replacement is not accepted.
        if (service_capacity_identity(self.model, port, pid) != identity or not service_port_listening(port, pid)
                or json.loads(path.read_text(encoding='utf-8')) != data):
            raise ValueError('Capacity changed during readiness')
        if data.get('admission_contract')=='shared-inode-v1':
            service_admission_inodes(self.model,data['http_inflight_limit'],directory=self.directory)
        if namespace_rollback:
            destination=self.directory/f'brain_python_service_{self.model}.json'
            bridged=dict(data,admission_contract='shared-inode-v1')
            if destination.is_symlink():raise ValueError('Foreign canonical capacity path')
            if destination!=path and destination.exists() and json.loads(destination.read_text())!=bridged:
                raise ValueError('Existing canonical capacity requires reconciliation')
            service_admission_inodes(self.model,data['http_inflight_limit'],directory=self.directory,
                                     legacy_directory=self.admission_directory,create=True)
            publish_service_capacity_payload(destination,bridged)
            if (service_capacity_identity(self.model,port,pid)!=identity or not service_port_listening(port,pid)
                    or json.loads(destination.read_text())!=bridged):
                raise ValueError('Rollback capacity incarnation changed')
        self._write('open', generation=identity['generation'],capacity_schema=0 if legacy_rollback else 2)

    def __exit__(self, *exc):
        if self.handle is not None:
            try:
                if exc[0] is not None:
                    self._write('closed')
            finally:
                try:self.handle.close()
                finally:
                    self.handle = None
                    self._release_admission()
