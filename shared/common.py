"""
common.py — shared utilities for all brain-* microservices.

Usage:
    from common import MODE, IS_DEV, log, ok_response, err_response, send_error_trace
"""

import os
import threading
import traceback
import requests
import json
import hashlib
from pathlib import Path
import asyncio
import logging


def service_capacity_identity(service_id, port, pid=None):
    """Linux process incarnation, shared by publisher and maintenance verifier."""
    pid = os.getpid() if pid is None else int(pid)
    raw = (Path('/proc') / str(pid) / 'stat').read_text(encoding='ascii')
    fields = raw.rsplit(') ', 1)[1].split()
    if fields[0] == 'Z':
        raise ValueError('Capacity owner is a zombie')
    birth = fields[19]
    boot = Path('/proc/sys/kernel/random/boot_id').read_text(encoding='ascii').strip()
    generation = hashlib.sha256(f'{boot}:{int(service_id)}:{pid}:{birth}:{int(port)}'.encode('ascii')).hexdigest()
    return dict(schema_version=2, pid_start_ticks=birth, boot_id=boot, generation=generation)


def auto_model_compute_limit() -> int:
    """Existing Framework CPU-aware default, also used by legacy providers."""
    try:
        cpu = max(1, len(os.sched_getaffinity(0)))
    except Exception:
        cpu = max(1, int(os.cpu_count() or 1))
    def integer(name, default):
        try:
            return int(str(os.getenv(name, default)).strip())
        except (TypeError, ValueError):
            return default
    divisor = max(1, integer('MODEL_COMPUTE_AUTO_CPU_DIVISOR', 4))
    maximum = max(1, integer('MODEL_COMPUTE_AUTO_MAX', 32))
    base = 1 if cpu < 4 else max(2, cpu // divisor)
    return max(1, min(maximum, base))


def service_capacity_path(service_id):
    """Production consumers may use systemd PrivateTmp; use the existing shared lifecycle directory."""
    directory = '/var/lib/brain-model-lifecycle' if os.getenv('MODE', 'dev').lower()=='prod' else '/tmp'
    return f'{directory}/brain_python_service_{int(service_id)}.json'


def service_admission_inodes(service_id, limit, *, directory=None, legacy_directory=None, create=False):
    """Share the existing HTTP slot inodes across PrivateTmp, never replace locks."""
    import stat
    if int(service_id)<1 or type(limit) is not int or not 1<=limit<=4096:
        raise ValueError('Invalid admission inode target')
    directory = '/var/lib/brain-model-lifecycle' if directory is None else str(directory)
    legacy_directory = '/tmp' if legacy_directory is None else str(legacy_directory)
    for parent in (directory,legacy_directory):
        if os.path.islink(parent) or not os.path.isdir(parent) or os.path.realpath(parent)!=parent:
            raise ValueError('Admission directory must already be canonical')
    for slot in range(limit):
        name=f'brain_py_admission_{int(service_id)}_{slot}.lock'
        legacy=os.path.join(legacy_directory,name);alias=os.path.join(directory,name)
        if create and os.path.lexists(alias) and not os.path.lexists(legacy):
            raise ValueError('Existing admission alias requires reconciliation')
        fd=None
        try:
            if create:
                try:
                    fd=os.open(legacy,os.O_RDWR|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW|os.O_CLOEXEC,0o644)
                    os.fchmod(fd,0o644)  # Only this newly created inode, never an old slot.
                except FileExistsError:pass
            if fd is None:fd=os.open(legacy,os.O_RDONLY|os.O_NOFOLLOW|os.O_CLOEXEC|os.O_NONBLOCK)
            original=os.fstat(fd)
            if not stat.S_ISREG(original.st_mode):raise ValueError('Admission slot must be regular')
            if create:
                try:os.link(legacy,alias,follow_symlinks=False)
                except FileExistsError:pass
            linked=os.stat(alias,follow_symlinks=False);current=os.stat(legacy,follow_symlinks=False)
            if not all(stat.S_ISREG(x.st_mode) and (x.st_dev,x.st_ino)==(original.st_dev,original.st_ino) for x in (linked,current)):
                raise ValueError('Admission inode drift; no replacement permitted')
        finally:
            if fd is not None:os.close(fd)
    if create:
        for parent in set((directory,legacy_directory)):
            fd=os.open(parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW|os.O_CLOEXEC)
            try:os.fsync(fd)
            finally:os.close(fd)


def publish_service_capacity_payload(path,payload):
    """Atomic capacity metadata publication; callers supply already verified identity."""
    path=str(path)
    tmp=f'{path}.{os.getpid()}.tmp'
    created = False
    try:
        # Exclusive temporary inode: never follow or truncate an existing path.
        with open(tmp, 'x', encoding='utf-8') as fh:
            created = True
            json.dump(payload, fh, separators=(',', ':'))
            fh.flush()
            os.fchmod(fh.fileno(), 0o644)
            os.fsync(fh.fileno())
        # Verify the complete file before making it visible to PHP.
        with open(tmp, 'r', encoding='utf-8') as fh:
            if json.load(fh) != payload:
                raise ValueError('Capacity metadata readback mismatch')
        os.replace(tmp, path)
    except Exception:
        try:
            if created:
                os.unlink(tmp)
        except OSError:
            pass
        raise
    return path


def service_capacity_legacy_path(service_id):
    return os.path.join('/tmp',f'brain_python_service_{int(service_id)}.json')


def publish_service_capacity_alias(path,legacy,payload):
    """Keep old CLI receivers on the very same complete metadata inode."""
    import stat
    path,legacy=str(path),str(legacy)
    if path==legacy:return
    previous=None
    if os.path.lexists(legacy):
        previous=os.stat(legacy,follow_symlinks=False)
        if not stat.S_ISREG(previous.st_mode) or previous.st_uid!=os.geteuid():
            raise ValueError('Foreign legacy capacity path')
        with open(legacy,encoding='utf-8')as f:old=json.load(f)
        if old.get('service_id')!=payload['service_id'] or old.get('port')!=payload['port']:
            raise ValueError('Legacy capacity target drift')
        if type(old.get('pid')) is not int or old['pid']<2:
            raise ValueError('Legacy capacity owner schema drift')
        oldpid=old['pid']
        if oldpid!=os.getpid() and os.path.exists(f'/proc/{oldpid}'):
            state=Path(f'/proc/{oldpid}/stat').read_text().rsplit(') ',1)[1].split()[0]
            if state!='Z':raise ValueError('Foreign live legacy capacity owner')
    tmp=f'{legacy}.{os.getpid()}.compat.tmp';created=False
    try:
        os.link(path,tmp,follow_symlinks=False);created=True
        with open(tmp,encoding='utf-8')as f:
            if json.load(f)!=payload:raise ValueError('Compatibility capacity readback drift')
        current=os.stat(legacy,follow_symlinks=False)if os.path.lexists(legacy)else None
        if (previous is None)!=(current is None) or (previous is not None and (previous.st_dev,previous.st_ino)!=(current.st_dev,current.st_ino)):
            raise ValueError('Legacy capacity changed during publication')
        os.replace(tmp,legacy);created=False
        a=os.stat(path,follow_symlinks=False);b=os.stat(legacy,follow_symlinks=False)
        if (a.st_dev,a.st_ino)!=(b.st_dev,b.st_ino):raise ValueError('Capacity alias inode drift')
    finally:
        if created:os.unlink(tmp)


def write_service_capacity(service_id, port, model_limit, *, http_inflight_limit=None,
                           model_queue_limit=0, framework_version='legacy', values_request_timeout=None) -> str:
    """Publish the existing PHP admission ABI atomically; no service bootstrap."""
    service_id, port, model_limit = int(service_id), int(port), int(model_limit)
    http_limit = model_limit if http_inflight_limit is None else int(http_inflight_limit)
    queue_limit = int(model_queue_limit)
    if service_id < 1 or not 1 <= port <= 65535 or model_limit < 1 or http_limit < 1 or queue_limit < 0:
        raise ValueError('Invalid service capacity metadata')
    path = service_capacity_path(service_id)
    payload = dict(service_id=service_id, port=port, pid=os.getpid(),
                   framework_version=str(framework_version), model_compute_concurrency=model_limit,
                   http_inflight_limit=http_limit, model_queue_limit=queue_limit)
    payload.update(service_capacity_identity(service_id, port))
    payload['readiness'] = 'ready'
    if values_request_timeout is not None:
        from request_runtime import positive_budget
        payload['values_request_timeout'] = positive_budget(values_request_timeout, 'HTTP budget', 3600)
    if os.getenv('MODE','dev').lower()=='prod':
        service_admission_inodes(service_id,http_limit,create=True)
        payload['admission_contract']='shared-inode-v1'
    publish_service_capacity_payload(path,payload)
    if os.getenv('MODE','dev').lower()=='prod':
        try:publish_service_capacity_alias(path,service_capacity_legacy_path(service_id),payload)
        except BaseException:
            try:
                with open(path,encoding='utf-8')as f:owned=json.load(f)==payload
                if owned:os.unlink(path)
            except FileNotFoundError:pass
            raise
    return path


def service_port_listening(port, pid=None):
    """The current process, not an earlier worker, must own the TCP listener."""
    process = Path('/proc') / ('self' if pid is None else str(int(pid)))
    sockets = set()
    for fd in (process / 'fd').iterdir():
        try:
            link = os.readlink(fd)
            if link.startswith('socket:['):
                sockets.add(link[8:-1])
        except OSError:
            pass
    for name in ('tcp', 'tcp6'):
        for line in (process / 'net' / name).read_text(encoding='ascii').splitlines()[1:]:
            fields = line.split()
            if len(fields)>9 and fields[3]=='0A' and int(fields[1].rsplit(':',1)[1],16)==int(port) and fields[9] in sockets:
                return True
    return False


def schedule_service_capacity(service_id, port, model_limit, **kwargs):
    """Lifespan runs before Uvicorn binds: publish only after our listener exists."""
    async def publish():
        while not service_port_listening(port):
            await asyncio.sleep(.05)
        return write_service_capacity(service_id, port, model_limit, **kwargs)
    task = asyncio.create_task(publish(), name=f'capacity-ready-{int(service_id)}')
    def report_error(result):
        if not result.cancelled() and result.exception() is not None:
            exc = result.exception()
            logging.error('CAPACITY_PUBLISH_FAILED service=%s', service_id,
                          exc_info=(type(exc), exc, exc.__traceback__))
    task.add_done_callback(report_error)
    return task


def service_capacity_ready(task):
    return bool(task and task.done() and not task.cancelled() and task.exception() is None)


async def stop_service_capacity(task, service_id):
    try:
        if task is not None:
            task.cancel()
            # Publication failures are reported by report_error and exposed by
            # capacity_ready=False. They must not skip the remaining DB/worker
            # cleanup during shutdown.
            await asyncio.gather(task, return_exceptions=True)
    finally:
        primary=service_capacity_path(service_id)
        remove_service_capacity(primary)
        legacy=service_capacity_legacy_path(service_id)
        if legacy!=primary:remove_service_capacity(legacy)


def remove_service_capacity(path) -> None:
    """An exiting worker must not delete a replacement worker's metadata."""
    try:
        with open(path, 'r', encoding='utf-8') as fh:
            data = json.load(fh)
        if int(data.get('pid') or 0) == os.getpid():
            os.unlink(path)
    except Exception:
        pass

#  Режим запуска 
MODE   = os.getenv("MODE", "dev").lower()   # "dev" | "prod"
IS_DEV = MODE == "dev"

#  Трассировка ошибок 
_HANDLER  = os.getenv("HANDLER", "https://server.brain-project.online").rstrip("/")
TRACE_URL = f"{_HANDLER}/trace.php"
DEFAULT_DEVELOPER_EMAIL = "vladyurjevitch@yandex.ru"
EMAIL = os.getenv("ALERT_EMAIL", DEFAULT_DEVELOPER_EMAIL).strip() or DEFAULT_DEVELOPER_EMAIL


def set_alert_email(email: str | None) -> str:
    """Set the per-service trace recipient. One process hosts one model service."""
    global EMAIL
    value = str(email or "").strip()
    if not value or "@" not in value:
        value = os.getenv("ALERT_EMAIL", DEFAULT_DEVELOPER_EMAIL).strip() or DEFAULT_DEVELOPER_EMAIL
    EMAIL = value
    return EMAIL


def send_error_trace(exc: Exception, node: str, script: str = "server.py") -> None:
    """
    Отправляет трассировку ошибки АСИНХРОННО в отдельном потоке,
    чтобы НЕ блокировать asyncio event loop.
    """
    logs = (
        f"Node: {node}\nScript: {script}\n"
        f"Exception: {repr(exc)}\n\nTraceback:\n{traceback.format_exc()}"
    )

    def _send() -> None:
        try:
            log(f" Sending error trace to {TRACE_URL}", node, force=True)
            r = requests.post(
                TRACE_URL,
                data={"url": "fastapi_microservice", "node": node,
                      "email": EMAIL, "logs": logs},
                timeout=10,
            )
            log(f" Trace sent, status={r.status_code}", node, force=True)
        except Exception as e:
            log(f"  Failed to send trace: {e}", node, force=True)

    # daemon=True — поток умрёт вместе с процессом, не задержит shutdown
    threading.Thread(target=_send, daemon=True).start()


#  Логирование 
def log(msg: str, node: str = "", level: str = "info", force: bool = False) -> None:
    """
    DEV  — печатает всё.
    PROD — печатает только level="error" или force=True.
    """
    if IS_DEV or force or level == "error":
        prefix = f"[{node}] " if node else ""
        print(f"{prefix}{msg}")


#  Стандартные ответы 
def ok_response(payload: dict | list) -> dict:
    """{"status": "ok", "payLoad": payload}"""
    return {"status": "ok", "payLoad": payload}


def err_response(
    message: str,
    exc: Exception | None = None,
    node: str = "",
    script: str = "server.py",
) -> dict:
    """
    {"status": "error", "error": message, "payLoad": {}}

    Если передан exc — отправляет трассировку (в фоновом потоке!) и
    перебрасывает исключение, чтобы FastAPI вернул 500.
    """
    if exc is not None:
        send_error_trace(exc, node=node, script=script)  # теперь неблокирующий
        raise exc
    return {"status": "error", "error": message, "payLoad": {}}


#  Engine builder

def _database_url(prefix: str, default_database: str = ""):
    """Build a URL without interpreting punctuation in database credentials."""
    from sqlalchemy.engine import URL
    socket = os.getenv(prefix + "_SOCKET")
    kwargs = dict(
        username=os.getenv(prefix + "_USER", ""),
        password=os.getenv(prefix + "_PASSWORD", ""),
        database=os.getenv(prefix + "_NAME", default_database),
    )
    if socket:
        kwargs["query"] = {"unix_socket": socket}
    else:
        kwargs.update(host=os.getenv(prefix + "_HOST", ""),
                      port=int(os.getenv(prefix + "_PORT", "3306")))
    return URL.create("mysql+aiomysql", **kwargs)


def _service_engine(prefix: str, *, size: int, overflow: int, database: str = ""):
    from sqlalchemy.ext.asyncio import create_async_engine
    from db_runtime import install_disconnect_handler, positive_seconds, mysql_conversions
    engine = create_async_engine(
        _database_url(prefix, database),
        pool_size=size, max_overflow=overflow,
        pool_pre_ping=True, pool_recycle=900,
        pool_timeout=positive_seconds("MYSQL_POOL_TIMEOUT", 30.0),
        connect_args={"connect_timeout": positive_seconds("MYSQL_CONNECT_TIMEOUT", 10.0),
                      "conv": mysql_conversions()},
        echo=False,
    )
    install_disconnect_handler(engine)
    return engine


def build_engines():
    """Separate bounded local/master/super pools; validated before checkout.

    Pre-ping tests an exclusively checked-out connection. It does not repair
    failures during authentication or replay a transaction that has failed.
    """
    return (
        _service_engine("DB", size=20, overflow=20),
        _service_engine("MASTER", size=5, overflow=10, database="brain"),
        _service_engine("SUPER", size=3, overflow=5, database="brain"),
    )


def build_cache_engine():
    """Dedicated values-cache pool on the same SUPER_* storage owner."""
    return _service_engine(
        "SUPER", database="brain",
        size=max(1, int(os.getenv("CACHE_POOL_SIZE", "10"))),
        overflow=max(0, int(os.getenv("CACHE_MAX_OVERFLOW", "10"))),
    )


#  Workers 
async def resolve_workers(engine_super, service_id: int, default: int = 1) -> int:
    """
    Приоритет:
      1. WORKERS > 0 в .env  → берём это значение напрямую (хардкод на ноде).
      2. WORKERS = 0 (или не задан) + DEV → всегда 1.
      3. WORKERS = 0 (или не задан) + PROD → читает brain_service.workers из engine_super;
                                              если =0, использует brain_models.priority.
    """
    env_workers = int(os.getenv("WORKERS", "0"))
    if env_workers > 0:
        return env_workers

    if IS_DEV:
        return 1
    try:
        from sqlalchemy import text
        async with engine_super.connect() as conn:
            res = await conn.execute(
                text("SELECT workers FROM brain_service WHERE id = :sid"),
                {"sid": service_id},
            )
            row = res.fetchone()
            if row and row[0] and int(row[0]) > 0:
                return int(row[0])
            res2 = await conn.execute(
                text("SELECT priority FROM brain_models WHERE id = :sid"),
                {"sid": service_id},
            )
            row2 = res2.fetchone()
            if row2 and row2[0]:
                return max(1, int(row2[0]))
    except Exception as e:
        print(f"  resolve_workers error: {e}")
    return default
