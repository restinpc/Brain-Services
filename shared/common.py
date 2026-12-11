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


def write_service_capacity(service_id, port, model_limit, *, http_inflight_limit=None,
                           model_queue_limit=0, framework_version='legacy') -> str:
    """Publish the existing PHP admission ABI atomically; no service bootstrap."""
    service_id, port, model_limit = int(service_id), int(port), int(model_limit)
    http_limit = model_limit if http_inflight_limit is None else int(http_inflight_limit)
    queue_limit = int(model_queue_limit)
    if service_id < 1 or not 1 <= port <= 65535 or model_limit < 1 or http_limit < 1 or queue_limit < 0:
        raise ValueError('Invalid service capacity metadata')
    path = f'/tmp/brain_python_service_{service_id}.json'
    tmp = f'{path}.{os.getpid()}.tmp'
    payload = dict(service_id=service_id, port=port, pid=os.getpid(),
                   framework_version=str(framework_version), model_compute_concurrency=model_limit,
                   http_inflight_limit=http_limit, model_queue_limit=queue_limit)
    try:
        with open(tmp, 'w', encoding='utf-8') as fh:
            json.dump(payload, fh, separators=(',', ':'))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        os.chmod(path, 0o644)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return path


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
def build_engines():
    """
    Создаёт три AsyncEngine из переменных окружения:
      - engine_vlad  : локальная БД сервиса  (DB_*)
      - engine_brain : мастер-нода проекта   (MASTER_*)
      - engine_super : супер-нода (таблицы brain_service и т.п.) (SUPER_*)

    Возвращает (engine_vlad, engine_brain, engine_super).

    pool_pre_ping=True — SQLAlchemy проверяет соединение перед использованием,
    автоматически переподключается при "stale" коннекте (например, после
    простоя или рестарта MySQL). Предотвращает ошибки типа
    "Lost connection to MySQL server".
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    def _url(host, port, user, password, name, socket=None):
        if socket:
            from sqlalchemy.engine import URL
            return URL.create("mysql+aiomysql",username=user,password=password,
                database=name,query={"unix_socket":socket})
        return f"mysql+aiomysql://{user}:{password}@{host}:{port}/{name}"

    engine_vlad = create_async_engine(
        _url(
            os.getenv("DB_HOST",     ""),
            os.getenv("DB_PORT",     "3306"),
            os.getenv("DB_USER",     ""),
            os.getenv("DB_PASSWORD", ""),
            os.getenv("DB_NAME",     ""),
            os.getenv("DB_SOCKET"),
        ),
        pool_size=20,
        max_overflow=20,
        # pool_pre_ping=False — ВАЖНО: pool_pre_ping=True вызывает
        # "Packet sequence number wrong" в aiomysql при высокой нагрузке.
        # Pre-ping шлёт запрос на соединение, которое может быть занято
        # другой корутиной → ломает порядок пакетов протокола MySQL.
        # Вместо этого используем pool_recycle + явную инвалидацию в cache_helper.
        pool_pre_ping=False,
        pool_recycle=900,   # пересоздавать соединения каждые 15 мин
        echo=False,
    )

    engine_brain = create_async_engine(
        _url(
            os.getenv("MASTER_HOST",     ""),
            os.getenv("MASTER_PORT",     "3306"),
            os.getenv("MASTER_USER",     ""),
            os.getenv("MASTER_PASSWORD", ""),
            os.getenv("MASTER_NAME",     "brain"),
            os.getenv("MASTER_SOCKET"),
        ),
        pool_size=5,
        max_overflow=10,
        pool_pre_ping=False,
        pool_recycle=900,
        echo=False,
    )

    engine_super = create_async_engine(
        _url(
            os.getenv("SUPER_HOST",     ""),
            os.getenv("SUPER_PORT",     "3306"),
            os.getenv("SUPER_USER",     ""),
            os.getenv("SUPER_PASSWORD", ""),
            os.getenv("SUPER_NAME",     "brain"),
            os.getenv("SUPER_SOCKET"),
        ),
        pool_size=3,
        max_overflow=5,
        pool_pre_ping=False,
        pool_recycle=900,
        echo=False,
    )

    return engine_vlad, engine_brain, engine_super


def build_cache_engine():
    """
    Отдельный AsyncEngine для общего values-cache.

    Он использует ТЕ ЖЕ SUPER_* настройки, что и engine_super, поэтому кеш
    физически хранится в БД первой (super) ноды. Отдельный пул нужен, чтобы
    массовый fill_cache не занимал маленький служебный пул engine_super.
    """
    from sqlalchemy.ext.asyncio import create_async_engine

    def _url(host, port, user, password, name, socket=None):
        if socket:
            from sqlalchemy.engine import URL
            return URL.create("mysql+aiomysql",username=user,password=password,
                database=name,query={"unix_socket":socket})
        return f"mysql+aiomysql://{user}:{password}@{host}:{port}/{name}"

    return create_async_engine(
        _url(
            os.getenv("SUPER_HOST",     ""),
            os.getenv("SUPER_PORT",     "3306"),
            os.getenv("SUPER_USER",     ""),
            os.getenv("SUPER_PASSWORD", ""),
            os.getenv("SUPER_NAME",     "brain"),
            os.getenv("SUPER_SOCKET"),
        ),
        pool_size=max(1, int(os.getenv("CACHE_POOL_SIZE", "10"))),
        max_overflow=max(0, int(os.getenv("CACHE_MAX_OVERFLOW", "10"))),
        pool_pre_ping=False,
        pool_recycle=900,
        echo=False,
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
