import argparse
import csv
import hashlib
import os
import re
import sys
import time
import traceback
from datetime import UTC, datetime
from urllib.parse import quote, urlsplit

import mysql.connector
import requests
from dotenv import load_dotenv

load_dotenv()

_HANDLER = os.getenv("HANDLER", "https://server.brain-project.online").rstrip("/")
TRACE_URL = f"{_HANDLER}/trace.php"
NODE_NAME = os.getenv("NODE_NAME", "whale_parser")
EMAIL = os.getenv("ALERT_EMAIL", "твоя почта")
PROXY_SERVER = os.getenv("PLAYWRIGHT_PROXY_SERVER", "").strip()
PROXY_USERNAME = os.getenv("PLAYWRIGHT_PROXY_USERNAME", "").strip()
PROXY_PASSWORD = os.getenv("PLAYWRIGHT_PROXY_PASSWORD", "").strip()
HTTP_PROXY_HOST = os.getenv("HTTP_PROXY_HOST", "").strip()
HTTP_PROXY_PORT = os.getenv("HTTP_PROXY_PORT", "3128").strip()
HTTP_PROXY_USERNAME = os.getenv("HTTP_PROXY_USERNAME", "").strip()
HTTP_PROXY_PASSWORD = os.getenv("HTTP_PROXY_PASSWORD", "").strip()
READ_TIMEOUT = int(os.getenv("PLAYWRIGHT_NAV_TIMEOUT_MS", "150000")) / 1000
DISABLE_PROXY_ON_521 = os.getenv("WHALE_DISABLE_PROXY_ON_521", "true").lower() == "true"
ALERTS_URL = "https://whale-alert.io/data.json"
ALERTS_LIMIT = 20


def send_error_trace(exc: Exception, script_name: str = "whaleAlert_clean.py"):
    import threading

    logs = (
        f"Node: {NODE_NAME}\n"
        f"Script: {script_name}\n"
        f"Exception: {repr(exc)}\n\n"
        f"Traceback:\n{traceback.format_exc()}"
    )

    def _send():
        try:
            requests.post(
                TRACE_URL,
                data={"url": "cli_script", "node": NODE_NAME, "email": EMAIL, "logs": logs},
                timeout=10,
            )
        except Exception:
            pass

    threading.Thread(target=_send, daemon=True).start()


parser = argparse.ArgumentParser(description="Whale Alert Parser (лента) -> MySQL")
parser.add_argument("table_name", help="Имя целевой таблицы в БД")
parser.add_argument("host", nargs="?", default=os.getenv("DB_HOST"))
parser.add_argument("port", nargs="?", default=os.getenv("DB_PORT", "3306"))
parser.add_argument("user", nargs="?", default=os.getenv("DB_USER"))
parser.add_argument("password", nargs="?", default=os.getenv("DB_PASSWORD"))
parser.add_argument("database", nargs="?", default=os.getenv("DB_NAME"))
args = parser.parse_args()

if not all([args.host, args.user, args.password, args.database]):
    print("[ERROR] Ошибка: не указаны параметры подключения к БД")
    sys.exit(1)

DB_CONFIG = {
    "host": args.host,
    "port": int(args.port),
    "user": args.user,
    "password": args.password,
    "database": args.database,
}

DATASETS = {"sasha_whale_btc_eth_transactions"}


def _configured_proxy() -> str | None:
    # Сохраняем приоритет настроек старого парсера.
    if PROXY_SERVER:
        server, username, password = PROXY_SERVER, PROXY_USERNAME, PROXY_PASSWORD
    elif HTTP_PROXY_HOST:
        server = f"http://{HTTP_PROXY_HOST}:{HTTP_PROXY_PORT}"
        username, password = HTTP_PROXY_USERNAME, HTTP_PROXY_PASSWORD
    else:
        return None

    if "://" not in server:
        server = f"http://{server}"
    if server.startswith("socks5://"):
        server = server.replace("socks5://", "socks5h://", 1)
    if not username:
        return server

    url = urlsplit(server)
    host = url.netloc.rsplit("@", 1)[-1]
    auth = f"{quote(username, safe='')}:{quote(password, safe='')}"
    return url._replace(netloc=f"{auth}@{host}").geturl()


def ensure_table(table_name: str):
    conn = mysql.connector.connect(**DB_CONFIG)
    c = conn.cursor()

    c.execute(
        f"""
        CREATE TABLE IF NOT EXISTS `{table_name}` (
            id              INT AUTO_INCREMENT PRIMARY KEY,
            event_time      DATETIME        NOT NULL,
            symbol          VARCHAR(16)     NOT NULL,
            amount          BIGINT          NOT NULL,
            usd_value       BIGINT          NOT NULL,
            from_addr       TEXT,
            to_addr         TEXT,
            tx_hash         CHAR(64)        NOT NULL,
            parsed_at       TIMESTAMP       DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY uq_tx_hash (tx_hash),
            INDEX idx_event_time (event_time),
            INDEX idx_parsed (parsed_at)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
        """
    )

    c.execute(f"SHOW COLUMNS FROM `{table_name}`")
    cols = {row[0] for row in c.fetchall()}

    if "event_time" not in cols:
        c.execute(f"ALTER TABLE `{table_name}` ADD COLUMN event_time DATETIME NULL AFTER id")
    if "tx_hash" not in cols:
        c.execute(f"ALTER TABLE `{table_name}` ADD COLUMN tx_hash CHAR(64) NULL AFTER to_addr")
    if "time_ago" in cols:
        c.execute(f"UPDATE `{table_name}` SET event_time = parsed_at WHERE event_time IS NULL")
        c.execute(f"ALTER TABLE `{table_name}` DROP COLUMN time_ago")

    c.execute(f"UPDATE `{table_name}` SET event_time = parsed_at WHERE event_time IS NULL")
    c.execute(f"ALTER TABLE `{table_name}` MODIFY COLUMN event_time DATETIME NOT NULL")
    c.execute(
        f"""
        UPDATE `{table_name}`
        SET tx_hash = SHA2(
            CONCAT_WS('|',
                symbol,
                CAST(amount AS CHAR),
                CAST(usd_value AS CHAR),
                COALESCE(from_addr, ''),
                COALESCE(to_addr, '')
            ),
            256
        )
        WHERE tx_hash IS NULL OR tx_hash = ''
        """
    )
    c.execute(f"ALTER TABLE `{table_name}` MODIFY COLUMN tx_hash CHAR(64) NOT NULL")

    try:
        c.execute(f"CREATE UNIQUE INDEX uq_tx_hash ON `{table_name}` (tx_hash)")
    except Exception:
        pass

    conn.commit()
    c.close()
    conn.close()
    print(f"[OK] Таблица `{table_name}` готова")


def _build_tx_hash(symbol: str, amount: int, usd_value: int, from_addr: str, to_addr: str) -> str:
    raw = f"{symbol}|{amount}|{usd_value}|{from_addr.strip().lower()}|{to_addr.strip().lower()}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _parse_alerts(payload: object) -> list:
    if not isinstance(payload, dict) or not isinstance(payload.get("alerts"), list):
        raise ValueError("Ответ Whale Alert не содержит список alerts")

    rows = []
    malformed = 0
    number_pattern = r"[0-9]+(?:,[0-9]{3})*"
    for alert in payload["alerts"]:
        if not isinstance(alert, str):
            malformed += 1
            continue
        try:
            timestamp, _, asset, value, description, *_ = next(csv.reader([alert], strict=True))
        except (csv.Error, ValueError):
            malformed += 1
            continue

        description = description.strip()
        if not re.match(r"transferred\b", description, re.IGNORECASE):
            continue
        transfer = re.fullmatch(r"transferred\s+from\s+(.+?)\s+to\s+(.+)", description, re.IGNORECASE)
        asset_match = re.fullmatch(rf"({number_pattern})\s*[#$]([A-Z0-9]{{1,16}})", asset.strip(), re.IGNORECASE)
        usd_match = re.fullmatch(rf"({number_pattern})\s*USD", value.strip(), re.IGNORECASE)
        if not (transfer and asset_match and usd_match):
            malformed += 1
            continue

        try:
            event_time = datetime.fromtimestamp(int(timestamp), UTC)
        except (OverflowError, OSError, ValueError):
            malformed += 1
            continue

        symbol = asset_match[2].upper()
        amount = int(asset_match[1].replace(",", ""))
        usd_value = int(usd_match[1].replace(",", ""))
        from_addr = transfer[1].strip()[:500]
        to_addr = transfer[2].strip()[:500]
        tx_hash = _build_tx_hash(symbol, amount, usd_value, from_addr, to_addr)
        rows.append((event_time, symbol, amount, usd_value, from_addr, to_addr, tx_hash))

    if malformed:
        message = f"Записей Whale Alert неожиданного формата: {malformed}"
        if not rows:
            raise ValueError(message)
        print(f"[WARN] {message}")
    return rows


def fetch_transactions() -> list:
    proxy = _configured_proxy()
    print(f"[INFO] Загружаем последние {ALERTS_LIMIT} уведомлений Whale Alert...")
    max_attempts = 3
    with requests.Session() as session:
        for attempt in range(1, max_attempts + 1):
            try:
                response = session.get(
                    ALERTS_URL,
                    params={"alerts": ALERTS_LIMIT},
                    proxies={"https": proxy} if proxy else None,
                    timeout=(15, READ_TIMEOUT),
                )
                if response.status_code == 521 and proxy and DISABLE_PROXY_ON_521 and attempt < max_attempts:
                    print("[WARN] Whale Alert вернул HTTP 521 через прокси. Повторяем напрямую.")
                    proxy = None
                    session.trust_env = False
                    continue
                response.raise_for_status()
                rows = _parse_alerts(response.json())
            except (requests.RequestException, ValueError) as exc:
                if attempt == max_attempts:
                    raise
                print(f"[WARN] Попытка {attempt}/{max_attempts}: {exc}")
                time.sleep(attempt * 3)
            else:
                print(f"[OK] Найдено {len(rows)} переводов в ленте (все активы)")
                return rows


def save_rows(table_name: str, rows: list):
    if not rows:
        print("[WARN] Нет данных для сохранения")
        return

    parsed_at = datetime.now(UTC).replace(tzinfo=None)
    prepared = [
        (event_time.replace(tzinfo=None), symbol, amount, usd_value, from_addr, to_addr, tx_hash, parsed_at)
        for event_time, symbol, amount, usd_value, from_addr, to_addr, tx_hash in rows
    ]

    conn = mysql.connector.connect(**DB_CONFIG)
    c = conn.cursor()
    c.executemany(
        f"""
        INSERT IGNORE INTO `{table_name}`
        (event_time, symbol, amount, usd_value, from_addr, to_addr, tx_hash, parsed_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        prepared,
    )
    conn.commit()
    print(f"[OK] Записано {c.rowcount} новых записей в `{table_name}`")
    c.close()
    conn.close()


def process(table_name: str):
    ensure_table(table_name)
    print("[INFO] Парсим ленту транзакций (все активы)...")
    rows = fetch_transactions()
    save_rows(table_name, rows)


def main():
    if args.table_name not in DATASETS:
        print(f"[ERROR] Неизвестная таблица. Доступны: {sorted(DATASETS)}")
        sys.exit(1)
    print("Whale Alert Parser")
    print(f"   Таблица: {args.table_name}")
    print("=" * 70)
    process(args.table_name)
    print("=" * 70)
    print("DONE")


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        print(f"[ERROR] Критическая ошибка: {e!r}")
        send_error_trace(e)
        sys.exit(1)
