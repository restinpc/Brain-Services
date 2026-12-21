"""
Описание: Alpha Vantage — дневные технические индикаторы 
          Для EUR/USD, BTC/USD, ETH/USD
Ограничения: 5 запросов в минуту, 25 запросов в день.
Запуск:   python Alpha_Vantage.py <table_name> [host] [port] [user] [password] [database]
Строка в .env: ALPHA_VANTAGE_API_KEY=
"""

import os
import sys
import argparse
import traceback
import requests
import mysql.connector
from dotenv import load_dotenv
from datetime import datetime
import time
import math
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from shared.http_rate import wait_http_slot

load_dotenv()

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

#  Конфигурация 
ALPHA_API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")
if not ALPHA_API_KEY:
    print(" ALPHA_VANTAGE_API_KEY не найден в .env")
    sys.exit(1)

_HANDLER   = os.getenv("HANDLER", "https://server.brain-project.online").rstrip("/")
TRACE_URL  = f"{_HANDLER}/trace.php"
NODE_NAME  = os.getenv("NODE_NAME", "Alpha_Vantage")
EMAIL      = os.getenv("ALERT_EMAIL", "samuray150305@gmail.com")

# Free tier Alpha Vantage: до 5 запросов/мин.
_MIN_AV_INTERVAL_SEC = 12.2

# Аргументы командной строки
parser = argparse.ArgumentParser(description="Alpha Vantage Daily Indicators")
parser.add_argument("table_name", help="Имя целевой таблицы")
parser.add_argument("host", nargs="?", default=os.getenv("DB_HOST"))
parser.add_argument("port", nargs="?", default=os.getenv("DB_PORT", "3306"))
parser.add_argument("user", nargs="?", default=os.getenv("DB_USER"))
parser.add_argument("password", nargs="?", default=os.getenv("DB_PASSWORD"))
parser.add_argument("database", nargs="?", default=os.getenv("DB_NAME"))
args = parser.parse_args()

if not all([args.host, args.user, args.password, args.database]):
    print(" Ошибка: не указаны параметры подключения к БД")
    sys.exit(1)

DB_CONFIG = {
    "host": args.host,
    "port": int(args.port),
    "user": args.user,
    "password": args.password,
    "database": args.database,
}

#  Доступные таблицы 
DATASETS = {
    "sasha_alpha_daily_eurusd_ind": {
        "description": "Дневные технические индикаторы EUR/USD",
        "type": "forex",
        "from_currency": "EUR",
        "to_currency": "USD",
        "function_base": "FX_DAILY",
        "indicators": ["SMA", "EMA", "RSI", "BBANDS"]
    },
    "sasha_alpha_daily_btcusd_ind": {
        "description": "Дневные технические индикаторы BTC/USD",
        "type": "crypto",
        "symbol": "BTC",
        "market": "USD",
        "function_base": "DIGITAL_CURRENCY_DAILY",
        "indicators": ["SMA", "EMA", "RSI", "BBANDS"]
    },
    "sasha_alpha_daily_ethusd_ind": {
        "description": "Дневные технические индикаторы ETH/USD",
        "type": "crypto",
        "symbol": "ETH",
        "market": "USD",
        "function_base": "DIGITAL_CURRENCY_DAILY",
        "indicators": ["SMA", "EMA", "RSI", "BBANDS"]
    },
}

#  Создание таблицы 
def ensure_table(table_name: str):
    conn = mysql.connector.connect(**DB_CONFIG)
    c = conn.cursor()
    c.execute(f"""
        CREATE TABLE IF NOT EXISTS `{table_name}` (
            id              INT AUTO_INCREMENT PRIMARY KEY,
            datetime_iso    DATE        NOT NULL,   -- только дата для daily
            sma_20          DOUBLE,
            ema_12          DOUBLE,
            ema_26          DOUBLE,
            rsi_14          DOUBLE,
            bb_middle       DOUBLE,
            bb_upper        DOUBLE,
            bb_lower        DOUBLE,
            loaded_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY uq_date (datetime_iso),
            INDEX idx_date (datetime_iso)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        COMMENT='{DATASETS[table_name]["description"]}';
    """)
    conn.commit()
    c.close()
    conn.close()

#  Последняя дата в БД 
def get_latest_date(table_name: str):
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        c = conn.cursor()
        c.execute(f"SELECT MAX(datetime_iso) FROM `{table_name}`")
        row = c.fetchone()
        c.close()
        conn.close()
        return row[0] if row and row[0] else None
    except:
        return None

#  Отправка ошибки 
def send_error_trace(exc: Exception):
    import threading
    logs = f"Node: {NODE_NAME}\nScript: Alpha_Vantage.py\nException: {repr(exc)}\n\nTraceback:\n{traceback.format_exc()}"

    def _send():
        try:
            requests.post(TRACE_URL, data={
                "url": "Alpha_Vantage",
                "node": NODE_NAME,
                "email": EMAIL,
                "logs": logs
            }, timeout=10)
        except:
            pass
    threading.Thread(target=_send, daemon=True).start()

#  Запрос данных из Alpha Vantage 
def fetch_indicator(config: dict, indicator: str = None, time_period_override: int = None):
    try:
        base_url = "https://www.alphavantage.co/query"
        params = {
            "apikey": ALPHA_API_KEY,
            "outputsize": "compact", 
        }

        if indicator:
            params["function"] = indicator
        else:
            params["function"] = config["function_base"]

        # Параметры для индикаторов
        if indicator:
            
            if config["type"] == "forex":
                params["symbol"] = f"{config['from_currency']}{config['to_currency']}"
            else:  # crypto
                params["symbol"] = config["symbol"]
                params["market"] = config["market"]

            params["interval"] = "daily"
            params["series_type"] = "close"
            if time_period_override is not None:
                params["time_period"] = time_period_override
            elif indicator in ["SMA", "EMA", "BBANDS"]:
                params["time_period"] = 20
            elif indicator == "RSI":
                params["time_period"] = 14
        else:
            if config["type"] == "forex":
                params["from_symbol"] = config["from_currency"]
                params["to_symbol"]   = config["to_currency"]
            else:
                params["symbol"] = config["symbol"]
                params["market"] = config["market"]

        # Соблюдаем лимит, ретраи при throttling.
        data = {}
        for attempt in range(1, 4):
            # All three registered table writers use the same provider key.
            wait_http_slot("alphavantage", _MIN_AV_INTERVAL_SEC)

            proxy_host = os.getenv("HTTP_PROXY_HOST", "10.10.11.1").strip()
            proxy_port = os.getenv("HTTP_PROXY_PORT", "3128").strip()
            proxy = f"http://{proxy_host}:{proxy_port}"
            response = requests.get(base_url, params=params,
                                    proxies={"http": proxy, "https": proxy} if proxy_host else None,
                                    timeout=30)
            response.raise_for_status()
            data = response.json()

            if "Note" in data or "Information" in data:
                msg = data.get("Note") or data.get("Information")
                print(f" Alpha Vantage throttle/info (attempt {attempt}/3): {msg}")
                if attempt < 3:
                    time.sleep(_MIN_AV_INTERVAL_SEC)
                    continue
            break

        if "Error Message" in data or "Note" in data or "Information" in data:
            print(f" Alpha Vantage: {data.get('Error Message') or data.get('Note') or data.get('Information')}")
            return {}

        # Находим временной ряд
        for key in data:
            if any(k in key for k in ["Time Series", "SMA", "EMA", "RSI", "MACD", "BBANDS"]):
                return data[key]
        return {}

    except Exception as e:
        status = getattr(getattr(e, "response", None), "status_code", None)
        print(f" Ошибка при запросе {indicator or 'base'}: {type(e).__name__} HTTP={status}")
        return {}

#  Основная обработка 
def process(table_name: str):
    config = DATASETS[table_name]
    ensure_table(table_name)

    latest = get_latest_date(table_name)
    print(f" Последняя дата в БД: {latest or 'таблица пуста'}")

    # Качаем каждый индикатор отдельно
    indicator_data = {}
    indicators_to_fetch = config.get("indicators", [])
    for ind in indicators_to_fetch:
        print(f" Загрузка индикатора {ind}...")
        if ind == "EMA":
            ema12 = fetch_indicator(config, "EMA", time_period_override=12)
            if not ema12:
                raise RuntimeError("ALPHA_PARTIAL_INDICATOR_FETCH")
            ema26 = fetch_indicator(config, "EMA", time_period_override=26)
            if not ema26:
                raise RuntimeError("ALPHA_PARTIAL_INDICATOR_FETCH")
            if ema12:
                indicator_data["EMA12"] = ema12
            if ema26:
                indicator_data["EMA26"] = ema26
        else:
            ind_data = fetch_indicator(config, ind)
            if not ind_data:
                raise RuntimeError("ALPHA_PARTIAL_INDICATOR_FETCH")
            indicator_data[ind] = ind_data

    required = {"SMA", "EMA12", "EMA26", "RSI", "BBANDS"}
    if not required.issubset(indicator_data):
        raise RuntimeError("ALPHA_PARTIAL_INDICATOR_FETCH")

    # Объединяем данные по датам
    rows = []
    # Берём даты из первого доступного индикатора
    sample_key = next(iter(indicator_data.values()))
    for dt_str in sample_key.keys():
        try:
            dt = datetime.strptime(dt_str, "%Y-%m-%d").date()  # только дата

            if latest and dt <= latest:
                continue

            row = [dt]

            # Missing provider values must never become invented zeroes.
            row.extend(float(indicator_data[name][dt_str][field]) for name, field in (
                ("SMA", "SMA"), ("EMA12", "EMA"), ("EMA26", "EMA"), ("RSI", "RSI"),
                ("BBANDS", "Real Middle Band"), ("BBANDS", "Real Upper Band"),
                ("BBANDS", "Real Lower Band")))
            if not all(math.isfinite(value) for value in row[1:]):
                raise ValueError("ALPHA_NONFINITE_INDICATOR")

            rows.append(tuple(row))

        except (KeyError, ValueError, TypeError, OverflowError):
            raise RuntimeError("ALPHA_INCOMPLETE_INDICATOR_ROW") from None

    print(f" Найдено новых дней: {len(rows)}")

    if not rows:
        print(" Нет новых данных")
        return

    # Запись в БД
    conn = mysql.connector.connect(**DB_CONFIG)
    c = conn.cursor()
    sql = f"""
        INSERT IGNORE INTO `{table_name}` 
        (datetime_iso, sma_20, ema_12, ema_26, rsi_14, bb_middle, bb_upper, bb_lower)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """
    c.executemany(sql, rows)
    conn.commit()
    print(f" Записано {c.rowcount} новых строк")
    c.close()
    conn.close()

#  Запуск 
def main():
    if args.table_name not in DATASETS:
        print(f" Неизвестная таблица '{args.table_name}'.")
        print("Доступные:")
        for name in DATASETS:
            print(f"  - {name}")
        sys.exit(1)

    print(f" Alpha Vantage Daily Indicators (Free Tier Only)")
    print(f"   Таблица: {args.table_name}")
    print("=" * 65)

    try:
        process(args.table_name)
    except Exception as e:
        print(f"\n Критическая ошибка: {e!r}")
        send_error_trace(e)
        sys.exit(1)

    print("=" * 65)
    print(" ГОТОВО")


if __name__ == "__main__":
    main()