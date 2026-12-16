"""
FRED API Parser
Запуск:   python FRED.py <table_name> [host] [port] [user] [password] [database]
Доступные table_name:
    sasha_fred_dff
    sasha_fred_dgs10
    sasha_fred_vixcls
    sasha_fred_dexuseu
    sasha_fred_t10yie
    sasha_fred_cbbtcusd
    sasha_fred_currcir
    sasha_fred_wm2ns
    sasha_fred_gold_price_idx
    sasha_fred_copper_price
    sasha_fred_precious_metals_idx
"""

#  1. ИМПОРТЫ
import os
import sys
import argparse
import traceback
import json
import math
import re
from html import unescape
import requests
import mysql.connector
from dotenv import load_dotenv
from datetime import date, datetime, timedelta, timezone

#  2. КОНФИГ
load_dotenv()

FRED_API_KEY = os.getenv("FRED_API_KEY")

_HANDLER   = os.getenv("HANDLER", "https://server.brain-project.online").rstrip("/")
TRACE_URL  = f"{_HANDLER}/trace.php"
NODE_NAME  = os.getenv("NODE_NAME", "FRED")
EMAIL      = os.getenv("ALERT_EMAIL", "samuray150305@gmail.com")

#  3. ТРАССИРОВКА ОШИБОК
def send_error_trace(exc: Exception, script_name: str = "FRED.py"):
    """
    Отправляет трассировку в фоновом потоке — не блокирует основной процесс.
    """
    import threading
    logs = f"Node: {NODE_NAME}\nScript: {script_name}\nException: {repr(exc)}\n\nTraceback:\n{traceback.format_exc()}"

    def _send():
        try:
            requests.post(TRACE_URL, data={"url": "cli_script", "node": NODE_NAME, "email": EMAIL, "logs": logs}, timeout=10)
        except:
            pass

    threading.Thread(target=_send, daemon=True).start()

#  4. АРГУМЕНТЫ
parser = argparse.ArgumentParser(description="FRED Parser → MySQL")
parser.add_argument("table_name",  help="Имя целевой таблицы в БД")
parser.add_argument("host",        nargs="?", default=os.getenv("DB_HOST"))
parser.add_argument("port",        nargs="?", default=os.getenv("DB_PORT", "3306"))
parser.add_argument("user",        nargs="?", default=os.getenv("DB_USER"))
parser.add_argument("password",    nargs="?", default=os.getenv("DB_PASSWORD"))
parser.add_argument("database",    nargs="?", default=os.getenv("DB_NAME"))
args = parser.parse_args()

if not all([args.host, args.user, args.password, args.database]):
    print(" Ошибка: не указаны параметры подключения к БД")
    sys.exit(1)

DB_CONFIG = {
    "host":     args.host,
    "port":     int(args.port),
    "user":     args.user,
    "password": args.password,
    "database": args.database,
}

#  5. ТАБЛИЦЫ
DATASETS = {
    "sasha_fred_dff": {
        "series_id": "DFF",
        "description": "Effective Federal Funds Rate — Эффективная ставка по федеральным фондам"
    },
    "sasha_fred_dgs10": {
        "series_id": "DGS10",
        "description": "10-Year Treasury — Доходность 10-летних казначейских облигаций"
    },
    "sasha_fred_vixcls": {
        "series_id": "VIXCLS",
        "description": "Risk index — Индекс волатильности VIX"
    },
    "sasha_fred_dexuseu": {
        "series_id": "DEXUSEU",
        "description": "EUR/USD — Номинальный спот"
    },
    "sasha_fred_t10yie": {
        "series_id": "T10YIE",
        "description": "10-Year Breakeven Inflation Rate — 10-летний безубыточный уровень инфляции"
    },
    "sasha_fred_cbbtcusd": {
        "series_id": "CBBTCUSD",
        "description": "BTC — Цена Bitcoin от Coinbase (USD)"
    },
    "sasha_fred_currcir": {
        "series_id": "CURRCIR",
        "description": "Currency in Circulation — Объем денежных средств в обращении (эмиссия)"
    },
    "sasha_fred_wcurcir": {
        "series_id": "WCURCIR",
        "description": "Currency in Circulation — Week average, weekly ending Wednesday (millions of USD, NSA)"
    },
    "sasha_fred_wm2ns": {
        "series_id": "WM2NS",
        "description": "M2 Money Stock — Недельный M2"
    },
    "sasha_fred_gold_price_idx": {
        "series_id": "IP7108",
        "description": "Gold (Import Price Index) — Импортный ценовой индекс золота"
    },
    "sasha_fred_copper_price": {
        "series_id": "PCOPPUSDM",
        "description": "Global price of Copper — Глобальная цена на медь (USD/metric ton)"
    },
    "sasha_fred_precious_metals_idx": {
        "series_id": "WPU102406",
        "description": "Secondary Precious Metals (PPI) — Индекс цен вторичных драгоценных металлов"
    },
}

#  6. СОЗДАНИЕ ТАБЛИЦЫ
def ensure_table(table_name: str):
    conn = mysql.connector.connect(**DB_CONFIG)
    c = conn.cursor()
    c.execute(f"""
        CREATE TABLE IF NOT EXISTS `{table_name}` (
            id         INT AUTO_INCREMENT PRIMARY KEY,
            date_iso   DATE        NOT NULL,
            value      DOUBLE,
            loaded_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY uq_date (date_iso),
            INDEX idx_date (date_iso)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        COMMENT='{DATASETS[table_name]["description"]}';
    """)
    conn.commit()
    c.close()
    conn.close()

#  7. ПОСЛЕДНЯЯ ДАТА В БД (для инкрементальной загрузки)
def get_latest_date(table_name: str):
    """
    Возвращает максимальную дату из таблицы или None если таблица пуста.
    """
    try:
        conn = mysql.connector.connect(**DB_CONFIG)
        c = conn.cursor()
        c.execute(f"SELECT MAX(date_iso) FROM `{table_name}`")
        row = c.fetchone()
        c.close()
        conn.close()
        return row[0] if row and row[0] else None
    except:
        return None

#  8. ПОЛУЧЕНИЕ ДАННЫХ
def fetch_data(config: dict, observation_start: str = None, *, strict=False) -> list:
    """
    Запрос к FRED API. Поддерживает observation_start для инкрементальной загрузки.
    """
    try:
        params = {
            "series_id": config["series_id"],
            "api_key": FRED_API_KEY,
            "file_type": "json",
        }
        if observation_start:
            params["observation_start"] = observation_start

        response = requests.get(
            "https://api.stlouisfed.org/fred/series/observations",
            params=params,
            timeout=30,
        )

        if response.status_code != 200:
            if strict:
                raise RuntimeError(f"FRED_HTTP_{response.status_code}")
            print(f" HTTP {response.status_code} (series: {config['series_id']})")
            print(response.text[:500])
            return []

        data = response.json()
        if strict and (not isinstance(data, dict) or 'observations' not in data
                       or 'error_code' in data or 'error_message' in data):
            raise ValueError("FRED_RESPONSE_CONTRACT")
        observations = data.get("observations", [])
        if strict and not isinstance(observations, list):
            raise ValueError("FRED_OBSERVATIONS_SHAPE")
        print(f" Получено наблюдений от FRED: {len(observations)}")
        return observations

    except Exception as e:
        if strict:
            if str(e) in ('FRED_RESPONSE_CONTRACT', 'FRED_OBSERVATIONS_SHAPE') or re.fullmatch(r'FRED_HTTP_\d{3}', str(e)):
                raise
            # Request exceptions can embed the URL, including its API key.
            raise RuntimeError('FRED_FETCH_FAILED_'+type(e).__name__) from None
        print(f" Ошибка запроса к FRED: {e}")
        return []

H10_EUR_URL = "https://www.federalreserve.gov/releases/h10/hist/dat00_eu.htm"


def dexuseu_fred_rows(raw):
    rows = {}
    for item in raw:
        stamp = item['date']
        if not isinstance(stamp, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', stamp):
            raise ValueError('FRED_DEXUSEU_DATE')
        day = date.fromisoformat(stamp)
        if day > datetime.now(timezone.utc).date():
            raise ValueError('FRED_DEXUSEU_DATE')
        value = item.get('value')
        if value in (None,'.','','NA'):
            continue
        value = float(value)
        if isinstance(item['value'], bool) or not math.isfinite(value) or value <= 0 or day in rows:
            raise ValueError('FRED_DEXUSEU_VALUE')
        rows[day] = value
    return rows


def _h10_text(value):
    return " ".join(unescape(re.sub(r"<[^>]+>", "", value)).split())


def parse_h10_eur(body, today):
    """Strict official USD/EUR history; ND is a published missing value, never zero."""
    text = body.decode("utf-8", errors="strict")
    releases = re.findall(r'<div\b[^>]*class="dates"[^>]*>(.*?)</div>', text, re.S)
    units = re.findall(r'<span\b[^>]*class="tableunit"[^>]*>(.*?)</span>', text, re.S)
    tables = re.findall(r'<table\b[^>]*title="Historical Rates for the EU Euro\s*"[^>]*>(.*?)</table>', text, re.S)
    if len(releases) != 1 or len(units) != 1 or len(tables) != 1 or _h10_text(units[0]) != '(Rates in U.S. dollars per EU euro)':
        raise ValueError("FRB_H10_EUR_IDENTITY")
    stamp = re.fullmatch(r'Release Date: (Monday|Tuesday|Wednesday|Thursday|Friday), ([A-Za-z]+) (\d{1,2}), (\d{4})', _h10_text(releases[0]))
    months = {name:i+1 for i,name in enumerate(('JAN','FEB','MAR','APR','MAY','JUN','JUL','AUG','SEP','OCT','NOV','DEC'))}
    if not stamp or stamp[2][:3].upper() not in months:
        raise ValueError("FRB_H10_RELEASE_DATE")
    released = date(int(stamp[4]), months[stamp[2][:3].upper()], int(stamp[3]))
    weekdays = ('Monday','Tuesday','Wednesday','Thursday','Friday','Saturday','Sunday')
    if released > today or weekdays[released.weekday()] != stamp[1]:
        raise ValueError("FRB_H10_RELEASE_DATE")
    monday = released - timedelta(days=released.weekday())
    expected = [monday - timedelta(days=n) for n in (7,6,5,4,3)]
    rows = {}
    for row in re.findall(r'<tr\b[^>]*>(.*?)</tr>', tables[0], re.S):
        cells = [_h10_text(m[1]) for m in re.findall(r'<(th|td)\b[^>]*>(.*?)</\1>', row, re.S)]
        if len(cells) != 2:
            raise ValueError("FRB_H10_ROW_SHAPE")
        matched = re.fullmatch(r'(\d{1,2})-([A-Z]{3})-(\d{2})', cells[0])
        if not matched or matched[2] not in months:
            raise ValueError("FRB_H10_OBSERVATION_DATE")
        day = date(2000+int(matched[3]), months[matched[2]], int(matched[1]))
        if day in rows or (rows and day <= next(reversed(rows))) or day >= monday or day.weekday() >= 5:
            raise ValueError("FRB_H10_OBSERVATION_ORDER")
        if cells[1] != 'ND' and not re.fullmatch(r'\d+\.\d+', cells[1]):
            raise ValueError("FRB_H10_VALUE")
        value = None if cells[1] == 'ND' else float(cells[1])
        if value is not None and (not math.isfinite(value) or value <= 0):
            raise ValueError("FRB_H10_VALUE")
        rows[day] = value
    if list(rows)[-5:] != expected or not any(rows[day] is not None for day in expected):
        raise ValueError("FRB_H10_INCOMPLETE_RELEASE")
    return released, rows


def dexuseu_rows(raw):
    """Validate complete append coverage and saved overlap before any fallback write."""
    from model100_primary_sources import download, preserve
    conn = mysql.connector.connect(**DB_CONFIG)
    try:
        cursor = conn.cursor()
        cursor.execute('SELECT date_iso,value FROM `sasha_fred_dexuseu` ORDER BY date_iso DESC LIMIT 8')
        saved = dict(cursor.fetchall())
        cursor.close()
    finally:
        conn.close()
    if not saved:
        raise ValueError('FRB_H10_NO_SAVED_OVERLAP')
    anchor = max(saved)
    known = dict(saved)
    fred = dexuseu_fred_rows(raw)
    for day,value in fred.items():
        if day in known and known[day] != value:
            raise ValueError('FRED_DEXUSEU_VALUE')
        known[day] = value
    for attempt in range(2):
        try:
            body, meta = download(H10_EUR_URL, timeout=30, cap=2_000_000)
            break
        except TimeoutError:
            if attempt:
                raise
            # Never parse or preserve the partial HTTP 200 response.
            print(" FRED H10: incomplete transport response, retry 1/1", flush=True)
    if meta['status'] != 200 or meta['url'] != H10_EUR_URL:
        raise ValueError('FRB_H10_HTTP_OR_ORIGIN')
    if meta['network_response_bytes'] != len(body) or (meta.get('content_length') is not None
            and int(meta['content_length']) != len(body)):
        raise ValueError('FRB_H10_INCOMPLETE_RESPONSE')
    released, primary = parse_h10_eur(body, datetime.now(timezone.utc).date())
    if anchor not in primary or primary[anchor] != saved[anchor]:
        raise ValueError('FRB_H10_LATEST_OVERLAP')
    if any(day not in primary or primary[day] != value for day,value in known.items()):
        raise ValueError('FRB_H10_OVERLAP_MISMATCH')
    day = anchor + timedelta(days=1)
    while day <= max(primary):
        if day.weekday() < 5 and day not in primary:
            raise ValueError('FRB_H10_HISTORY_GAP')
        day += timedelta(days=1)
    rows = [(day.isoformat(),value) for day,value in primary.items()
            if value is not None and day > anchor and day not in fred]
    merged = {day.isoformat():value for day,value in fred.items() if day > anchor}
    merged.update(rows)
    digest, path = preserve('FRB_H10_EUR', body)
    receipt = {'schema':'FRED_DEXUSEU_FRB_H10_V1','series_id':'DEXUSEU','units':'USD_PER_EUR',
               'provider':'FRB_H10','url':H10_EUR_URL,'release_date':released.isoformat(),
               'sha256':digest,'raw_path':path,'received_at_utc':meta['received_at_utc'],
               'fred_observations':len(raw),'overlap_date':anchor.isoformat(),
               'fallback_rows':rows,'rows_submitted':sorted(merged.items())}
    # Reuse the immutable original store for the extraction plan before the DB commit.
    plan_sha, plan_path = preserve('FRB_H10_EUR_RECEIPT', json.dumps(receipt,sort_keys=True,allow_nan=False).encode())
    receipt.update(plan_sha256=plan_sha,plan_path=plan_path)
    return sorted(merged.items()), receipt


#  9. ЗАПИСЬ В БД
def save_rows(table_name: str, rows: list):
    if not rows:
        print("  Нет новых данных для записи")
        return 0

    conn = mysql.connector.connect(**DB_CONFIG)
    c = conn.cursor()

    sql = f"""
        INSERT IGNORE INTO `{table_name}` (date_iso, value)
        VALUES (%s, %s)
    """
    c.executemany(sql, rows)
    conn.commit()

    print(f" Записано {c.rowcount} новых строк")
    written = c.rowcount
    c.close()
    conn.close()
    return written

#  10. ОСНОВНАЯ ЛОГИКА
def process(table_name: str):
    config = DATASETS[table_name]

    ensure_table(table_name)

    latest = get_latest_date(table_name)
    print(f" Последняя дата в БД: {latest or 'таблица пуста'}")

    # просим FRED только новые данные
    observation_start = None
    if latest:
        try:
            start_date = latest + timedelta(days=1)
            observation_start = start_date.strftime("%Y-%m-%d")
            print(f" Запрашиваем данные начиная с {observation_start}")
        except Exception as e:
            print(f" Не удалось рассчитать observation_start: {e}")

    raw = fetch_data(config, observation_start, strict=table_name == 'sasha_fred_dexuseu')
    if table_name == 'sasha_fred_dexuseu':
        fred = dexuseu_fred_rows(raw)
        rows = sorted((day.isoformat(),value) for day,value in fred.items()
                      if latest is None or day > latest)
        if rows:
            # A healthy primary response does not depend on FRB availability.
            receipt = {'schema':'FRED_DEXUSEU_PRIMARY_V1','series_id':'DEXUSEU','units':'USD_PER_EUR',
                       'provider':'FRED_API','url':'https://api.stlouisfed.org/fred/series/observations',
                       'fred_observations':len(raw),'rows_submitted':rows}
        else:
            rows, receipt = dexuseu_rows(raw)
        print(f" Новых строк после фильтра: {len(rows)}")
        receipt['rows_added'] = save_rows(table_name, rows)
        receipt['save_success'] = True
        print('FRED_DEXUSEU_RECEIPT '+json.dumps(receipt,sort_keys=True,allow_nan=False))
        return
    if not raw:
        print("  Данных от FRED нет")
        return

    # Фильтруем
    rows = []
    for item in raw:
        date = item.get("date")
        value = item.get("value")

        if not date or value in (None, ".", "", "NA"):
            continue

        if latest and date <= str(latest):
            continue

        try:
            rows.append((date, float(value)))
        except (ValueError, TypeError):
            continue

    print(f" Новых строк после фильтра: {len(rows)}")
    save_rows(table_name, rows)

#  11. ТОЧКА ВХОДА 
def main():
    if args.table_name not in DATASETS:
        print(f" Неизвестная таблица '{args.table_name}'. Допустимые:")
        for name, cfg in DATASETS.items():
            print(f"  - {name} → {cfg['description']}")
        sys.exit(1)

    print(f" FRED Parser")
    print(f"   База: {args.host}:{args.port}/{args.database}")
    print(f"   Таблица: {args.table_name} ({DATASETS[args.table_name]['series_id']})")
    print("=" * 70)

    process(args.table_name)

    print("=" * 70)
    print(" ГОТОВО")


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except KeyboardInterrupt:
        print("\n Прервано пользователем")
        sys.exit(1)
    except Exception as e:
        print(f"\n Критическая ошибка: {e!r}")
        send_error_trace(e)
        sys.exit(1)
