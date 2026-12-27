"""IMF SDMX 3.0 and local IMF exports → MySQL."""

import argparse
import csv
import json
import math
import os
import re
import sys
import traceback
from contextlib import closing
from datetime import date, timedelta
from itertools import chain, islice
from pathlib import Path

import mysql.connector
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


API = "https://api.imf.org/external/sdmx/3.0/data/dataflow"
DATAMAPPER = "https://www.imf.org/external/datamapper/api/v1"
SDMX_CSV = "application/vnd.sdmx.data+csv;version=2.0.0"
IRFCL_TABLE = "sasha_imf_international_reserves"
IRFCL_DEFAULT_KEY = "USA.*.*.*"
IRFCL_USD_EUR_ONLY = False
WEO_TABLE = "sasha_imf_weo"
WEO_VINTAGES_TABLE = "sasha_imf_weo_vintages"

# Key order follows each dataflow's published DSD, not the CSV column order.
DATASETS = {
    IRFCL_TABLE: ("IMF.STA", "IRFCL", "COUNTRY INDICATOR SECTOR FREQUENCY", IRFCL_DEFAULT_KEY, 180),
    WEO_TABLE: ("IMF.RES", "WEO", "COUNTRY INDICATOR FREQUENCY", "USA.*.A", None),
    "sasha_imf_cpi": ("IMF.STA", "CPI", "COUNTRY INDEX_TYPE COICOP_1999 TYPE_OF_TRANSFORMATION FREQUENCY",
                "USA.*.*.*.M", 180),
    "sasha_imf_bop": ("IMF.STA", "BOP", "COUNTRY BOP_ACCOUNTING_ENTRY INDICATOR UNIT FREQUENCY",
                "USA.*.*.*.Q", 370),
    "sasha_imf_er": ("IMF.STA", "ER", "COUNTRY INDICATOR TYPE_OF_TRANSFORMATION FREQUENCY", "USA.*.*.M", 180),
    "sasha_imf_cofer": ("IMF.STA", "COFER", "COUNTRY INDICATOR FXR_CURRENCY TYPE_OF_TRANSFORMATION FREQUENCY",
                  "G001.*.*.*.Q", 550),
    "sasha_imf_datamapper": ("IMF", "DATAMAPPER", "COUNTRY INDICATOR FREQUENCY", "USA.NGDP_RPCH.A", None),
}


def parse_period(period):
    period = str(period).strip()
    if re.fullmatch(r"\d{4}", period):
        return date(int(period), 1, 1)
    if match := re.fullmatch(r"(\d{4})-M?(\d{2})", period):
        return date(int(match[1]), int(match[2]), 1)
    if match := re.fullmatch(r"(\d{4})-Q([1-4])", period):
        return date(int(match[1]), (int(match[2]) - 1) * 3 + 1, 1)
    return date.fromisoformat(period)


def observations(records, dimensions, flow, source, vintage="", usd_eur_only=False):
    for row in records:
        if None in row:
            raise ValueError(f"{flow}: строка источника содержит лишние столбцы")
        period = str(row.get("TIME_PERIOD") or "").strip()
        raw_value = row.get("OBS_VALUE")
        if not period or raw_value is None or str(raw_value).strip().lower() in {"", "--", "...", "…", "n/a", "na", "no data"}:
            continue
        try:
            value = float(str(raw_value).replace(",", ""))
        except ValueError as exc:
            raise ValueError(f"{flow}: неверное OBS_VALUE за {period}: {raw_value!r}") from exc
        if not math.isfinite(value):
            continue
        codes = [str(row.get(name) or "").strip() for name in dimensions]
        if not all(codes):
            raise ValueError(f"{flow}: неполный ключ SDMX за {period}: {codes}")
        if usd_eur_only:
            currency_text = " ".join(str(row.get(name) or "") for name in
                                     ("CURRENCY", "INDICATOR", "FULL_DESCRIPTION", "SERIES_NAME"))
            if not re.search(r"(?<![A-Z0-9])(?:USD|EUR)(?![A-Z0-9])|US[_\s-]*DOLLAR|EURO", currency_text, re.I):
                continue
        series_key = ".".join(codes)
        if len(series_key) > 255:
            raise ValueError(f"{flow}: ключ превышает 255 символов: {series_key}")
        attributes = {name: str(cell) for name, cell in row.items()
                      if name not in dimensions and name not in {
                          "TIME_PERIOD", "OBS_VALUE", "STRUCTURE[;]", "STRUCTURE_NAME",
                          "STRUCTURE", "STRUCTURE_ID", "DATAFLOW", "ACTION"
                      } and cell is not None and str(cell).strip()}
        structure_id = str(row.get("STRUCTURE_ID") or row.get("DATAFLOW") or "")
        version = re.search(r"\(([^)]+)\)$", structure_id)
        release = vintage
        if release is None:
            published = row.get("PUBLICATION_DATE") or ""
            if not re.fullmatch(r"\d{4}-(?:04|10)-\d{2}(?:T.*)?", published):
                raise ValueError(f"WEO: отсутствует корректная PUBLICATION_DATE для {series_key}: {published!r}")
            release = date.fromisoformat(published[:10]).isoformat()[:7]
        yield (
            parse_period(period), series_key, value, period, release,
            version[1] if version else None, row.get("UNIT") or None, row.get("SCALE") or None,
            row.get("OBS_STATUS") or row.get("STATUS") or None,
            json.dumps(attributes, ensure_ascii=False), source,
        )


def csv_records(lines, dimensions):
    lines = iter(lines)
    header = next(lines, "")
    if not header:
        raise ValueError("CSV/TSV пуст")
    delimiter = "\t" if header.count("\t") > header.count(",") else ","
    reader = csv.DictReader(chain([header.lstrip("\ufeff")], lines), delimiter=delimiter)
    fields = reader.fieldnames or []
    if {"TIME_PERIOD", "OBS_VALUE", *dimensions}.issubset(fields):
        yield from reader
    elif dimensions == ["COUNTRY", "INDICATOR", "FREQUENCY"]:
        yield from weo_wide_records(fields, reader)
    else:
        raise ValueError(f"Выгрузка должна содержать коды {', '.join(dimensions)} и TIME_PERIOD, OBS_VALUE")


def weo_wide_records(fields, rows):
    columns = {re.sub(r"[^a-z0-9]", "", str(field).lower()): field for field in fields if field is not None}
    series = columns.get("seriescode") or columns.get("serieskey")
    country = next((columns[name] for name in ("iso", "iso3", "countrycode", "countrygroupcode", "country", "weocountrycode", "weocountrygroupcode") if name in columns), None)
    indicator = next((columns[name] for name in ("weosubjectcode", "indicatorcode", "indicator", "subjectcode") if name in columns), None)
    years = [(field, str(field)) for field in fields if re.fullmatch(r"\d{4}", str(field))]
    if not years or not (series or (country and indicator)):
        raise ValueError("Лист WEO должен содержать коды страны и показателя (или SERIES_CODE) и столбцы лет")
    optional_fields = {
        "UNIT": columns.get("units") or columns.get("unit"),
        "SCALE": columns.get("scale"),
        "LATEST_ACTUAL_ANNUAL_DATA": columns.get("latestactualannualdata") or columns.get("estimatesstartafter"),
    }
    for row in rows:
        if series:
            key = str(row.get(series) or "").split(".")
            if len(key) != 3:
                continue
            country_code, indicator_code, frequency = key
        else:
            country_code = row.get(country)
            indicator_code = row.get(indicator)
            frequency = "A"
        if not country_code or not indicator_code:
            continue
        metadata = {code: row.get(column) for code, column in optional_fields.items() if column is not None}
        for field, year in years:
            value = row.get(field)
            if value is not None and str(value).strip():
                yield {
                    "COUNTRY": country_code, "INDICATOR": indicator_code, "FREQUENCY": frequency,
                    "TIME_PERIOD": year, "OBS_VALUE": value, **metadata,
                }


def file_records(path, flow, dimensions, sheet_name):
    if path.suffix.lower() == ".xlsx":
        if flow != "WEO":
            raise ValueError("Для этого набора экспортируйте CSV с кодами измерений")
        try:
            from openpyxl import load_workbook
        except ImportError as exc:
            raise RuntimeError("Для локального .xlsx установите openpyxl") from exc
        with closing(load_workbook(path, read_only=True, data_only=True)) as book:
            sheet = book[sheet_name]
            rows = sheet.values
            for fields in islice(rows, 20):
                if sum(bool(re.fullmatch(r"\d{4}", str(field))) for field in fields) >= 2:
                    yield from weo_wide_records(fields, (dict(zip(fields, row)) for row in rows))
                    return
            raise ValueError(f"На листе {sheet_name!r} не найдены заголовки WEO")
    else:
        encoding = "utf-8-sig"
        with path.open("rb") as handle:
            bom = handle.read(2)
            if bom in (b"\xff\xfe", b"\xfe\xff"):
                encoding = "utf-16"
        with path.open(encoding=encoding, newline="") as handle:
            yield from csv_records(handle, dimensions)


def api_records(session, url, dimensions):
    with session.get(url, headers={"Accept": SDMX_CSV}, timeout=(10, 90), stream=True) as response:
        response.raise_for_status()
        if "csv" not in response.headers.get("Content-Type", "").lower():
            raise ValueError(f"МВФ вернул неожиданный Content-Type для {response.url}")
        lines = (line.decode("utf-8") + "\n" for line in response.iter_lines(chunk_size=64 * 1024))
        yield from csv_records(lines, dimensions)


def datamapper_records(session, url, country, indicator, start, end):
    params = {}
    if start or end:
        first = start.year if start else 1980
        last = end.year if end else date.today().year + 10
        params["periods"] = ",".join(str(year) for year in range(first, last + 1))
    with session.get(url, params=params, timeout=(10, 60)) as response:
        response.raise_for_status()
        values = response.json()["values"][indicator][country]
    for period, value in values.items():
        yield {"COUNTRY": country, "INDICATOR": indicator, "FREQUENCY": "A", "TIME_PERIOD": period,
               "OBS_VALUE": value}


def make_session():
    session = requests.Session()
    retry = Retry(total=3, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504),
                  allowed_methods={"GET"})
    session.mount("https://", HTTPAdapter(max_retries=retry))
    return session


METADATA_COLUMNS = {
    "time_period": "VARCHAR(24)",
    "vintage": "VARCHAR(16) NOT NULL DEFAULT ''",
    "dataflow_version": "VARCHAR(32)",
    "unit": "VARCHAR(255)",
    "scale": "VARCHAR(64)",
    "obs_status": "VARCHAR(32)",
    "attributes": "JSON",
    "source_url": "TEXT",
}


def ensure_table(cursor, table, historical=False):
    metadata = ", ".join(f"{name} {definition}" for name, definition in METADATA_COLUMNS.items())
    unique = "date_iso, series_key, vintage" if historical else "date_iso, series_key"
    cursor.execute("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND TABLE_TYPE='BASE TABLE' LIMIT 1", (table,))
    if cursor.fetchone() is None:
        cursor.execute("SET SESSION lock_wait_timeout=1")
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS {table} (
                id INT AUTO_INCREMENT PRIMARY KEY,
                date_iso DATE NOT NULL, series_key VARCHAR(255) NOT NULL, value DOUBLE,
                loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                {metadata},
                UNIQUE KEY uq_date_series ({unique}),
                INDEX idx_date (date_iso), INDEX idx_series (series_key)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """)
    cursor.execute(f"SHOW COLUMNS FROM {table}")
    existing = {row[0] for row in cursor.fetchall()}
    if METADATA_COLUMNS.keys() - existing:
        cursor.execute("SET SESSION lock_wait_timeout=1")
    for name in METADATA_COLUMNS.keys() - existing:
        cursor.execute(f"ALTER TABLE {table} ADD COLUMN {name} {METADATA_COLUMNS[name]}")


LEGACY_IRFCL_KEY = re.compile(
    r"^IMF\.STA:IRFCL\(([^)]+)\)\.([^.]+\.[^.]+\.[^.]+\.[DAMQSW])\.(-?\d+)(?:\.|$)"
)


def registered_irfcl_keys(cursor, table):
    """Keep the SDMX 2.1 key for a registered series with the same version and native scale."""
    cursor.execute(f"""
        SELECT series_key, MAX(date_iso) AS last_seen FROM {table}
        WHERE series_key LIKE 'IMF.STA:IRFCL(%'
        GROUP BY series_key ORDER BY last_seen DESC, series_key
    """)
    compatible = {}
    for stored_key, _ in cursor:
        match = LEGACY_IRFCL_KEY.match(stored_key)
        if match:
            compatible.setdefault(match.groups(), stored_key)
    return compatible


def save_rows(connection, table, rows, historical=False):
    fields = ("date_iso", "series_key", "value", *METADATA_COLUMNS)
    update = ", ".join(f"{name}=VALUES({name})" for name in fields[2:])
    sql = f"INSERT INTO {table} ({', '.join(fields)}) VALUES ({', '.join(['%s'] * len(fields))}) ON DUPLICATE KEY UPDATE {update}"
    count = 0
    with closing(connection.cursor()) as cursor:
        ensure_table(cursor, table, historical)
        aliases = registered_irfcl_keys(cursor, table) if table == IRFCL_TABLE else {}
        for batch in iter(lambda: list(islice(rows, 2000)), []):
            if aliases:
                batch = [(row[0], aliases.get((row[5], row[1], str(row[7])), row[1]), *row[2:]) for row in batch]
            cursor.executemany(sql, batch)
            if not historical:
                connection.commit()
            count += len(batch)
    if historical:
        connection.commit()
    return count


def query_records(args, session):
    dataset = WEO_TABLE if args.table_name == WEO_VINTAGES_TABLE else args.table_name
    agency, flow, dimension_names, default_key, lookback = DATASETS[dataset]
    dimensions = dimension_names.split()
    start = args.since
    if args.from_file:
        records = file_records(args.from_file, flow, dimensions, args.sheet)
        yield from filtered_observations(records, dimensions, flow, args.from_file.name, args, start)
        return
    if start is None and lookback and not args.latest:
        start = (args.until or date.today()) - timedelta(days=lookback)
    key = args.key or (os.getenv("IMF_IRFCL_KEY") if flow == "IRFCL" else None) or default_key
    parts = key.split(".")
    if len(parts) != len(dimensions) or not re.fullmatch(r"[A-Za-z0-9_.*+~-]+", key):
        raise ValueError(f"{flow}: --key должен содержать {len(dimensions)} измерений: {dimension_names}")
    keys = [".".join([country, *parts[1:]]) for country in args.country] if args.country else [key]
    for key in dict.fromkeys(keys):
        if flow == "DATAMAPPER":
            country, indicator, frequency = key.split(".")
            if frequency != "A" or "*" in key or "+" in key:
                raise ValueError("DataMapper ожидает один ключ COUNTRY.INDICATOR.A на страну")
            url = f"{DATAMAPPER}/{indicator}/{country}"
            records = datamapper_records(session, url, country, indicator, start, args.until)
        else:
            url = f"{API}/{agency}/{flow}/{args.version or '+'}/{key}"
            constraints = ([f"ge:{start.isoformat()}"] if start else [])
            if args.until:
                constraints.append(f"le:{args.until.isoformat()}")
            params = {}
            if args.table_name == WEO_VINTAGES_TABLE or args.vintage:
                params["attributes"] = "all"
            if constraints:
                # The IMF's service expects ISO dates, including for annual and monthly series.
                params["c[TIME_PERIOD]"] = "+".join(constraints)
            if args.latest:
                params["lastNObservations"] = args.latest
            if params:
                url += "?" + requests.compat.urlencode(params)
            records = api_records(session, url, dimensions)
        yield from filtered_observations(records, dimensions, flow, url, args, start)


def filtered_observations(records, dimensions, flow, source, args, start):
    if args.from_file and args.country:
        records = (row for row in records if row.get("COUNTRY") in args.country)
    currency_filter = flow == "IRFCL" and IRFCL_USD_EUR_ONLY and not args.all_currencies
    api_vintage = not args.from_file and (args.table_name == WEO_VINTAGES_TABLE or args.vintage)
    vintage = None if api_vintage else args.vintage or ""
    for row in observations(records, dimensions, flow, source, vintage, currency_filter):
        if (start is None or row[0] >= start) and (args.until is None or row[0] <= args.until):
            yield row


def verify_vintage(rows, vintage):
    for row in rows:
        if row[4] != vintage:
            raise ValueError(f"WEO: запрошен выпуск {vintage}, источник вернул {row[4]}")
        yield row


def run(argv=None):
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table_name", choices=(*DATASETS, WEO_VINTAGES_TABLE))
    for name, env in (("host", "DB_HOST"), ("port", "DB_PORT"), ("user", "DB_USER"),
                      ("password", "DB_PASSWORD"), ("database", "DB_NAME")):
        parser.add_argument(name, nargs="?", default=os.getenv(env, "3306" if name == "port" else None))
    parser.add_argument("--country", action="append", default=[], type=str.upper, help="Код страны, можно повторять")
    parser.add_argument("--key", help="Полный позиционный ключ SDMX")
    parser.add_argument("--since", type=date.fromisoformat)
    parser.add_argument("--until", type=date.fromisoformat)
    parser.add_argument("--version", help="Версия SDMX dataflow")
    parser.add_argument("--latest", type=int, help="Не более N наблюдений на ряд")
    parser.add_argument("--from-file", type=Path, help="Локальный официальный CSV/TSV или WEO XLSX")
    parser.add_argument("--sheet", default="Countries", help="Лист WEO XLSX")
    parser.add_argument("--vintage", help="Метка выпуска WEO YYYY-MM для именных снимков")
    parser.add_argument("--all-currencies", action="store_true", help="Отключить фильтр USD/EUR для IRFCL")
    parser.add_argument("--dry-run", action="store_true", help="Проверить получение и парсинг без MySQL")
    args = parser.parse_args(argv)
    if args.since and args.until and args.since > args.until:
        parser.error("--since позже --until")
    if any(not re.fullmatch(r"[A-Z0-9_-]+", code) for code in args.country):
        parser.error("Неверный код --country")
    if args.version and not re.fullmatch(r"\d+(?:\.\d+){1,2}", args.version):
        parser.error("Неверная версия dataflow")
    if args.latest is not None and args.latest < 1:
        parser.error("--latest должен быть положительным")
    if args.from_file and (args.key or args.latest or args.version):
        parser.error("--from-file несовместим с --key, --latest и --version")
    if args.vintage and (args.table_name not in (WEO_TABLE, WEO_VINTAGES_TABLE)
                         or not re.fullmatch(r"\d{4}-(?:04|10)", args.vintage)):
        parser.error("--vintage применяется к WEO в формате YYYY-04 или YYYY-10")
    if args.table_name == WEO_VINTAGES_TABLE and args.from_file and not args.vintage:
        parser.error("Для локального файла WEO укажите --vintage")
    if args.table_name == WEO_TABLE and args.vintage and not (args.from_file or args.version):
        parser.error("Для выпуска WEO используйте sasha_imf_weo_vintages или задайте --from-file или --version")
    if not args.dry_run and not all((args.host, args.user, args.database)):
        parser.error("Укажите DB_HOST, DB_USER и DB_NAME или используйте --dry-run")

    historical = args.table_name == WEO_VINTAGES_TABLE or bool(args.vintage)
    table = WEO_VINTAGES_TABLE if historical else args.table_name
    if not args.dry_run:
        database = dict(host=args.host, port=int(args.port), user=args.user,
                        password=args.password, database=args.database)
        with closing(mysql.connector.connect(**database)) as connection:
            with closing(connection.cursor()) as cursor:
                ensure_table(cursor, table, historical)
            connection.commit()
    with make_session() as session:
        rows = query_records(args, session)
        first = next(rows, None)
        if first is None:
            if historical:
                raise ValueError("WEO: источник не вернул наблюдений для снимка выпуска")
            print("Данные источника не содержат наблюдений по выбранным параметрам.")
            return
        rows = chain([first], rows)
        if historical:
            vintage = args.vintage or first[4]
            rows = verify_vintage(rows, vintage)
        if args.dry_run:
            print(f"Пример: {first[1]} | {first[3]} | {first[2]}" + (f" | выпуск {vintage}" if historical else ""))
            print(f"Проверено наблюдений: {sum(1 for _ in rows)}")
            return
        with closing(mysql.connector.connect(**database)) as connection:
            count = save_rows(connection, table, rows, historical)
        print(f"{table}: обработано наблюдений {count}" + (f", выпуск {vintage}" if historical else ""))


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    try:
        run()
    except Exception as exc:
        traceback.print_exc()
        handler = os.getenv("HANDLER", "https://server.brain-project.online").strip().rstrip("/")
        if handler and "--dry-run" not in sys.argv:
            try:
                requests.post(f"{handler}/trace.php", data={
                    "node": os.getenv("NODE_NAME", "IMF"),
                    "script": "IMF.py",
                    "logs": f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}",
                }, timeout=3).raise_for_status()
            except requests.RequestException:
                pass
        sys.exit(1)
