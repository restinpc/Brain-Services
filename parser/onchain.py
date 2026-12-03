"""Дневные ряды BTC и Ethereum Mainnet для MySQL.

Запуск:
  python parsers/onchain.py public
  python parsers/onchain.py all --dry-run
  python parsers/onchain.py sasha_onchain_eth_daily_gas_used --start 2020-01-01

Вместо public/all можно указать имя таблицы. После имени принимаются
необязательные host port user password database. По умолчанию используются
DB_HOST, DB_PORT, DB_USER, DB_PASSWORD и DB_NAME из .env.

Публичные данные предоставляют Blockchain.com, growthepie и DefiLlama.
Для расчётов из сырых блоков нужны google-cloud-bigquery, проект
ONCHAIN_BQ_PROJECT (или GOOGLE_CLOUD_PROJECT) и Google Application Default
Credentials (например, gcloud auth application-default login).
ONCHAIN_BQ_MAX_BYTES ограничивает суммарный объём за запуск
(по умолчанию 1 TiB). Месячная квота зависит от других запросов к BigQuery.
--dry-run показывает охват публичных рядов и оценки BigQuery без записи в MySQL.
--start позволяет повторно загрузить выбранный исторический период.
"""

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import math
import os
import sys

import mysql.connector
from mysql.connector.errorcode import ER_NO_SUCH_TABLE
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


ONE_DAY = timedelta(days=1)
BTC_GENESIS = date(2009, 1, 3)
ETH_GENESIS = date(2015, 7, 30)
BLOCKCHAIN_TX_START = date(2009, 1, 17)
GROWTHEPIE_START = date(2020, 1, 1)
DEFILLAMA_START = date(2015, 8, 7)
BTC_FIELDS = {
    "n-transactions": "tx_count",
    "output-volume": "volume_btc",
    "transaction-fees": "fee_btc",
}


@dataclass(frozen=True)
class Series:
    feed: str
    field: str
    first_day: date
    description: str
    early_feed: str | None = None
    early_field: str | None = None
    early_start: date | None = None


DATASETS = {
    "sasha_onchain_btc_daily_tx_count": Series(
        "blockchain", "n-transactions", BLOCKCHAIN_TX_START,
        "BTC daily confirmed transactions (Blockchain.com; early history BigQuery)",
        "btc_transactions", "tx_count", BTC_GENESIS,
    ),
    "sasha_onchain_btc_daily_volume_btc": Series(
        "blockchain", "output-volume", BTC_GENESIS,
        "BTC daily total transaction output value, including change (Blockchain.com)",
    ),
    "sasha_onchain_btc_daily_fee_btc": Series(
        "blockchain", "transaction-fees", BLOCKCHAIN_TX_START,
        "BTC daily total transaction fees (Blockchain.com; early history BigQuery)",
        "btc_transactions", "fee_btc", BTC_GENESIS,
    ),
    "sasha_onchain_eth_daily_tx_count": Series(
        "growthepie", "txcount", GROWTHEPIE_START,
        "Ethereum daily transactions (growthepie; early history BigQuery)",
        "eth_transactions", "tx_count", ETH_GENESIS,
    ),
    "sasha_onchain_eth_daily_active_addresses": Series(
        "growthepie", "daa", GROWTHEPIE_START,
        "Ethereum daily unique transaction senders (growthepie; early history BigQuery)",
        "eth_transactions", "active_addresses", ETH_GENESIS,
    ),
    "sasha_onchain_eth_daily_fee_usd": Series(
        "defillama", "dailyFees", DEFILLAMA_START,
        "Ethereum daily transaction fees in USD, including blob fees (DefiLlama)",
    ),
    "sasha_onchain_btc_daily_active_addresses": Series(
        "btc_inputs", "active_addresses", BTC_GENESIS,
        "BTC daily unique addresses of spent outputs with a single address (BigQuery)",
    ),
    "sasha_onchain_eth_daily_gas_used": Series(
        "eth_blocks", "gas_used", ETH_GENESIS,
        "Ethereum daily execution gas used (BigQuery)",
    ),
    "sasha_onchain_eth_daily_eth_burned": Series(
        "eth_blocks", "eth_burned", ETH_GENESIS,
        "Ethereum daily EIP-1559 execution base fees burned in ETH (BigQuery)",
    ),
}


TIME_FILTER = """
    block_timestamp >= TIMESTAMP(@start_on)
    AND block_timestamp < TIMESTAMP(@end_before)
"""
BTC_FILTER = TIME_FILTER + """
    AND block_timestamp_month BETWEEN DATE_TRUNC(@start_on, MONTH)
        AND DATE_TRUNC(DATE_SUB(@end_before, INTERVAL 1 DAY), MONTH)
"""
QUERIES = {
    "btc_transactions": f"""
        SELECT DATE(block_timestamp) AS day, COUNT(*) AS tx_count,
               SUM(output_value) / NUMERIC '100000000' AS volume_btc,
               SUM(IF(is_coinbase, 0, COALESCE(fee, 0))) / NUMERIC '100000000' AS fee_btc
        FROM `bigquery-public-data.crypto_bitcoin.transactions`
        WHERE {BTC_FILTER}
        GROUP BY day
    """,
    "btc_inputs": f"""
        SELECT DATE(block_timestamp) AS day,
               COUNT(DISTINCT IF(ARRAY_LENGTH(spent.addresses) = 1,
                                 NULLIF(spent.addresses[SAFE_OFFSET(0)], ''), NULL))
                   AS active_addresses
        FROM `bigquery-public-data.crypto_bitcoin.transactions`
        LEFT JOIN UNNEST(inputs) AS spent ON TRUE
        WHERE {BTC_FILTER}
        GROUP BY day
    """,
    "eth_transactions": f"""
        SELECT DATE(block_timestamp) AS day, COUNT(*) AS tx_count,
               COUNT(DISTINCT from_address) AS active_addresses
        FROM `bigquery-public-data.goog_blockchain_ethereum_mainnet_us.transactions`
        WHERE {TIME_FILTER}
        GROUP BY day
    """,
    "eth_blocks": f"""
        SELECT DATE(block_timestamp) AS day, SUM(gas_used) AS gas_used,
               SUM(CAST(gas_used AS BIGNUMERIC)
                   * COALESCE(CAST(base_fee_per_gas AS BIGNUMERIC), 0))
                   / BIGNUMERIC '1000000000000000000' AS eth_burned
        FROM `bigquery-public-data.goog_blockchain_ethereum_mainnet_us.blocks`
        WHERE {TIME_FILTER}
        GROUP BY day
    """,
}


class BigQuerySource:
    def __init__(self, project: str | None, dry_run: bool):
        self.project = project
        self.dry_run = dry_run
        self.client = None
        self.remaining_bytes = None
        self.cache = {}

    def fetch(self, feed: str, start: date, end: date):
        key = (feed, start, end)
        if key in self.cache:
            return self.cache[key]
        if not self.project:
            raise RuntimeError("Для BigQuery задайте ONCHAIN_BQ_PROJECT и настройте Google ADC")
        try:
            from google.cloud import bigquery
        except ImportError as exc:
            raise RuntimeError("Установите пакет google-cloud-bigquery") from exc

        if self.client is None:
            self.remaining_bytes = int(os.getenv("ONCHAIN_BQ_MAX_BYTES", str(1024**4)))
            if self.remaining_bytes <= 0:
                raise ValueError("ONCHAIN_BQ_MAX_BYTES должен быть положительным числом байт")
            self.client = bigquery.Client(project=self.project, location="US")
        if self.remaining_bytes <= 0:
            raise RuntimeError("Исчерпан лимит BigQuery за запуск")

        config = bigquery.QueryJobConfig(
            dry_run=self.dry_run,
            use_query_cache=not self.dry_run,
            query_parameters=[
                bigquery.ScalarQueryParameter("start_on", "DATE", start),
                bigquery.ScalarQueryParameter("end_before", "DATE", end),
            ],
        )
        if not self.dry_run:
            config.maximum_bytes_billed = self.remaining_bytes
        job = self.client.query(QUERIES[feed], job_config=config, timeout=30)
        if self.dry_run:
            bytes_processed = job.total_bytes_processed
            if bytes_processed is None:
                raise RuntimeError("BigQuery не вернул оценку объёма")
            print(f" BigQuery {feed} [{start}, {end}) оценка {bytes_processed} байт", flush=True)
            self.remaining_bytes -= bytes_processed
            if self.remaining_bytes < 0:
                raise RuntimeError("Оценка запросов превышает ONCHAIN_BQ_MAX_BYTES")
            self.cache[key] = None
        else:
            try:
                result = list(job.result(timeout=600, job_retry=None))
            finally:
                billed = job.total_bytes_billed
                # При неизвестном состоянии задания не тратим оставшийся бюджет повторно.
                self.remaining_bytes = self.remaining_bytes - billed if billed is not None else 0
            self.cache[key] = result
        return self.cache[key]

    def close(self):
        if self.client is not None:
            self.client.close()


def get_json(http, url: str, params: dict | None = None) -> dict:
    response = http.get(url, params=params, timeout=(10, 30))
    if not response.ok:
        raise RuntimeError(f"{url} HTTP {response.status_code}")
    data = response.json()
    if not isinstance(data, dict):
        raise RuntimeError(f"{url} вернул неожиданный JSON")
    return data


def utc_day(timestamp) -> date:
    time = datetime.fromtimestamp(timestamp, timezone.utc)
    if time.hour or time.minute or time.second or time.microsecond:
        raise ValueError(f"Ожидался дневной ряд с границей UTC, получено {time.isoformat()}")
    return time.date()


def fetch_public(http, dataset: Series, start: date, end: date):
    field = dataset.field
    if dataset.feed == "blockchain":
        data = get_json(http, f"https://api.blockchain.info/charts/{field}", {
            "start": start.isoformat(),
            "timespan": f"{(end - start).days}days",
            "sampled": "false",
            "format": "json",
        })
        unit = "Transactions" if field == "n-transactions" else "BTC"
        if data.get("unit") != unit:
            raise ValueError(f"Blockchain.com {field} вернул единицу {data.get('unit')!r}, ожидалось {unit}")
        return ((utc_day(item["x"]), item["y"]) for item in data["values"])

    if dataset.feed == "growthepie":
        data = get_json(http, f"https://api.growthepie.com/v1/metrics/chains/ethereum/{field}.json")
        daily = data["details"]["timeseries"]["daily"]
        fields = daily["types"]
        date_index, value_index = fields.index("unix"), fields.index("value")
        return ((utc_day(item[date_index] / 1000), item[value_index]) for item in daily["data"])

    data = get_json(http, "https://api.llama.fi/summary/fees/ethereum", {"dataType": field})
    return ((utc_day(timestamp), value) for timestamp, value in data["totalDataChart"])


def select_rows(points, start: date, end: date) -> list[tuple[date, float]]:
    values = {}
    for day, value in points:
        if start <= day < end and value is not None:
            value = float(value)
            if not math.isfinite(value) or value < 0:
                raise ValueError(f"Некорректное значение {value} за {day}")
            if day in values and values[day] != value:
                raise ValueError(f"Источник вернул разные значения за {day}")
            values[day] = value
    return sorted(values.items())


class MySQLStorage:
    def __init__(self, config: dict):
        self.config = config

    def date_bounds(self, table: str) -> tuple[date | None, date | None]:
        with mysql.connector.connect(**self.config) as conn, conn.cursor() as cursor:
            try:
                cursor.execute(f"SELECT MIN(date_iso), MAX(date_iso) FROM `{table}`")
                return cursor.fetchone()
            except mysql.connector.Error as exc:
                if exc.errno != ER_NO_SUCH_TABLE:
                    raise
                return None, None

    def ensure_table(self, cursor, table: str, description: str):
        cursor.execute("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND TABLE_TYPE='BASE TABLE' LIMIT 1", (table,))
        if cursor.fetchone() is not None:
            return
        cursor.execute("SET SESSION lock_wait_timeout=1")
        cursor.execute(f"""
            CREATE TABLE IF NOT EXISTS `{table}` (
                id INT AUTO_INCREMENT PRIMARY KEY,
                date_iso DATE NOT NULL,
                value DOUBLE NOT NULL,
                loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE KEY uq_date (date_iso)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT=%s
        """, (description,))

    def save(self, table: str, description: str, rows: list[tuple[date, float]]):
        with mysql.connector.connect(**self.config) as conn, conn.cursor() as cursor:
            self.ensure_table(cursor, table, description)
            cursor.executemany(f"""
                INSERT INTO `{table}` (date_iso, value) VALUES (%s, %s)
                ON DUPLICATE KEY UPDATE value = VALUES(value)
            """, rows)
            conn.commit()


def report_window(rows: list[tuple[date, float]], start: date, end: date):
    if rows:
        first, last = rows[0][0], rows[-1][0]
        expected = (end - start).days
        print(f" Получено {len(rows)} из {expected} дней, {first} — {last} (UTC)", flush=True)
    else:
        print(f" Источник не вернул строк за [{start}, {end}) (UTC)", flush=True)


def fill_btc_gaps(table, dataset, bq, storage, rows, start, end):
    present = {day for day, _ in rows}
    requested_days = (start + timedelta(days=offset) for offset in range((end - start).days))
    missing = [day for day in requested_days if day not in present]
    if not missing:
        return
    first, stop = missing[0], missing[-1] + ONE_DAY
    print(f" Blockchain.com пропустил {len(missing)} дней в [{first}, {stop}) (UTC)", flush=True)
    if not bq.project:
        return
    records = bq.fetch("btc_transactions", first, stop)
    if records is not None:
        missing_days = set(missing)
        field = BTC_FIELDS[dataset.field]
        points = ((row["day"], row[field]) for row in records if row["day"] in missing_days)
        recovered = select_rows(points, first, stop)
        print(f" BigQuery вернул {len(recovered)} из {len(missing)} пропущенных дней", flush=True)
        if recovered and storage:
            storage.save(table, dataset.description, recovered)
            print(f" Сохранено строк: {len(recovered)}", flush=True)


def process(table: str, dataset: Series, args, end: date, http, bq: BigQuerySource, storage):
    if storage:
        with mysql.connector.connect(**storage.config) as connection, connection.cursor() as cursor:
            storage.ensure_table(cursor, table, dataset.description)
            connection.commit()
    oldest, latest = storage.date_bounds(table) if storage else (None, None)
    # Повторно читаем два последних сохранённых дня при уточнении данных источником.
    start = args.start or (latest - ONE_DAY if latest else dataset.first_day)
    start = max(start, dataset.first_day)
    print(f"{table} — {dataset.description}", flush=True)

    windows = [(dataset.feed, dataset.field, start, end)] if start < end else []
    if dataset.early_feed and bq.project:
        early_start = max(args.start or dataset.early_start, dataset.early_start)
        early_end = min(dataset.first_day, end)
        need_early_history = args.start is not None or oldest is None or oldest >= dataset.first_day
        if need_early_history and early_start < early_end:
            windows.append((dataset.early_feed, dataset.early_field, early_start, early_end))

    if not windows:
        print(" Запрошенный период вне дат источника", flush=True)
    for feed, field, start, stop in windows:
        if feed in QUERIES:
            records = bq.fetch(feed, start, stop)
            if records is None:
                continue
            points = ((row["day"], row[field]) for row in records)
        else:
            points = fetch_public(http, dataset, start, stop)
        rows = select_rows(points, start, stop)
        report_window(rows, start, stop)
        if rows and storage:
            storage.save(table, dataset.description, rows)
            print(f" Сохранено строк: {len(rows)}", flush=True)
        if feed == "blockchain":
            fill_btc_gaps(table, dataset, bq, storage, rows, start, stop)


def main() -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Дневные ряды BTC и Ethereum Mainnet → MySQL")
    parser.add_argument("table_name", choices=["all", "public", *DATASETS], metavar="table_name",
                        help="all, public или таблица: " + ", ".join(DATASETS))
    parser.add_argument("host", nargs="?", default=os.getenv("DB_HOST"))
    parser.add_argument("port", nargs="?", type=int, default=os.getenv("DB_PORT", "3306"))
    parser.add_argument("user", nargs="?", default=os.getenv("DB_USER"))
    parser.add_argument("password", nargs="?", default=os.getenv("DB_PASSWORD"))
    parser.add_argument("database", nargs="?", default=os.getenv("DB_NAME"))
    parser.add_argument("--start", type=date.fromisoformat, help="Первый день UTC, включительно")
    parser.add_argument("--end", type=date.fromisoformat, help="Конец периода UTC, исключительно")
    parser.add_argument("--dry-run", action="store_true", help="Проверка источников без записи")
    args = parser.parse_args()
    today = datetime.now(timezone.utc).date()
    end = min(args.end or today, today)
    if args.start is not None and args.start >= end:
        parser.error("--start должен предшествовать --end и сегодняшней дате UTC")

    storage = None
    if not args.dry_run:
        if not all((args.host, args.user, args.database)) or args.password is None:
            parser.error("Укажите параметры MySQL или настройте DB_* в .env")
        storage = MySQLStorage({
            "host": args.host, "port": args.port, "user": args.user,
            "password": args.password, "database": args.database, "connection_timeout": 10,
        })

    project = os.getenv("ONCHAIN_BQ_PROJECT") or os.getenv("GOOGLE_CLOUD_PROJECT")
    bq = BigQuerySource(None if args.table_name == "public" else project, args.dry_run)
    targets = [args.table_name] if args.table_name in DATASETS else list(DATASETS)
    failures = 0
    try:
        with requests.Session() as http:
            retry = Retry(total=3, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504),
                          allowed_methods={"GET"}, raise_on_status=False)
            http.mount("https://", HTTPAdapter(max_retries=retry))
            for table in targets:
                dataset = DATASETS[table]
                if args.table_name == "public" and dataset.feed in QUERIES:
                    continue
                try:
                    process(table, dataset, args, end, http, bq, storage)
                except Exception as exc:
                    print(f"{table} — {type(exc).__name__}: {exc}", file=sys.stderr, flush=True)
                    failures += 1
    finally:
        bq.close()
    return int(failures > 0)


if __name__ == "__main__":
    if sys.platform == "win32":
        for stream in (sys.stdout, sys.stderr):
            stream.reconfigure(encoding="utf-8", errors="replace")
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
