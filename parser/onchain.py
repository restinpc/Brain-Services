"""Дневные ряды BTC и Ethereum Mainnet для MySQL.

Запуск:
  python parser/onchain.py public
  python parser/onchain.py all --dry-run
  python parser/onchain.py sasha_onchain_eth_daily_gas_used --start 2020-01-01

Вместо public/all можно указать имя таблицы. После имени принимаются
необязательные host port user password database. По умолчанию используются
DB_HOST, DB_PORT, DB_USER, DB_PASSWORD и DB_NAME из .env.

Публичные данные предоставляют Blockchain.com, mempool.space, growthepie,
DefiLlama, Blockchair и Eita.
Пропуски в дневных графиках BTC восстанавливаются по блокам за нужные дни UTC.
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
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import mysql.connector
from mysql.connector.errorcode import ER_NO_SUCH_TABLE
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


ONE_DAY = timedelta(days=1)
SATOSHIS_PER_BTC = 100_000_000
WEI_PER_ETH = 10**18
BTC_GENESIS = date(2009, 1, 3)
ETH_GENESIS = date(2015, 7, 30)
ETH_LONDON = date(2021, 8, 5)
ETH_DENCUN = date(2024, 3, 13)
BLOCKCHAIN_TX_START = date(2009, 1, 17)
GROWTHEPIE_START = date(2020, 1, 1)
DEFILLAMA_START = date(2015, 8, 7)
BTC_FIELDS = {
    "n-transactions": "tx_count",
    "output-volume": "volume_btc",
    "transaction-fees": "fee_btc",
}
ETH_PUBLIC_BLOCK_FEEDS = {"blockchair_gas", "eita_burn"}
BLOCKCHAIR_ETH_BLOCKS = "https://api.blockchair.com/ethereum/blocks"
EITA_DAILY_FEES = "https://live.eita.run:2225/eth/v1/f1/daily/range"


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
        "blockchair_gas", "gas_used", ETH_GENESIS,
        "Ethereum daily execution gas used (Blockchair; fallback BigQuery)",
    ),
    "sasha_onchain_eth_daily_eth_burned": Series(
        "eita_burn", "eth_burned", ETH_GENESIS,
        "Ethereum daily EIP-1559 execution base fees burned in ETH (Eita and Blockchair; fallback BigQuery)",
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
            raise RuntimeError("BIGQUERY_PROJECT_REQUIRED: задайте ONCHAIN_BQ_PROJECT или GOOGLE_CLOUD_PROJECT")
        try:
            from google.auth.exceptions import DefaultCredentialsError
            from google.cloud import bigquery
        except ImportError as exc:
            raise RuntimeError("BIGQUERY_DEPENDENCY_MISSING: установите google-cloud-bigquery") from exc

        if self.client is None:
            self.remaining_bytes = int(os.getenv("ONCHAIN_BQ_MAX_BYTES", str(1024**4)))
            if self.remaining_bytes <= 0:
                raise ValueError("ONCHAIN_BQ_MAX_BYTES должен быть положительным числом байт")
            try:
                self.client = bigquery.Client(project=self.project, location="US")
            except DefaultCredentialsError as exc:
                raise RuntimeError("BIGQUERY_ADC_REQUIRED: настройте Google Application Default Credentials") from exc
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


def wait_blockchair_slot():
    from shared.http_rate import wait_http_slot
    wait_http_slot('blockchair', 2.1)


def read_json(http, url: str, params: dict | None = None, *, use_proxy=False):
    proxies = None
    if use_proxy:
        proxy_host = os.getenv("HTTP_PROXY_HOST", "10.10.11.1").strip()
        proxy_port = os.getenv("HTTP_PROXY_PORT", "3128").strip()
        proxy = f"http://{proxy_host}:{proxy_port}"
        proxies = {"http": proxy, "https": proxy} if proxy_host else None
    blockchair = url == BLOCKCHAIR_ETH_BLOCKS
    for attempt in range(3 if blockchair else 1):
        if blockchair:
            wait_blockchair_slot()
        try:
            response = http.get(url, params=params, proxies=proxies, timeout=(10, 30))
        except (requests.ConnectionError, requests.Timeout):
            if not blockchair or attempt == 2:
                raise
            continue
        if blockchair and attempt < 2 and response.status_code in (429, 500, 502, 503, 504):
            response.close()
            continue
        break
    if not response.ok:
        raise requests.HTTPError(f"{url} HTTP {response.status_code}", response=response)
    return response.json()


def get_json(http, url: str, params: dict | None = None, *, use_proxy=False) -> dict:
    data = read_json(http, url, params, use_proxy=use_proxy)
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
        # The provider moved Charts to the public read-only POST API. Its
        # timespan is relative to now, so retain older requested windows too;
        # select_rows below continues to enforce the exact [start, end) UTC range.
        days = max(1, (datetime.now(timezone.utc).date() - start).days)
        response = http.post(f"https://api.blockchain.info/explorer-gateway-kt/charts/{field}",
                             json={"timespan": f"{days}d", "sampled": False,
                                   "metadata": True, "format": "json"}, timeout=(10, 30))
        response.raise_for_status()
        data = response.json()
        if data.get("status") != "ok" or data.get("period") != "day":
            raise ValueError(f"Blockchain.com {field}: invalid daily chart response")
        unit = "Transactions" if field == "n-transactions" else "BTC"
        if data.get("unit") != unit:
            raise ValueError(f"Blockchain.com {field} вернул единицу {data.get('unit')!r}, ожидалось {unit}")
        return ((utc_day(item["x"]), item["y"]) for item in data["values"])

    if dataset.feed == "growthepie":
        data = get_json(http, f"https://api.growthepie.com/v1/metrics/chains/ethereum/{field}.json",
                        use_proxy=True)
        daily = data["details"]["timeseries"]["daily"]
        fields = daily["types"]
        date_index, value_index = fields.index("unix"), fields.index("value")
        return ((utc_day(item[date_index] / 1000), item[value_index]) for item in daily["data"])

    if dataset.feed == "blockchair_gas":
        return fetch_ethereum_gas(http, start, end)
    if dataset.feed == "eita_burn":
        return fetch_ethereum_burn(http, start, end)

    data = get_json(http, "https://api.llama.fi/summary/fees/ethereum", {"dataType": field}, use_proxy=True)
    return ((utc_day(timestamp), value) for timestamp, value in data["totalDataChart"])


def blockchair_gas_aggregate(http, start: date, stop: date):
    return get_json(http, BLOCKCHAIR_ETH_BLOCKS, {
        "q": f"time({start} 00:00:00..{stop - ONE_DAY} 23:59:59)",
        "a": "date,sum(gas_used)",
        "limit": 366,
        "s": "date(asc)",
    })["data"]


def ethereum_gas_range(http, start: date, stop: date):
    try:
        rows = blockchair_gas_aggregate(http, start, stop)
    except requests.HTTPError as exc:
        if exc.response is None or exc.response.status_code != 500:
            raise
        if stop - start > ONE_DAY:
            middle = start + (stop - start).days // 2 * ONE_DAY
            print(f" Blockchair HTTP 500 за [{start}, {stop}) UTC. Разбиваем запрос на две части.", flush=True)
            yield from ethereum_gas_range(http, start, middle)
            yield from ethereum_gas_range(http, middle, stop)
            return
        # The aggregation groups by UTC date, so including the next day leaves this day's sum intact.
        print(f" Blockchair HTTP 500 за {start}. Запрашиваем вместе со следующими сутками.", flush=True)
        rows = blockchair_gas_aggregate(http, start, stop + ONE_DAY)
    for row in rows:
        day = date.fromisoformat(row["date"])
        if start <= day < stop:
            yield day, row["sum(gas_used)"]


def fetch_ethereum_gas(http, start: date, end: date):
    while start < end:
        stop = min(end, date(start.year + 1, 1, 1))
        yield from ethereum_gas_range(http, start, stop)
        start = stop


def execution_burn_from_blocks(http, day: date, first: int, last: int) -> int:
    # Обычный ответ Blockchair ограничен 100 блоками на страницу.
    start_height = first
    total_wei = 0
    while start_height <= last:
        end_height = min(start_height + 99, last)
        data = get_json(http, BLOCKCHAIR_ETH_BLOCKS, {
            "q": f"id({start_height}..{end_height})",
            "s": "id(asc)",
            "limit": end_height - start_height + 1,
        }, use_proxy=True)
        rows = data["data"]
        if [row["id"] for row in rows] != list(range(start_height, end_height + 1)):
            raise ValueError(f"Неполный список блоков Ethereum за {day}: {start_height}–{end_height}")
        for row in rows:
            if date.fromisoformat(row["time"][:10]) != day:
                raise ValueError(f"Блок Ethereum {row['id']} находится вне {day} UTC")
            gas, base_fee = int(row["gas_used"]), int(row["base_fee_per_gas"])
            if gas < 0 or base_fee < 0:
                raise ValueError(f"Некорректные данные блока Ethereum {row['id']}")
            total_wei += gas * base_fee
        start_height = end_height + 1
    return total_wei


def execution_burn_for_day(http, day: date) -> int:
    bounds = []
    for direction in ('asc', 'desc'):
        data = get_json(http, BLOCKCHAIR_ETH_BLOCKS, {
            'q': f'time({day} 00:00:00..{day} 23:59:59)',
            's': f'id({direction})', 'limit': 1,
        }, use_proxy=True)
        rows = data['data']
        if len(rows) != 1 or date.fromisoformat(rows[0]['time'][:10]) != day:
            raise ValueError(f'Не подтверждены границы Ethereum за {day}')
        bounds.append((int(rows[0]['id']), int(data['context']['total_rows']),
                       int(data['context']['state'])))
    (first, count, state), (last, other_count, other_state) = bounds
    if first < 0 or count <= 0 or count != other_count or last - first + 1 != count or min(state, other_state) <= last:
        raise ValueError(f'Неполный день Ethereum за {day}')
    return execution_burn_from_blocks(http, day, first, last)


def fetch_ethereum_burn(http, start: date, end: date):
    records = read_json(http, EITA_DAILY_FEES, {"limit": 10000})
    if not isinstance(records, list):
        raise ValueError("Eita вернул неожиданный дневной ряд Ethereum")
    present = set()
    for row in records:
        day = date.fromisoformat(row["day"])
        if not start <= day < end:
            continue
        # До London базовой комиссии еще не было, в том числе в день запуска сети.
        if day < ETH_LONDON:
            present.add(day)
            yield day, 0
            continue
        if row["status"] != "final" or not row["complete"]:
            continue
        present.add(day)
        blob_fees = row["blob_fees"]
        if day >= ETH_DENCUN and blob_fees is None and row["blob_txs"]:
            first, last = int(row["first_block"]), int(row["last_block"])
            if first < 0 or last < first or last - first + 1 != row["blocks"]:
                raise ValueError(f"Не подтверждены границы блоков Ethereum за {day}")
            print(f" Eita не разделил комиссии за {day}, считаем execution burn по блокам", flush=True)
            yield day, execution_burn_from_blocks(http, day, first, last) / WEI_PER_ETH
            continue
        yield day, (int(row["burned"]) - int(blob_fees or 0)) / WEI_PER_ETH

    for day in missing_dates(present, start, end):
        print(f" Eita ещё не опубликовал final за {day}, проверяем полный день по блокам", flush=True)
        yield day, 0 if day < ETH_LONDON else execution_burn_for_day(http, day) / WEI_PER_ETH


def bitcoin_block_totals(http, day: date) -> dict[str, float]:
    start = int(datetime.combine(day, datetime.min.time(), timezone.utc).timestamp())
    stop = start + 86400
    feed = read_json(http, f"https://blockchain.info/blocks/{stop * 1000}", {"format": "json"}, use_proxy=True)
    headers = feed if isinstance(feed, list) else feed["blocks"]
    by_height = {}
    for header in headers:
        if not start <= header["time"] < stop or header.get("main_chain") is False:
            continue
        height = header["height"]
        if height in by_height and by_height[height]["hash"] != header["hash"]:
            raise ValueError(f"Два разных блока BTC на высоте {height} за {day}")
        by_height[height] = header
    if not by_height:
        raise ValueError(f"Список блоков BTC за {day} пуст")

    # Соседние блоки подтверждают границы суток, а хеши — ту же цепочку.
    low, high = max(0, min(by_height) - 1), max(by_height) + 1
    needed = set(range(low, high + 1))
    matched = set()
    tx_count = fees = outputs = 0
    while needed:
        highest = max(needed)
        batch = read_json(http, f"https://mempool.space/api/v1/blocks/{highest}", use_proxy=True)
        if not isinstance(batch, list):
            raise ValueError(f"mempool.space вернул неожиданный список блоков на высоте {highest}")
        for block in batch:
            height = block["height"]
            if height not in needed:
                continue
            needed.remove(height)
            header = by_height.get(height)
            in_day = start <= block["timestamp"] < stop
            if in_day != (header is not None) or block.get("stale"):
                raise ValueError(f"Источники расходятся по блокам BTC за {day} на высоте {height}")
            if not in_day:
                continue
            if block["id"] != header["hash"] or block["timestamp"] != header["time"]:
                raise ValueError(f"Параметры блока BTC на высоте {height} расходятся")
            extras = block["extras"]
            values = (block["tx_count"], extras["totalFees"], extras["totalOutputAmt"], extras["reward"])
            if not all(type(value) is int and value >= 0 for value in values):
                raise ValueError(f"Неполная статистика блока BTC на высоте {height}")
            tx_count += values[0]
            fees += values[1]
            outputs += values[2] + values[3]
            matched.add(height)
        if highest in needed:
            raise ValueError(f"В пакете mempool.space отсутствует блок BTC на высоте {highest}")

    if matched != by_height.keys():
        raise ValueError(f"Не удалось подтвердить все блоки BTC за {day}")
    return {"tx_count": tx_count, "fee_btc": fees / SATOSHIS_PER_BTC,
            "volume_btc": outputs / SATOSHIS_PER_BTC}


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

    def known_dates(self, table: str, start: date, end: date) -> set[date]:
        with mysql.connector.connect(**self.config) as conn, conn.cursor() as cursor:
            try:
                cursor.execute(f"SELECT date_iso FROM `{table}` WHERE date_iso >= %s AND date_iso < %s",
                               (start, end))
                return {row[0] for row in cursor}
            except mysql.connector.Error as exc:
                if exc.errno != ER_NO_SUCH_TABLE:
                    raise
                return set()


def missing_dates(present, start, end):
    return [day for offset in range((end - start).days)
            if (day := start + timedelta(days=offset)) not in present]



def report_window(rows: list[tuple[date, float]], start: date, end: date):
    if rows:
        first, last = rows[0][0], rows[-1][0]
        expected = (end - start).days
        print(f" Получено {len(rows)} из {expected} дней, {first} — {last} (UTC)", flush=True)
    else:
        print(f" Источник не вернул строк за [{start}, {end}) (UTC)", flush=True)


def fill_btc_gaps(table, dataset, http, bq, storage, present, start, end, block_cache):
    missing = missing_dates(present, start, end)
    if not missing:
        return
    first, stop = missing[0], missing[-1] + ONE_DAY
    print(f" Найдено пропусков BTC: {len(missing)} в [{first}, {stop}) (UTC)", flush=True)
    field = BTC_FIELDS[dataset.field]
    recovered = []
    pending = []
    for day in missing:
        try:
            if day not in block_cache:
                block_cache[day] = bitcoin_block_totals(http, day)
            recovered.append((day, block_cache[day][field]))
        except (KeyError, TypeError, ValueError, RuntimeError, requests.RequestException) as exc:
            print(f" Восстановление BTC за {day}: {exc}", flush=True)
            pending.append(day)
    print(f" По блокам BTC восстановлено {len(recovered)} из {len(missing)} дней", flush=True)
    if recovered and storage:
        storage.save(table, dataset.description, recovered)

    if pending and bq.project:
        records = bq.fetch("btc_transactions", pending[0], pending[-1] + ONE_DAY)
        if records is None:
            return  # BigQuery dry-run: выполнена оценка вместо запроса данных.
        pending_set = set(pending)
        fallback = select_rows(((row["day"], row[field]) for row in records if row["day"] in pending_set),
                               pending[0], pending[-1] + ONE_DAY)
        if fallback and storage:
            storage.save(table, dataset.description, fallback)
        pending_set.difference_update(day for day, _ in fallback)
        pending = sorted(pending_set)
    if pending:
        sample = ", ".join(day.isoformat() for day in pending[:12])
        raise RuntimeError(f"PARTIAL_SOURCE_FETCH:BLOCKCHAIN_HISTORY_GAPS:{len(pending)} — {sample}")


def ethereum_block_rows(dataset, http, bq, start, end):
    try:
        rows = select_rows(fetch_public(http, dataset, start, end), start, end)
        missing = missing_dates({day for day, _ in rows}, start, end)
        if missing:
            raise RuntimeError(f"PARTIAL_SOURCE_FETCH:ETH_BLOCK_HISTORY_GAPS:{len(missing)} — "
                               f"первый пропуск {missing[0]}")
        return rows
    except (KeyError, TypeError, ValueError, RuntimeError, requests.RequestException) as exc:
        if not bq.project:
            raise
        print(f" Публичный источник Ethereum: {exc}. Пробуем BigQuery", flush=True)
    records = bq.fetch("eth_blocks", start, end)
    if records is not None:
        return select_rows(((row["day"], row[dataset.field]) for row in records), start, end)
    return None


def process(table: str, dataset: Series, args, end: date, http, bq: BigQuerySource, storage, block_cache):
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
    public_dates = set()
    for feed, field, start, stop in windows:
        if feed in ETH_PUBLIC_BLOCK_FEEDS:
            rows = ethereum_block_rows(dataset, http, bq, start, stop)
        elif feed in QUERIES:
            records = bq.fetch(feed, start, stop)
            if records is None:
                continue
            rows = select_rows(((row["day"], row[field]) for row in records), start, stop)
        else:
            rows = select_rows(fetch_public(http, dataset, start, stop), start, stop)
        if rows is None:
            continue
        report_window(rows, start, stop)
        if rows and storage:
            storage.save(table, dataset.description, rows)
            print(f" Сохранено строк: {len(rows)}", flush=True)
        if feed == "blockchain":
            public_dates.update(day for day, _ in rows)

    if dataset.feed == "blockchain":
        repair_start = max(dataset.first_day, args.start or min(start, oldest or start))
        known = storage.known_dates(table, repair_start, end) if storage else public_dates
        fill_btc_gaps(table, dataset, http, bq, storage, known, repair_start, end, block_cache)
        # Gap recovery returns only after every missing day has been committed.
        # Dry runs cannot attest a saved result.
        if storage and windows and repair_start < end:
            print(f"{table}: BTC fetch/save завершён, покрытие [{repair_start}, {end}) UTC", flush=True)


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
    block_cache = {}
    failures = 0
    try:
        with requests.Session() as http:
            retry = Retry(total=3, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504),
                          allowed_methods={"GET"}, raise_on_status=False)
            http.mount("https://", HTTPAdapter(max_retries=retry))
            # Every Blockchair retry must reserve its own shared request slot.
            http.mount(BLOCKCHAIR_ETH_BLOCKS, HTTPAdapter(max_retries=0))
            for table in targets:
                dataset = DATASETS[table]
                if args.table_name == "public" and dataset.feed in QUERIES:
                    continue
                try:
                    process(table, dataset, args, end, http, bq, storage, block_cache)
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
