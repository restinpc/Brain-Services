"""
Описание: SEC EDGAR Parser
           Фокус на BTC/ETH
Запуск:   python SEC_EDGAR.py <table_name>
"""

import os
import sys
import argparse
import traceback
import requests
import mysql.connector
import time
import re
import hashlib
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
from itertools import chain
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import quote
try:
    from bs4 import BeautifulSoup
except Exception:
    BeautifulSoup = None
from dotenv import load_dotenv

load_dotenv()

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

_HANDLER   = os.getenv("HANDLER", "https://server.brain-project.online").rstrip("/")
TRACE_URL  = f"{_HANDLER}/trace.php"
NODE_NAME  = os.getenv("NODE_NAME", "SEC_EDGAR")
EMAIL      = os.getenv("ALERT_EMAIL", "samuray150305@gmail.com")

# ── RATE LIMITER (≤ 9 запросов в секунду) ─────────────────────────────────────
class RateLimiter:
    def __init__(self, max_per_second: float = 9.0):
        self.max_per_second = max_per_second
        self.min_interval = 1.0 / max_per_second
        self.last_call = 0.0

    def wait(self):
        now = time.monotonic()
        elapsed = now - self.last_call
        if elapsed < self.min_interval:
            time.sleep(self.min_interval - elapsed)
        self.last_call = time.monotonic()

rate_limiter = RateLimiter(max_per_second=4.0)

# ── ТРАССИРОВКА ОШИБОК ───────────────────────────────────────────────────────
def send_error_trace(exc: Exception, script_name: str = "SEC_EDGAR.py"):
    import threading
    logs = f"Node: {NODE_NAME}\nScript: {script_name}\nException: {repr(exc)}\n\nTraceback:\n{traceback.format_exc()}"
    def _send():
        try:
            requests.post(TRACE_URL, data={"url": "cli_script", "node": NODE_NAME, "email": EMAIL, "logs": logs}, timeout=10)
        except:
            pass
    threading.Thread(target=_send, daemon=True).start()

# ── АРГУМЕНТЫ ────────────────────────────────────────────────────────────────
def add_db_arguments(parser):
    parser.add_argument("host", nargs="?", default=os.getenv("DB_HOST"))
    parser.add_argument("port", nargs="?", default=os.getenv("DB_PORT", "3306"))
    parser.add_argument("user", nargs="?", default=os.getenv("DB_USER"))
    parser.add_argument("password", nargs="?", default=os.getenv("DB_PASSWORD"))
    parser.add_argument("database", nargs="?", default=os.getenv("DB_NAME"))


def connect_db(args):
    if not all((args.host, args.user, args.database)):
        raise ValueError("Укажите DB_HOST, DB_USER и DB_NAME или используйте --dry-run")
    return mysql.connector.connect(host=args.host, port=int(args.port), user=args.user,
                                   password=args.password, database=args.database)


def sec_session():
    user_agent = os.getenv("SEC_USER_AGENT")
    if not user_agent and EMAIL:
        user_agent = f"For Brain Services {EMAIL}"
    if not user_agent:
        raise ValueError("Укажите SEC_USER_AGENT с названием организации и контактным email")
    session = requests.Session()
    session.headers["User-Agent"] = user_agent
    proxy_host = os.getenv("HTTP_PROXY_HOST", "10.10.11.1").strip()
    proxy_port = os.getenv("HTTP_PROXY_PORT", "3128").strip()
    if proxy_host:
        proxy = f"http://{proxy_host}:{proxy_port}"
        session.proxies.update({"http": proxy, "https": proxy})
    return session


def sec_get(session, url, *, stream=False, params=None):
    for attempt in range(3):
        rate_limiter.wait()
        try:
            response = session.get(url, params=params, timeout=(10, 90), stream=stream)
        except (requests.ConnectionError, requests.Timeout):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)
            continue
        if response.status_code not in (429, 500, 502, 503, 504) or attempt == 2:
            try:
                response.raise_for_status()
            except requests.HTTPError:
                response.close()
                raise
            return response
        retry_after = response.headers.get("Retry-After", "")
        response.close()
        time.sleep(int(retry_after) if retry_after.isdigit() else 2 ** attempt)


def canonical_cik(value):
    if not re.fullmatch(r"[0-9]{1,10}", str(value)) or int(value) == 0:
        raise ValueError(f"Некорректный CIK: {value}")
    return str(value).zfill(10)


def archive_directory(cik, accession):
    if not re.fullmatch(r"\d{10}-\d{2}-\d{6}", accession):
        raise ValueError(f"Некорректный accession number: {accession}")
    return f"https://www.sec.gov/Archives/edgar/data/{int(canonical_cik(cik))}/{accession.replace('-', '')}"


def archive_file(directory, name):
    parts = name.split("/")
    if any(part in {"", ".", ".."} or not re.fullmatch(r"[a-zA-Z0-9._-]+", part) for part in parts):
        raise ValueError(f"Некорректное имя файла SEC: {name!r}")
    return f"{directory}/" + "/".join(quote(part, safe="") for part in parts)


def original_document_name(name):
    """SEC uses virtual XSL directories for rendered views of raw XML forms."""
    rendered = re.fullmatch(r"xsl[a-zA-Z0-9]+/([a-zA-Z0-9._-]+\.xml)", name or "", re.I)
    return rendered[1] if rendered else name

# ── DATASETS (можно добавлять новые CIK) ─────────────────────────────────────
COMPANY_FILINGS = "sasha_sec_company_filings"
SCHEDULED_LOOKBACK_DAYS = 30
DATASETS = {
    "sasha_sec_mstr_filings":      {"description": "MicroStrategy (BTC)",                     "cik": "0001050446"},
    "sasha_sec_coinbase_filings":  {"description": "Coinbase Global",                        "cik": "0001679788"},
    "sasha_sec_ibit_filings":      {"description": "iShares Bitcoin Trust (BlackRock)",      "cik": "0001980994"},
    "sasha_sec_arkb_filings":      {"description": "ARK 21Shares Bitcoin ETF",               "cik": "0001869699"},
    "sasha_sec_grayscale_eth_filings": {"description": "Grayscale Ethereum Trust",           "cik": "0001725210"},
}

# ── СОЗДАНИЕ ТАБЛИЦЫ (с полным текстом и ключами) ────────────────────────────
def ensure_table(c, table_name: str):
    unique = "cik, accession_number" if table_name == COMPANY_FILINGS else "accession_number"
    c.execute("SELECT TABLE_TYPE FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s", (table_name,))
    existing = c.fetchone()
    if existing is not None and existing[0] != "BASE TABLE":
        raise RuntimeError("SEC target must be a base table")
    c.execute("SET SESSION lock_wait_timeout=1")
    if existing is None:
        c.execute(f"""
            CREATE TABLE IF NOT EXISTS `{table_name}` (
                id                INT AUTO_INCREMENT PRIMARY KEY,
                cik               VARCHAR(12),
                company_name      VARCHAR(255),
                ticker            VARCHAR(32),
                filing_date       DATE        NOT NULL,
                report_date       DATE NULL,
                acceptance_datetime DATETIME NULL,
                form              VARCHAR(20) NOT NULL,
                is_amendment      TINYINT(1) DEFAULT 0,
                accession_number  VARCHAR(64) NOT NULL,
                primary_document  VARCHAR(255),
                doc_url           VARCHAR(700),
                doc_hash          CHAR(64),
                content           MEDIUMTEXT,
                content_word_count INT DEFAULT 0,
                has_bitcoin       TINYINT(1) DEFAULT 0,
                has_ethereum      TINYINT(1) DEFAULT 0,
                bitcoin_mentions  INT DEFAULT 0,
                ethereum_mentions INT DEFAULT 0,
                item_8k           VARCHAR(255) DEFAULT NULL,   -- для 8-K: список Item'ов
                event_type        VARCHAR(64) DEFAULT 'other',
                event_severity    SMALLINT DEFAULT 0,
                crypto_relevance_score SMALLINT DEFAULT 0,
                loaded_at         TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE KEY uq_accession ({unique}),
                INDEX idx_filing_date (filing_date),
                INDEX idx_acceptance_datetime (acceptance_datetime),
                INDEX idx_event_type (event_type),
                INDEX idx_bitcoin (has_bitcoin),
                INDEX idx_ethereum (has_ethereum)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            COMMENT='Public SEC EDGAR filings';
        """)

        return

    # Миграция для уже существующих таблиц.
    required_columns = {
        "cik": "VARCHAR(12)",
        "company_name": "VARCHAR(255)",
        "ticker": "VARCHAR(32)",
        "report_date": "DATE NULL",
        "acceptance_datetime": "DATETIME NULL",
        "is_amendment": "TINYINT(1) DEFAULT 0",
        "doc_url": "VARCHAR(700)",
        "doc_hash": "CHAR(64)",
        "content_word_count": "INT DEFAULT 0",
        "event_type": "VARCHAR(64) DEFAULT 'other'",
        "event_severity": "SMALLINT DEFAULT 0",
        "crypto_relevance_score": "SMALLINT DEFAULT 0",
    }
    for col_name, col_type in required_columns.items():
        c.execute(f"SHOW COLUMNS FROM `{table_name}` LIKE %s", (col_name,))
        if c.fetchone() is None:
            c.execute(f"ALTER TABLE `{table_name}` ADD COLUMN `{col_name}` {col_type}")

    required_indexes = {
        "idx_acceptance_datetime": "(`acceptance_datetime`)",
        "idx_event_type": "(`event_type`)",
    }
    for idx_name, idx_cols in required_indexes.items():
        c.execute(f"SHOW INDEX FROM `{table_name}` WHERE Key_name = %s", (idx_name,))
        if c.fetchone() is None:
            c.execute(f"ALTER TABLE `{table_name}` ADD INDEX `{idx_name}` {idx_cols}")

def parse_acceptance_datetime(value: str):
    if not value:
        return None
    parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    if parsed.tzinfo:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed

# ── СКАЧИВАНИЕ ДОКУМЕНТА ─────────────────────────────────────────────────────
def clean_document(text, name):
    if name.lower().endswith((".htm", ".html")):
        if BeautifulSoup is not None:
            soup = BeautifulSoup(text, "html.parser")
            for tag in soup(["script", "style", "header", "footer", "nav"]):
                tag.decompose()
            text = soup.get_text(separator=" ", strip=True)
        else:
            text = re.sub(r"(?is)<(script|style).*?>.*?</\1>", " ", text)
            text = re.sub(r"(?s)<[^>]+>", " ", text)

    return re.sub(r"\s+", " ", text).strip()[:500000]


def write_document(response_chunks, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    temporary = None
    try:
        with NamedTemporaryFile(dir=path.parent, delete=False) as output:
            temporary = Path(output.name)
            for chunk in response_chunks:
                output.write(chunk)
                digest.update(chunk)
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)
    return digest.hexdigest()


def document_payload(session, url, name, local_path):
    with sec_get(session, url) as response:
        body = response.content
        if local_path:
            write_document([body], local_path)
        return clean_document(response.text, name), hashlib.sha256(body).hexdigest()


# ── ПАРСИНГ КЛЮЧЕВОЙ ИНФОРМАЦИИ ─────────────────────────────────────────────
def classify_event(form: str, text_lower: str) -> tuple[str, int]:
    form_u = (form or "").upper().removesuffix("/A")
    if form_u == "8-K":
        if re.search(r"private placement|public offering|convertible|notes?", text_lower):
            return "financing", 4
        if re.search(r"risk factors|impairment|investigation|litigation", text_lower):
            return "risk_disclosure", 4
        return "material_event", 3
    if form_u in ("10-Q", "10-K"):
        return "periodic_report", 2
    if form_u.startswith("S-") or form_u.startswith("424"):
        return "securities_offering", 4
    if form_u.startswith("SC 13") or form_u in ("3", "4", "5", "FORM 4"):
        return "ownership_change", 3
    return "other", 1


def parse_content(text: str, form: str) -> dict:
    if not text:
        return {
            "has_bitcoin": 0, "has_ethereum": 0, "bitcoin_mentions": 0,
            "ethereum_mentions": 0, "item_8k": None, "content_word_count": 0,
            "event_type": "other", "event_severity": 0, "crypto_relevance_score": 0
        }

    text_lower = text.lower()

    btc_count = len(re.findall(r'\bbitcoin\b|\bbtc\b', text_lower))
    eth_count = len(re.findall(r'\bethereum\b|\beth\b', text_lower))

    has_btc = 1 if btc_count > 0 else 0
    has_eth = 1 if eth_count > 0 else 0

    item_8k = None
    is_8k = form.removesuffix("/A") == "8-K"
    if is_8k:
        items = re.findall(r'Item\s+\d+\.\d+', text, re.IGNORECASE)
        if items:
            item_8k = ", ".join(sorted(set(items)))[:255]

    event_type, event_severity = classify_event(form, text_lower)
    words = len(text.split())
    crypto_relevance_score = min(100, btc_count * 4 + eth_count * 4 + (15 if is_8k else 0))

    return {
        "has_bitcoin": has_btc,
        "has_ethereum": has_eth,
        "bitcoin_mentions": btc_count,
        "ethereum_mentions": eth_count,
        "item_8k": item_8k,
        "content_word_count": words,
        "event_type": event_type,
        "event_severity": event_severity,
        "crypto_relevance_score": crypto_relevance_score,
    }

SEC_SUBMISSIONS = "https://data.sec.gov/submissions"


def filing_rows(payload, cik, company, ticker, since):
    def column(name, index):
        values = payload.get(name) or []
        return (values[index] or None) if index < len(values) else None

    for index, accession in enumerate(payload["accessionNumber"]):
        form, filed = column("form", index), column("filingDate", index)
        if not (accession and form and filed):
            raise ValueError(f"{cik}: неполные метаданные подачи в строке {index}")
        filed = date.fromisoformat(filed)
        if since and filed < since:
            continue
        reported = column("reportDate", index)
        yield {
            "cik": cik, "company_name": company, "ticker": ticker, "filing_date": filed,
            "report_date": date.fromisoformat(reported) if reported else None,
            "acceptance_datetime": parse_acceptance_datetime(column("acceptanceDateTime", index)),
            "form": form, "is_amendment": int(form.endswith("/A")), "accession_number": accession,
            "primary_document": column("primaryDocument", index),
        }


def fetch_data(session, cik, since=None, recent_only=False):
    with sec_get(session, f"{SEC_SUBMISSIONS}/CIK{cik}.json") as response:
        payload = response.json()
    filings = payload["filings"]
    ticker = next(iter(payload.get("tickers") or []), None)
    company = payload.get("name")
    seen = set()
    pages = [filings["recent"]]

    def history_pages():
        for page in filings.get("files", []):
            if since and page.get("filingTo") and date.fromisoformat(page["filingTo"]) < since:
                continue
            name = archive_file(SEC_SUBMISSIONS, page["name"])
            with sec_get(session, name) as response:
                yield response.json()

    for page in chain(pages, () if recent_only else history_pages()):
        for row in filing_rows(page, cik, company, ticker, since):
            if row["accession_number"] not in seen:
                seen.add(row["accession_number"])
                yield row


def primary_payload(session, item, directory, local_dir):
    accession = item["accession_number"]
    complete = f"{accession}.txt"
    name = original_document_name(item["primary_document"]) or complete
    url = archive_file(directory, name)
    try:
        text, digest = document_payload(session, url, name, local_dir / name if local_dir else None)
    except requests.HTTPError as error:
        if error.response.status_code != 404 or name == complete:
            raise
        name = complete
        url = archive_file(directory, name)
        text, digest = document_payload(session, url, name, local_dir / name if local_dir else None)
    return url, digest, text


def download_attachments(session, directory, local_dir, primary_url):
    with sec_get(session, f"{directory}/index.json") as response:
        index = response.json()["directory"]["item"]
    for entry in index:
        if entry.get("type") == "dir":
            continue
        name = entry["name"]
        url = archive_file(directory, name)
        if url != primary_url:
            with sec_get(session, url, stream=True) as response:
                write_document(response.iter_content(256 * 1024), local_dir / name)


FILING_FIELDS = (
    "cik", "company_name", "ticker", "filing_date", "report_date", "acceptance_datetime", "form",
    "is_amendment", "accession_number", "primary_document", "doc_url", "doc_hash", "content",
    "content_word_count", "has_bitcoin", "has_ethereum", "bitcoin_mentions", "ethereum_mentions",
    "item_8k", "event_type", "event_severity", "crypto_relevance_score",
)


def save_filing(cursor, table, item, url, digest, text):
    parsed = parse_content(text, item["form"]) if digest is not None else {}
    row = {**item, **parsed, "doc_url": url, "doc_hash": digest, "content": text}
    metadata = ("cik", "company_name", "ticker", "report_date", "acceptance_datetime", "primary_document", "doc_url")
    updates = [f"{name}=COALESCE(VALUES({name}), {name})" for name in metadata]
    for name in ("content", *parse_content(None, "").keys()):
        updates.append(f"{name}=IF(VALUES(doc_hash) IS NULL, {name}, VALUES({name}))")
    updates.append("doc_hash=COALESCE(VALUES(doc_hash), doc_hash)")
    cursor.execute(
        f"INSERT INTO {table} ({', '.join(FILING_FIELDS)}) VALUES ({', '.join(['%s'] * len(FILING_FIELDS))}) "
        f"ON DUPLICATE KEY UPDATE {', '.join(updates)}",
        tuple(row.get(name) for name in FILING_FIELDS),
    )


def process(connection, session, args, ciks):
    table = args.table_name
    failures = 0
    completed = 0
    with closing(connection.cursor()) as cursor:
        for cik in ciks:
            cursor.execute(f"SELECT accession_number, doc_hash FROM {table} WHERE cik=%s", (cik,))
            existing = dict(cursor.fetchall())
            for item in fetch_data(session, cik, args.since, args.recent_only):
                accession = item["accession_number"]
                previous = accession in existing
                known_hash = existing.get(accession)
                want_primary = not args.metadata_only and (not known_hash or args.documents_dir is not None)
                if previous and not want_primary:
                    continue
                directory = archive_directory(cik, accession)
                local_dir = args.documents_dir / cik / accession if args.documents_dir else None
                try:
                    url, digest, text = (None, None, None)
                    if want_primary:
                        url, digest, text = primary_payload(session, item, directory, local_dir)
                    if url is None and not previous and item["primary_document"]:
                        url = archive_file(directory, original_document_name(item["primary_document"]))
                    if args.attachments:
                        download_attachments(session, directory, local_dir, url)
                except (requests.RequestException, OSError, ValueError, KeyError) as error:
                    failures += 1
                    print(f"{cik} / {accession}: {error}", file=sys.stderr)
                    continue
                save_filing(cursor, table, item, url, digest, text)
                connection.commit()
                completed += 1
    print(f"{table}: обработано {completed} подач, ошибок документов {failures}")
    if failures:
        raise RuntimeError(f"Документы не загружены для {failures} подач. Повторный запуск их обработает.")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Публичные подачи SEC EDGAR → MySQL")
    parser.add_argument("table_name", choices=(*DATASETS, COMPANY_FILINGS))
    add_db_arguments(parser)
    parser.add_argument("--cik", action="append", type=canonical_cik, help="CIK для sasha_sec_company_filings")
    parser.add_argument("--since", type=date.fromisoformat,
                        help="Начальная дата. При запуске только с именем таблицы используются последние 30 дней")
    parser.add_argument("--recent-only", action="store_true", help="Использовать только filings.recent")
    parser.add_argument("--metadata-only", action="store_true")
    parser.add_argument("--attachments", action="store_true", help="Скачать приложения на диск вместе с --documents-dir")
    parser.add_argument("--documents-dir", type=Path, help="Сохранить оригинальные файлы, включая PDF и XML")
    parser.add_argument("--dry-run", action="store_true", help="Проверить метаданные без записи в MySQL")
    args = parser.parse_args(argv)
    if args.cik and args.table_name != COMPANY_FILINGS:
        parser.error("--cik применяется только к sasha_sec_company_filings")
    if args.metadata_only and (args.attachments or args.documents_dir):
        parser.error("--metadata-only несовместим с получением файлов")
    if args.attachments and args.documents_dir is None:
        parser.error("--attachments требует --documents-dir")
    if args.table_name == COMPANY_FILINGS:
        ciks = list(dict.fromkeys(args.cik or (dataset["cik"] for dataset in DATASETS.values())))
    else:
        ciks = [DATASETS[args.table_name]["cik"]]
    if not any((args.since, args.cik, args.recent_only, args.metadata_only, args.documents_dir)):
        args.since = date.today() - timedelta(days=SCHEDULED_LOOKBACK_DAYS)
    if args.dry_run:
        with sec_session() as session:
            for cik in ciks:
                filings = list(fetch_data(session, cik, args.since, args.recent_only))
                print(f"{cik}: {len(filings)} подач")
                if filings:
                    print(f"Пример: {filings[0]['filing_date']} {filings[0]['form']} {filings[0]['accession_number']}")
            return
    with closing(connect_db(args)) as connection:
        with closing(connection.cursor()) as cursor:
            ensure_table(cursor, args.table_name)
        connection.commit()
        with sec_session() as session:
            process(connection, session, args, ciks)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"SEC_EDGAR: {error}", file=sys.stderr)
        if "--dry-run" not in sys.argv:
            send_error_trace(error)
        sys.exit(1)
