"""Official SEC datasets, EDGAR filing indexes and publication feeds → MySQL."""

import argparse
import csv
import hashlib
import io
import json
import re
import sys
import zipfile
from contextlib import closing, nullcontext
from datetime import date, timedelta, timezone
from email.utils import parsedate_to_datetime
from itertools import islice
from pathlib import Path, PurePosixPath
from tempfile import TemporaryFile
from urllib.parse import urljoin, urlsplit
from xml.etree import ElementTree

from requests import HTTPError

from SEC_EDGAR import (
    BeautifulSoup, add_db_arguments, archive_file, canonical_cik, clean_document,
    connect_db, sec_get, sec_session, send_error_trace,
)


SEC = "https://www.sec.gov"
FACTS = "https://data.sec.gov/api/xbrl/companyfacts"
CONCEPTS = "https://data.sec.gov/api/xbrl/companyconcept"
FRAMES = "https://data.sec.gov/api/xbrl/frames"
DEFAULT_FACT_CIKS = ("0001050446", "0001679788", "0000320193")
MARKET_DATA = f"{SEC}/data-research/sec-markets-data"
BULK = {
    "sasha_sec_form_13f": ("form-13f-data-sets", {"infotable.tsv"}),
    "sasha_sec_insider_transactions": ("insider-transactions-data-sets", {"nonderiv_trans.tsv"}),
    "sasha_sec_financial_statements": ("financial-statement-data-sets", {"sub.txt", "num.txt"}),
    "sasha_sec_financial_notes": ("financial-statement-notes-data-sets", {"sub.tsv", "num.tsv", "txt.tsv"}),
}
FEEDS = {
    "sasha_sec_press_releases": ("/newsroom/press-releases", "/news/pressreleases.rss"),
    "sasha_sec_litigation_releases": ("/enforcement-litigation/litigation-releases", "/enforcement-litigation/litigation-releases/rss"),
}
TABLES = ("sasha_sec_companyfacts", "sasha_sec_xbrl_frames", "sasha_sec_company_tickers", "sasha_sec_filing_index", *FEEDS, *BULK)


def source_url(url):
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.netloc not in {"www.sec.gov", "sec.gov"}:
        raise ValueError(f"Ожидался публичный HTTPS URL SEC: {url}")
    return url


def concepts_for_cik(session, cik, tags):
    if tags:
        for taxonomy, tag in tags:
            url = f"{CONCEPTS}/CIK{cik}/{taxonomy}/{tag}.json"
            with sec_get(session, url) as response:
                concept = response.json()
            yield taxonomy, tag, concept, concept.get("entityName"), url
    else:
        url = f"{FACTS}/CIK{cik}.json"
        with sec_get(session, url) as response:
            data = response.json()
        for taxonomy, concepts in data["facts"].items():
            for tag, concept in concepts.items():
                yield taxonomy, tag, concept, data.get("entityName"), url


def fact_rows(session, ciks, tags, since, until):
    for cik in ciks:
        for taxonomy, tag, concept, name, url in concepts_for_cik(session, cik, tags):
            for unit, series in concept["units"].items():
                for observation in series:
                    filed = observation.get("filed")
                    if since and (not filed or date.fromisoformat(filed) < since):
                        continue
                    if until and (not filed or date.fromisoformat(filed) > until):
                        continue
                    payload = {
                        "cik": cik, "entity_name": name, "taxonomy": taxonomy,
                        "tag": tag, "label": concept.get("label"), "unit": unit, **observation,
                    }
                    identity = [cik, taxonomy, tag, unit, *(observation.get(key) for key in
                                ("accn", "start", "end", "filed", "form", "val", "frame", "fy", "fp"))]
                    yield identity, filed, url, payload


def frame_rows(session, tag, unit, frame):
    taxonomy, concept = tag
    url = f"{FRAMES}/{taxonomy}/{concept}/{unit}/{frame}.json"
    with sec_get(session, url) as response:
        data = response.json()
    for observation in data["data"]:
        cik = canonical_cik(observation["cik"])
        payload = {**observation, "cik": cik, "frame": frame, "taxonomy": taxonomy,
                   "tag": concept, "unit": unit, "label": data.get("label")}
        yield [taxonomy, concept, unit, frame, cik], observation.get("end"), url, payload


def ticker_rows(session):
    url = f"{SEC}/files/company_tickers_exchange.json"
    with sec_get(session, url) as response:
        data = response.json()
    for datum in data["data"]:
        payload = dict(zip(data["fields"], datum, strict=True))
        cik, ticker, exchange = canonical_cik(payload["cik"]), payload["ticker"], payload["exchange"]
        payload["cik"] = cik
        yield [cik, ticker, exchange], None, url, payload


def parse_index(lines, url, since, until):
    lines = iter(lines)
    for line in lines:
        if line.strip().replace("|File Name", "|Filename") == "CIK|Company Name|Form Type|Date Filed|Filename":
            break
    else:
        raise ValueError("Не найден заголовок CIK в master.idx")
    for line in lines:
        line = line.strip()
        if not line or line.startswith("---"):
            continue
        cik, company, form, filed, relative = line.split("|")
        if len(filed) == 8 and filed.isdigit():
            filed = f"{filed[:4]}-{filed[4:6]}-{filed[6:]}"
        filed = date.fromisoformat(filed)
        if not since <= filed <= until:
            continue
        match = re.fullmatch(r"edgar/data/\d+/(\d{10}-\d{2}-\d{6})\.txt", relative)
        if not match:
            raise ValueError(f"Неизвестный путь подачи в master.idx: {relative}")
        cik = canonical_cik(cik)
        payload = {"cik": cik, "company_name": company, "form": form, "filing_date": filed.isoformat(),
                   "accession_number": match[1], "filing_url": f"{SEC}/Archives/{relative}"}
        yield [cik, match[1]], filed, url, payload


def remote_index_rows(session, url, since, until):
    with sec_get(session, url, stream=True) as response:
        lines = (line.decode("latin-1") for line in response.iter_lines(chunk_size=64 * 1024))
        yield from parse_index(lines, url, since, until)


def quarterly_index_url(year, quarter):
    return f"{SEC}/Archives/edgar/full-index/{year}/QTR{quarter}/master.idx"


def index_rows(session, since, until, local_file, daily=False):
    if local_file:
        with local_file.open(encoding="latin-1") as handle:
            yield from parse_index(handle, local_file.name, since, until)
        return
    if daily:
        missing = {}
        day = since
        while day <= until:
            if day.weekday() < 5:
                quarter = (day.month - 1) // 3 + 1
                url = f"{SEC}/Archives/edgar/daily-index/{day.year}/QTR{quarter}/master.{day:%Y%m%d}.idx"
                try:
                    yield from remote_index_rows(session, url, day, day)
                except HTTPError as error:
                    if error.response.status_code not in (403, 404):
                        raise
                    missing.setdefault((day.year, quarter), set()).add(day)
                    print(f"Дневной индекс SEC за {day}: HTTP {error.response.status_code}; "
                          "проверяем квартальный индекс.", file=sys.stderr)
            day += timedelta(days=1)
        for (year, quarter), days in missing.items():
            for row in remote_index_rows(session, quarterly_index_url(year, quarter), min(days), max(days)):
                if row[1] in days:
                    yield row
        return
    quarter = (since.month - 1) // 3 + 1
    year = since.year
    while date(year, 3 * quarter - 2, 1) <= until:
        yield from remote_index_rows(session, quarterly_index_url(year, quarter), since, until)
        if quarter == 4:
            year, quarter = year + 1, 1
        else:
            quarter += 1


def parse_rss(content, feed_url):
    for item in ElementTree.fromstring(content).findall("./channel/item"):
        link = item.findtext("link")
        if not link:
            continue
        published = item.findtext("pubDate")
        if published:
            published = parsedate_to_datetime(published).astimezone(timezone.utc).isoformat()
        link = source_url(urljoin(feed_url, link))
        payload = {"title": item.findtext("title"), "summary": item.findtext("description"),
                   "published_at": published, "url": link}
        yield [link], published[:10] if published else None, feed_url, payload


def publication_archive(session, page_url, pages):
    if not BeautifulSoup:
        raise RuntimeError("Для разбора страниц архива SEC установите beautifulsoup4")
    for page in range(pages):
        response = sec_get(session, page_url, params={"page": page})
        with response:
            soup = BeautifulSoup(response.content, "html.parser")
        records = soup.select("table tbody tr")
        if not records:
            break
        for record in records:
            cells = record.find_all("td", recursive=False)
            if len(cells) < 2:
                continue
            link = cells[1].find("a", href=True)
            if not link:
                continue
            url = source_url(urljoin(page_url, link["href"]))
            time = cells[0].find("time")
            published = time.get("datetime") if time else None
            payload = {"title": link.get_text(" ", strip=True), "url": url,
                       "published_at": published, "date_label": cells[0].get_text(" ", strip=True),
                       "release_number": cells[2].get_text(" ", strip=True) if len(cells) > 2 else None,
                       "related_urls": [source_url(urljoin(page_url, anchor["href"]))
                                        for anchor in cells[1].find_all("a", href=True)
                                        if anchor != link and urlsplit(urljoin(page_url, anchor["href"])).netloc
                                        in {"www.sec.gov", "sec.gov"}]}
            yield [url], published[:10] if published else None, response.url, payload


def publication_rows(session, table, pages, full_text):
    page, rss = FEEDS[table]
    with sec_get(session, SEC + rss) as response:
        feed = list(parse_rss(response.content, SEC + rss))
    records = {row[0][0]: row for row in feed}
    for identity, published, source, payload in publication_archive(session, SEC + page, pages) if pages else ():
        prior = records.get(identity[0])
        if prior:
            payload = {**prior[3], **{name: value for name, value in payload.items() if value is not None}}
            published = prior[1] or published
            payload["published_at"] = prior[3]["published_at"] or payload["published_at"]
        records[identity[0]] = identity, published, source, payload
    for identity, published, source, payload in records.values():
        if full_text:
            with sec_get(session, payload["url"]) as response:
                if BeautifulSoup:
                    soup = BeautifulSoup(response.content, "html.parser")
                    document = soup.find("article") or soup.find("main") or soup
                    payload["text"] = clean_document(str(document), "release.html")
                else:
                    payload["text"] = clean_document(response.text, "release.html")
        yield identity, published, source, payload


def most_recent_zip(session, dataset):
    if not BeautifulSoup:
        raise RuntimeError("Для поиска последнего ZIP установите beautifulsoup4 или укажите --archive-url")
    page = f"{MARKET_DATA}/{BULK[dataset][0]}"
    with sec_get(session, page) as response:
        soup = BeautifulSoup(response.content, "html.parser")
    for link in soup.select("table a[href]"):
        url = urljoin(page, link["href"])
        if urlsplit(url).path.lower().endswith(".zip"):
            return source_url(url)
    raise ValueError(f"В таблице загрузок SEC нет ZIP: {page}")


def read_archive(session, args):
    if args.archive:
        with args.archive.open("rb") as handle:
            yield handle, args.archive.name
        return
    url = source_url(args.archive_url) if args.archive_url else most_recent_zip(session, args.table_name)
    with sec_get(session, url, stream=True) as response, TemporaryFile() as handle:
        for block in response.iter_content(chunk_size=1024 * 1024):
            handle.write(block)
        handle.seek(0)
        yield handle, url


def bulk_rows(handle, source, table):
    def basename(name):
        return PurePosixPath(name).name.lower()

    csv.field_size_limit(16 * 1024 * 1024)
    with zipfile.ZipFile(handle) as archive:
        members = [member for member in archive.infolist() if not member.is_dir() and
                   PurePosixPath(member.filename).suffix.lower() in {".tsv", ".txt"} and
                   basename(member.filename) not in {"readme.txt", "readme.tsv"}]
        available = {basename(member.filename) for member in members}
        if not BULK[table][1] <= available:
            raise ValueError(f"ZIP не соответствует {table}. Найдены: {', '.join(sorted(available))}")
        for member in members:
            with archive.open(member) as binary, io.TextIOWrapper(binary, encoding="utf-8-sig", newline="") as text:
                reader = csv.DictReader(text, delimiter="\t", quoting=csv.QUOTE_NONE)
                if not reader.fieldnames or len(reader.fieldnames) < 2:
                    raise ValueError(f"Некорректный TSV SEC: {member.filename}")
                for number, row in enumerate(reader, 1):
                    if None in row or None in row.values():
                        raise ValueError(f"Неверное число столбцов в {member.filename}, запись {number}")
                    yield [member.filename, number], None, source, {
                        "member": member.filename, "row_number": number, "fields": row,
                    }


def compact(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def table_sql(cursor, table):
    cursor.execute("SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s AND TABLE_TYPE='BASE TABLE' LIMIT 1", (table,))
    if cursor.fetchone() is not None:
        return
    cursor.execute("SET SESSION lock_wait_timeout=1")
    cursor.execute(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            archive_id CHAR(64) NOT NULL DEFAULT '',
            record_key CHAR(64) NOT NULL,
            record_date DATE,
            source_url TEXT NOT NULL,
            payload JSON NOT NULL,
            loaded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
            PRIMARY KEY (archive_id, record_key),
            KEY idx_record_date (record_date)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
    """)


def store_rows(connection, table, rows, archive_id=""):
    with closing(connection.cursor()) as cursor:
        table_sql(cursor, table)
        # Schema discovery can open a read transaction on an existing table.
        # Finish that preparation before the archive's atomic replacement.
        connection.commit()
        connection.start_transaction()
        if archive_id:
            # Replace a reissued archive atomically, including rows the publisher removed.
            cursor.execute(f"DELETE FROM {table} WHERE archive_id=%s", (archive_id,))
        count = 0
        for batch in iter(lambda: list(islice(rows, 1000)), []):
            data = [(archive_id, hashlib.sha256(compact(identity).encode()).hexdigest(),
                     record_date, source, compact(payload)) for identity, record_date, source, payload in batch]
            cursor.executemany(f"""
                INSERT INTO {table} (archive_id, record_key, record_date, source_url, payload)
                VALUES (%s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE record_date=COALESCE(VALUES(record_date), record_date),
                    source_url=VALUES(source_url), payload=JSON_MERGE_PATCH(payload, VALUES(payload))
            """, data)
            count += len(data)
        if archive_id and not count:
            raise ValueError("ZIP SEC не содержит записей")
    connection.commit()
    return count


def last_completed_frame(today):
    quarter_start = date(today.year, (today.month - 1) // 3 * 3 + 1, 1)
    previous = quarter_start - timedelta(days=1)
    return f"CY{previous.year}Q{(previous.month + 2) // 3}I"


def run(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("table_name", choices=TABLES)
    add_db_arguments(parser)
    parser.add_argument("--cik", type=canonical_cik, action="append", default=[])
    parser.add_argument("--tag", action="append", default=[], help="Таксономия:тег, например us-gaap:Assets")
    parser.add_argument("--frame", help="Календарный фрейм EDGAR, например CY2024Q4I")
    parser.add_argument("--unit", default="USD", help="Единица для Frames API")
    parser.add_argument("--since", type=date.fromisoformat)
    parser.add_argument("--until", type=date.fromisoformat)
    parser.add_argument("--index-file", type=Path, help="Локальный master.idx")
    parser.add_argument("--daily", action="store_true", help="Предпочитать дневные индексы SEC")
    parser.add_argument("--pages", type=int, default=0, help="Число страниц HTML-архива публикаций")
    parser.add_argument("--full-text", action="store_true", help="Загрузить тексты публикаций SEC")
    archive_group = parser.add_mutually_exclusive_group()
    archive_group.add_argument("--archive", type=Path, help="Локальный официальный ZIP")
    archive_group.add_argument("--archive-url", help="URL официального ZIP")
    parser.add_argument("--dry-run", action="store_true", help="Разобрать источник без MySQL")
    args = parser.parse_args(argv)
    table = args.table_name
    today = date.today()
    if table == "sasha_sec_companyfacts" and not args.cik:
        args.cik = DEFAULT_FACT_CIKS
        if args.since is None:
            args.since = (args.until or today) - timedelta(days=90)
    if table == "sasha_sec_xbrl_frames" and not args.tag and not args.frame and args.unit == "USD":
        args.tag = ["us-gaap:Assets"]
        args.frame = last_completed_frame(today)
    if any(not re.fullmatch(r"[a-zA-Z0-9_-]+:[a-zA-Z0-9_-]+", tag) for tag in args.tag):
        parser.error("--tag должен иметь вид таксономия:тег")
    tags = [tuple(tag.split(":", 1)) for tag in dict.fromkeys(args.tag)]
    if table == "sasha_sec_xbrl_frames" and (len(tags) != 1 or not re.fullmatch(r"CY\d{4}(?:Q[1-4])?I?", args.frame or "")
                                      or not re.fullmatch(r"[a-zA-Z0-9_-]+", args.unit)):
        parser.error("Для sasha_sec_xbrl_frames нужны один --tag, --frame и корректный --unit")
    if args.since and args.until and args.since > args.until:
        parser.error("--since позже --until")
    if args.pages < 0:
        parser.error("--pages должен быть неотрицательным")
    if not args.dry_run and not all((args.host, args.user, args.database)):
        parser.error("Укажите DB_HOST, DB_USER и DB_NAME или используйте --dry-run")

    # Registration must be possible even when the provider is unavailable.
    if not args.dry_run:
        with closing(connect_db(args)) as connection:
            with closing(connection.cursor()) as cursor:
                table_sql(cursor, table)
            connection.commit()

    def consume(rows, archive_id=""):
        if args.dry_run:
            number = sum(1 for _ in rows)
        else:
            with closing(connect_db(args)) as connection:
                number = store_rows(connection, table, iter(rows), archive_id)
        print(f"{table}: обработано записей {number}")

    local = (table in BULK and args.archive) or (table == "sasha_sec_filing_index" and args.index_file)
    with (nullcontext(None) if local else sec_session()) as session:
        if table == "sasha_sec_companyfacts":
            consume(fact_rows(session, dict.fromkeys(args.cik), tags, args.since, args.until))
        elif table == "sasha_sec_xbrl_frames":
            consume(frame_rows(session, tags[0], args.unit, args.frame))
        elif table == "sasha_sec_company_tickers":
            consume(ticker_rows(session))
        elif table == "sasha_sec_filing_index":
            until = args.until or today
            since = args.since or (date(1994, 1, 1) if args.index_file else until - timedelta(days=7))
            if until < since:
                parser.error("--since позже конечной даты индекса")
            consume(index_rows(session, since, until, args.index_file, args.daily))
        elif table in FEEDS:
            consume(publication_rows(session, table, args.pages, args.full_text))
        else:
            for handle, source in read_archive(session, args):
                name = PurePosixPath(urlsplit(source).path).name
                archive_id = hashlib.sha256(name.casefold().encode()).hexdigest()
                consume(bulk_rows(handle, source, table), archive_id)


if __name__ == "__main__":
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    try:
        run()
    except Exception as error:
        print(f"SEC_Data: {error}", file=sys.stderr)
        if "--dry-run" not in sys.argv:
            send_error_trace(error, "SEC_Data.py")
        sys.exit(1)
