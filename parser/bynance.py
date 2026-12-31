#!/usr/bin/env python3
# -*- coding: utf-8 -*-
import os
import sys
import argparse
import asyncio
import json
import math
import re
import traceback
import urllib.request
from datetime import datetime, timezone
from http.client import HTTPException
import websockets
from websockets.exceptions import WebSocketException
import mysql.connector
from mysql.connector import Error
from dotenv import load_dotenv

# === Конфигурация трассировки ошибок ===
TRACE_URL = "https://server.brain-project.online/trace.php"


def send_error_trace(exc: Exception, script_name: str = "bynance.py"):
    node = os.getenv("NODE_NAME", "bynance_loader")
    logs = (
        f"Node: {node}\n"
        f"Script: {script_name}\n"
        f"Exception: {repr(exc)}\n\n"
        f"Traceback:\n{traceback.format_exc()}"
    )
    payload = {
        "url": "cli_script",
        "node": node,
        "email": os.getenv("ALERT_EMAIL", "vladyurjevitch@yandex.ru"),
        "logs": logs,
    }
    print(f"\n [POST] Отправляем отчёт об ошибке на {TRACE_URL}")
    try:
        import requests
        response = requests.post(TRACE_URL, data=payload, timeout=10)
        print(f" [POST] Успешно отправлено! Статус: {response.status_code}")
    except Exception as e:
        print(f" [POST] Не удалось отправить отчёт: {e}")


def parse_args():
    parser = argparse.ArgumentParser(description="Binance OrderBook Stream → MySQL")
    parser.add_argument("table_name", help="Имя целевой таблицы в БД")
    parser.add_argument("host", nargs="?", default=os.getenv("DB_HOST"))
    parser.add_argument("port", nargs="?", type=int, default=os.getenv("DB_PORT", "3306"))
    parser.add_argument("user", nargs="?", default=os.getenv("DB_USER"))
    parser.add_argument("password", nargs="?", default=os.getenv("DB_PASSWORD"))
    parser.add_argument("database", nargs="?", default=os.getenv("DB_NAME"))
    args = parser.parse_args()
    if not all([args.host, args.user, args.password, args.database]):
        parser.error("Не указаны параметры подключения к БД (через аргументы или .env)")
    return args


def extract_symbol_from_table_name(table_name: str) -> str:
    """Извлекает символ из имени таблицы vlad_binance_{symbol}_orderbook"""
    match = re.fullmatch(r"vlad_binance_([a-zA-Z0-9]+)_orderbook", table_name)
    if not match:
        raise ValueError("Неверный формат имени таблицы")
    return match[1]


class BookOutOfSync(Exception):
    """Для продолжения нужен новый снимок и новый поток."""


class BinanceOrderBook:
    def __init__(self, table_name: str, symbol: str, dump_interval=5, *, db_config=None):
        self.table_name = table_name
        self.symbol = symbol.lower()
        self.db_config = {"connection_timeout": 10, **(db_config or {})}
        self.ws_url = f"wss://stream.binance.com:9443/ws/{self.symbol}@depth@100ms"
        self.rest_url = f"https://api.binance.com/api/v3/depth?symbol={self.symbol.upper()}&limit=1000"
        self.dump_interval = dump_interval
        self.reset()

    def reset(self):
        self.is_synchronized = False
        self.bids = {}
        self.asks = {}
        self.last_update_id = 0

    async def fetch_snapshot(self):
        def read():
            with urllib.request.urlopen(self.rest_url, timeout=15) as response:
                return json.load(response)

        return await asyncio.to_thread(read)

    @staticmethod
    def _levels(levels):
        for price, qty in levels:
            price, qty = float(price), float(qty)
            if not (math.isfinite(price) and math.isfinite(qty) and price > 0 and qty >= 0):
                raise BookOutOfSync("Некорректный уровень стакана")
            yield price, qty

    def _install_snapshot(self, snapshot):
        self.reset()
        self.bids = {p: q for p, q in self._levels(snapshot["bids"]) if q}
        self.asks = {p: q for p, q in self._levels(snapshot["asks"]) if q}
        self.last_update_id = int(snapshot["lastUpdateId"])
        self._check_book()

    def _check_book(self):
        if not self.bids or not self.asks or max(self.bids) >= min(self.asks):
            self.reset()
            raise BookOutOfSync("Пустой или пересечённый стакан")

    def process_update(self, data):
        first, last = int(data["U"]), int(data["u"])
        if last <= self.last_update_id:
            return False
        expected = self.last_update_id + 1
        if not first <= expected <= last:
            self.reset()
            raise BookOutOfSync(f"Разрыв потока: ожидался {expected}, получен {first}–{last}")
        for side, key in ((self.bids, "b"), (self.asks, "a")):
            for price, qty in self._levels(data[key]):
                if qty:
                    side[price] = qty
                else:
                    side.pop(price, None)
        self._check_book()
        self.last_update_id = last
        self.is_synchronized = True
        return True

    async def save_to_db(self):
        if not self.is_synchronized:
            return
        sorted_bids = sorted(self.bids.items(), reverse=True)[:50]
        sorted_asks = sorted(self.asks.items())[:50]
        best_bid = sorted_bids[0][0]
        best_ask = sorted_asks[0][0]
        spread = round(best_ask - best_bid, 8)
        data = {
            "timestamp": datetime.now(timezone.utc).replace(tzinfo=None),
            "last_update_id": self.last_update_id,
            "spread": spread,
            "best_bid": best_bid,
            "best_ask": best_ask,
            "bids_json": json.dumps(sorted_bids),
            "asks_json": json.dumps(sorted_asks),
        }
        await asyncio.to_thread(self._write_row, data)

    def _write_row(self, data):
        conn = cursor = None
        try:
            conn = mysql.connector.connect(**self.db_config)
            cursor = conn.cursor()
            cursor.execute(f"""
                CREATE TABLE IF NOT EXISTS `{self.table_name}` (
                    id BIGINT AUTO_INCREMENT PRIMARY KEY,
                    timestamp DATETIME(6) NOT NULL,
                    last_update_id BIGINT NOT NULL,
                    spread DECIMAL(20,10) NULL,
                    best_bid DECIMAL(20,10) NULL,
                    best_ask DECIMAL(20,10) NULL,
                    bids_json LONGTEXT NULL,
                    asks_json LONGTEXT NULL,
                    INDEX idx_timestamp (timestamp),
                    INDEX idx_update_id (last_update_id)
                ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
                COMMENT='Binance orderbook stream for {self.symbol}';
            """)
            conn.commit()
            sql = f"""
                INSERT INTO `{self.table_name}`
                (timestamp, last_update_id, spread, best_bid, best_ask, bids_json, asks_json)
                VALUES (%(timestamp)s, %(last_update_id)s, %(spread)s, %(best_bid)s, %(best_ask)s, %(bids_json)s, %(asks_json)s)
            """
            cursor.execute(sql, data)
            conn.commit()
            print(f"[{self.symbol.upper()}]  Записано в БД (UpdateID: {data['last_update_id']})")
        except Error as e:
            print(f"[{self.symbol.upper()}]  Ошибка БД: {e}")
        finally:
            if cursor is not None:
                cursor.close()
            if conn is not None:
                conn.close()

    async def _receive(self, ws):
        event = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
        if (not isinstance(event, dict) or event.get("e") != "depthUpdate"
                or event.get("s") != self.symbol.upper()):
            raise BookOutOfSync("Неожиданное сообщение WebSocket")
        return event

    async def _stream(self, ws):
        # Пока REST отвечает, websockets сохраняет следующие события в очереди.
        event = await self._receive(ws)
        for attempt in range(3):
            if attempt:
                await asyncio.sleep(attempt)
            snapshot = await self.fetch_snapshot()
            if int(snapshot["lastUpdateId"]) >= int(event["U"]):
                break
        else:
            raise BookOutOfSync("Снимок отстаёт от начала потока")
        self._install_snapshot(snapshot)

        loop = asyncio.get_running_loop()
        next_dump = loop.time() + self.dump_interval
        while True:
            if self.process_update(event) and loop.time() >= next_dump:
                next_dump = loop.time() + self.dump_interval
                await self.save_to_db()
            event = await self._receive(ws)

    async def start(self):
        delay = 1
        loop = asyncio.get_running_loop()
        while True:
            started = loop.time()
            try:
                async with websockets.connect(self.ws_url) as ws:
                    try:
                        await self._stream(ws)
                    finally:
                        self.reset()
            except (BookOutOfSync, WebSocketException, HTTPException, OSError,
                    KeyError, ValueError, TypeError) as exc:
                if loop.time() - started >= 60:
                    delay = 1
                print(f"[{self.symbol.upper()}] {exc}. Повтор через {delay} с.")
                await asyncio.sleep(delay)
                delay = min(30, delay * 2)


async def main():
    args = parse_args()
    try:
        symbol = extract_symbol_from_table_name(args.table_name)
        config = vars(args).copy()
        del config["table_name"]
        orderbook = BinanceOrderBook(args.table_name, symbol, db_config=config)
        await orderbook.start()
    except ValueError as e:
        print(f" Ошибка: {e}")
        sys.exit(1)


if __name__ == "__main__":
    load_dotenv()
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n Прервано пользователем")
    except Exception as e:
        print(f"\n Критическая ошибка: {e!r}")
        send_error_trace(e)
        sys.exit(1)
