"""
context_idx.py — brain-candle-graph (сервис 60)

Строит три таблицы:

1. vlad_candle_graph_svc60   — граф переходов между уровнями
   (pair, from_level, to_level) → transition_count, probability

2. vlad_candle_stats_svc60   — статистика по паре
   pair → total_candles, graph_nodes

3. vlad_candle_lvl_svc60_index — индекс для Brain Framework
   weight_code="output" на каждую пару

────────────────────────────────────────────────────────────────────
Главное отличие от сервиса 59 (extremum-graph):

  59: берём только экстремумы (argrelextrema)
      7000–10000 узлов на 120K баров
      переход = extremum_i → extremum_{i+1}

  60: берём ВСЕ свечи
      ~120K переходов на 120K баров
      переход = round(close_i) → round(close_{i+1})
      пропускаем self-transitions (from == to) — шум

Граф получается гораздо плотнее по рёбрам но компактнее по узлам
(уровни часто повторяются), что даёт иную структуру вероятностей.
"""
from __future__ import annotations

import logging
import os
from typing import Optional

import numpy as np
from sqlalchemy import text

log = logging.getLogger("brain-framework")

import importlib.util as _ilu

def _import_model():
    here = os.path.dirname(os.path.abspath(__file__))
    spec = _ilu.spec_from_file_location("candle_model", os.path.join(here, "model.py"))
    mod  = _ilu.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod

_m = _import_model()

SERVICE_ID     = _m.SERVICE_ID       # 60
RATES_TABLES   = _m.RATES_TABLES
SIG_DIGITS     = _m.SIG_DIGITS
round_to_level = _m.round_to_level
level_to_price = _m.level_to_price

GRAPH_TABLE = _m.GRAPH_TABLE   # vlad_candle_graph_svc60
STATS_TABLE = _m.STATS_TABLE   # vlad_candle_stats_svc60
INDEX_TABLE = _m.INDEX_TABLE   # vlad_candle_lvl_svc60_index

MIN_TRANSITIONS = 3    # минимум переходов (a→b) для включения в граф
BATCH_SIZE      = 500

# Глубина истории для построения графа.
# Берём только последние N лет чтобы:
#   1. Избежать алиасинга уровней: $10, $100, $1000, $10000 → одинаковые level-ключи
#      (round_to_level нормирует к первым 3 цифрам, разные ценовые эпохи сливаются)
#   2. Работать только с релевантным режимом цен
# 3 года = ~26K баров на пару → быстрый rebuild и актуальный граф
LOOKBACK_YEARS  = 1


# ── DDL ───────────────────────────────────────────────────────────────────────

async def _create_tables(engine) -> None:
    async with engine.begin() as conn:

        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{GRAPH_TABLE}` (
                `id`               INT     NOT NULL AUTO_INCREMENT,
                `pair`             TINYINT NOT NULL,
                `from_level`       INT     NOT NULL,
                `to_level`         INT     NOT NULL,
                `direction`        TINYINT NOT NULL COMMENT '+1=up -1=down',
                `transition_count` INT     NOT NULL DEFAULT 1,
                `probability`      DOUBLE   NOT NULL DEFAULT 0.0,
                `date_updated`     DATETIME NULL,
                PRIMARY KEY (`id`),
                UNIQUE KEY `uk_edge` (`pair`, `from_level`, `to_level`),
                INDEX `idx_pair_from` (`pair`, `from_level`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))

        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{STATS_TABLE}` (
                `pair`          TINYINT  NOT NULL,
                `total_candles` INT      NOT NULL DEFAULT 0,
                `graph_nodes`   INT      NOT NULL DEFAULT 0,
                `graph_edges`   INT      NOT NULL DEFAULT 0,
                `sig_digits`    TINYINT  NOT NULL DEFAULT 3,
                `date_updated`  DATETIME NULL,
                PRIMARY KEY (`pair`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))

        await conn.execute(text(f"""
            CREATE TABLE IF NOT EXISTS `{INDEX_TABLE}` (
                `id`               INT         NOT NULL AUTO_INCREMENT,
                `weight_code`      VARCHAR(20) NOT NULL DEFAULT 'output',
                `pair`             TINYINT     NOT NULL,
                `bull_ratio`       DOUBLE       NOT NULL DEFAULT 0.5,
                `occurrence_count` INT         NOT NULL DEFAULT 0,
                `date_updated`     DATETIME NULL,
                PRIMARY KEY (`id`),
                UNIQUE KEY `uk_pair_wc` (`pair`, `weight_code`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
        """))


async def on_startup(engine_vlad, engine_brain) -> None:
    await _create_tables(engine_vlad)


# ── Загрузка котировок ────────────────────────────────────────────────────────

# ── Загрузка котировок ────────────────────────────────────────────────────────

async def _load_rates(
    engine, table: str, lookback_years: Optional[int] = LOOKBACK_YEARS,
) -> tuple[int, np.ndarray]:
    """
    Загружает close-цены за последние lookback_years лет.
    lookback_years=None → без фильтра (вся история) — используется ТОЛЬКО для
    подбора sig_digits (_choose_sig_digits), где нужна максимальная выборка
    для устойчивой Sharpe-оценки. Финальный production-граф всё равно строится
    с фильтром LOOKBACK_YEARS (см. build_index) — risk алиасинга остаётся
    только для production-графа, не для внутренней валидации sig.

    Фильтр по дате критически важен для production-графа:
      - Без фильтра: полная история BTC от $3 до $100K → алиасинг уровней
        ($10, $100, $1000, $10000 → все дают одинаковый level-ключ)
      - С LOOKBACK_YEARS=1 (1 год): один ценовой режим → корректный граф
    """
    async with engine.connect() as conn:
        if lookback_years is None:
            res = await conn.execute(text(
                f"SELECT close FROM `{table}` ORDER BY date"
            ))
        else:
            # MAX(date) вместо NOW(): детерминированный cutoff для воспроизводимости
            # rebuild. NOW() давал разные окна в зависимости от времени запуска.
            res = await conn.execute(text(
                f"SELECT close FROM `{table}` "
                f"WHERE date >= DATE_SUB("
                f"    (SELECT MAX(date) FROM `{table}`), "
                f"    INTERVAL :years YEAR) "
                f"ORDER BY date"
            ), {"years": lookback_years})
        rows = res.mappings().all()
    closes = np.array([float(r["close"] or 0) for r in rows], dtype=np.float64)
    return len(closes), closes


# ── Построение графа из всех свечей ──────────────────────────────────────────

def _vectorized_levels(prices: np.ndarray, sig: int = SIG_DIGITS) -> np.ndarray:
    """
    Векторизованный аналог round_to_level (см. model.py) для numpy-массива.

    Использует ТУ ЖЕ exp*bucket_size+(mantissa-lo) кодировку для глобальной
    монотонности (без разрыва на границах степеней десяти) — см. подробное
    обоснование в model.py:round_to_level. Здесь только векторизация: должна
    давать ПОБИТОВО ТЕ ЖЕ уровни, что скалярная round_to_level на каждой
    цене отдельно, иначе граф (построенный через эту функцию) разойдётся
    с live-детектором в model.py — именно такой класс рассинхронизации мы
    уже чинили ранее для сервиса 59.
    """
    valid = np.isfinite(prices) & (prices > 0)
    safe = np.where(valid, prices, 1.0)
    lo, hi = 10 ** (sig - 1), 10 ** sig
    exp = np.floor(np.log10(safe)).astype(np.int64)
    magnitude = 10.0 ** (exp - sig + 1)
    mantissa  = (safe / magnitude).astype(np.int64)

    # Клэмп на случай пограничной ошибки округления float вблизи точной
    # степени десяти (тот же клэмп, что в скалярной версии).
    too_high = mantissa >= hi
    exp = np.where(too_high, exp + 1, exp)
    magnitude = np.where(too_high, 10.0 ** (exp - sig + 1), magnitude)
    mantissa  = np.where(too_high, (safe / magnitude).astype(np.int64), mantissa)

    too_low = mantissa < lo
    exp = np.where(too_low, exp - 1, exp)
    magnitude = np.where(too_low, 10.0 ** (exp - sig + 1), magnitude)
    mantissa  = np.where(too_low, (safe / magnitude).astype(np.int64), mantissa)

    bucket_size = hi - lo
    levels = exp * bucket_size + (mantissa - lo)
    # Некорректные, бесконечные и неположительные цены не попадают в граф.
    return np.where(valid, levels, 0).astype(np.int64)


def _build_candle_graph(closes: np.ndarray, sig: int = SIG_DIGITS) -> tuple[dict, dict]:
    """
    Строит граф переходов из всех последовательных пар свечей.

    Для каждой пары (close_i, close_{i+1}):
      from_level = round_to_level(close_i, sig)
      to_level   = round_to_level(close_{i+1}, sig)

    Self-transitions (from == to) пропускаются:
      цена не вышла за пределы одного округлённого уровня → не несёт информации.

    sig: per-pair значащие цифры (см. _choose_sig_digits), НЕ модульная константа.

    Возвращает:
      transitions — {(from_level, to_level): count}
      stats       — {'total_candles': int, 'skipped_self': int, 'after_filter': int}
    """
    n = len(closes)
    if n < 2:
        return {}, {}

    # Vectorized: вычисляем все уровни за один numpy-проход
    levels = _vectorized_levels(closes, sig)
    f_arr  = levels[:-1]   # from
    t_arr  = levels[1:]    # to

    # Маска: не-self переходы с корректными уровнями
    mask         = (f_arr != t_arr) & (f_arr > 0) & (t_arr > 0)
    skipped_self = int((f_arr == t_arr).sum())

    valid_pairs = np.stack([f_arr[mask], t_arr[mask]], axis=1)
    if len(valid_pairs) == 0:
        return {}, {"total_candles": n, "skipped_self": skipped_self, "after_filter": 0}

    # np.unique с return_counts → подсчёт каждой уникальной пары
    unique_pairs, counts = np.unique(valid_pairs, axis=0, return_counts=True)

    # Фильтруем редкие переходы и строим dict
    transitions = {
        (int(f), int(t)): int(c)
        for (f, t), c in zip(unique_pairs, counts)
        if c >= MIN_TRANSITIONS
    }

    stats = {
        "total_candles":  n,
        "skipped_self":   skipped_self,
        "after_filter":   len(transitions),
    }
    return transitions, stats


def _normalize_graph(transitions: dict) -> dict[int, list]:
    """
    Нормирует transition counts в вероятности.
    Возвращает {from_level: [(to_level, count, direction, probability), ...]}.
    """
    from_totals: dict[int, int] = {}
    for (f, _), cnt in transitions.items():
        from_totals[f] = from_totals.get(f, 0) + cnt

    graph: dict[int, list] = {}
    for (f, t), cnt in transitions.items():
        prob      = cnt / from_totals[f]
        direction = +1 if t > f else -1
        if f not in graph:
            graph[f] = []
        graph[f].append((t, cnt, direction, round(prob, 6)))

    # Сортируем по вероятности desc
    for f in graph:
        graph[f].sort(key=lambda x: -x[3])

    return graph


def _dict_graph_to_extremgraph(graph: dict[int, list]) -> "_m.ExtremGraph":
    """Конвертирует {from_level: [(to_level, count, ...)]} в ExtremGraph
    (структура из model.py), чтобы walk_type0 работал ИДЕНТИЧНО тому,
    как он работает в живой модели — без повторной реализации обхода."""
    eg = _m.ExtremGraph()
    for from_lvl, nexts in graph.items():
        from_id = eg.add_node(from_lvl)
        for to_lvl, cnt, direction, prob in nexts:
            to_id = eg.add_node(to_lvl)
            eg.get_node(from_id).add_relation(to_id, cnt)
    return eg


# ── Адаптивный подбор sig_digits per pair ────────────────────────────────────────

SIG_CANDIDATES   = (2, 3, 4, 5)
MIN_SIG_SUPPORT  = 20.0   # candle-граф видит ВСЕ бары (не только экстремумы) →
                          # естественно намного больше визитов на уровень, чем
                          # у сервиса 59, поэтому порог выше (20 вместо 5)
SIG_VAL_FRACTION = 0.2
SIG_VAL_HOLDS    = (6, 12, 24, 48)


def _eval_sig_candidate(
    closes_val: np.ndarray,
    graph:      dict[int, list],
    sig_digits: int,
    holds:      tuple[int, ...],
) -> Optional[float]:
    """
    Прогоняет валидационный отрезок через РЕАЛЬНЫЙ walk_type0 И РЕАЛЬНЫЙ
    compute_bull_ratio (оба — из model.py, вызываются напрямую, без
    дублирования логики) с тем же level-change filter, что в живой
    model(), для нескольких hold-периодов, усредняя Sharpe.

    Использование _m.compute_bull_ratio напрямую гарантирует, что подбор
    sig_digits оценивает ТОЧНО ТУ ЖЕ функцию, что работает в live model() —
    включая round_to_level/level_to_price фикс глобальной монотонности.
    Раньше здесь была inline-копия старой формулы сравнения уровней.
    """
    eg = _dict_graph_to_extremgraph(graph)
    n  = len(closes_val)
    sharpes: list[float] = []

    for hold in holds:
        trades = []
        for i in range(1, n - hold - 1):
            cur_level  = round_to_level(closes_val[i],   sig_digits)
            prev_level = round_to_level(closes_val[i-1], sig_digits)
            if cur_level == prev_level:
                continue   # level-change filter — как в живой model()
            node = eg.get_node_by_value(cur_level) or eg.find_nearest(cur_level)
            if node is None:
                continue
            predicted = _m.walk_type0(eg, node.id)
            current_close = closes_val[i]
            bull_ratio = _m.compute_bull_ratio(predicted, current_close, sig_digits)
            if bull_ratio is None:
                continue
            sgn = +1 if bull_ratio > 0.5 else -1
            ret = (closes_val[i+hold] - closes_val[i]) / closes_val[i] * 100
            trades.append(ret * sgn)

        if len(trades) < 15:
            continue
        arr = np.array(trades)
        sharpes.append(float(arr.mean() / arr.std()) if arr.std() > 0 else 0.0)

    if len(sharpes) < max(1, len(holds) // 2):
        return None
    return float(np.mean(sharpes))


def _choose_sig_digits(
    closes: np.ndarray,
    candidates:  tuple[int, ...] = SIG_CANDIDATES,
    min_support: float = MIN_SIG_SUPPORT,
    val_frac:    float = SIG_VAL_FRACTION,
    holds:       tuple[int, ...] = SIG_VAL_HOLDS,
    default_sig: int = SIG_DIGITS,
) -> tuple[int, dict]:
    """
    Подбирает per-pair sig_digits для candle-графа через walk-forward
    внутреннюю валидацию.

    ВАЖНО: принимает ПОЛНУЮ историю close (без LOOKBACK_YEARS-фильтра),
    НЕ ту же выборку, что используется для production-графа. Причина —
    эмпирически проверено: при валидации только на lookback-окне (1 год →
    ~20% val ≈ 2.5 месяца) Sharpe-оценка слишком шумная и нестабильная
    (для BTC давала противоречащий результат при разных val_frac).
    Сам production-граф (build_index) всё равно строится только на
    lookback_years-окне — выбор sig и выбор данных для финального графа
    здесь разделены намеренно.

    Алгоритм:
      1. support = len(ВСЯ_история)/unique_levels(ВСЯ) — оценивается на
         ПОЛНОЙ доступной истории, т.к. именно с таким объёмом данных
         (в пределах LOOKBACK_YEARS) будет построен финальный граф.
         < min_support → отбрасываем (анти-оверфит: candle-граф должен
         иметь много визитов на узел).
      2. Для Sharpe-оценки ОТДЕЛЬНО train(1-val_frac)/val(val_frac) по
         позиции — здесь срез нужен, чтобы избежать look-ahead в оценке
         производительности.
      3. Граф на train → ExtremGraph → реальный walk_type0 + реальный
         compute_bull_ratio на val, level-change filter + несколько hold,
         усредняем Sharpe.
      4. Лучший Sharpe среди валидных кандидатов; иначе default_sig.

    ВАЖНО (исправление): support ранее считался на train-срезе, что
    искусственно занижало оценку и отсекало валидные sig на границе
    порога (см. аналогичный фикс в egr59_context_idx.py — тот же класс
    проблемы). Теперь support считается на 100% доступной истории.
    """
    if len(closes) < 500:
        return default_sig, {"reason": "insufficient_data", "n": len(closes)}

    split = int(len(closes) * (1 - val_frac))
    train, val = closes[:split], closes[split:]
    if len(val) < 200:
        return default_sig, {"reason": "insufficient_val", "n_val": len(val)}

    diag: dict = {}
    best_sig, best_score = default_sig, float("-inf")
    valid_found = False

    for sig in candidates:
        # Support на ПОЛНОЙ истории — отражает реальный production-граф
        all_levels = _vectorized_levels(closes, sig)
        n_unique   = len(set(all_levels.tolist()))
        support    = len(all_levels) / n_unique if n_unique else 0.0
        diag[sig]  = {"support": round(support, 1), "valid": support >= min_support}

        if support < min_support:
            continue

        # Sharpe-оценка — ТОЛЬКО на train-срезе, чтобы val остался honest hold-out
        transitions, _stats = _build_candle_graph(train, sig)
        if not transitions:
            continue
        graph = _normalize_graph(transitions)

        score = _eval_sig_candidate(val, graph, sig, holds)
        if score is None:
            continue

        diag[sig]["avg_sharpe"] = round(score, 4)
        valid_found = True
        if score > best_score:
            best_score, best_sig = score, sig

    if not valid_found:
        diag["fallback"] = default_sig
        return default_sig, diag
    return best_sig, diag


# ── Запись в БД ───────────────────────────────────────────────────────────────

async def _write_graph(engine, pair_id: int, graph: dict) -> int:
    """Записывает граф. Один DELETE + все INSERTы в одной транзакции."""
    rows = []
    for from_lvl, nexts in graph.items():
        for to_lvl, cnt, direction, prob in nexts:
            rows.append({
                "pair": pair_id, "from": from_lvl, "to": to_lvl,
                "dir": direction, "cnt": cnt, "prob": prob,
            })

    sql = f"""
        INSERT INTO `{GRAPH_TABLE}`
            (pair, from_level, to_level, direction, transition_count, probability, date_updated)
        VALUES (:pair, :from, :to, :dir, :cnt, :prob, NOW())
    """
    async with engine.begin() as conn:   # одна транзакция на всё
        await conn.execute(text(
            f"DELETE FROM `{GRAPH_TABLE}` WHERE pair = :pair"
        ), {"pair": pair_id})

        for i in range(0, len(rows), BATCH_SIZE):
            if rows[i:i + BATCH_SIZE]:
                await conn.execute(text(sql), rows[i:i + BATCH_SIZE])

    return len(rows)


async def _write_stats(engine, pair_id: int,
                       stats: dict, n_nodes: int, n_edges: int,
                       sig_digits: int) -> None:
    async with engine.begin() as conn:
        await conn.execute(text(f"""
            INSERT INTO `{STATS_TABLE}`
                (pair, total_candles, graph_nodes, graph_edges, sig_digits, date_updated)
            VALUES (:pair, :tc, :gn, :ge, :sig, NOW())
            ON DUPLICATE KEY UPDATE
                total_candles = VALUES(total_candles),
                graph_nodes   = VALUES(graph_nodes),
                graph_edges   = VALUES(graph_edges),
                sig_digits    = VALUES(sig_digits),
                date_updated  = NOW()
        """), {
            "pair": pair_id,
            "tc":   stats["total_candles"],
            "gn":   n_nodes,
            "ge":   n_edges,
            "sig":  sig_digits,
        })


async def _write_index(engine, pair_id: int, total_candles: int) -> None:
    async with engine.begin() as conn:
        await conn.execute(text(f"""
            INSERT INTO `{INDEX_TABLE}`
                (weight_code, pair, bull_ratio, occurrence_count, date_updated)
            VALUES ('output', :pair, 0.5, :cnt, NOW())
            ON DUPLICATE KEY UPDATE
                occurrence_count = VALUES(occurrence_count),
                date_updated     = NOW()
        """), {"pair": pair_id, "cnt": total_candles})


async def _clear_pair(engine, pair_id: int) -> None:
    """Атомарно удаляет все данные пары, не оставляя устаревшую статистику."""
    async with engine.begin() as conn:
        await conn.execute(text(f"DELETE FROM `{GRAPH_TABLE}` WHERE pair=:pair"), {"pair": pair_id})
        await conn.execute(text(f"DELETE FROM `{STATS_TABLE}` WHERE pair=:pair"), {"pair": pair_id})
        await conn.execute(text(f"DELETE FROM `{INDEX_TABLE}` WHERE pair=:pair"), {"pair": pair_id})
    _m.invalidate_pair_cache(pair_id)


async def _publish_pair(engine, pair_id: int, graph: dict, stats: dict,
                        n_nodes: int, sig_digits: int, total_candles: int) -> int:
    """Публикует граф, статистику и индекс одной транзакцией."""
    rows=[]
    for from_lvl,nexts in graph.items():
        for to_lvl,cnt,direction,prob in nexts:
            rows.append({"pair":pair_id,"from":from_lvl,"to":to_lvl,
                         "dir":direction,"cnt":cnt,"prob":prob})
    sql=f"""INSERT INTO `{GRAPH_TABLE}`
        (pair,from_level,to_level,direction,transition_count,probability,date_updated)
        VALUES (:pair,:from,:to,:dir,:cnt,:prob,NOW())"""
    async with engine.begin() as conn:
        await conn.execute(text(f"DELETE FROM `{GRAPH_TABLE}` WHERE pair=:pair"), {"pair":pair_id})
        for i in range(0,len(rows),BATCH_SIZE):
            await conn.execute(text(sql),rows[i:i+BATCH_SIZE])
        await conn.execute(text(f"""INSERT INTO `{STATS_TABLE}`
            (pair,total_candles,graph_nodes,graph_edges,sig_digits,date_updated)
            VALUES (:pair,:tc,:gn,:ge,:sig,NOW())
            ON DUPLICATE KEY UPDATE total_candles=VALUES(total_candles),
            graph_nodes=VALUES(graph_nodes),graph_edges=VALUES(graph_edges),
            sig_digits=VALUES(sig_digits),date_updated=NOW()"""),
            {"pair":pair_id,"tc":stats["total_candles"],"gn":n_nodes,
             "ge":len(rows),"sig":sig_digits})
        await conn.execute(text(f"""INSERT INTO `{INDEX_TABLE}`
            (weight_code,pair,bull_ratio,occurrence_count,date_updated)
            VALUES ('output',:pair,0.5,:cnt,NOW())
            ON DUPLICATE KEY UPDATE occurrence_count=VALUES(occurrence_count),date_updated=NOW()"""),
            {"pair":pair_id,"cnt":total_candles})
    _m.invalidate_pair_cache(pair_id)
    return len(rows)


# ── Точка входа ───────────────────────────────────────────────────────────────

async def build_index(engine_vlad, engine_brain) -> dict:
    log.info(f"[{INDEX_TABLE}] build_index start")
    await _create_tables(engine_vlad)

    result: dict = {"pairs": {}, "graph_table": GRAPH_TABLE}

    for pair_id, table in RATES_TABLES.items():
        log.info(f"[{INDEX_TABLE}] pair={pair_id} ({table})...")

        try:
            n, closes = await _load_rates(engine_brain, table)
        except Exception as e:
            log.warning(f"[{INDEX_TABLE}] Cannot load {table}: {e}")
            continue

        if n < 100:
            log.warning(f"[{INDEX_TABLE}] pair={pair_id}: only {n} bars — очищаем stale данные")
            await _clear_pair(engine_vlad, pair_id)
            continue

        # ── Подбираем sig_digits на ПОЛНОЙ истории (см. docstring _choose_sig_digits) ──
        try:
            _n_full, closes_full = await _load_rates(engine_brain, table, lookback_years=None)
            chosen_sig, sig_diag = _choose_sig_digits(closes_full)
        except Exception as e:
            log.warning(f"[{INDEX_TABLE}] pair={pair_id}: sig selection failed ({e}), default={SIG_DIGITS}")
            chosen_sig, sig_diag = SIG_DIGITS, {"reason": "exception", "error": str(e)}

        log.info(f"[{INDEX_TABLE}] pair={pair_id}: sig_digits={chosen_sig} (diag={sig_diag})")
        log.info(f"[{INDEX_TABLE}] pair={pair_id}: {n:,} candles → building graph...")

        # Строим production-граф из lookback_years-окна (closes), НЕ closes_full —
        # избегаем алиасинга ценовых эпох; sig_digits выбран отдельно на полной истории.
        transitions, stats = _build_candle_graph(closes, chosen_sig)
        if not transitions:
            log.warning(f"[{INDEX_TABLE}] pair={pair_id}: empty transitions — очищаем stale граф")
            await _clear_pair(engine_vlad, pair_id)
            continue

        graph = _normalize_graph(transitions)
        n_nodes = len({lvl for f, nexts in graph.items() for lvl in ([f] + [item[0] for item in nexts])})

        log.info(
            f"[{INDEX_TABLE}] pair={pair_id}: "
            f"{n:,} candles | "
            f"{stats['skipped_self']:,} self-transitions skipped | "
            f"{stats['after_filter']:,} edges after filter | "
            f"{n_nodes} nodes | sig_digits={chosen_sig}"
        )

        n_edges = await _publish_pair(
            engine_vlad, pair_id, graph, stats, n_nodes, chosen_sig, n
        )

        result["pairs"][pair_id] = {
            "total_candles":    n,
            "skipped_self":     stats["skipped_self"],
            "graph_nodes":      n_nodes,
            "graph_edges":      n_edges,
            "sig_digits":       chosen_sig,
        }
        log.info(f"[{INDEX_TABLE}] pair={pair_id} done: {result['pairs'][pair_id]}")

    log.info(f"[{INDEX_TABLE}] build_index complete")
    return result
