"""Versioned native Brain closed-price input; reuse V2 math, never blend feeds."""
from copy import deepcopy
from datetime import timedelta
from .model100_h1_features import clock, digest
from .model100_rich_context import V2FeatureBuilder

PRICE_CONTRACT = {
    'provider': 'BRAIN_EURUSD', 'source_table': 'brain.brain_rates_eur_usd',
    'bar_clock': 'UTC_BAR_OPEN_PLUS_1H_CLOSE',
    'research_availability': 'CLOSED_HISTORICAL_BAR_NOT_CERTIFIED_RECEIPT_VINTAGE',
    'strict_availability': 'REQUIRES_OBSERVED_COMPLETE_ROW_VERSION',
    'auxiliary': 'YAHOO_SEPARATE_NO_OHLC_SUBSTITUTION',
}

def native_schema(schema):
    out = deepcopy(schema)
    out['input_contracts']['primary_price'] = PRICE_CONTRACT.copy()
    out['semantics']['price'] = 'Brain native EURUSD closed OHLC; Yahoo auxiliary; no t1'
    return out


def capture_native_prices(db, start, end):
    """Existing table has no receipt clock: STRICT_ASOF must retain missing masks."""
    cur = db.cursor(dictionary=True)
    try:
        cur.execute('SELECT id,date,open,close,max,min FROM brain_rates_eur_usd '
                    'WHERE date>=%s AND date<%s ORDER BY date,id',
                    (clock(start).replace(tzinfo=None), clock(end).replace(tzinfo=None)))
        rows = []
        for r in cur.fetchall():
            r = {**r, 'date': r['date'].isoformat()}
            if rows and rows[-1]['date'] == r['date']:
                previous = rows[-1]
                if any(previous[k] != r[k] for k in ('open', 'close', 'max', 'min')):
                    raise ValueError('CONFLICTING_NATIVE_PRICE_HOUR')
                previous.setdefault('duplicate_native_candle_ids', [previous['id']]).append(r['id'])
            else:
                rows.append(r)
        return rows
    finally:
        cur.close()


def apply_native_prices(data, rows):
    out = {**data, 'prices': rows, 'price_contract': PRICE_CONTRACT.copy()}
    out['source_identity'] = {**data.get('source_identity', {}),
                              'price_table': PRICE_CONTRACT['source_table']}
    return out


class NativePriceFeatureBuilder(V2FeatureBuilder):
    """Opt-in V2 contract adapter. V1 and original Model100 code remain unchanged."""
    def __init__(self, data, config, schema):
        if data.get('price_contract') != PRICE_CONTRACT or schema['input_contracts'].get('primary_price') != PRICE_CONTRACT:
            raise ValueError('NATIVE_PRICE_CONTRACT_REQUIRED')
        legacy = deepcopy(schema)
        legacy['input_contracts'].pop('primary_price')
        legacy['semantics']['price'] = 'Yahoo closed OHLC, no t1'
        if native_schema(legacy) != schema:
            raise ValueError('UNSUPPORTED_NATIVE_PRICE_SCHEMA')
        super().__init__(data, config, legacy)
        self.schema = schema
        self.schema_hash = digest(schema)
        self.price_provider = PRICE_CONTRACT['provider']
        self.price_source_table = PRICE_CONTRACT['source_table']
        self.native_rows = {clock(r['date']):r for r in data['prices']}

    def _price(self, t, f, p):
        super()._price(t, f, p)
        if 'price' not in p:
            return
        proof = p['price']
        row = self.native_rows[clock(proof['bar_open'])]
        history = [self.native_rows[clock(r['bar_open'])] for r in self.prices
                   if clock(proof['bar_open'])-timedelta(hours=72) <= clock(r['bar_open']) <= clock(proof['bar_open']) and r['_at'] <= t]
        if 'duplicate_native_candle_ids' in row:
            proof['duplicate_native_candle_ids'] = row['duplicate_native_candle_ids']
        proof.update(provider=self.price_provider, source_table=self.price_source_table,
                     source=self.price_provider, native_candle_id=row['id'], rowset_sha256=digest(history),
                     assumption=PRICE_CONTRACT['research_availability'])
