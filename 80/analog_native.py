"""Model80 ordered FP64 accumulation. No parallel reduction or fast math.

Only immutable, naive Framework snapshots use this path. Foreign timestamps,
drivers, missing Numba and malformed features retain model.py's original loop.
Only immutable snapshot metadata is shared. Each prediction/batch owns its
outcomes and ordered accumulations; learned state is never cached here.
"""
import bisect
from collections import OrderedDict
from datetime import datetime, timedelta
import numpy as np
try:
    from numba import njit
except ImportError:
    njit = None

MAX_BYTES = 128 * 1024 * 1024
FRAME_CACHE_BYTES = 8 * 1024 * 1024
ARRAY_BYTES = MAX_BYTES - FRAME_CACHE_BYTES


def _frame_timestamp(unit, daily):
    # Exact naive civil-time frame, including historical offsets, gaps and folds.
    # Adding whole days/hours before replace() resets fold to zero in Python.
    day, hour = (unit, 0) if daily else divmod(unit, 24)
    return int(datetime.fromordinal(day).replace(hour=hour).timestamp())


class _FrameTimestampCache:
    """Batch-local civil-time metadata; dense blocks avoid per-row LRU lookups.

    Convert each missing civil unit with the original Python datetime operation.
    Sorting/deduplication here changes metadata access only, never FP64 sums.
    """
    block_size = 4096
    block_bytes = block_size * 9 + 256  # int64 + validity byte + metadata allowance

    def __init__(self):
        self.blocks = OrderedDict()

    @property
    def bytes(self):
        return len(self.blocks) * self.block_bytes

    def convert(self, units, daily):
        # aggregate() supplies sorted unique units. Keep the inverse mapping in
        # its caller so the native accumulator still sees the original rows.
        result = np.empty(len(units), dtype=np.int64)
        for block in np.unique(units // self.block_size):
            from request_runtime import check_deadline
            check_deadline()
            first = int(block) * self.block_size
            left, right = np.searchsorted(units, [first, first + self.block_size])
            offsets = units[left:right] - first
            key = (bool(daily), int(block))
            columns = self.blocks.get(key)
            if columns is None:
                while self.blocks and self.bytes + self.block_bytes > FRAME_CACHE_BYTES:
                    self.blocks.popitem(last=False)
                columns = (np.empty(self.block_size, dtype=np.int64),
                           np.zeros(self.block_size, dtype=np.bool_))
                self.blocks[key] = columns
            else:
                self.blocks.move_to_end(key)
            values, valid = columns
            missing = offsets[~valid[offsets]]
            values[missing] = np.fromiter(
                (_frame_timestamp(first + int(offset), daily) for offset in missing),
                dtype=np.int64, count=len(missing))
            valid[missing] = True
            result[left:right] = values[offsets]
        return result


def _ordered(timestamps, masks, quality, indices, t1, extrema, start, end,
             excluded_left, excluded_right, closed, stats):
    for j in range(start, end):
        if excluded_left <= j < excluded_right or timestamps[j] > closed:
            continue
        idx = indices[j]
        if idx < 0:
            continue
        value = t1[idx]
        hit = 1.0 if extrema[idx] else 0.0
        weight = quality[j]
        weighted_value = value * weight
        weighted_hit = hit * weight
        mask = masks[j]
        for var in range(8):
            if mask & (1 << var):
                stats[var, 0] += value
                stats[var, 1] += hit
                stats[var, 2] += 1
                stats[var, 3] += weighted_value
                stats[var, 4] += weighted_hit
                stats[var, 5] += weight
    return stats


_kernel = njit(cache=True, nogil=True, fastmath=False)(_ordered) if njit else None


def _columns(rows, dates, daily, eligibility):
    from request_runtime import check_deadline
    n = len(rows)
    if n != len(dates) or n * 33 > ARRAY_BYTES:
        return None
    try:
        timestamps = np.empty(n, dtype=np.int64)
        masks = np.empty(n, dtype=np.uint8)
        quality = np.empty(n, dtype=np.float64)
        for j, (row, dt) in enumerate(zip(rows, dates)):
            if j % 1024 == 0: check_deadline()
            if type(dt) is not datetime or dt.tzinfo is not None:
                return None
            timestamps[j] = dt.toordinal() if daily else dt.toordinal() * 24 + dt.hour
            masks[j] = eligibility(row)
            q = float(row.get('quality_score') or 1.0)
            quality[j] = min(max(q / .65, .25), 2.5)
    except (TypeError, ValueError, OverflowError):
        return None
    return timestamps, masks, quality


def prepare_snapshot(dataset_index, eligibility):
    """Immutable metadata for one explicitly identified Framework snapshot.

    No rates, target decisions, sums or learned weights are memoized here.
    Foreign/oversized groups retain the existing lazy reference fallback.
    """
    daily = bool(dataset_index.get('is_daily'))
    entries = OrderedDict()
    used = 0
    for key, rows in dataset_index['by_key'].items():
        dates = dataset_index['key_dates'].get(key, ())
        if used + len(rows) * 17 > 64 * 1024 * 1024:
            return None
        columns = _columns(rows, dates, daily, eligibility)
        if columns is None:
            continue
        for column in columns: column.flags.writeable = False
        entries[(id(rows), daily)] = columns
        used += sum(a.nbytes for a in columns)
    frame_lookup = None
    nonempty = [c[0] for c in entries.values() if len(c[0])]
    if nonempty:
        first = min(int(c.min()) for c in nonempty)
        last = max(int(c.max()) for c in nonempty) + 12
        if (last - first + 1) * 8 <= FRAME_CACHE_BYTES:
            from request_runtime import check_deadline
            def timestamps():
                for unit in range(first, last + 1):
                    if unit % 1024 == 0: check_deadline()
                    yield _frame_timestamp(unit, daily)
            try:
                values = np.fromiter(timestamps(), dtype=np.int64, count=last-first+1)
                values.flags.writeable = False
                frame_lookup = first, values
            except (ValueError, OverflowError):
                pass
    return dict(entries=entries, bytes=used, frame_lookup=frame_lookup,
                # Retain exact ownership: no recycled object-ID cache hits.
                owner=dataset_index['native_snapshot_token'],
                source=dataset_index.get('full_dataset'), dates=dataset_index['key_dates'])


def batch_cache(prepared):
    if prepared is None:
        return {}
    return dict(entries=OrderedDict(prepared['entries']), bytes=prepared['bytes'],
                frame_lookup=prepared['frame_lookup'])


def aggregate(rows, dates, target, current, shift, daily, rates, ext_name,
              start, stop, initial, cache, eligibility):
    from request_runtime import check_deadline
    # Aware datetime/DST arithmetic retains the reference path. Local naive
    # datetimes use Python's exact frame/closure operations below, not UTC math.
    if (_kernel is None or target.tzinfo is not None or not 0 <= int(shift) <= 12):
        return None
    rate_dates = rates.get('dates_ns') if rates else None
    values = rates.get('t1') if rates else None
    extrema = rates.get(ext_name) if rates else None
    if (not isinstance(rate_dates,np.ndarray) or rate_dates.dtype != np.int64
            or not isinstance(values,np.ndarray) or values.dtype != np.float64
            or not isinstance(extrema,np.ndarray) or extrema.dtype != np.bool_
            or len(rate_dates) != len(values) or len(extrema) != len(values)
            or not len(rate_dates)):
        return None
    rate_key=(id(rate_dates),id(values),id(extrema))
    if cache.get('rates_checked') != rate_key:
        if np.any(rate_dates[1:] < rate_dates[:-1]): return None
        cache['rates_checked']=rate_key
    end = bisect.bisect_left(dates,target)
    if stop is not None: end=min(end,stop)
    unit=86400 if daily else 3600
    delta=timedelta(seconds=unit)
    frame_target=(target.replace(hour=0,minute=0,second=0,microsecond=0) if daily
                  else target.replace(minute=0,second=0,microsecond=0))
    # Exact naive civil-time closure test, including local timezone transitions.
    end=min(end,bisect.bisect_left(dates,frame_target-delta*int(shift)))
    if end <= start:
        return {v:tuple(initial[v]) if initial is not None else (0.,0.,0,0.,0.,0.) for v in range(8)}
    key=(id(rows),daily)
    entries=cache.setdefault('entries',OrderedDict())
    columns=entries.get(key)
    if columns is None:
        # Bound additional memory before allocating, including temporary arrays.
        columns=_columns(rows,dates,daily,eligibility)
        if columns is None: return None
        size=sum(a.nbytes for a in columns)
        while entries and cache.get('bytes',0)+size>ARRAY_BYTES:
            removed_key,removed=entries.popitem(last=False)
            cache['bytes']-=sum(a.nbytes for a in removed)
            cache.get('filled',{}).pop(removed_key,None)
        entries[key]=columns;cache['bytes']=cache.get('bytes',0)+size
        cache['peak_bytes']=max(cache.get('peak_bytes',0),cache['bytes'])
    else:entries.move_to_end(key)
    excluded_left=excluded_right=-1
    if current is not None:
        excluded_left=bisect.bisect_left(dates,current)
        excluded_right=bisect.bisect_right(dates,current)
    stats=np.array([initial[v] if initial is not None else (0.,0.,0,0.,0.,0.) for v in range(8)],dtype=np.float64)
    closed=np.iinfo(np.int64).max
    # Cache only timestamp conversion; rates/results are never cached here.
    # At 1M rows, all 13 shifts + feature columns fit below the 128MiB cap.
    outcome_key=(id(rows),int(shift),daily)
    outcome=entries.get(outcome_key)
    filled=cache.setdefault('filled',{})
    if outcome is None:
        outcome=(np.empty(len(rows),dtype=np.int64),)
        size=outcome[0].nbytes
        while entries and cache.get('bytes',0)+size>ARRAY_BYTES:
            removed_key,removed=entries.popitem(last=False)
            cache['bytes']-=sum(a.nbytes for a in removed)
            filled.pop(removed_key,None)
        entries[outcome_key]=outcome;cache['bytes']=cache.get('bytes',0)+size
        cache['peak_bytes']=max(cache.get('peak_bytes',0),cache['bytes'])
    else:entries.move_to_end(outcome_key)
    outcome_dates=outcome[0]
    first=filled.get(outcome_key,0)
    if first < end:
        check_deadline()
        lookup=cache.get('frame_lookup')
        units=columns[0][first:end]+int(shift)
        if (lookup is not None and len(units) and units.min()>=lookup[0]
                and units.max()-lookup[0]<len(lookup[1])):
            outcome_dates[first:end]=lookup[1][units-lookup[0]]
        else:
            if not _fill_frames(columns, first, end, shift, daily, cache, outcome_dates):
                return None
        check_deadline()
    filled[outcome_key]=max(filled.get(outcome_key,0),end)
    # Each chunk extends the identical row/var FP64 stream.
    for left in range(start,end,4096):
        check_deadline()
        right=min(end,left+4096)
        timestamps=outcome_dates[left:right]
        indices=np.searchsorted(rate_dates,timestamps,side='left')
        valid=indices<len(rate_dates)
        valid[valid] &= rate_dates[indices[valid]] == timestamps[valid]
        indices[~valid]=-1
        _kernel(timestamps,columns[1][left:right],columns[2][left:right],indices,
                values,extrema,0,right-left,excluded_left-left,excluded_right-left,closed,stats)
    check_deadline()
    return {v:(float(st[0]),float(st[1]),int(st[2]),float(st[3]),float(st[4]),float(st[5])) for v,st in enumerate(stats)}


def _fill_frames(columns, first, end, shift, daily, cache, outcome_dates):
    # Only metadata is deduplicated/sorted; inverse restores row order.
    units, inverse=np.unique(columns[0][first:end]+int(shift),return_inverse=True)
    converter=cache.get('frame_timestamp')
    if converter is None:
        converter=cache['frame_timestamp']=_FrameTimestampCache()
    try:
        converted=converter.convert(units,daily)
    except (ValueError,OverflowError):
        return False
    outcome_dates[first:end]=converted[inverse]
    cache['peak_bytes']=max(cache.get('peak_bytes',0),cache['bytes']+converter.bytes)
    return True
