"""Cross-process HTTP start pacing; the lock contains no credentials."""
import math
import errno
import os
import tempfile
import time


def wait_http_slot(provider, interval):
    # Reserve request starts across independent writers, including retries.
    path = os.path.join(tempfile.gettempdir(), 'brain-' + provider + '-http-rate.lock')
    fd = os.open(path, os.O_CREAT | os.O_RDWR | getattr(os, 'O_NOFOLLOW', 0), 0o600)
    with os.fdopen(fd, 'r+b') as state:
        if os.name == 'nt':
            import msvcrt
            while True:
                try:
                    msvcrt.locking(state.fileno(), msvcrt.LK_NBLCK, 1)
                    break
                except OSError as exc:
                    if exc.errno not in (errno.EACCES, errno.EDEADLK):
                        raise
                    time.sleep(0.1)
        else:
            import fcntl
            fcntl.flock(state, fcntl.LOCK_EX)
        try:
            raw = state.read(64).strip()
            previous = float(raw) if raw else 0.0
            now = time.monotonic()
            if not math.isfinite(previous) or previous < 0:
                raise RuntimeError(provider.upper() + '_RATE_STATE_INVALID')
            if 0 < previous <= now:
                time.sleep(max(0.0, interval - (now - previous)))
            state.seek(0)
            state.write(str(time.monotonic()).encode('ascii'))
            state.truncate()
            state.flush()
        finally:
            state.seek(0)
            if os.name == 'nt':
                msvcrt.locking(state.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(state, fcntl.LOCK_UN)

