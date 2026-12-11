"""Bounded recovery through the existing guarded parser 168 maintenance entry point."""
import fcntl
import json
import os
import socket
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from dotenv import load_dotenv
from shared.model100_h1_features import canonical, clock, _atomic
from shared.model100_context_versions import resolve_generations, compatible_schema
from shared.model100_rich_runtime import DATASET, RUNTIME, read_input


def main():
    if os.geteuid() != 0 or socket.gethostname() != 'techno-kur-brain01.local':
        raise RuntimeError('B1_ROOT_MAINTENANCE_ONLY')
    lock = open('/run/lock/brain-model101-context-recovery.lock', 'a')
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    load_dotenv('/brain/Brain-Services/.env')
    import mysql.connector
    db = mysql.connector.connect(host=os.environ['SUPER_HOST'], port=int(os.getenv('SUPER_PORT', '3306')),
        user=os.environ['SUPER_USER'], password=os.environ['SUPER_PASSWORD'], database='brain', autocommit=True)
    proof = Path('/home/brain-recovery/service-init-20261201/native-price-recovery')
    proof.mkdir(mode=0o700, parents=True, exist_ok=True)
    verified = set()

    def pending(mode):
        cur = db.cursor(dictionary=True)
        try:
            cur.execute("SELECT dataset_version,schema_json,status_json FROM vlad_model100_h1_feature_sets WHERE mode=%s AND dataset_version LIKE 'model100-h1-v2full-%%'", (mode,))
            chain = resolve_generations(cur.fetchall(), DATASET)
            state = chain[0]['state']
            versions = [r['dataset_version'] for r in chain]
            marks = ','.join(['%s'] * len(versions))
            cur.execute(f"SELECT DISTINCT DATE_ADD(n.date,INTERVAL 1 HOUR) AS date FROM brain_rates_eur_usd n WHERE n.date>=%s AND n.date<%s AND NOT EXISTS (SELECT 1 FROM vlad_model100_h1_features f WHERE f.mode=%s AND f.dataset_version IN ({marks}) AND f.cutoff_utc=DATE_ADD(n.date,INTERVAL 1 HOUR)) ORDER BY n.date", ((clock(state['recovery_start_utc'])-timedelta(hours=1)).replace(tzinfo=None), clock(state['bootstrap_end_utc']).replace(tzinfo=None), mode, *versions))
            dates = [clock(r['date']) for r in cur.fetchall()]
            return chain, dates
        finally:
            cur.close()

    try:
        for wave in range(129):
            remaining = 0
            for mode in ('RESEARCH', 'STRICT_ASOF'):
                chain, dates = pending(mode)
                remaining += len(dates)
                if not dates:
                    continue
                due = [t for t in dates[:256] if t <= dates[0] + timedelta(days=7)]
                # Reuse the already verified full historical source capture when
                # the original manifest certifies this exact coverage interval.
                manifest = json.loads((RUNTIME / (mode + '-verified-manifest.json')).read_text())
                original = json.loads((RUNTIME / (mode + '-capture.json')).read_text())
                first = min(clock(s['first_cutoff']) for s in manifest['shards'])
                last = max(clock(s['last_cutoff']) for s in manifest['shards'])
                if first <= due[0] and due[-1] <= last:
                    # The historic manifests precede transport-only generations.
                    # Compare their registered concrete schema without retagging rows.
                    cur = db.cursor(dictionary=True)
                    cur.execute('SELECT schema_json FROM vlad_model100_h1_feature_sets WHERE mode=%s AND schema_hash=%s LIMIT 1', (mode, manifest['schema_hash']))
                    row = cur.fetchone(); cur.close()
                    from shared.model100_native_prices import native_schema
                    if not row or not compatible_schema(native_schema(json.loads(row['schema_json']) if isinstance(row['schema_json'], str) else row['schema_json']), chain[0]['schema']):
                        raise RuntimeError('PINNED_CAPTURE_FEATURE_CONTRACT_CHANGED')
                    if mode not in verified:
                        read_input(original['base']); read_input(original['extra'])
                        verified.add(mode)
                    dest = RUNTIME / (mode + '-native-history-latest-capture.json')
                    backup = proof / (mode + '-capture-metadata-before.json')
                    if dest.exists() and not backup.exists():
                        _atomic(backup, dest.read_bytes())
                    _atomic(dest, canonical({**original, 'start': first.isoformat(), 'end': last.isoformat(), 'coverage_proof': str(RUNTIME / (mode + '-verified-manifest.json'))}).encode())
            _atomic(proof / 'status.json', canonical(dict(state='running' if remaining else 'complete', wave=wave, remaining=remaining, updated_at=time.time())).encode())
            print(canonical(dict(wave=wave, remaining=remaining)), flush=True)
            if not remaining:
                return
            if wave == 128:
                raise RuntimeError('BOUNDED_RECOVERY_WAVE_LIMIT')
            result = subprocess.run(['php', str(ROOT / 'migrations/model100_h1_rich.php'), 'history'], capture_output=True, text=True, timeout=1800)
            _atomic(proof / ('wave-%03d.json' % wave), canonical(dict(exit=result.returncode, stdout=result.stdout[-3000:], stderr=result.stderr[-1000:])).encode())
            if result.returncode or '"native_runner":true' not in result.stdout:
                raise RuntimeError('NATIVE_PARSER_RECOVERY_FAILED: see wave receipt')
            after = sum(len(pending(mode)[1]) for mode in ('RESEARCH', 'STRICT_ASOF'))
            if after >= remaining:
                raise RuntimeError('NATIVE_RECOVERY_NO_PROGRESS')
    except Exception as exc:
        _atomic(proof / 'status.json', canonical(dict(state='error', error=str(exc)[:300], updated_at=time.time())).encode())
        raise
    finally:
        db.close()
        fcntl.flock(lock, fcntl.LOCK_UN)
        lock.close()


if __name__ == '__main__':
    main()
