"""Extend the engineering prefix and measure the same SQLite graph schema."""
import hashlib
import json
import os
import shutil
import sys
from pathlib import Path
from time import perf_counter

import mapping
import storage

ROOT = mapping.HERE / 'experiments/EX02_Scale'
EXTRACT = ROOT / 'input'
END = 1500


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def checkpoint(name, files):
    path = mapping.HERE / 'CHECKPOINT.json'
    state = json.loads(path.read_bytes())
    for file in files:
        state['outputs'][str(file.relative_to(mapping.HERE))] = digest(file)
    if name not in state['run_ids']:
        state['run_ids'].append(name)
    state['stage'] = name
    state['safe_next'] = 'Resume scale_up.py and replay.py using sealed artifacts.'
    storage.atomic(path, state)


def records(source):
    manifest = json.loads((EXTRACT / f'{source}.manifest.json').read_bytes())
    path = EXTRACT / f'{source}.jsonl'
    if digest(path) != manifest['sha256']:
        raise ValueError('Extract checksum mismatch')
    previous_line, previous_time = 0, 0
    with path.open(encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            raw = row['raw'].encode()
            time, _, hosts, aux = mapping.parse(source, raw)
            if (not 95 <= time < END or time < previous_time or time != row['timestamp']
                    or row['line'] <= previous_line or hashlib.sha256(raw).hexdigest() != row['raw_sha256']):
                raise ValueError('Bad source record')
            previous_line, previous_time = row['line'], time
            eid = f"engineering:{source}:{manifest['sha256']}:line:{row['line']}"
            yield (eid, source, time, row['line'], row['decoded_offset'],
                   row['raw_sha256'], raw), hosts, aux


def main():
    if shutil.disk_usage(mapping.HERE).free < (20 + 4) * 2**30:
        raise RuntimeError('Insufficient disk reserve for estimated extraction and SQLite writes')
    sys.path.insert(0, str(mapping.PRIOR))
    import engineering_extract
    from benchmark import peak_rss

    EXTRACT.mkdir(parents=True, exist_ok=True)
    engineering_extract.HI = END
    engineering_extract.DEST = EXTRACT
    counts = {}
    for source, (path, size) in engineering_extract.FILES.items():
        counts[source] = engineering_extract.extract(source, path, size)['count']
        checkpoint(f'scale-prefix-{source}', [EXTRACT / f'{source}.{suffix}'
                   for suffix in ('jsonl', 'manifest.json')])
    out = ROOT / 'scale.json'
    if out.exists():
        return
    storage.INPUT = EXTRACT
    storage.records = records
    path = ROOT / 'scale.sqlite'
    start = perf_counter()
    cpu = __import__('time').process_time()
    db = storage.connect(path)
    commits = storage.ingest(db)
    elapsed = perf_counter() - start
    cpu = __import__('time').process_time() - cpu
    wal = path.with_suffix('.sqlite-wal').stat().st_size
    db.close()
    start = perf_counter()
    db = storage.connect(path)
    db.execute('SELECT count(*) FROM event').fetchone()
    reload = perf_counter() - start
    start = perf_counter()
    events, edges, auxiliary = storage.validate(db)
    if events != sum(counts.values()) or storage.ingest(db):
        raise ValueError('Count or idempotence mismatch')
    validation = perf_counter() - start
    hosts = db.execute('SELECT count(*) FROM host').fetchone()[0]
    db.close()
    storage.atomic(out, dict(interval=[95, END], counts=counts, events=events,
        edges=edges, auxiliary=auxiliary, hosts=hosts, commits=commits, ingest_s=elapsed,
        cpu_s=cpu, reload_s=reload, validation_and_replay_s=validation,
        db_bytes=path.stat().st_size, open_wal_bytes=wal, peak_process_bytes=peak_rss(),
        coverage='traversed prefix', storage_free_bytes=shutil.disk_usage(path.parent).free,
        resumed=events > commits * 2000, db_sha256=digest(path)))
    checkpoint('SQLITE_SCALE_VERIFIED', [out, path, Path(__file__)])
    print(out.read_text(), flush=True)


if __name__ == '__main__':
    main()
