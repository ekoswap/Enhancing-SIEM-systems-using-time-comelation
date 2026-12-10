"""SQLite Schema C storage pilot with transactionally committed source cursors."""
import hashlib
import itertools
import json
import os
import shutil
import sqlite3
import sys
from time import perf_counter, process_time

from mapping import FIELDS, HERE, INPUT, records

SCHEMA = """
CREATE TABLE IF NOT EXISTS event(id TEXT PRIMARY KEY, source TEXT NOT NULL, time INTEGER NOT NULL,
 line INTEGER NOT NULL, decoded_offset INTEGER NOT NULL, digest TEXT NOT NULL, raw BLOB NOT NULL,
 UNIQUE(source,line));
CREATE TABLE IF NOT EXISTS host(value TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS edge(event TEXT REFERENCES event(id), role TEXT, host TEXT REFERENCES host(value),
 PRIMARY KEY(event,role));
CREATE TABLE IF NOT EXISTS auxiliary(event TEXT REFERENCES event(id), role TEXT, value TEXT,
 PRIMARY KEY(event,role));
CREATE TABLE IF NOT EXISTS cursor(source TEXT PRIMARY KEY, rows INTEGER NOT NULL, input_hash TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS event_time ON event(time,id);
CREATE INDEX IF NOT EXISTS host_role ON edge(host,role,event);
CREATE INDEX IF NOT EXISTS aux_role ON auxiliary(role,value,event);
"""


def atomic(path, value):
    temp = path.with_suffix('.tmp')
    with temp.open('w', encoding='utf-8') as stream:
        json.dump(value, stream, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    with temp.open(encoding='utf-8') as stream:
        json.load(stream)
    temp.replace(path)


def ingest(db, limit=None):
    commits = 0
    for source in FIELDS:
        pin = json.loads((INPUT / f'{source}.manifest.json').read_bytes())['sha256']
        prior = db.execute('SELECT rows,input_hash FROM cursor WHERE source=?', (source,)).fetchone()
        count = prior[0] if prior else 0
        if prior and prior[1] != pin:
            raise ValueError('Input revision changed')
        stream = itertools.islice(records(source), count, None)
        while batch := list(itertools.islice(stream, 2000)):
            if shutil.disk_usage(HERE).free < 20 * 2**30 + 128 * 2**20:
                raise RuntimeError('Disk floor reached')
            with db:
                db.executemany('INSERT INTO event VALUES (?,?,?,?,?,?,?)', (e for e, _, _ in batch))
                db.executemany('INSERT OR IGNORE INTO host VALUES (?)',
                               ((value,) for _, roles, _ in batch for _, value in roles))
                db.executemany('INSERT INTO edge VALUES (?,?,?)',
                               ((e[0], k, v) for e, roles, _ in batch for k, v in roles))
                db.executemany('INSERT INTO auxiliary VALUES (?,?,?)',
                               ((e[0], k, v) for e, _, roles in batch for k, v in roles))
                count += len(batch)
                db.execute('INSERT INTO cursor VALUES (?,?,?) ON CONFLICT(source) DO UPDATE SET rows=excluded.rows',
                           (source, count, pin))
            commits += 1
            if commits == limit:
                return commits
    return commits


def connect(path):
    db = sqlite3.connect(path)
    db.execute('PRAGMA foreign_keys=ON')
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.execute('PRAGMA cache_size=-16384')
    db.executescript(SCHEMA)
    return db


def validate(db):
    totals = [0, 0, 0]
    for source in FIELDS:
        rows = db.execute('SELECT * FROM event WHERE source=? ORDER BY line', (source,))
        for expected, actual in itertools.zip_longest(records(source), rows):
            event, hosts, auxiliary = expected
            if event != actual:
                raise ValueError('Evidence mismatch')
            for table, roles in [('edge', hosts), ('auxiliary', auxiliary)]:
                value = 'host' if table == 'edge' else 'value'
                observed = db.execute(f'SELECT role,{value} FROM {table} WHERE event=?', (event[0],))
                if sorted(roles) != sorted(observed):
                    raise ValueError('Stored roles differ')
            totals[0] += 1
            totals[1] += len(hosts)
            totals[2] += len(auxiliary)
    if db.execute('PRAGMA integrity_check').fetchone() != ('ok',):
        raise ValueError('SQLite integrity check failed')
    return totals


def run(trial):
    root = HERE / 'experiments/EX01_SQLite'
    root.mkdir(parents=True, exist_ok=True)
    path = root / f'trial-{trial}.sqlite'
    out = root / f'trial-{trial}.json'
    if out.exists():
        return
    start, cpu = perf_counter(), process_time()
    db = connect(path)
    if trial == 1 and not db.execute('SELECT 1 FROM cursor').fetchone():
        ingest(db, limit=1)
        db.close()
        db = connect(path)
    commits = ingest(db)
    ingest_s = perf_counter() - start
    cpu_s = process_time() - cpu
    wal = path.with_suffix('.sqlite-wal').stat().st_size
    db.close()
    start = perf_counter()
    db = connect(path)
    db.execute('SELECT count(*) FROM event').fetchone()
    reload_s = perf_counter() - start
    start = perf_counter()
    totals = validate(db)
    validation_s = perf_counter() - start
    if ingest(db) != 0:
        raise ValueError('Idempotence failed')
    hosts = db.execute('SELECT count(*) FROM host').fetchone()[0]
    db.close()
    with path.open('rb') as stream:
        digest = hashlib.file_digest(stream, 'sha256').hexdigest()
    atomic(out, dict(trial=trial, sqlite=sqlite3.sqlite_version, commits_in_last_pass=commits,
                     ingest_seconds=ingest_s, ingest_cpu_seconds=cpu_s, reload_seconds=reload_s,
                     validation_seconds=validation_s, events=totals[0], hosts=hosts,
                     edges=totals[1], auxiliary=totals[2], db_bytes=path.stat().st_size,
                     final_open_wal_bytes=wal, db_sha256=digest, validation='PASS'))
    print(out.read_text(), flush=True)


if __name__ == '__main__':
    run(int(sys.argv[1]))
