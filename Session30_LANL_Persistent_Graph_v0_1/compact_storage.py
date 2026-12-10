"""Reversible compact physical encoding of the measured Schema C graph."""
import hashlib
import json
import shutil
import sqlite3
import sys
import zlib
from time import perf_counter, process_time

from mapping import HERE
from scale_up import checkpoint, digest
from storage import atomic

ROOT = HERE / 'experiments/EX04_Compact_Storage'
SCHEMA = """
CREATE TABLE dictionary(k INTEGER PRIMARY KEY, value TEXT NOT NULL UNIQUE);
CREATE TABLE event(k INTEGER PRIMARY KEY, source INTEGER, line INTEGER, time INTEGER,
 off INTEGER, hash BLOB, raw BLOB, UNIQUE(source,line));
CREATE TABLE edge(e INTEGER, r INTEGER, v INTEGER, PRIMARY KEY(e,r)) WITHOUT ROWID;
CREATE TABLE auxiliary(e INTEGER, r INTEGER, v INTEGER, PRIMARY KEY(e,r)) WITHOUT ROWID;
CREATE INDEX host_role ON edge(v,r,e);
CREATE INDEX auxiliary_role ON auxiliary(r,v,e);
CREATE INDEX event_time ON event(time,k);
"""


def pages(connection):
    try:
        rows = connection.execute(
            'SELECT name,sum(pgsize),sum(payload),sum(unused) FROM dbstat GROUP BY name')
        return [dict(name=name, bytes=size, payload=payload, unused=unused)
                for name, size, payload, unused in rows]
    except sqlite3.OperationalError as error:
        if 'no such table: dbstat' not in str(error):
            raise
        return {'available': False, 'reason': 'SQLite build lacks dbstat',
                'pages': connection.execute('PRAGMA page_count').fetchone()[0],
                'page_size': connection.execute('PRAGMA page_size').fetchone()[0]}


def run(label, source, repeat):
    out = ROOT / f'{label}-{repeat}.json'
    if out.exists():
        return
    target = ROOT / f'{label}-{repeat}.sqlite'
    if target.exists():
        raise FileExistsError('Retain incomplete worker database for review')
    if shutil.disk_usage(HERE).free < (20 + 2) * 2**30:
        raise RuntimeError('Insufficient disk reserve')
    base = sqlite3.connect(source.resolve().as_uri() + '?mode=ro&immutable=1', uri=True)
    stats = pages(base)
    host_ids = {}
    source_ids = {}
    start = perf_counter()
    cpu = process_time()
    db = sqlite3.connect(target)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.execute('PRAGMA cache_size=-16384')
    db.executescript(SCHEMA)

    def key(value):
        if value not in host_ids:
            host_ids[value] = len(host_ids) + 1
            db.execute('INSERT INTO dictionary VALUES (?,?)', (host_ids[value], value))
        return host_ids[value]

    for k, row in enumerate(base.execute('SELECT * FROM event ORDER BY source,line'), 1):
        eid, src, t, line, off, h, raw = row
        prefix, separator, literal_line = eid.rpartition(':line:')
        if not separator or literal_line != str(line):
            raise ValueError('ID cannot be factored exactly')
        sid = key(prefix)
        if source_ids.setdefault(src, sid) != sid:
            raise ValueError('Mixed revision within one source')
        db.execute('INSERT INTO event VALUES (?,?,?,?,?,?,?)',
                   (k, sid, line, t, off, bytes.fromhex(h), zlib.compress(raw, 1)))
        for table, field in (('edge', 'host'), ('auxiliary', 'value')):
            roles = base.execute(f'SELECT role,{field} FROM {table} WHERE event=?', (eid,))
            db.executemany(f'INSERT INTO {table} VALUES (?,?,?)',
                           ((k, key(role), key(value)) for role, value in roles))
        if k % 2000 == 0:
            db.commit()
    db.commit()
    elapsed, cpu_s = perf_counter() - start, process_time() - cpu
    wal = target.with_suffix('.sqlite-wal').stat().st_size
    db.close()
    begin = perf_counter()
    db = sqlite3.connect(target.resolve().as_uri() + '?mode=ro&immutable=1', uri=True)
    db.execute('SELECT count(*) FROM event').fetchone()
    reopen = perf_counter() - begin
    begin = perf_counter()
    from itertools import zip_longest
    old_sql = 'SELECT * FROM event ORDER BY source,line'
    new_sql = 'SELECT event.*,dictionary.value FROM event JOIN dictionary ON source=dictionary.k ORDER BY event.k'
    for expected, observed in zip_longest(base.execute(old_sql), db.execute(new_sql)):
        if expected is None or observed is None:
            raise ValueError('Event count mismatch')
        eid, src, t, line, off, h, raw = expected
        k, sid, n, time, offset, checksum, compressed, prefix = observed
        if (eid, t, line, off, h, raw) != (f'{prefix}:line:{n}', time, n, offset,
                                          checksum.hex(), zlib.decompress(compressed)):
            raise ValueError('Evidence mismatch')
        for table, field in (('edge', 'host'), ('auxiliary', 'value')):
            a = base.execute(f'SELECT role,{field} FROM {table} WHERE event=?', (eid,))
            b = db.execute(f'SELECT r.value,v.value FROM {table} JOIN dictionary r ON r.k={table}.r '
                           f'JOIN dictionary v ON v.k={table}.v WHERE e=?', (k,))
            if sorted(a) != sorted(b):
                raise ValueError('Relationship mismatch')
    if db.execute('PRAGMA integrity_check').fetchone() != ('ok',):
        raise ValueError('Integrity check failed')
    compact = pages(db)
    recovery = perf_counter() - begin
    sums = base.execute('SELECT count(*),sum(length(raw)),sum(length(id)),sum(length(digest)) FROM event').fetchone()
    compressed_bytes = db.execute('SELECT sum(length(raw)) FROM event').fetchone()[0]
    fragmentation = [base.execute('PRAGMA freelist_count').fetchone()[0],
                     db.execute('PRAGMA freelist_count').fetchone()[0]]
    base.close()
    db.close()
    sys.path.insert(0, str(HERE.parent / 'Session29_LANL_Graph_Schema_Benchmarks_v0_1'))
    from benchmark import peak_rss
    result = dict(events=sums[0], base_bytes=source.stat().st_size, compact_bytes=target.stat().st_size,
        base_pages=stats, compact_pages=compact, raw_bytes=sums[1], compressed_raw_bytes=compressed_bytes,
        original_id_bytes_in_events=sums[2], original_digest_bytes_in_events=sums[3],
        free_pages=fragmentation, build_s=elapsed, cpu_s=cpu_s, wal_bytes=wal,
        reopen_s=reopen, exact_validation_s=recovery, peak_bytes=peak_rss(),
        input_sha256=digest(source), database_sha256=digest(target))
    atomic(out, result)
    checkpoint(f'COMPACT_{label}_{repeat}_VERIFIED', [target, out])
    print(label, repeat, {k: v for k, v in result.items() if not k.endswith('pages')}, flush=True)


if __name__ == '__main__':
    ROOT.mkdir(parents=True, exist_ok=True)
    for label, path in (
        ('83k', HERE / 'experiments/EX01_SQLite/trial-0.sqlite'),
        ('222k', HERE / 'experiments/EX02_Scale/scale.sqlite'),
    ):
        for repeat in range(2):
            run(label, path, repeat)
