"""Whole-store evidence layout ablation, preserving Schema C and event digests."""
import hashlib
import itertools
import json
import random
import shutil
import sqlite3
import sys
import time
import zlib
from functools import lru_cache
from pathlib import Path
from statistics import median

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
sys.path.insert(0,str(HERE))
from scale_up import digest
from storage import atomic

def baseline():
    source=ROOT.parent/'EX18_Integrated_Compact/reference-83k.sqlite'
    expected=json.loads(source.with_suffix('.json').read_bytes())['sha256']
    assert digest(source)==expected
    return source

def clone(src,dst):
    if dst.exists():
        raise FileExistsError(dst)
    a=sqlite3.connect(src.resolve().as_uri()+'?mode=ro',uri=True)
    b=sqlite3.connect(dst)
    a.backup(b)
    a.close()
    return b

def transform(db,size):
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.executescript('CREATE TABLE evidence_block(k INTEGER PRIMARY KEY,payload BLOB NOT NULL);'
                     'CREATE TABLE evidence_locator(e INTEGER PRIMARY KEY REFERENCES event(k), '
                     'b INTEGER NOT NULL REFERENCES evidence_block(k),off INTEGER NOT NULL,n INTEGER NOT NULL);')
    for source, in db.execute('SELECT k FROM source_map').fetchall():
        last=0
        while True:
            rows=db.execute('SELECT k,raw FROM event WHERE source=? AND k>? ORDER BY k LIMIT ?',
                            (source,last,size)).fetchall()
            if not rows:
                break
            payload=[(eid,zlib.decompress(raw)) for eid,raw in rows]
            with db:
                block=db.execute('INSERT INTO evidence_block(payload) VALUES (?)',
                                 (zlib.compress(b''.join(raw for _,raw in payload),1),)).lastrowid
                offset=0
                for eid,raw in payload:
                    db.execute('INSERT INTO evidence_locator VALUES (?,?,?,?)',(eid,block,offset,len(raw)))
                    db.execute("UPDATE event SET raw=x'' WHERE k=?",(eid,))
                    offset+=len(raw)
            last=rows[-1][0]

def getter(db,size):
    @lru_cache(maxsize=32)
    def decoded(block):
        return zlib.decompress(db.execute('SELECT payload FROM evidence_block WHERE k=?',(block,)).fetchone()[0])
    def get(k):
        if not size:
            return zlib.decompress(db.execute('SELECT raw FROM event WHERE k=?',(k,)).fetchone()[0])
        b,off,n=db.execute('SELECT b,off,n FROM evidence_locator WHERE e=?',(k,)).fetchone()
        return decoded(b)[off:off+n]
    return get

def main():
    source=baseline()
    expected=sqlite3.connect(source.resolve().as_uri()+'?mode=ro',uri=True)
    probe=random.Random(3018).sample(range(1,83776),512)
    results=[]
    for size in (0,64,256):
        assert shutil.disk_usage(ROOT).free>=20*2**30+256*2**20
        path=ROOT/f'whole-{size}.sqlite'
        db=clone(source,path)
        start=time.perf_counter()
        if size:
            transform(db,size)
        db.execute('VACUUM')
        conversion=time.perf_counter()-start
        assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
        fetch=getter(db,size)
        start=time.perf_counter()
        for row,copy in itertools.zip_longest(
            expected.execute('SELECT k,source,line,time,off,hash,raw FROM event ORDER BY k'),
            db.execute('SELECT k,source,line,time,off,hash FROM event ORDER BY k')):
            assert row[:6]==copy
            raw=fetch(row[0])
            assert raw==zlib.decompress(row[-1]) and hashlib.sha256(raw).digest()==row[-2]
        for table in ('dictionary','source_map','edge','auxiliary','cursor'):
            for old,new in itertools.zip_longest(expected.execute(f'SELECT * FROM {table} ORDER BY 1,2'),
                                                  db.execute(f'SELECT * FROM {table} ORDER BY 1,2')):
                assert old==new
        verification=time.perf_counter()-start
        samples=[]
        for _ in range(5):
            fetch=getter(db,size)
            start=time.perf_counter()
            for k in probe:
                fetch(k)
            samples.append(time.perf_counter()-start)
        db.close()
        results.append(dict(rows_per_block=size,bytes=path.stat().st_size,sha256=digest(path),
                     conversion_s=conversion,verify_s=verification,random_512_s=samples,
                     median_random_512_s=median(samples)))
    expected.close()
    atomic(ROOT/'whole-store.json',dict(status='PASS',events=83775,runs=results,
       scope='Same source database, all variants vacuumed. Per-record hash, locators, roles and cursors retained.'))
if __name__=='__main__':
    main()
