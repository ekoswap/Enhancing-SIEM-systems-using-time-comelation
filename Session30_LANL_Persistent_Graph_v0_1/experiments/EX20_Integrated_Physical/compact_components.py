"""Lossless frozen posting lists and digest layout micro-ablation."""
import itertools
from pathlib import Path
import sqlite3
import time
import sys
import zlib

ROOT=Path(__file__).resolve().parent
sys.path.insert(0,str(ROOT.parent.parent))
from blocks import baseline
from scale_up import digest
from storage import atomic

def varint(number):
    data=bytearray()
    while number>=128:
        data.append((number&127)|128)
        number>>=7
    data.append(number)
    return data

def decode(data):
    value=shift=0
    for byte in data:
        value|=(byte&127)<<shift
        if byte&128:
            shift+=7
            if shift>63:
                raise ValueError('Posting integer exceeds the supported width')
        else:
            yield value
            value=shift=0
    if shift:
        raise ValueError('Truncated posting')

def entries(db,table):
    return db.execute(f'SELECT v,r,e FROM {table} ORDER BY v,r,e')

def build(source,mode):
    path=ROOT/f'components-{mode}.sqlite'
    assert not path.exists()
    db=sqlite3.connect(path)
    if mode=='row':
        db.executescript('CREATE TABLE posting(t INTEGER,v INTEGER,r INTEGER,e INTEGER,PRIMARY KEY(t,v,r,e)) WITHOUT ROWID;'
                         'CREATE TABLE hashes(e INTEGER PRIMARY KEY,d BLOB NOT NULL);')
    else:
        db.executescript('CREATE TABLE posting(t INTEGER,v INTEGER,r INTEGER,first INTEGER,b BLOB,PRIMARY KEY(t,v,r,first)) WITHOUT ROWID;'
                         'CREATE TABLE hashes(first INTEGER PRIMARY KEY,n INTEGER,d BLOB NOT NULL);')
    start=time.perf_counter()
    for t,table in enumerate(('edge','auxiliary')):
        if mode=='row':
            db.executemany('INSERT INTO posting VALUES (?,?,?,?)',((t,*row) for row in entries(source,table)))
        else:
            for (v,r),same in itertools.groupby(entries(source,table),lambda row:row[:2]):
                while chunk:=list(itertools.islice(same,256)):
                    first=last=chunk[0][2]
                    payload=bytearray()
                    for _,_,e in chunk:
                        payload.extend(varint(e-last))
                        last=e
                    db.execute('INSERT INTO posting VALUES (?,?,?,?,?)',(t,v,r,first,bytes(payload)))
    rows=source.execute('SELECT k,hash FROM event ORDER BY k')
    if mode=='row':
        db.executemany('INSERT INTO hashes VALUES (?,?)',rows)
    else:
        while pack:=rows.fetchmany(128):
            first=pack[0][0]
            assert [r[0] for r in pack]==list(range(first,first+len(pack)))
            db.execute('INSERT INTO hashes VALUES (?,?,?)',
                       (first,len(pack),b''.join(row[1] for row in pack)))
    db.commit()
    elapsed=time.perf_counter()-start
    for t,table in enumerate(('edge','auxiliary')):
        if mode=='row':
            restored=db.execute('SELECT v,r,e FROM posting WHERE t=? ORDER BY v,r,e',(t,))
        else:
            def recover():
                for v,r,first,blob in db.execute('SELECT v,r,first,b FROM posting WHERE t=? ORDER BY v,r,first',(t,)):
                    last=first
                    for delta in decode(blob):
                        last+=delta
                        yield v,r,last
            restored=recover()
        for before,after in itertools.zip_longest(entries(source,table),restored):
            assert before==after
    def hashes():
        if mode=='row':
            yield from db.execute('SELECT e,d FROM hashes ORDER BY e')
        else:
            for first,n,buf in db.execute('SELECT * FROM hashes ORDER BY first'):
                assert len(buf)==32*n
                for offset in range(n):
                    yield first+offset,buf[32*offset:32*(offset+1)]
    for before,after in itertools.zip_longest(source.execute('SELECT k,hash FROM event ORDER BY k'),hashes()):
        assert before==after
    db.close()
    return dict(mode=mode,bytes=path.stat().st_size,sha256=digest(path),build_s=elapsed)

def main():
    source=sqlite3.connect(baseline().resolve().as_uri()+'?mode=ro',uri=True)
    results=[build(source,mode) for mode in ('row','packed')]
    source.close()
    atomic(ROOT/'components.json',dict(status='PASS',runs=results,
         scope='Isolated frozen posting direction and all individual digests. Event tables, reverse lookup, incremental updates, and query performance are outside this ablation.'))
if __name__=='__main__':
    main()
