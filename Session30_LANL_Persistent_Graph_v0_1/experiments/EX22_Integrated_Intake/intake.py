"""Same-file durable intake and graph apply on a pinned authorized engineering slice."""
from contextlib import closing
from functools import lru_cache
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
sys.path.insert(0,str(ROOT.parent/'EX18_Integrated_Compact'))
from integrated import ANCHOR, SCHEMA, atomic, check_references, digest, fingerprint, normalized, pinned, require, verify_prefix

SOURCE='experiments/EX06_Direct_Compact/83k-0.sqlite'
N=12000
BATCH=256

def connect(path):
    db=sqlite3.connect(path)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    return db

def writer(name,mode,point):
    seal,_=pinned(SOURCE,ANCHOR)
    source=sqlite3.connect((HERE/SOURCE).resolve().as_uri()+'?mode=ro',uri=True)
    old=source.execute("SELECT k,value FROM dictionary WHERE value LIKE 'engineering:auth:%'").fetchone()
    anchor=json.loads((HERE/ANCHOR).read_bytes())['sources']['auth']['carrier_sha256']
    identity=f'lanl:compressed-sha256:{anchor}:auth'
    path=ROOT/f'{name}.sqlite'
    db=connect(path)
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='intake'").fetchone():
        db.executescript('BEGIN;'+SCHEMA+'''
          CREATE TABLE source_map(k INTEGER PRIMARY KEY, alias TEXT NOT NULL,kind TEXT NOT NULL);
          CREATE TABLE cursor(k INTEGER PRIMARY KEY,n INTEGER NOT NULL,line INTEGER NOT NULL,
                              end INTEGER NOT NULL,chain BLOB NOT NULL);
          CREATE TABLE intake(line INTEGER PRIMARY KEY,time INTEGER NOT NULL,off INTEGER NOT NULL,
                              hash BLOB NOT NULL,raw BLOB NOT NULL);
          CREATE TABLE seal(pin TEXT NOT NULL);
          COMMIT;''')
        with db:
            db.execute('INSERT INTO dictionary(k,value) VALUES(1,?)',(identity,))
            db.execute("INSERT INTO source_map VALUES(1,?,'auth')",(old[1],))
            db.execute('INSERT INTO cursor VALUES(1,0,0,0,?)',(bytes(32),))
            db.execute('INSERT INTO seal VALUES(?)',(seal,))
    require(db.execute('SELECT pin FROM seal').fetchone()==(seal,),'Input seal mismatch')
    count,last,end,chain=verify_prefix(source,db,old[0],1,'auth',db.execute(
                                        'SELECT n,line,end,chain FROM cursor WHERE k=1').fetchone())

    @lru_cache(maxsize=16384)
    def key(value):
        db.execute('INSERT INTO dictionary(value) VALUES(?) ON CONFLICT(value) DO NOTHING',(value,))
        return db.execute('SELECT k FROM dictionary WHERE value=?',(value,)).fetchone()[0]

    records=source.execute('SELECT line,time,off,hash,raw FROM event WHERE source=? ORDER BY line LIMIT ?',(old[0],N))
    phases={'ack_s':[],'apply_s':[]}
    peak=0
    start=time.perf_counter()
    while rows:=records.fetchmany(BATCH):
        future=[row for row in rows if row[0]>last]
        if not future:
            continue
        if mode=='journal':
            began=time.perf_counter()
            with db:
                for row in future:
                    normalized(row,'auth')
                    db.execute('INSERT INTO intake VALUES(?,?,?,?,?) ON CONFLICT(line) DO NOTHING',row)
                    require(db.execute('SELECT line,time,off,hash,raw FROM intake WHERE line=?',(row[0],)).fetchone()==row,
                            'Changed retransmission')
            phases['ack_s'].append(time.perf_counter()-began)
            if point=='ack':
                os._exit(47)
            pending=db.execute('SELECT line,time,off,hash,raw FROM intake ORDER BY line').fetchall()
            require(pending==future,'Pending batch differs from next source batch')
        began=time.perf_counter()
        with db:
            for row in future:
                record,roles,aux=normalized(row,'auth')
                line,stamp,offset,sha,raw=record
                require(line>last and offset>=end,'Input position mismatch')
                k=db.execute('INSERT INTO event(source,line,time,off,hash,raw) VALUES(1,?,?,?,?,?)',row).lastrowid
                for table,values in (('edge',roles),('auxiliary',aux)):
                    db.executemany(f'INSERT INTO {table} VALUES (?,?,?)',
                                   ((k,key(r),key(v)) for r,v in values))
                last,end,chain=line,offset+len(raw),fingerprint(chain,record)
                if point=='apply':
                    os._exit(47)
            count+=len(future)
            db.execute('UPDATE cursor SET n=?,line=?,end=?,chain=?',(count,last,end,chain))
            db.execute('DELETE FROM intake')
            if point=='cleanup':
                os._exit(47)
        phases['apply_s'].append(time.perf_counter()-began)
        wal=path.with_suffix('.sqlite-wal')
        peak=max(peak,wal.stat().st_size if wal.exists() else 0)
        require(shutil.disk_usage(ROOT).free>=20*2**30+64*2**20,'Disk stop at durable boundary')
        if point=='committed':
            os._exit(47)
    elapsed=time.perf_counter()-start
    require(count==N and db.execute('SELECT count(*) FROM intake').fetchone()==(0,),'Completion invariant')
    verify_prefix(source,db,old[0],1,'auth',(count,last,end,chain))
    check_references(db)
    db.close()
    source.close()
    return dict(mode=mode,events=count,elapsed_s=elapsed,phases=phases,sampled_wal=peak,sha256=digest(path),
                bytes=path.stat().st_size)

def main():
    report=ROOT/'intake.json'
    require(not report.exists(),'Retain completed run')
    require(shutil.disk_usage(ROOT).free>=20*2**30+256*2**20,'Insufficient disk reserve')
    timings=[]
    for i,mode in enumerate(('direct','journal','journal','direct')):
        timings.append(writer(f'throughput-{i}',mode,None))
    cuts=[]
    for point in ('ack','apply','cleanup','committed'):
        name='crash-'+point
        task=subprocess.run([sys.executable,'-B',__file__,'worker',name,point])
        require(task.returncode==47,'Fault injection failed')
        with closing(sqlite3.connect(ROOT/f'{name}.sqlite')) as db:
            pending=db.execute('SELECT count(*) FROM intake').fetchone()[0]
            applied=db.execute('SELECT n FROM cursor').fetchone()[0]
        require((pending,applied)==((0,BATCH) if point=='committed' else (BATCH,0)),'Incorrect recovered state')
        cuts.append(dict(point=point,pending=pending,applied=applied,recovery=writer(name,'journal',None)))
    atomic(report,dict(status='PASS',runs=timings,cuts=cuts,
          scope='Authorized AUTH slice, sequential batch throughput, not matched offered-rate or concurrency test.'))

if __name__=='__main__':
    if len(sys.argv)>1:
        writer(sys.argv[2],'journal',sys.argv[3])
    else:
        main()
