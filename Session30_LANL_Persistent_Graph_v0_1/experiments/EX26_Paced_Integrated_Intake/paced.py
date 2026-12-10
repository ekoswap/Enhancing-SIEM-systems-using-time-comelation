"""Paced direct and durable intake with identical input, bounded queue, and read probes."""
from contextlib import closing
from functools import lru_cache
import hashlib
import json
from pathlib import Path
import queue
import shutil
import sqlite3
import sys
import threading
import time

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
sys.path.insert(0,str(ROOT.parent/'EX18_Integrated_Compact'))
from integrated import ANCHOR, SCHEMA, atomic, check_references, digest, fingerprint, normalized, pinned, require, verify_prefix

INPUT='experiments/EX06_Direct_Compact/83k-0.sqlite'
N=8000
CAPACITY=500

def open_source():
    return sqlite3.connect((HERE/INPUT).resolve().as_uri()+'?mode=ro',uri=True)

def setup(path):
    if path.exists():
        raise FileExistsError(path)
    seal,_=pinned(INPUT,ANCHOR)
    with closing(open_source()) as source:
        key,alias=source.execute("SELECT k,value FROM dictionary WHERE value LIKE 'engineering:auth:%'").fetchone()
        rows=source.execute('SELECT line,time,off,hash,raw FROM event WHERE source=? ORDER BY line LIMIT ?',(key,N)).fetchall()
    carrier=json.loads((HERE/ANCHOR).read_bytes())['sources']['auth']['carrier_sha256']
    with closing(sqlite3.connect(path)) as db:
        db.execute('PRAGMA journal_mode=WAL')
        db.execute('PRAGMA synchronous=FULL')
        db.executescript(SCHEMA+'''
        CREATE TABLE source_map(k INTEGER PRIMARY KEY,alias TEXT,kind TEXT);
        CREATE TABLE cursor(k INTEGER PRIMARY KEY,n INTEGER,line INTEGER,end INTEGER,chain BLOB);
        CREATE TABLE pending(line INTEGER PRIMARY KEY,time INTEGER,off INTEGER,hash BLOB,raw BLOB);
        CREATE TABLE seal(pin TEXT NOT NULL);
        ''')
        with db:
            db.execute('INSERT INTO dictionary(k,value) VALUES(1,?)',(f'lanl:compressed-sha256:{carrier}:auth',))
            db.execute("INSERT INTO source_map VALUES(1,?,'auth')",(alias,))
            db.execute('INSERT INTO cursor VALUES(1,0,0,0,?)',(bytes(32),))
            db.execute('INSERT INTO seal VALUES(?)',(seal,))
    return rows,key

def acknowledge(db, rows):
    with db:
        for row in rows:
            normalized(row,'auth')
            db.execute('INSERT INTO pending VALUES(?,?,?,?,?) ON CONFLICT(line) DO NOTHING',row)
            require(db.execute('SELECT * FROM pending WHERE line=?',(row[0],)).fetchone()==row,
                    'Conflicting durable retransmission')

class Writer:
    def __init__(self,path):
        self.db=sqlite3.connect(path)
        self.db.execute('PRAGMA synchronous=FULL')
        self.db.execute('PRAGMA cache_size=-16384')

    @lru_cache(maxsize=4096)
    def key(self,value):
        self.db.execute('INSERT INTO dictionary(value) VALUES(?) ON CONFLICT(value) DO NOTHING',(value,))
        return self.db.execute('SELECT k FROM dictionary WHERE value=?',(value,)).fetchone()[0]

    def apply(self,rows,journal=False):
        db=self.db
        with db:
            count,last,end,chain=db.execute('SELECT n,line,end,chain FROM cursor WHERE k=1').fetchone()
            for row in rows:
                record,roles,aux=normalized(row,'auth')
                line,stamp,offset,_,raw=record
                require(line>last and offset>=end,'Input order or physical position changed')
                if journal:
                    require(db.execute('SELECT * FROM pending WHERE line=?',(line,)).fetchone()==row,
                            'Acknowledged record is absent or conflicting')
                event=db.execute('INSERT INTO event(source,line,time,off,hash,raw) VALUES(1,?,?,?,?,?)',row).lastrowid
                for table,pairs in (('edge',roles),('auxiliary',aux)):
                    db.executemany(f'INSERT INTO {table} VALUES (?,?,?)',
                                   ((event,self.key(role),self.key(value)) for role,value in pairs))
                if journal:
                    db.execute('DELETE FROM pending WHERE line=?',(line,))
                last,end,chain=line,offset+len(raw),fingerprint(chain,record)
            db.execute('UPDATE cursor SET n=?,line=?,end=?,chain=? WHERE k=1',
                       (count+len(rows),last,end,chain))

def p95(items):
    values=sorted(items)
    return values[int(.95*(len(values)-1))]*1000

def trial(rate,mode):
    path=ROOT/f'{mode}-{rate}.sqlite'
    rows,key=setup(path)
    scheduled=queue.Queue(CAPACITY)
    done=threading.Event()
    queued=threading.Event()
    read_times,lag,ack,errors=[],[],[],[]
    observed=[]
    wal=path.with_suffix('.sqlite-wal')

    def worker():
        storage=Writer(path)
        try:
            while not queued.is_set() or not scheduled.empty():
                try:
                    batch=[scheduled.get(timeout=.01)]
                except queue.Empty:
                    continue
                deadline=time.perf_counter()+.01
                while len(batch)<128 and not queued.is_set():
                    try:
                        batch.append(scheduled.get(timeout=max(0,deadline-time.perf_counter())))
                    except queue.Empty:
                        break
                data=[row for _,row in batch]
                if mode=='journal':
                    acknowledge(storage.db,data)
                    stamp=time.perf_counter()
                    ack.extend(stamp-due for due,_ in batch)
                storage.apply(data,mode=='journal')
                stamp=time.perf_counter()
                lag.extend(stamp-due for due,_ in batch)
                observed.append(wal.stat().st_size if wal.exists() else 0)
                require(shutil.disk_usage(ROOT).free>=20*2**30+64*2**20,'Disk stop at durable boundary')
        except Exception as error:
            errors.append(str(error))
        finally:
            storage.db.close()
            done.set()

    def reader():
        path_uri=path.resolve().as_uri()+'?mode=ro'
        with closing(sqlite3.connect(path_uri,uri=True)) as db:
            try:
                while not done.is_set():
                    begin=time.perf_counter()
                    db.execute('SELECT time,k FROM event WHERE time>=95 AND time<120 ORDER BY time,k LIMIT 64').fetchall()
                    db.execute('SELECT e,k FROM edge JOIN event ON event.k=edge.e WHERE time>=95 AND time<120 '
                               'ORDER BY time,k,r LIMIT 20').fetchall()
                    db.execute('SELECT raw FROM event WHERE time>=95 AND time<120 ORDER BY time,k LIMIT 20').fetchall()
                    read_times.append(time.perf_counter()-begin)
                    time.sleep(.025)
            except Exception as error:
                errors.append(str(error))

    producer_cpu=time.process_time()
    start=time.perf_counter()
    threads=[threading.Thread(target=worker),threading.Thread(target=reader)]
    for thread in threads:
        thread.start()
    peak=full=0
    try:
        for i,row in enumerate(rows):
            due=start+i/rate
            wait=due-time.perf_counter()
            if wait>0:
                time.sleep(wait)
            full+=scheduled.full()
            scheduled.put((due,row),timeout=5)
            peak=max(peak,scheduled.qsize())
    finally:
        queued.set()
        for thread in threads:
            thread.join()
    elapsed=time.perf_counter()-start
    require(not errors and len(lag)==N and bool(read_times),f'Workload failed: {errors}')
    with closing(open_source()) as source,closing(sqlite3.connect(path)) as target:
        saved=target.execute('SELECT n,line,end,chain FROM cursor').fetchone()
        require(saved[0]==N and target.execute('SELECT count(*) FROM pending').fetchone()==(0,),'Incomplete delivery')
        verify_prefix(source,target,key,1,'auth',saved)
        check_references(target)
    return dict(mode=mode,offered=rate,events=N,elapsed_s=elapsed,application_per_s=N/elapsed,
                queue_peak=peak,queue_full=full,p95_apply_ms=p95(lag),p95_read_ms=p95(read_times),
                p95_ack_ms=p95(ack) if ack else p95(lag),max_sampled_wal_bytes=max(observed),
                process_cpu_s=time.process_time()-producer_cpu,sha256=digest(path),
                input_sha256=hashlib.sha256(b''.join(row[3] for row in rows)).hexdigest())

def consume_without_source():
    path=ROOT/'without-source.sqlite'
    rows,key=setup(path)
    original=rows[:256]
    with closing(sqlite3.connect(path)) as db:
        db.execute('PRAGMA synchronous=FULL')
        acknowledge(db,original)
        acknowledge(db,original)
        changed=list(original[0])
        changed[-1]=b'invalid'
        try:
            acknowledge(db,[tuple(changed)])
        except Exception:
            pass
        else:
            raise AssertionError('Conflicting retransmission was accepted')
    store=Writer(path)
    with closing(store.db) as db:
        pending=db.execute('SELECT * FROM pending ORDER BY line').fetchall()
        store.apply(pending,True)
        saved=db.execute('SELECT n,line,end,chain FROM cursor').fetchone()
        require(saved[0]==256,'Durable journal not recovered')
        require(db.execute('SELECT count(*) FROM pending').fetchone()==(0,),'Journal cleanup failed')
        with closing(open_source()) as source:
            verify_prefix(source,db,key,1,'auth',saved)
    return dict(applied=256,sha256=digest(path),scope='Consumer uses only durable pending rows; reference reopened after consumer commit.')

def main():
    report=ROOT/'paced.json'
    require(not report.exists(),'Retain completed run')
    require(shutil.disk_usage(ROOT).free>=20*2**30+256*2**20,'Insufficient disk reserve')
    recovered=consume_without_source()
    cases=[]
    for rate,mode in ((500,'direct'),(500,'journal'),(2000,'journal'),(2000,'direct')):
        cases.append(trial(rate,mode))
    require(len({x['input_sha256'] for x in cases})==1,'Different input across variants')
    atomic(report,dict(status='PASS',runs=cases,source_free_consumer=recovered,
         scope='Single AUTH scope, one run per condition; counts verified with sealed references. Queue offered up to 2000/s for four seconds.'))

if __name__=='__main__':
    main()
