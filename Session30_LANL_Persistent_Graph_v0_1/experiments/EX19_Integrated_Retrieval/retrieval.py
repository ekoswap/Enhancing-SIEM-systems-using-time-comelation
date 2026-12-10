"""Read-side prototype for the integrated Compact SQLite schema."""
from collections import defaultdict, deque
from contextlib import contextmanager
import hashlib
import sqlite3
import zlib

TIME = ('SELECT e.time,e.k FROM event e INDEXED BY event_time WHERE e.time>=? AND e.time<? '
        'AND (e.time,e.k)>(?,?) AND EXISTS (SELECT 1 FROM edge x WHERE x.e=e.k AND +x.v=?) '
        'ORDER BY e.time,e.k LIMIT ?')
HOST = ('SELECT e.time,e.k FROM event e JOIN edge x INDEXED BY host_role ON x.e=e.k WHERE x.v=? '
        'AND e.time>=? AND e.time<? AND (e.time,e.k)>(?,?) GROUP BY e.time,e.k '
        'ORDER BY e.time,e.k LIMIT ?')
AUTO = HOST.replace(' INDEXED BY host_role','')

@contextmanager
def snapshot(path):
    db=sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)
    db.execute('BEGIN')
    try:
        # Force snapshot acquisition before giving a caller an incremental iterator.
        db.execute('SELECT name FROM sqlite_schema LIMIT 1').fetchone()
        yield db
    finally:
        db.close()

def select(db,lo,hi,host):
    # Bounded probes limit selector work and favor the narrower observed candidate set.
    temporal=db.execute('SELECT count(*) FROM (SELECT k FROM event WHERE time>=? AND time<? LIMIT 128)',
                        (lo,hi)).fetchone()[0]
    incidents=db.execute('SELECT count(*) FROM (SELECT e FROM edge WHERE v=? LIMIT 128)',
                         (host,)).fetchone()[0]
    return 'time' if temporal<incidents else 'host'

def page(db,lo,hi,host=None,after=(-1,-1),size=256,strategy='adaptive'):
    if not 1<=size<=1024 or hi<lo:
        raise ValueError('Invalid window or page limit')
    if host is None:
        return db.execute('SELECT time,k FROM event WHERE time>=? AND time<? AND (time,k)>(?,?) '
                          'ORDER BY time,k LIMIT ?',(lo,hi,*after,size)).fetchall()
    if strategy=='adaptive':
        strategy=select(db,lo,hi,host)
    sql,params={'time':(TIME,(lo,hi,*after,host,size)),
                'host':(HOST,(host,lo,hi,*after,size)),
                'auto':(AUTO,(host,lo,hi,*after,size))}[strategy]
    return db.execute(sql,params).fetchall()

def stream(db,lo,hi,host=None,strategy='adaptive',size=256):
    if host is not None and strategy=='adaptive':
        strategy=select(db,lo,hi,host)
    after=(-1,-1)
    while True:
        chunk=page(db,lo,hi,host,after,size,strategy)
        if not chunk:
            return
        yield from chunk
        after=chunk[-1]

def sliding(db,windows,host=None,limit=20000):
    held=deque()
    old_lo=old_hi=None
    for lo,hi in windows:
        if hi<lo or (old_lo is not None and (lo<old_lo or hi<old_hi)):
            raise ValueError('Expected monotone half-open windows')
        while held and held[0][0]<lo:
            held.popleft()
        for row in stream(db,lo if old_hi is None else max(lo,old_hi),hi,host):
            if len(held)>=limit:
                raise ValueError('Sliding window exceeds configured row limit')
            held.append(row)
        yield tuple(held)
        old_lo,old_hi=lo,hi

def placeholders(values):
    return ','.join('?' for _ in values)

def frontier(db,ids):
    result=[]
    keys=list(dict.fromkeys(ids))
    if len(keys)>4096:
        raise ValueError('Frontier exceeds configured limit')
    for start in range(0,len(keys),256):
        block=keys[start:start+256]
        result.extend(db.execute('SELECT e.k,r.value,v.value FROM edge x JOIN event e ON e.k=x.e '
            'JOIN dictionary r ON r.k=x.r JOIN dictionary v ON v.k=x.v '
            f'WHERE e.k IN ({placeholders(block)}) ORDER BY e.k,r.value,v.value',block))
    return sorted(result)

def evidence(db,ids,limit=8*2**20):
    if len(ids)>1024:
        raise ValueError('Too many evidence identifiers')
    rows={}
    total=0
    keys=list(dict.fromkeys(ids))
    for start in range(0,len(keys),256):
        block=keys[start:start+256]
        for k,carrier,line,off,sha,raw in db.execute(
            'SELECT e.k,d.value,e.line,e.off,e.hash,e.raw FROM event e JOIN dictionary d ON d.k=e.source '
            f'WHERE e.k IN ({placeholders(block)})',block):
            payload=zlib.decompress(raw)
            total+=len(payload)
            if total>limit or hashlib.sha256(payload).digest()!=sha:
                raise ValueError('Evidence budget or digest check failed')
            rows[k]=(f'{carrier}:line:{line}',line,off,sha.hex(),payload)
    # A missing key yields None, and repeated requests repeat the same result.
    return [rows.get(k) for k in ids]
