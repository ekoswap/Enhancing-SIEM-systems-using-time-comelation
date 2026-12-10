"""Integrated Schema C writer for sealed engineering snapshots."""
import argparse
import hashlib
import itertools
import json
import os
import shutil
import sqlite3
import sys
import time
import zlib
from functools import lru_cache
from pathlib import Path

ROOT = Path(__file__).resolve().parent
HERE = ROOT.parent.parent
sys.path.insert(0, str(HERE))
from compact_storage import SCHEMA
from mapping import FIELDS, INPUT, parse
from scale_up import digest
from storage import atomic

INPUTS = {
    '83k': ('EX06_Direct_Compact/83k-0.sqlite', 83775),
    '222k': ('EX06_Direct_Compact/222k-0.sqlite', 222939),
    '857k': ('EX07_Large_Compact/graph.sqlite', 857059),
}
FLOOR = 20 * 2**30
ANCHOR = 'experiments/EX10_Source_Fingerprints/revision-identity.json'

def require(condition, message):
    if not condition:
        raise ValueError(message)

def pinned(*relative):
    state = json.loads((HERE/'CHECKPOINT.json').read_bytes())
    pins = {k.replace('\\','/'):v for k,v in state['outputs'].items()}
    for name in relative:
        require(digest(HERE/name)==pins[name],f'Input changed: {name}')
    return [pins[name] for name in relative]

def read_only(path):
    return sqlite3.connect(path.resolve().as_uri()+'?mode=ro', uri=True)

def source_rows(db, source_key):
    return db.execute('SELECT line,time,off,hash,raw FROM event WHERE source=? ORDER BY line', (source_key,))

def fault(requested, actual):
    if requested == actual:
        os._exit(47)

def normalized(row, kind):
    line,stamp,offset,sha,compressed = row
    raw = zlib.decompress(compressed)
    require(line>0 and offset>=0 and raw.endswith(b'\n') and
            hashlib.sha256(raw).digest()==sha, 'Invalid original evidence or locator')
    actual,_,hosts,aux = parse(kind,raw)
    require(actual==stamp,'Timestamp mismatch')
    return (line,stamp,offset,sha,raw), hosts, aux

def role_rows(db, table, source_key):
    return db.execute(f'SELECT e.line,r.value,v.value FROM event e JOIN {table} p ON p.e=e.k '
                      'JOIN dictionary r ON r.k=p.r JOIN dictionary v ON v.k=p.v '
                      'WHERE e.source=? ORDER BY e.line,r.value,v.value',(source_key,))

def fingerprint(previous, row):
    line,stamp,offset,sha,_ = row
    return hashlib.sha256(previous+f'{line}:{stamp}:{offset}:'.encode()+sha).digest()

def verify_prefix(source, target, old_key, key, kind, expected):
    count,last,end,chain = 0,0,0,bytes(32)
    if key is not None:
        roles = [iter((n,list(group)) for n,group in itertools.groupby(role_rows(target,t,key),lambda r:r[0])) for t in ('edge','auxiliary')]
        heads = [next(it,None) for it in roles]
        for old,row in zip(source_rows(source,old_key),source_rows(target,key)):
            raw,hosts,aux = normalized(old,kind)
            require(old[:4]==row[:4] and raw[-1]==zlib.decompress(row[-1]),'Stored evidence conflicts with source')
            line,_,offset,_,payload = raw
            require(line>last and offset>=end,'Invalid original positions')
            for i, postings in enumerate((hosts,aux)):
                current=[]
                if heads[i] is not None and heads[i][0]==line:
                    current=[tuple(r[1:]) for r in heads[i][1]]
                    heads[i]=next(roles[i],None)
                require(current==sorted(postings),'Stored roles conflict with original')
            count+=1
            last,end,chain=line,offset+len(payload),fingerprint(chain,raw)
        total=target.execute('SELECT count(*) FROM event WHERE source=?',(key,)).fetchone()[0]
        require(total==count and all(x is None for x in heads),'Extra committed rows or roles')
    require((count,last,end,chain)==expected,'Cursor conflicts with committed prefix')
    return count,last,end,chain

def check_references(db):
    require(db.execute('PRAGMA quick_check').fetchone()==('ok',),'SQLite integrity check failed')
    require(not db.execute('SELECT 1 FROM event e LEFT JOIN source_map s ON s.k=e.source WHERE s.k IS NULL LIMIT 1').fetchone(),
            'Unexpected stored source')
    for table in ('edge','auxiliary'):
        require(not db.execute(f'SELECT 1 FROM {table} p LEFT JOIN event e ON e.k=p.e '
                    'LEFT JOIN dictionary r ON r.k=p.r LEFT JOIN dictionary v ON v.k=p.v '
                    'WHERE e.k IS NULL OR r.k IS NULL OR v.k IS NULL LIMIT 1').fetchone(),'Orphan role')

def build(label, target, fault_point=None, block_rows=0, deferred=False):
    relative='experiments/'+INPUTS[label][0]
    seal,_=pinned(relative,ANCHOR)
    source=read_only(HERE/relative)
    require(target.resolve().is_relative_to(ROOT.resolve()),'Target outside isolated experiment')
    require(shutil.disk_usage(ROOT).free>=FLOOR+512*2**20,'Insufficient disk reserve')
    db=sqlite3.connect(target)
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=FULL')
    db.execute('PRAGMA cache_size=-16384')
    options=f'{seal}:{block_rows}:{deferred}'
    if not db.execute("SELECT 1 FROM sqlite_schema WHERE name='metadata'").fetchone():
        schema=SCHEMA
        if deferred:
            schema=schema[:schema.index('CREATE INDEX')]
        db.executescript('BEGIN;'+schema+'''
            CREATE TABLE metadata(input TEXT NOT NULL);
            CREATE TABLE source_map(k INTEGER PRIMARY KEY, alias TEXT UNIQUE NOT NULL, kind TEXT NOT NULL);
            CREATE TABLE cursor(k INTEGER PRIMARY KEY, n INTEGER NOT NULL, line INTEGER NOT NULL,
                                end INTEGER NOT NULL, chain BLOB NOT NULL);
            '''+'COMMIT;')
    with db:
        saved=db.execute('SELECT input FROM metadata').fetchone()
        if saved is None:
            db.execute('INSERT INTO metadata VALUES(?)',(options,))
        else:
            require(saved==(options,),'Source pin or layout differs')
    require(not block_rows,'Unsupported evidence layout')
    anchors=json.loads((HERE/ANCHOR).read_bytes())['sources']
    alias_report='experiments/EX17_Recovery_Protocols/alias-results.json'
    pinned(alias_report)
    aliases=json.loads((HERE/alias_report).read_bytes())['sources']
    if label=='857k':
        scope='experiments/EX07_Large_Compact/input_scope.json'
        pinned(scope)
        scopes=json.loads((HERE/scope).read_bytes())
        # The older scope records filesystem identity. Its stat convention differs from export manifests.
        for kind in FIELDS:
            manifest=json.loads((INPUT/f'{kind}.manifest.json').read_bytes())
            stat=manifest['file_stat']
            require(scopes[kind]['stat']==[stat[2],stat[3],stat[0],stat[1]]
                    and aliases[kind]['carrier_anchor_sha256']==anchors[kind]['carrier_sha256'],
                    'Local carrier metadata cannot be reconciled')
    @lru_cache(maxsize=16384)
    def key(value):
        db.execute('INSERT INTO dictionary(value) VALUES(?) ON CONFLICT(value) DO NOTHING',(value,))
        return db.execute('SELECT k FROM dictionary WHERE value=?',(value,)).fetchone()[0]
    start=time.perf_counter()
    cpu=time.process_time()
    timings={'restart':0.,'prepare':0.,'write_commit':0.,'index':0.,'verify':0.}
    wal=target.with_suffix('.sqlite-wal')
    peak=0
    check_references(db)
    sources=source.execute('SELECT DISTINCT e.source,d.value FROM event e JOIN dictionary d ON d.k=e.source ORDER BY d.value').fetchall()
    for old_key,alias in sources:
        _,kind,_=alias.split(':')
        expected_alias=(f"engineering:{kind}:{scopes[kind]['scope_id']}" if label=='857k'
                        else aliases[kind]['prefixes'][0 if label=='83k' else 1])
        require(alias==expected_alias,'Unverified source alias')
        identity=f"lanl:compressed-sha256:{anchors[kind]['carrier_sha256']}:{kind}"
        with db:
            k=key(identity)
            db.execute('INSERT INTO source_map VALUES(?,?,?) ON CONFLICT(k) DO NOTHING',(k,alias,kind))
            require(db.execute('SELECT alias,kind FROM source_map WHERE k=?',(k,)).fetchone()==(alias,kind),'Alias conflict')
            db.execute('INSERT INTO cursor VALUES(?,0,0,0,?) ON CONFLICT(k) DO NOTHING',(k,bytes(32)))
        began=time.perf_counter()
        count,last,end,chain=verify_prefix(source,db,old_key,k,kind,
                        db.execute('SELECT n,line,end,chain FROM cursor WHERE k=?',(k,)).fetchone())
        timings['restart']+=time.perf_counter()-began
        stream=source.execute('SELECT line,time,off,hash,raw FROM event WHERE source=? AND line>? ORDER BY line',(old_key,last))
        while True:
            fault(fault_point,'before_batch')
            began=time.perf_counter()
            batch=list(itertools.islice(stream,2000))
            if not batch:
                break
            pending=[]
            for row in batch:
                record,hosts,aux=normalized(row,kind)
                line,stamp,offset,sha,raw=record
                require(line>last and offset>=end,'Non-monotone source locator')
                last,end,chain=line,offset+len(raw),fingerprint(chain,record)
                pending.append((line,stamp,offset,sha,zlib.compress(raw,1),hosts,aux))
                fault(fault_point,'validated')
            timings['prepare']+=time.perf_counter()-began
            began=time.perf_counter()
            with db:
                for line,stamp,offset,sha,raw,hosts,aux in pending:
                    eid=db.execute('INSERT INTO event(source,line,time,off,hash,raw) VALUES(?,?,?,?,?,?)',
                                  (k,line,stamp,offset,sha,raw)).lastrowid
                    fault(fault_point,'event')
                    for table,values in (('edge',hosts),('auxiliary',aux)):
                        db.executemany(f'INSERT INTO {table} VALUES(?,?,?)',
                                       ((eid,key(role),key(value)) for role,value in values))
                    fault(fault_point,'roles')
                count+=len(pending)
                db.execute('UPDATE cursor SET n=?,line=?,end=?,chain=? WHERE k=?',(count,last,end,chain,k))
                fault(fault_point,'cursor')
            timings['write_commit']+=time.perf_counter()-began
            peak=max(peak,wal.stat().st_size if wal.exists() else 0)
            require(shutil.disk_usage(ROOT).free>=FLOOR+64*2**20,'Disk stop at durable boundary')
            fault(fault_point,'committed')
    began=time.perf_counter()
    if deferred:
        for index in SCHEMA[SCHEMA.index('CREATE INDEX'):].split(';'):
            if index.strip():
                db.execute(index.replace('CREATE INDEX','CREATE INDEX IF NOT EXISTS'))
    timings['index']=time.perf_counter()-began
    began=time.perf_counter()
    for old_key,alias in sources:
        k=db.execute('SELECT k FROM source_map WHERE alias=?',(alias,)).fetchone()[0]
        expected=db.execute('SELECT n,line,end,chain FROM cursor WHERE k=?',(k,)).fetchone()
        verify_prefix(source,db,old_key,k,alias.split(':')[1],expected)
        require(source.execute('SELECT count(*) FROM event WHERE source=?',(old_key,)).fetchone()[0]==expected[0],'Incomplete source')
    check_references(db)
    require(db.execute('SELECT count(*) FROM event').fetchone()[0]==INPUTS[label][1],'Global membership mismatch')
    timings['verify']=time.perf_counter()-began
    db.close()
    source.close()
    return dict(events=INPUTS[label][1],source_pin=seal,sha256=digest(target),bytes=target.stat().st_size,
                sampled_wal_max=peak,elapsed=time.perf_counter()-start,cpu=time.process_time()-cpu,
                phases=timings,deferred=deferred,scope='sealed SQLite engineering snapshot conversion')

if __name__=='__main__':
    args=argparse.ArgumentParser()
    args.add_argument('label',choices=INPUTS)
    args.add_argument('name')
    args.add_argument('--fault')
    args.add_argument('--deferred',action='store_true')
    ns=args.parse_args()
    require(ns.name.isascii() and ns.name.replace('-','').isalnum(),'Invalid output name')
    output=ROOT/f'{ns.name}.json'
    require(not output.exists(),'Retain completed run')
    result=build(ns.label,ROOT/f'{ns.name}.sqlite',ns.fault,deferred=ns.deferred)
    atomic(output,result)
    print(result,flush=True)
