"""Independent fixture oracle and held-out comparisons on integrated snapshots."""
import hashlib
import json
import random
import sqlite3
import sys
import time
from pathlib import Path
from statistics import median

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
sys.path.insert(0,str(HERE))
from compact_storage import SCHEMA
from storage import atomic
from retrieval import evidence, frontier, select, sliding, snapshot, stream

def fixture():
    db=sqlite3.connect(':memory:')
    db.executescript(SCHEMA)
    db.executemany('INSERT INTO dictionary VALUES (?,?)',[(1,'test:source'),(2,'h1'),(3,'h2'),
        (4,'src_computer'),(5,'dst_computer'),(6,'computer'),(7,'resolved_computer'),
        (8,'src_user'),(9,'process_name'),(10,'account'),(11,'program')])
    # Hand-authored ground truth with repeated timestamp, same host in two roles,
    # different events with identical payloads, and an event exactly on the upper boundary.
    db.executemany('INSERT INTO event VALUES (?,1,?,?,0,?,?)',
        [(10,1,5,bytes(32),b''),(11,2,5,bytes(32),b''),(12,3,6,bytes(32),b''),(13,4,7,bytes(32),b'')])
    db.executemany('INSERT INTO edge VALUES (?,?,?)',
       [(10,4,2),(10,5,2),(11,6,3),(12,4,2),(12,7,3),(13,5,2)])
    db.executemany('INSERT INTO auxiliary VALUES (?,?,?)',[(10,8,10),(11,9,11)])
    for plan in ('host','time','adaptive','auto'):
        assert list(stream(db,5,7,2,plan,size=1))==[(5,10),(6,12)]
        assert list(stream(db,5,7,3,plan,size=1))==[(5,11),(6,12)]
        assert list(stream(db,5,5,3,plan,size=1))==[]
    assert list(stream(db,5,8,size=1))==[(5,10),(5,11),(6,12),(7,13)]
    assert frontier(db,[10,11,12])==[(10,'dst_computer','h1'),(10,'src_computer','h1'),
        (11,'computer','h2'),(12,'resolved_computer','h2'),(12,'src_computer','h1')]
    assert list(sliding(db,[(5,6),(5,7),(6,8),(9,9)]))==[
        ((5,10),(5,11)),((5,10),(5,11),(6,12)),((6,12),(7,13)),()]
    assert evidence(db,[999,999])==[None,None]
    db.close()

def run():
    fixture()
    path=ROOT.parent/'EX18_Integrated_Compact/reference-857k.sqlite'
    expected=json.loads(path.with_suffix('.json').read_bytes())['sha256']
    from scale_up import digest
    assert digest(path)==expected
    rng=random.Random(3019)
    output=[]
    with snapshot(path) as db:
        hosts=[row[0] for row in db.execute('SELECT v FROM edge GROUP BY v ORDER BY count(*),v')]
        selected=[hosts[i] for i in (0,len(hosts)//4,len(hosts)//2,3*len(hosts)//4,len(hosts)-1)]
        for ordinal in range(30):
            lo=rng.randrange(3630,8900)
            hi=lo+[1,5,20,60,90][ordinal%5]
            host=selected[ordinal//6]
            # IN expresses event membership while the fixture checks raw role multiplicity separately.
            oracle=db.execute('SELECT time,k FROM event WHERE time>=? AND time<? AND k IN '
                              '(SELECT e FROM edge WHERE v=?) ORDER BY time,k',(lo,hi,host)).fetchall()
            sample=[]
            start=time.perf_counter()
            chosen=select(db,lo,hi,host)
            selector=time.perf_counter()-start
            plans=['host','time','auto','adaptive']
            for rep in range(3):
                for strategy in plans[rep:]+plans[:rep]:
                    start=time.perf_counter()
                    iterator=stream(db,lo,hi,host,strategy)
                    first=next(iterator,None)
                    first_s=time.perf_counter()-start
                    actual=[] if first is None else [first,*iterator]
                    elapsed=time.perf_counter()-start
                    assert actual==oracle
                    sample.append(dict(strategy=strategy,rep=rep,wall_s=elapsed,first_s=first_s))
            output.append(dict(lo=lo,hi=hi,host_rank=ordinal//6,rows=len(oracle),
                               selector_s=selector,chosen=chosen,runs=sample))
        windows=[(t,t+20) for t in range(4000,4060)]
        before=time.perf_counter()
        results=[tuple(stream(db,lo,hi)) for lo,hi in windows]
        individual=time.perf_counter()-before
        before=time.perf_counter()
        incremental=list(sliding(db,windows))
        incremental_s=time.perf_counter()-before
        assert incremental==results
        before=time.perf_counter()
        envelope=list(stream(db,windows[0][0],windows[-1][1]))
        prefetch=[tuple(row for row in envelope if lo<=row[0]<hi) for lo,hi in windows]
        prefetch_s=time.perf_counter()-before
        assert prefetch==results
        keys=[key for _,key in envelope[:512]]
        batch=evidence(db,keys)
        assert all(row and hashlib.sha256(row[-1]).hexdigest()==row[-2] for row in batch)
        assert evidence(db,[keys[0],keys[0],-1])==[batch[0],batch[0],None]
    atomic(ROOT/'retrieval.json',dict(status='PASS',fixture='explicit expected row lists',
        input_sha256=expected,selector='fixed cap 128, preregistered before held-out timing',
        cases=output,median_case_s={strategy:median(median(r['wall_s'] for r in case['runs']
                 if r['strategy']==strategy) for case in output) for strategy in plans},
        sliding=dict(windows=len(windows),independent_s=individual,incremental_s=incremental_s,
                     prefetch_s=prefetch_s,independent_rows=sum(map(len,results)),incremental_rows=len(envelope)),
        batch_evidence=len(batch),cache_scope='OS-cache state uncontrolled',
        aborted='Unrestricted correlated oracle plan was stopped before saving measurements'))

if __name__=='__main__':
    run()
