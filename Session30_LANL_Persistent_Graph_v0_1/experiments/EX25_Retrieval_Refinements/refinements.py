"""Frozen statistics-based choice and bounded batched frontier expansion."""
from bisect import bisect_left
from collections import defaultdict
import json
from pathlib import Path
import random
import sqlite3
from statistics import median
import sys
import time

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
sys.path[:0]=[str(HERE),str(ROOT.parent/'EX19_Integrated_Retrieval')]
from compact_storage import SCHEMA
from retrieval import frontier, select, snapshot, stream
from scale_up import digest
from storage import atomic

def stats(db):
    degree=dict(db.execute('SELECT v,count(*) FROM edge GROUP BY v'))
    times=[]
    running=[0]
    for stamp,count in db.execute('SELECT time,count(*) FROM event GROUP BY time ORDER BY time'):
        times.append(stamp)
        running.append(running[-1]+count)
        if len(times)>100000:
            raise ValueError('Use coarser bins for larger time spans')
    return degree,times,running

def choose(info,lo,hi,host):
    degree,times,running=info
    window=running[bisect_left(times,hi)]-running[bisect_left(times,lo)]
    return 'time' if 2*window<degree.get(host,0) else 'host'

def paths(db,seed,lo,hi,depth,strict,limit=4096):
    if depth not in (1,2):
        raise ValueError('Expected one or two event hops')
    work=[(seed,-1,())]
    reads=0
    for _ in range(depth):
        by_host={}
        stamps={}
        for host,_,_ in work:
            if host in by_host:
                continue
            events=[]
            for stamp,eid in stream(db,lo,hi,host):
                reads+=1
                if reads>limit:
                    raise ValueError('Candidate read budget exceeded')
                stamps[eid]=stamp
                events.append(eid)
            by_host[host]=events
        hosts={}
        postings=defaultdict(list)
        for eid,role,value in frontier(db,list(stamps)):
            if value not in hosts:
                hosts[value]=db.execute('SELECT k FROM dictionary WHERE value=?',(value,)).fetchone()[0]
            postings[eid].append((role,hosts[value]))
        follow=[]
        for host,last,history in work:
            for eid in by_host[host]:
                stamp=stamps[eid]
                if stamp<last or (strict and stamp==last) or any(row[0]==eid for row in history):
                    continue
                for role_a,current in postings[eid]:
                    if current!=host:
                        continue
                    for role_b,neighbor in postings[eid]:
                        if neighbor==host:
                            continue
                        follow.append((neighbor,stamp,history+((eid,role_a,role_b,neighbor),)))
                        if len(follow)>limit:
                            raise ValueError('Frontier result budget exceeded')
        work=follow
    return sorted(item[2] for item in work)

def fixtures():
    db=sqlite3.connect(':memory:')
    db.executescript(SCHEMA)
    db.executemany('INSERT INTO dictionary VALUES(?,?)',
      [(1,'s'),(2,'h1'),(3,'h2'),(4,'h3'),(5,'src_computer'),(6,'dst_computer')])
    db.executemany('INSERT INTO event VALUES (?,1,?,?,0,?,?)',
      [(10,1,5,bytes(32),b''),(11,2,5,bytes(32),b''),(12,3,6,bytes(32),b''),(13,4,7,bytes(32),b'')])
    db.executemany('INSERT INTO edge VALUES(?,?,?)',
      [(10,5,2),(10,6,3),(11,5,3),(11,6,4),(12,5,3),(12,6,4),(13,5,3),(13,6,4)])
    first=(10,'src_computer','dst_computer',3)
    second=(11,'src_computer','dst_computer',4)
    third=(12,'src_computer','dst_computer',4)
    assert paths(db,2,5,7,1,False)==[(first,)]
    assert paths(db,2,5,7,2,False)==[(first,second),(first,third)]
    assert paths(db,2,5,7,2,True)==[(first,third)]
    assert paths(db,2,7,8,2,True)==[]
    try:
        paths(db,2,5,7,2,False,limit=1)
    except ValueError:
        pass
    else:
        raise AssertionError('Expected budget rejection')
    db.close()

def main():
    fixtures()
    original=ROOT.parent/'EX18_Integrated_Compact/reference-857k.sqlite'
    expected=json.loads(original.with_suffix('.json').read_bytes())['sha256']
    assert digest(original)==expected
    rng=random.Random(301925)
    measurements=[]
    with snapshot(original) as db:
        started=time.perf_counter()
        info=stats(db)
        statistics_s=time.perf_counter()-started
        hosts=sorted(info[0],key=info[0].get)
        for j in range(35):
            group=j//7
            subset=hosts[group*len(hosts)//5:(group+1)*len(hosts)//5]
            host=hosts[-1] if j==34 else rng.choice(subset)
            lo=rng.randrange(3610,8800)
            hi=lo+[1,5,15,45,90,120,180][j%7]
            expected_rows=db.execute('SELECT time,k FROM event WHERE time>=? AND time<? '
                                      'AND k IN (SELECT e FROM edge WHERE v=?) ORDER BY time,k',(lo,hi,host)).fetchall()
            measured=[]
            variants=['host','time','auto','bounded_probe','statistics']
            for rep in range(3):
                for variant in variants[rep:]+variants[:rep]:
                    start=time.perf_counter()
                    plan=(select(db,lo,hi,host) if variant=='bounded_probe' else
                          choose(info,lo,hi,host) if variant=='statistics' else variant)
                    selection=time.perf_counter()-start
                    actual=list(stream(db,lo,hi,host,plan))
                    wall=time.perf_counter()-start
                    assert actual==expected_rows
                    measured.append(dict(variant=variant,plan=plan,elapsed_s=wall,selector_s=selection,repeat=rep))
            measurements.append(dict(window=[lo,hi],degree=info[0][host],rows=len(expected_rows),runs=measured))
    summary={v:[median(m['elapsed_s'] for m in r['runs'] if m['variant']==v) for r in measurements] for v in variants}
    atomic(ROOT/'refinements.json',dict(status='PASS',fixture='manual two-hop role and boundary vectors',
         statistics_cost_s=statistics_s,threshold='time-first if 2 * window event count < host incidences',
         measurement=measurements,median_case_s={k:median(v) for k,v in summary.items()},
         worst_case_median_s={k:max(v) for k,v in summary.items()},cache='OS-cache state uncontrolled'))

if __name__=='__main__':
    main()
