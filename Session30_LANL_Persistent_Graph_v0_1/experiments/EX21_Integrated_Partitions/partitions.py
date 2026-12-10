"""Read-only partition generations on verified integrated interval stores."""
from contextlib import ExitStack, closing
import heapq
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import zlib

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
sys.path[:0]=[str(HERE),str(ROOT.parent/'EX19_Integrated_Retrieval')]
from scale_up import digest
from storage import atomic
from retrieval import snapshot

SPEC=(('reference-222k',95,1500,222939),('reference-857k',3608,9000,857059))

def generation(n):
    rows=[]
    for name,lo,hi,count in SPEC[:n]:
        path=ROOT.parent/'EX18_Integrated_Compact'/f'{name}.sqlite'
        metrics=json.loads(path.with_suffix('.json').read_bytes())
        assert digest(path)==metrics['sha256'] and metrics['events']==count
        rows.append(dict(path=path.relative_to(HERE).as_posix(),sha256=metrics['sha256'],
                         lo=lo,hi=hi,events=count))
    return dict(generation=n,partitions=rows)

def publish(root,n,point=None):
    value=generation(n)
    if point=='before':
        os._exit(47)
    atomic(root/'catalog.json',value)
    if point=='after':
        os._exit(47)

class Reader:
    def __init__(self,path,stack):
        self.catalog=json.loads(path.read_bytes())
        self.db=[]
        previous=-1
        for partition in self.catalog['partitions']:
            p=(HERE/partition['path']).resolve()
            assert p.is_relative_to(ROOT.parent.resolve()) and digest(p)==partition['sha256']
            assert previous<=partition['lo']<partition['hi']
            previous=partition['hi']
            self.db.append((partition,stack.enter_context(snapshot(p))))

    def window(self,lo,hi):
        if hi<lo:
            raise ValueError('Invalid window')
        queries=[]
        for p,db in self.db:
            if p['lo']<hi and lo<p['hi']:
                queries.append(db.execute('SELECT e.time,d.value,e.line FROM event e JOIN dictionary d ON d.k=e.source '
                    'WHERE e.time>=? AND e.time<? ORDER BY e.time,d.value,e.line',(lo,hi)))
        yield from heapq.merge(*queries)

    def evidence(self,source,line):
        matches=[]
        for _,db in self.db:
            hit=db.execute('SELECT e.hash,e.raw,e.off FROM event e JOIN dictionary d ON d.k=e.source '
                           'WHERE d.value=? AND e.line=?',(source,line)).fetchone()
            if hit is not None:
                matches.append(hit)
        if len(matches)!=1:
            raise ValueError('Expected exactly one authoritative record')
        sha,raw,off=matches[0]
        return sha,zlib.decompress(raw),off

def assert_manifest_unique(partitions):
    left,right=[(HERE/p['path']).resolve().as_uri()+'?mode=ro' for p in partitions]
    with closing(sqlite3.connect(left,uri=True)) as db:
        db.execute('ATTACH DATABASE ? AS next',(right,))
        shared=db.execute('SELECT d.value FROM main.source_map m JOIN main.dictionary d ON d.k=m.k '
                          'INTERSECT SELECT d.value FROM next.source_map m JOIN next.dictionary d ON d.k=m.k').fetchall()
        assert len(shared)==4
        for source, in shared:
            found=db.execute('SELECT 1 FROM main.event a JOIN next.event b ON b.line=a.line '
                'WHERE a.source=(SELECT k FROM main.dictionary WHERE value=?) '
                'AND b.source=(SELECT k FROM next.dictionary WHERE value=?) LIMIT 1',(source,source)).fetchone()
            assert found is None

def main():
    report=ROOT/'partitions.json'
    if report.exists():
        raise FileExistsError(report)
    publish(ROOT,1)
    times=[]
    with ExitStack() as stack:
        old=Reader(ROOT/'catalog.json',stack)
        for point,expected in (('before',1),('after',2)):
            start=time.perf_counter()
            task=subprocess.run([sys.executable,'-B',__file__,'worker',point])
            assert task.returncode==47
            assert json.loads((ROOT/'catalog.json').read_bytes())['generation']==expected
            times.append(dict(point=point,observed=expected,elapsed_s=time.perf_counter()-start))
        assert not list(old.window(3608,9000))
        new=Reader(ROOT/'catalog.json',stack)
        assert not list(new.window(1500,3608))
        first=next(new.window(3608,9000))
        assert first[0]>=3608 and new.evidence(first[1],first[2])[1]
        assert_manifest_unique(new.catalog['partitions'])
        start=time.perf_counter()
        count=sum(1 for _ in new.window(95,9000))
        elapsed=time.perf_counter()-start
        assert count==1079998
    # SQLite backup of an already sealed partition. Validate logical data, not file layout bytes.
    p=generation(1)['partitions'][0]
    target=ROOT/'restored-222k.sqlite'
    if target.exists():
        raise FileExistsError(target)
    start=time.perf_counter()
    with closing(sqlite3.connect((HERE/p['path']).resolve().as_uri()+'?mode=ro',uri=True)) as src, closing(sqlite3.connect(target)) as dst:
        src.backup(dst)
    backup_time=time.perf_counter()-start
    with closing(sqlite3.connect(target)) as db:
        assert db.execute('PRAGMA integrity_check').fetchone()==('ok',)
        assert db.execute('SELECT count(*) FROM event').fetchone()==(222939,)
        assert db.execute('SELECT sum(n) FROM cursor').fetchone()==(222939,)
    atomic(report,dict(status='PASS',events=count,gap=[1500,3608],cross_gap_stream_s=elapsed,
          publication=times,backup_s=backup_time,backup_sha256=digest(target),backup_bytes=target.stat().st_size,
          scope='Disjoint authorized time partitions, references to integrated frozen stores. Process exit only.'))

if __name__=='__main__':
    if len(sys.argv)>1:
        publish(ROOT,2,sys.argv[2])
    else:
        main()
