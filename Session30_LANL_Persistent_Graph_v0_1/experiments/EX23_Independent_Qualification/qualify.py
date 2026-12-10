"""Independent relational readback and a long-reader recovery trial."""
from contextlib import closing
import hashlib
import itertools
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import zlib

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
WRITER=ROOT.parent/'EX18_Integrated_Compact'
sys.path.insert(0,str(HERE))
from storage import atomic
from scale_up import digest

INPUTS=(('83k','EX06_Direct_Compact/83k-0.sqlite'),
        ('222k','EX06_Direct_Compact/222k-0.sqlite'),
        ('857k','EX07_Large_Compact/graph.sqlite'))

def read(path):
    return sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True)

def same(source,target,table,old,new):
    sql=f'''SELECT e.line,r.value,v.value FROM {table} AS p
        JOIN event AS e ON e.k=p.e JOIN dictionary AS r ON r.k=p.r
        JOIN dictionary AS v ON v.k=p.v WHERE e.source=?
        ORDER BY e.line,r.value,v.value'''
    return exact(source.execute(sql,(old,)),target.execute(sql,(new,)))

def exact(a,b):
    count=0
    for old,new in itertools.zip_longest(a,b):
        if old is None or new is None or old!=new:
            raise ValueError('Relational stream mismatch')
        count+=1
    return count

def decoded(db,source):
    for line,stamp,off,sha,blob in db.execute(
            'SELECT line,time,off,hash,raw FROM event WHERE source=? ORDER BY line',(source,)):
        raw=zlib.decompress(blob)
        if hashlib.sha256(raw).digest()!=sha:
            raise ValueError('Evidence hash mismatch')
        yield line,stamp,off,sha,raw

def audit(original,output,expected):
    started=time.perf_counter()
    if digest(output)!=expected['sha256'] or digest(original)!=expected['source_pin']:
        raise ValueError('Unverified input or output')
    with closing(read(original)) as a,closing(read(output)) as b:
        result={}
        for key,alias,kind in b.execute('SELECT k,alias,kind FROM source_map'):
            old=a.execute('SELECT k FROM dictionary WHERE value=?',(alias,)).fetchone()[0]
            count=exact(decoded(a,old),decoded(b,key))
            result[kind]={'events':count,'host_roles':same(a,b,'edge',old,key),
                          'auxiliary_roles':same(a,b,'auxiliary',old,key)}
        for table,field in (('event','events'),('edge','host_roles'),('auxiliary','auxiliary_roles')):
            matched=sum(r[field] for r in result.values())
            assert all(db.execute(f'SELECT count(*) FROM {table}').fetchone()==(matched,) for db in (a,b))
    return dict(by_source=result,elapsed_s=time.perf_counter()-started,output_sha256=expected['sha256'])

def concurrent():
    name='long-reader-83k'
    path=WRITER/f'{name}.sqlite'
    assert not path.exists()
    command=[sys.executable,'-B',str(WRITER/'integrated.py'),'83k',name]
    initial=subprocess.run([*command,'--fault','committed'],capture_output=True,text=True)
    assert initial.returncode==47,initial.stderr
    # Hold a snapshot while the actual writer reopens the file and applies the remainder.
    with closing(read(path)) as first:
        first.execute('BEGIN')
        assert first.execute('SELECT count(*) FROM event').fetchone()==(2000,)
        start=time.perf_counter()
        final=subprocess.run(command,capture_output=True,text=True)
        assert final.returncode==0,final.stderr
        assert first.execute('SELECT count(*) FROM event').fetchone()==(2000,)
        wal=path.with_suffix('.sqlite-wal')
        pinned=wal.stat().st_size
        with closing(read(path)) as second:
            assert second.execute('SELECT count(*) FROM event').fetchone()==(83775,)
        elapsed=time.perf_counter()-start
    with closing(sqlite3.connect(path)) as db:
        checkpoint=db.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()
        assert checkpoint==(0,0,0)
    record=json.loads(path.with_suffix('.json').read_bytes())
    # Last connection close changes physical WAL state. Final logical audit anchors both files.
    record['sha256']=digest(path)
    audit(ROOT.parent/INPUTS[0][1],path,record)
    return dict(old_snapshot=2000,new_snapshot=83775,pinned_wal_bytes=pinned,
                replay_and_validation_s=elapsed,checkpoint=checkpoint,final_sha256=record['sha256'])

def main():
    report=ROOT/'independent.json'
    if report.exists():
        raise FileExistsError(report)
    measured={}
    for label,relative in INPUTS:
        path=WRITER/f'reference-{label}.sqlite'
        expected=json.loads(path.with_suffix('.json').read_bytes())
        measured[label]=audit(ROOT.parent/relative,path,expected)
    atomic(ROOT/'audit.json',dict(status='PASS',cases=measured,
        scope='Independent table-to-table streams against the sealed historically verified snapshots.'))
    atomic(report,dict(status='PASS',audit='audit.json',reader=concurrent()))

if __name__=='__main__':
    main()
