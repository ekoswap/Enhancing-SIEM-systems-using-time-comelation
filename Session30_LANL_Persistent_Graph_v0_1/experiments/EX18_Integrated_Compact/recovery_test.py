"""Fail-stop and corruption qualification through the integrated importer CLI."""
import json
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

from integrated import ROOT, atomic, read_only, digest

def run(name, *args):
    return subprocess.run([sys.executable,'-B',str(ROOT/'integrated.py'),'83k',name,*args],
                          capture_output=True,text=True)

def main():
    report=ROOT/'recovery.json'
    if report.exists():
        raise FileExistsError(report)
    finished=[]
    for phase in ('before_batch','validated','event','roles','cursor','committed'):
        name='crash-'+phase.replace('_','-')
        path=ROOT/f'{name}.sqlite'
        assert not path.exists()
        early=run(name,'--fault',phase)
        assert early.returncode==47,(phase,early.stderr)
        with read_only(path) as db:
            saved=db.execute('SELECT count(*) FROM event').fetchone()[0]
            count=db.execute('SELECT sum(n) FROM cursor').fetchone()[0]
            assert saved==count==(2000 if phase=='committed' else 0)
        start=time.perf_counter()
        final=run(name)
        assert final.returncode==0,final.stderr
        metrics=json.loads(path.with_suffix('.json').read_bytes())
        assert metrics['events']==83775 and metrics['sha256']==digest(path)
        finished.append(dict(phase=phase,retained=saved,recovery_and_validation_s=time.perf_counter()-start))
    failures=[]
    mutations={
        'stale-cursor':'UPDATE cursor SET n=n+1 WHERE k=(SELECT min(k) FROM cursor)',
        'alias':'UPDATE source_map SET alias=alias||\'x\' WHERE k=(SELECT min(k) FROM source_map)',
        'source-pin':"UPDATE metadata SET input='different'",
        'event-digest':"UPDATE event SET hash=zeroblob(32) WHERE k=(SELECT min(k) FROM event)",
        'missing-role':'DELETE FROM edge WHERE e=(SELECT min(e) FROM edge)',
        'extra-role':'INSERT INTO edge SELECT min(k),999999,999999 FROM event',
    }
    for name,sql in mutations.items():
        path=ROOT/f'invalid-{name}.sqlite'
        assert not path.exists()
        source=read_only(ROOT/'reference-83k.sqlite')
        target=sqlite3.connect(path)
        source.backup(target)
        source.close()
        target.execute(sql)
        target.commit()
        target.close()
        rejected=run('invalid-'+name)
        assert rejected.returncode!=0 and 'ValueError' in rejected.stderr,rejected.stderr
        assert not path.with_suffix('.json').exists()
        failures.append(dict(case=name,error=rejected.stderr.splitlines()[-1],sha256=digest(path)))
    atomic(report,dict(status='PASS',interruptions=finished,rejected=failures,
          scope='Faults through actual importer on sealed 83k input. Process exit only.'))

if __name__=='__main__':
    main()
