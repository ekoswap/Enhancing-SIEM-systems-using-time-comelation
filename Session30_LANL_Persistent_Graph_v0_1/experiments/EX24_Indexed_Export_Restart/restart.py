"""Indexed restart on an authorized derived gzip, with original position mapping."""
from contextlib import closing
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import time
import zlib

ROOT=Path(__file__).resolve().parent
HERE=ROOT.parent.parent
sys.path[:0]=[str(HERE),str(ROOT.parent/'EX13_Indexed_Gzip/deps')]
import indexed_gzip
from scale_up import digest
from storage import atomic

SOURCE=ROOT.parent/'EX18_Integrated_Compact/reference-83k.sqlite'
CARRIER=ROOT/'authorized-auth-export.gz'
INDEX=ROOT/'authorized-auth-export.gzidx'
MANIFEST=ROOT/'restart-manifest.json'

def source_db():
    return sqlite3.connect(SOURCE.resolve().as_uri()+'?mode=ro',uri=True)

def build():
    if any(p.exists() for p in (CARRIER,INDEX,MANIFEST)):
        raise FileExistsError('Retain earlier export artifacts')
    pin=json.loads(SOURCE.with_suffix('.json').read_bytes())['sha256']
    assert digest(SOURCE)==pin
    anchors=[]
    start=time.perf_counter()
    offset=count=0
    with closing(source_db()) as db,CARRIER.open('xb') as f,gzip.GzipFile(
            filename='',fileobj=f,mode='wb',mtime=0) as writer:
        key,carrier=db.execute("SELECT m.k,d.value FROM source_map m JOIN dictionary d ON d.k=m.k WHERE kind='auth'").fetchone()
        for line,off,sha,compressed in db.execute('SELECT line,off,hash,raw FROM event WHERE source=? ORDER BY line',(key,)):
            raw=zlib.decompress(compressed)
            assert hashlib.sha256(raw).digest()==sha
            if count%8192==0:
                anchors.append(dict(derived_offset=offset,original_offset=off,original_line=line,
                                    canonical_id=f'{carrier}:line:{line}',sha256=sha.hex()))
            writer.write(raw)
            offset+=len(raw)
            count+=1
    export_s=time.perf_counter()-start
    start=time.perf_counter()
    temp=INDEX.with_suffix('.tmp')
    with CARRIER.open('rb') as carrier,indexed_gzip.IndexedGzipFile(fileobj=carrier,spacing=2**18) as g:
        g.build_full_index()
        with temp.open('wb') as out:
            g.export_index(fileobj=out)
    temp.rename(INDEX)
    index_s=time.perf_counter()-start
    atomic(MANIFEST,dict(source_sha256=pin,carrier_sha256=digest(CARRIER),index_sha256=digest(INDEX),
         events=count,derived_decoded_bytes=offset,derived_gzip_bytes=CARRIER.stat().st_size,
         index_bytes=INDEX.stat().st_size,export_s=export_s,index_s=index_s,anchors=anchors))

def verify():
    manifest=json.loads(MANIFEST.read_bytes())
    for path,field in ((SOURCE,'source_sha256'),(CARRIER,'carrier_sha256'),(INDEX,'index_sha256')):
        if digest(path)!=manifest[field]:
            raise ValueError(f'Pin mismatch for {path.name}')
    measurements=[]
    with closing(source_db()) as db:
        source=db.execute("SELECT k FROM source_map WHERE kind='auth'").fetchone()[0]
        for marker in manifest['anchors']:
            raw=db.execute('SELECT raw,off FROM event WHERE source=? AND line=?',
                           (source,marker['original_line'])).fetchone()
            expected=zlib.decompress(raw[0])
            assert raw[1]==marker['original_offset']
            result=dict(marker=marker)
            for mode in ('sequential','indexed'):
                samples=[]
                for _ in range(3):
                    t=time.perf_counter()
                    if mode=='indexed':
                        with CARRIER.open('rb') as f,INDEX.open('rb') as idx,indexed_gzip.IndexedGzipFile(
                                fileobj=f,auto_build=False) as g:
                            g.import_index(fileobj=idx)
                            g.seek(marker['derived_offset'])
                            got=g.readline()
                    else:
                        with gzip.open(CARRIER,'rb') as g:
                            g.seek(marker['derived_offset'])
                            got=g.readline()
                    samples.append(time.perf_counter()-t)
                    assert got==expected and hashlib.sha256(got).hexdigest()==marker['sha256']
                result[mode+'_s']=samples
            measurements.append(result)
    assert hashlib.sha256(INDEX.read_bytes()+b'altered').hexdigest()!=manifest['index_sha256']
    atomic(ROOT/'restart.json',dict(status='PASS',measurements=measurements,
         scope='Derived AUTH gzip only. Original offsets and physical lines reconstructed via certified source DB mapping; original compressed carrier untouched.'))

if __name__=='__main__':
    if len(sys.argv)>1:
        verify()
    else:
        build()
        subprocess.run([sys.executable,'-B',__file__,'verify'],check=True)
