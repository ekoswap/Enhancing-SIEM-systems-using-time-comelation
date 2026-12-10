"""Audit restored evidence exhaustively and reconcile canonical IDs across exports."""
from contextlib import closing
import hashlib
import itertools
from pathlib import Path
import zlib

from qualify import HERE, ROOT, WRITER, atomic, audit, digest, read

def rows(db,source,lo,hi):
    return db.execute('SELECT e.line,e.time,e.off,e.hash,e.raw FROM event e JOIN dictionary d ON d.k=e.source '
                      'WHERE d.value=? AND e.time>=? AND e.time<? ORDER BY e.line',(source,lo,hi))

def main():
    report=ROOT/'restore-and-alias.json'
    if report.exists():
        raise FileExistsError(report)
    restored=ROOT.parent/'EX21_Integrated_Partitions/restored-222k.sqlite'
    expected={'sha256':digest(restored),'source_pin':digest(ROOT.parent/'EX06_Direct_Compact/222k-0.sqlite')}
    restored_audit=audit(ROOT.parent/'EX06_Direct_Compact/222k-0.sqlite',restored,expected)
    matched={}
    with closing(read(WRITER/'reference-83k.sqlite')) as a,closing(read(WRITER/'reference-222k.sqlite')) as b:
        for carrier,kind,old_alias in a.execute('SELECT d.value,m.kind,m.alias FROM source_map m JOIN dictionary d ON d.k=m.k'):
            new_alias=b.execute('SELECT m.alias FROM source_map m JOIN dictionary d ON d.k=m.k WHERE d.value=?',
                                (carrier,)).fetchone()[0]
            assert old_alias!=new_alias
            sequence=hashlib.sha256()
            count=0
            for old,new in itertools.zip_longest(rows(a,carrier,95,600),rows(b,carrier,95,600)):
                assert old is not None and new is not None and old[:4]==new[:4]
                assert zlib.decompress(old[-1])==zlib.decompress(new[-1])
                sequence.update(f'{carrier}:line:{old[0]}\n'.encode())
                count+=1
            matched[kind]=dict(count=count,canonical_id_sequence_sha256=sequence.hexdigest())
    assert sum(x['count'] for x in matched.values())==83775
    atomic(report,dict(status='PASS',restored=restored_audit,overlap=matched,
           scope='Historical exported IDs remain distinct. Identical canonical memberships on two verified exports.'))

if __name__=='__main__':
    main()
