"""Reject a syntactically valid retransmission with a conflicting source locator."""
from contextlib import closing
import sqlite3

from paced import ROOT, acknowledge, atomic, digest, setup

def main():
    path=ROOT/'locator-conflict.sqlite'
    rows,_=setup(path)
    original=rows[:2]
    with closing(sqlite3.connect(path)) as db:
        db.execute('PRAGMA synchronous=FULL')
        acknowledge(db,original)
        altered=list(original[0])
        altered[2]+=1
        try:
            acknowledge(db,[tuple(altered)])
        except ValueError as error:
            assert str(error)=='Conflicting durable retransmission'
        else:
            raise AssertionError('Conflicting locator accepted')
        assert db.execute('SELECT * FROM pending ORDER BY line').fetchall()==original
    atomic(ROOT/'locator-conflict.json',dict(status='PASS',retained=2,sha256=digest(path),
         scope='Matching raw bytes and digest at a different decoded offset rejected before application.'))

if __name__=='__main__':
    main()
