"""V1 positional LANL feature mapping. The literal evidence stays intact."""
import csv
import hashlib
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
PRIOR = HERE.parent / 'Session29_LANL_Graph_Schema_Benchmarks_v0_1'
INPUT = PRIOR / 'experiments/EX04_Engineering_Extraction'
FIELDS = {
    'auth': 'timestamp src_user dst_user src_computer dst_computer auth_type logon_type auth_orientation result'.split(),
    'proc': 'timestamp user computer process_name action'.split(),
    'dns': 'timestamp src_computer resolved_computer'.split(),
    'flows': 'timestamp duration src_computer src_port dst_computer dst_port protocol packet_count byte_count'.split(),
}
HOST = frozenset(('src_computer', 'dst_computer', 'computer', 'resolved_computer'))
AUXILIARY = frozenset(('src_user', 'dst_user', 'user', 'process_name'))
NUMERIC = frozenset(('timestamp', 'duration', 'protocol', 'packet_count', 'byte_count'))
MEANING = dict(zip(
    'timestamp src_user dst_user src_computer dst_computer auth_type logon_type auth_orientation result user computer process_name action resolved_computer duration src_port dst_port protocol packet_count byte_count'.split(),
    ('Elapsed source seconds', 'Source account token', 'Destination account token',
     'Source computer token', 'Destination computer token', 'Authentication mechanism',
     'Logon category', 'Authentication orientation', 'Authentication result',
     'Process account token', 'Computer recording the process', 'Process name token',
     'Process start or end action', 'Computer resolved by DNS', 'Flow duration',
     'Source port token', 'Destination port token', 'Protocol number',
     'Packet count', 'Byte count'), strict=True))


def parse(source, raw):
    fields = dict(zip(FIELDS[source], raw.decode('utf-8').rstrip('\r\n').split(','), strict=True))
    time = int(fields['timestamp'])
    if time < 0:
        raise ValueError('Negative timestamp')
    return time, fields, [(k, v) for k, v in fields.items() if k in HOST and v not in ('', '?')], [
        (k, v) for k, v in fields.items() if k in AUXILIARY and v not in ('', '?')]


def records(source):
    manifest = json.loads((INPUT / f'{source}.manifest.json').read_bytes())
    with (INPUT / f'{source}.jsonl').open('rb') as stream:
        if hashlib.file_digest(stream, 'sha256').hexdigest() != manifest['sha256']:
            raise ValueError('Source extract changed')
        stream.seek(0)
        previous_line = 0
        previous_end = 0
        for line in stream:
            row = json.loads(line)
            raw = row['raw'].encode()
            timestamp, fields, hosts, auxiliary = parse(source, raw)
            if (hashlib.sha256(raw).hexdigest() != row['raw_sha256'] or
                timestamp != row['timestamp'] or not 95 <= timestamp < 600 or
                row['line'] <= previous_line or row['decoded_offset'] < previous_end):
                raise ValueError('Evidence invariant failed')
            previous_line = row['line']
            previous_end = row['decoded_offset'] + len(raw)
            eid = f"engineering:{source}:{manifest['sha256']}:line:{row['line']}"
            yield (eid, source, timestamp, row['line'], row['decoded_offset'],
                   row['raw_sha256'], raw), hosts, auxiliary


def validate():
    for source in FIELDS:
        observed = hashlib.sha256()
        count = 0
        for event, hosts, aux in records(source):
            separate = next(csv.reader([event[-1].decode()], quoting=csv.QUOTE_NONE, strict=True))
            oracle = dict(zip(FIELDS[source], separate, strict=True))
            if hosts != [(k, oracle[k]) for k in FIELDS[source] if k in HOST and oracle[k] not in ('', '?')]:
                raise ValueError('Host role mismatch')
            if aux != [(k, oracle[k]) for k in FIELDS[source] if k in AUXILIARY and oracle[k] not in ('', '?')]:
                raise ValueError('Auxiliary role mismatch')
            observed.update(event[-1])
            count += 1
        sealed = json.loads((PRIOR / 'experiments/EX07_Independent_Prefix_Validation' /
                             f'{source}.json').read_bytes())
        if (count, observed.hexdigest()) != (sealed['count'], sealed['admitted_sequence_sha256']):
            raise ValueError('Independent prefix proof mismatch')
        print(source, count, flush=True)


def matrix():
    with (HERE / 'LANL_FEATURE_MAPPING_MATRIX.csv').open('w', encoding='utf-8', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(['source', 'ordinal', 'field', 'meaning', 'type', 'normalization', 'placement',
                         'missing', 'evidence', 'analysis', 'identity_scope'])
        for source, fields in FIELDS.items():
            for position, field in enumerate(fields, 1):
                placement = ('Event.time' if field == 'timestamp' else
                             'Host + Event-to-Host role' if field in HOST else
                             'role-aware auxiliary posting' if field in AUXILIARY else 'evidence metadata')
                writer.writerow([source, position, field, MEANING[field],
                                 'integer token' if field in NUMERIC else 'literal string',
                                 'parse nonnegative integer and preserve literal' if field == 'timestamp' else
                                 'preserve exact literal UTF-8 token',
                                 placement, 'reject invalid time' if field == 'timestamp' else
                                 'preserve empty and ?; omit unknown participant posting',
                                 'raw bytes, export ID, physical line, decoded offset, raw SHA-256',
                                 'temporal and security feature candidate',
                                 'literal LANL namespace; physical or causal match unproven'])


if __name__ == '__main__':
    validate()
    matrix()
