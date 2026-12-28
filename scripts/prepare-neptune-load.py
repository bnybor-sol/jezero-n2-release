#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Convert a frozen N2 BerkeleyDB export to typed Neptune CSV and a load manifest."""
import argparse
from contextlib import closing
import csv
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

TYPES = {
    'String': 'String', 'Boolean': 'Bool', 'Byte': 'Byte', 'Short': 'Short',
    'Integer': 'Int', 'Long': 'Long', 'Float': 'Float', 'Double': 'Double',
}
INTEGER_BITS = {'Byte': 8, 'Short': 16, 'Integer': 32, 'Long': 64}


def digest(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def compact(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def field_value(kind, value):
    if kind == 'String' and isinstance(value, str):
        return value
    if kind == 'Boolean' and isinstance(value, bool):
        return 'true' if value else 'false'
    if kind in INTEGER_BITS and type(value) is int:
        bits = INTEGER_BITS[kind]
        if -(1 << (bits-1)) <= value < (1 << (bits-1)):
            return str(value)
    if kind in ('Float', 'Double') and type(value) in (int, float) and math.isfinite(value):
        return repr(float(value))
    raise ValueError(f'Value does not fit native type {kind}')


def inspect_record(row, namespace):
    kind = row.get('kind')
    if kind not in ('vertex', 'edge'):
        raise ValueError('Unknown record kind')
    valid_id = re.compile(re.escape(namespace)+r'[a-f0-9]{64}')
    for key in ('id',) if kind == 'vertex' else ('id', 'out', 'in'):
        if not valid_id.fullmatch(row[key]):
            raise ValueError(f'Invalid qualified {key}')
    valid_name = re.compile(re.escape(namespace)+r'[A-Za-z0-9_]+')
    if not valid_name.fullmatch(row['label']):
        raise ValueError('Invalid physical label')
    properties = row['properties']
    schema = {}
    for key, values in properties.items():
        if not valid_name.fullmatch(key) or not values:
            raise ValueError(f'Invalid property name or empty property {key}')
        java_type = values[0][0]
        if java_type not in TYPES or any(t != java_type for t, _ in values):
            raise ValueError(f'Mixed or unsupported native types for {key}')
        if kind == 'edge' and len(values) != 1:
            raise ValueError(f'Edge property {key} has multiple values')
        for _, value in values:
            field_value(java_type, value)
        if len({compact(value) for _, value in values}) != len(values):
            raise ValueError(f'Duplicate values for {key}')
        multiple = kind == 'vertex' and (len(values)>1 or key == namespace+'lookup_key')
        schema[key] = TYPES[java_type], multiple
    def string_property(name):
        values = properties.get(namespace+name)
        if values is None:
            return None
        if len(values) != 1 or values[0][0] != 'String':
            raise ValueError(f'Invalid string field {name}')
        return values[0][1]
    if (string_property('namespace') != namespace
            or string_property('node_id' if kind=='vertex' else 'edge_id') != row['id']):
        raise ValueError('Physical identity and stored identity disagree')
    owner = string_property('write_owner')
    if owner is not None and not valid_id.fullmatch(owner):
        raise ValueError('Invalid write-owner identity')
    phase = string_property('write_phase') if row['label'] == namespace+'write_operation' else None
    if row['label'] == namespace+'write_operation' and phase not in (
            'writer', 'committed', 'in_progress', 'rolled_back', 'rolling_back'):
        raise ValueError('Unknown historical write phase')
    keep = row['label'] != namespace+'control' and phase in (None, 'committed')
    return owner, phase, keep, schema


def read_export(archive, db):
    db.execute('CREATE TABLE records (kind TEXT, id TEXT, label TEXT, src TEXT, dst TEXT, '
               'owner TEXT, phase TEXT, keep INTEGER, row TEXT, schema TEXT, PRIMARY KEY(kind,id))')
    counts = {'vertex':0, 'edge':0}
    with gzip.open(archive, 'rt', encoding='utf-8', newline='') as stream:
        header = json.loads(next(stream))
        namespace = header['namespace']
        if header.get('format') != 'n2-berkeley-export-v1' or not re.fullmatch(
                r'sol_n2_|n2_probe_[a-f0-9]{12}_', namespace):
            raise ValueError('Expected a Sol export or synthetic qualification export')
        for line in stream:
            row = json.loads(line)
            if row.get('kind') == 'complete':
                if (row.get('vertices') != counts['vertex'] or row.get('edges') != counts['edge']
                        or next(stream,None) is not None):
                    raise ValueError('Invalid exporter trailer or unexpected trailing records')
                break
            owner, phase, keep, schema = inspect_record(row, namespace)
            kind = row['kind']
            db.execute('INSERT INTO records VALUES (?,?,?,?,?,?,?,?,?,?)',
                       (kind,row['id'],row['label'],row.get('out'),row.get('in'),owner,phase,
                        keep,compact(row),compact(schema)))
            counts[kind] += 1
        else:
            raise ValueError('Exporter completion record missing')
    db.execute('CREATE INDEX selection ON records(keep,kind,label,id)')
    bad_owner = db.execute("""
        SELECT a.id FROM records a LEFT JOIN records o ON o.kind='vertex' AND o.id=a.owner
        WHERE a.keep=1 AND a.owner IS NOT NULL AND (o.id IS NULL OR o.label != ?) LIMIT 1
    """, (namespace+'write_operation',)).fetchone()
    if bad_owner:
        raise ValueError(f'Missing historical write owner for {bad_owner[0]}')
    db.execute("""
        UPDATE records SET keep=0 WHERE keep=1 AND owner IN
        (SELECT id FROM records WHERE kind='vertex' AND label=? AND phase!='committed')
    """, (namespace+'write_operation',))
    bad_edge = db.execute("""
        SELECT e.id FROM records e
        LEFT JOIN records a ON a.kind='vertex' AND a.id=e.src AND a.keep=1
        LEFT JOIN records b ON b.kind='vertex' AND b.id=e.dst AND b.keep=1
        WHERE e.kind='edge' AND e.keep=1 AND (a.id IS NULL OR b.id IS NULL) LIMIT 1
    """).fetchone()
    if bad_edge:
        raise ValueError(f'Kept relationship has an unavailable endpoint: {bad_edge[0]}')
    db.commit()
    return namespace, counts


def write_csv(db, dest):
    files = []
    groups = db.execute('SELECT DISTINCT kind,label FROM records WHERE keep=1 ORDER BY kind,label')
    for kind, label in groups:
        args = (kind, label)
        match = ' WHERE keep=1 AND kind=? AND label=? ORDER BY id'
        columns = {}
        for (text,) in db.execute('SELECT schema FROM records'+match, args):
            for key,(native,multiple) in json.loads(text).items():
                current, prior_multiple = columns.get(key,(native,False))
                if current != native:
                    raise ValueError(f'Incompatible CSV column types for {key} under {label}')
                columns[key] = native, multiple or prior_multiple
        names = sorted(columns)
        header = ['~id','~label'] if kind=='vertex' else ['~id','~from','~to','~label']
        for name in names:
            native, multiple = columns[name]
            cardinality = ('(set)' if multiple else '(single)') if kind=='vertex' else ''
            header.append(f'{name}:{native}{cardinality}')
        path = dest / f'{kind}-{label}.csv'
        records = lines = 0
        with path.open('w', encoding='utf-8', newline='') as stream:
            # Empty quoted strings and absent unquoted fields have distinct meanings.
            writer = csv.writer(stream, quoting=csv.QUOTE_NOTNULL)
            writer.writerow(header)
            for (text,) in db.execute('SELECT row FROM records'+match,args):
                row = json.loads(text)
                fixed = [row['id'],label] if kind=='vertex' else [row['id'],row['out'],row['in'],label]
                fields = [[field_value(t,v) for t,v in row['properties'].get(name,[])] for name in names]
                # A scalar set column accepts one value per row. Repeated vertex IDs
                # add set members without treating semicolons inside strings as delimiters.
                for index in range(max([1]+[len(cells) for cells in fields])):
                    writer.writerow(fixed+[cells[index] if index<len(cells) else None for cells in fields])
                    lines += 1
                records += 1
        files.append(dict(name=path.name, kind=kind, records=records, rows=lines,
                          bytes=path.stat().st_size, sha256=digest(path)))
    return files


def prepare(archive, output):
    if output.exists() or output.is_symlink():
        raise FileExistsError('Prepared load directory already exists')
    if not hasattr(csv, 'QUOTE_NOTNULL'):
        raise RuntimeError('Python 3.12+ is required for lossless empty fields')
    temporary = Path(tempfile.mkdtemp(dir=output.parent, prefix='.n2-load-'))
    try:
        with closing(sqlite3.connect(temporary/'inventory.sqlite')) as db:
            namespace, counts = read_export(archive, db)
            csv_dir = temporary/'csv'
            csv_dir.mkdir()
            files = write_csv(db, csv_dir)
            if not files:
                raise ValueError('Export contains no loadable records')
            with (temporary/'expected.jsonl.gz').open('wb') as raw, gzip.GzipFile(
                    filename='', mode='wb', fileobj=raw, mtime=0) as expected:
                for (row,) in db.execute('SELECT row FROM records WHERE keep=1 ORDER BY kind,id'):
                    expected.write((row+'\n').encode('utf-8'))
        (temporary/'inventory.sqlite').unlink()
        manifest = dict(format='n2-neptune-load-v1', namespace=namespace, export_sha256=digest(archive),
                        export_records=counts, records={k: sum(f['records'] for f in files if f['kind']==k)
                                                       for k in counts},
                        expected_sha256=digest(temporary/'expected.jsonl.gz'), files=files)
        (temporary/'manifest.json').write_text(compact(manifest)+'\n', encoding='utf-8')
        # Rename produces a complete artifact. An occupied directory is refused.
        if output.exists():
            raise FileExistsError(output)
        os.rename(temporary, output)
        return manifest
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('archive',type=Path)
    parser.add_argument('output',type=Path)
    args = parser.parse_args()
    print(compact(prepare(args.archive, args.output)))
