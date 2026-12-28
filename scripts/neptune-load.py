#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Stage immutable Neptune CSV and check exact candidate addresses on its writer."""
import argparse
import base64
import gzip
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

NUMBERS = {
    'gx:Byte':'Byte', 'g:Byte':'Byte', 'gx:Int16':'Short', 'g:Int16':'Short',
    'g:Int32':'Integer', 'g:Int64':'Long', 'g:Float':'Float', 'g:Double':'Double',
}
MAX_ROWS = 64
MAX_BATCH_BYTES = 1_000_000


def sha(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False)


def aws(args, *command):
    p = subprocess.run(['aws','--profile',args.profile,'--region',args.region,
                        '--no-cli-pager',*command],capture_output=True,text=True)
    return p


def require_success(result):
    if result.returncode:
        raise RuntimeError(result.stderr.strip())
    return json.loads(result.stdout)


def invoke(args, function, event):
    with tempfile.TemporaryDirectory(prefix='n2-loader-rpc-') as directory:
        path = Path(directory)/'response.json'
        response = require_success(aws(args,'lambda','invoke','--function-name',function,
                                      '--cli-binary-format','raw-in-base64-out',
                                      '--payload',canonical(event),str(path)))
        value = json.loads(path.read_bytes())
    if response.get('FunctionError') or 'executor_error' in value:
        message = value.get('errorMessage',value.get('executor_error','Unknown executor error'))
        raise RuntimeError(f'Neptune executor failed: {message}')
    return value


def artifact(path):
    manifest = json.loads((path/'manifest.json').read_bytes())
    if (manifest.get('format') != 'n2-neptune-load-v1'
            or not re.fullmatch(r'sol_n2_|n2_probe_[a-f0-9]{12}_',manifest['namespace'])
            or sha(path/'expected.jsonl.gz') != manifest['expected_sha256']):
        raise ValueError('Prepared load manifest or expected inventory is invalid')
    return manifest


def upload(args):
    root = args.directory
    manifest = artifact(root)
    stem = 'n2-load/' + sha(root/'manifest.json') + '/'
    files = []
    for row in manifest['files']:
        name = row['name']
        if not re.fullmatch(r'(vertex|edge)-[A-Za-z0-9_]+\.csv',name):
            raise ValueError('Invalid staged CSV name')
        path = root/'csv'/name
        if sha(path) != row['sha256'] or path.stat().st_size != row['bytes']:
            raise ValueError(f'Staged CSV differs from its manifest: {name}')
        files.append((stem+'csv/'+name,path,row['sha256']))
    files.append((stem+'manifest.json', root/'manifest.json', sha(root/'manifest.json')))
    for key,path,digest in files:
        expected = base64.b64encode(bytes.fromhex(digest)).decode()
        verification = ['s3api','head-object','--bucket',args.bucket,'--key',key,
                        '--checksum-mode','ENABLED']
        old = aws(args,*verification)
        if old.returncode:
            if '(404)' not in old.stderr and 'Not Found' not in old.stderr:
                raise RuntimeError(old.stderr.strip())
            # A retry after an uncertain upload only verifies immutable bytes.
            result = aws(args,'s3api','put-object','--bucket',args.bucket,'--key',key,
                         '--body',str(path),'--if-none-match','*','--checksum-sha256',expected)
            if result.returncode and 'PreconditionFailed' not in result.stderr:
                raise RuntimeError(result.stderr.strip())
        if require_success(aws(args,*verification)).get('ChecksumSHA256') != expected:
            raise ValueError(f'S3 checksum differs for {key}')
    found = require_success(aws(args,'s3api','list-objects-v2','--bucket',args.bucket,
                                '--prefix',stem+'csv/'))
    if {row['Key'] for row in found.get('Contents',[])} != {key for key,_,_ in files[:-1]}:
        raise ValueError('S3 CSV prefix has missing or extra objects')
    return {'load':stem.split('/')[1], 'bucket':args.bucket, 'files':len(files)-1}


def unwrap(value):
    return value.get('@value',value) if isinstance(value,dict) else value


def map_entries(value):
    body = unwrap(value)
    if not isinstance(body,list) or len(body)%2:
        raise ValueError('Expected a GraphSON map')
    return {unwrap(k):v for k,v in zip(body[::2],body[1::2])}


def typed_property(raw):
    if type(raw) is str:
        return ['String',raw]
    if type(raw) is bool:
        return ['Boolean',raw]
    if isinstance(raw,dict) and raw.get('@type') in NUMBERS:
        return [NUMBERS[raw['@type']],raw['@value']]
    raise ValueError('Unexpected native property type in writer readback')


def decode_row(kind, row):
    if kind == 'edge':
        edge = map_entries(row)
        props = map_entries(edge['props'])
        result = {'out':unwrap(edge['out']), 'in':unwrap(edge['in'])}
    else:
        props = map_entries(row)
        result = {}
    result.update(kind=kind, id=unwrap(props.pop('id')), label=unwrap(props.pop('label')))
    result['properties'] = {
        name:sorted((typed_property(item) for item in
                     unwrap(value) if item is not None),key=canonical)
        if isinstance(unwrap(value),list) else [typed_property(value)]
        for name,value in props.items()
    }
    return result


def check_batch(args, namespace, kind, items):
    quoted = ','.join(canonical(row['id']) for row in items)
    step = 'V' if kind=='vertex' else 'E'
    project = ('.valueMap(true)' if kind=='vertex' else
               ".project('out','in','props').by(outV().id()).by(inV().id()).by(valueMap(true))")
    native = 'g.'+step+'('+quoted+')'
    logical_key = namespace+('node_id' if kind=='vertex' else 'edge_id')
    logical = 'g.'+step+'().has('+canonical(logical_key)+',within('+quoted+'))'
    by_id = {}
    for selection in (native,logical):
        payload = invoke(args,args.executor,dict(op='query',target=args.writer+'/gremlin',
                                                 gremlin=selection+project))
        observed = unwrap(payload['result']['data'])
        rows = [decode_row(kind,row) for row in observed]
        if len({row['id'] for row in rows}) != len(rows):
            raise ValueError('Duplicate native identity in verification result')
        for row in rows:
            prior = by_id.get(row['id'])
            if prior is not None and prior != row:
                raise ValueError(f'Writer changed during verification at {row["id"]}')
            by_id[row['id']] = row
    wanted = {row['id']:row for row in items}
    if by_id.keys()-wanted.keys():
        raise ValueError('A logical identity is occupied under a different native ID')
    for row in items:
        if row['id'] not in by_id:
            if args.command=='verify':
                raise ValueError(f'Missing {kind} {row["id"]}')
            continue
        expected = dict(row)
        expected['properties'] = {name:sorted(values,key=canonical)
                                  for name,values in row['properties'].items()}
        if expected != by_id[row['id']]:
            actual = by_id[row['id']]
            keys = sorted(k for k in expected['properties'].keys()|actual['properties'].keys()
                          if expected['properties'].get(k) != actual['properties'].get(k))
            raise ValueError(f'{kind} {row["id"]} differs at '+(', '.join(keys) or 'label/endpoints'))
    return len(by_id)


def inspect(args):
    path = args.directory
    namespace = artifact(path)['namespace']
    total = matched = 0
    batch = []
    size = 0
    kind = None
    with gzip.open(path/'expected.jsonl.gz','rt',encoding='utf-8') as stream:
        for line in stream:
            row = json.loads(line)
            measured = len(line.encode())
            if batch and (kind != row['kind'] or len(batch)>=MAX_ROWS or size+measured>MAX_BATCH_BYTES):
                matched += check_batch(args,namespace,kind,batch)
                batch = []
                size = 0
            kind = row['kind']
            batch.append(row)
            total += 1
            size += measured
        if batch:
            matched += check_batch(args,namespace,kind,batch)
    return {'inspected':total,'exact_matches':matched,'absent':total-matched}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--profile',default='aws-root')
    p.add_argument('--region',default='us-east-1')
    sub = p.add_subparsers(dest='command',required=True)
    put = sub.add_parser('upload')
    put.add_argument('directory',type=Path)
    put.add_argument('--bucket',required=True)
    for name in ['preflight','verify']:
        cmd = sub.add_parser(name)
        cmd.add_argument('directory',type=Path)
        cmd.add_argument('--writer',required=True)
        cmd.add_argument('--executor',default='sol-n2-dev-neptune-executor')
    for name, field in [('start','load'),('status','load_id'),('list',None)]:
        cmd = sub.add_parser(name)
        cmd.add_argument('--runner',default='sol-n2-dev-neptune-loader')
        if field:
            cmd.add_argument(field)
        cmd.set_defaults(field=field)
    args = p.parse_args()
    if args.command=='upload':
        value = upload(args)
    elif args.command in ('preflight','verify'):
        value = inspect(args)
    else:
        event = {'op':args.command}
        if args.field:
            event[args.field] = getattr(args,args.field)
        value = invoke(args,args.runner,event)
    print(canonical(value))


if __name__=='__main__':
    main()
