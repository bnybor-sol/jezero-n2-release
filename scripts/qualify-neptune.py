#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Exercise an isolated namespace through the packaged N2 service and private Lambda."""
import argparse
import re
import runpy
import time
from pathlib import Path

support = runpy.run_path(str(Path(__file__).with_name('installed_namespace_smoke.py')))
Session = support['Session']


def terminal_root(client, tool, request, resume=True):
    result = client.tool(tool, {'request': request})
    deadline = time.monotonic() + 600
    while result.get('status') in ('accepted', 'in_progress') and time.monotonic() < deadline:
        time.sleep(1)
        if result.get('resume_required') and not resume:
            raise RuntimeError(f'{tool} did not recover its queued work')
        action = 'resume' if resume and result.get('resume_required') else 'status'
        result = client.tool(tool, {'request': {'batch_id': request['batch_id'], action: True}})
    entries = list(result.get('results', []))
    while result.get('next_cursor'):
        result = client.tool(tool, {'request': {'cursor': result['next_cursor']}})
        entries.extend(result.get('results', []))
    completed = [row for row in entries if row.get('root_complete')]
    if len(completed) != 1:
        raise RuntimeError(f'{tool} incomplete: {[(x.get("status"), x.get("code"), x.get("message")) for x in (r["result"] for r in entries)]}')
    return completed[0]


def settled(client, tool, request, resume=True):
    root = terminal_root(client, tool, request, resume)
    if root['result'].get('status') != 'complete':
        raise RuntimeError(f'{tool} incomplete: {root["result"]}')
    return root


def check_republication(client, run_id):
    ingest = 'ingest_source_trees'
    subject = f'Version qualification {run_id}'
    retired = f'Retired qualification alias {run_id}'

    def batch(name, text, **extra):
        return {'batch_id': run_id + '-' + name, 'language': 'en',
                'roots': [{'ref': 'root', 'text': text, 'is': subject,
                           'parts': [{'quote': text.split()[0]}], **extra}]}

    original = batch('version-original', 'Original exact source text.', also=[retired],
                     source_metadata={'content_timestamp': {'value': '2025-05-02', 'precision': 'day',
                                                            'basis': 'Synthetic fixture', 'estimated': False}})
    head = settled(client, ingest, original)['source_id']
    contenders = [batch(f'version-{i}', f'Corrected source text {i}.', replaces=head) for i in (1, 2)]
    for request in contenders:
        if client.tool(ingest, {'request': request})['status'] != 'accepted':
            raise RuntimeError('A replacement did not reach durable admission')
    outcomes = [(r, terminal_root(client, ingest, {'batch_id': r['batch_id'], 'status': True}))
                for r in contenders]
    successes = [(r, o) for r, o in outcomes if o['result'].get('status') == 'complete']
    failures = [o['result'] for _, o in outcomes if o['result'].get('status') != 'complete']
    if len(successes) != 1 or len(failures) != 1 or failures[0].get('code') != 'STALE_SOURCE_VERSION':
        raise RuntimeError(f'Concurrent replacement guard failed: {outcomes}')
    winner, published = successes[0]
    current = published['source_id']
    if settled(client, ingest, winner)['source_id'] != current:
        raise RuntimeError('A replacement replay changed the root')
    previous = client.tool('get_source_metadata', {'request': {'source_id': head}})
    latest = client.tool('get_source_metadata', {'request': {'source_id': current}})
    if previous.get('replaced_by') != current or latest.get('replaces') != head:
        raise RuntimeError('Published version links do not join the exact source IDs')

    def search(term, source_filter):
        group = client.tool('lookup_search_terms', {'request': {'terms': [
            {'ref': 'q', 'language': 'en', 'term': term}]}})['records'][0]
        concept = next(c['concept']['id'] for c in group['candidates'] if c['concept']['content'] == term)
        request = {'search_tree': {'concept_id': concept}, 'source_filter': source_filter}
        roots = []
        for _ in range(64):
            result = client.tool('get_source_results', {'request': request})
            roots.extend(row['source_id'] for row in result.get('records', []))
            if not result.get('next_cursor'):
                if not result.get('results_complete'):
                    raise RuntimeError('Source search did not complete')
                return roots
            request = {'cursor': result['next_cursor']}
        raise RuntimeError('Source search exceeded the qualification page budget')

    during = {'time_range': {'from': '2025-05-02', 'before': '2025-05-03'}}
    later = {'time_range': {'from': '2025-05-03'}}
    time = latest['occurrences'][0]['ingestion_timestamp']['value']
    published_after = {'time_range': {'clock': 'publication', 'from': time}}
    if (search(subject, during) != [current] or search(subject, later)
            or search(subject, published_after) != [current] or search(retired, {})):
        raise RuntimeError('Source, publication, or superseded-synonym filtering failed')
    return current


def verify(runtime, config, workspace, java, namespace, bootstrap_only, run_id, leaves, insert_only, async_writes):
    ns = namespace
    transport = config.read_text()
    cypher = 'neptune.opencypher-source-writes=true' in transport.splitlines()
    common = ('mcp.transport=stdio\nroot.principals=stdio\nmanagement.enabled=true\n'
              f'namespace.primary-prefix={ns}\nnamespace.read-prefixes={ns}\n'
              + transport + '\n')
    profile = workspace / 'test.properties'
    profile.write_text(common + 'bulk.enabled=false\n')
    session = Session(java, runtime, profile)
    try:
        report = session.client.manage({'operation': 'capabilities'})
        print('Writer engine:', report['data'].get('engine_version'), flush=True)
        if report['backend'] != 'neptune' or report['data'].get('engine_version') in (None, 'unknown'):
            raise RuntimeError('Cannot identify live Neptune engine')
        mode = report['data'].get('source_write_mode', 'gremlin')
        if mode != ('opencypher_scalar' if cypher else 'gremlin'):
            raise RuntimeError('Unexpected configured source write mode: '+mode)
        print('Source write mode:', mode, flush=True)
        session.client.tool('execute_gremlin', {'query': f"g.addV('{ns}control').iterate()"})
    finally:
        session.client.close()
    if bootstrap_only:
        return
    profile.write_text(common + f'bulk.enabled=true\nbulk.state-directory={workspace}/journal\n'
                       'bulk.unconstrained-local-resources=true\nbulk.atomic-max-bytes=4000000\n'
                       'bulk.work-timeout-ms=120000\nneptune.compiled-query-max-bytes=4000000\n')
    session = Session(java, runtime, profile)
    try:
        content = f'N2 Neptune qualification {run_id}.\n' + ('Unicode λ and a preserved line.\n' * 768)
        tree = {'tree_ref': 'q', 'content': content, 'operations': [
            {'op': 'push', 'content': 'synthetic engine qualification'}, {'op': 'pop'}]}
        for index in range(1, leaves):
            tree['operations'].extend([{'op':'push','content':f'qualification branch {index}'},{'op':'pop'}])
        begin = time.monotonic()
        insert = {'batch_id': run_id + '-insert', 'batch': [tree], 'compact': True, 'language': 'en'}
        if async_writes:
            insert['async'] = True
            accepted = session.client.tool('insert_source_trees', {'request': insert})
            if accepted.get('status') != 'accepted' or len(accepted.get('source_ids', [])) != 1:
                raise RuntimeError('Missing durable insert acknowledgement')
            root = accepted['source_ids'][0]
            print(f'Accepted insert in {time.monotonic()-begin:.3f}s', flush=True)
        else:
            root = settled(session.client, 'insert_source_trees', insert)['source_id']
            print(f'Inserted and published {leaves+1} source nodes in {time.monotonic()-begin:.2f}s: {root}',flush=True)
            if insert_only: return
        bind = {'batch_id': run_id + '-bind', 'language': 'en', 'compact': True,
                'batch': [{'source_id': root, 'bindings': [{'content': 'qualification document'},
                          {'content': 'synthetic engine qualification', 'synonyms': ['test engine qualification']}] + [True]*(leaves-1)}]}
        if async_writes:
            bind.update({'async': True, 'after_insert_batch': insert['batch_id']})
            bind_begin = time.monotonic()
            accepted = session.client.tool('bind_source_concepts', {'request': bind})
            if accepted.get('status') != 'accepted':
                raise RuntimeError('Missing durable bind acknowledgement')
            print(f'Accepted dependent bind in {time.monotonic()-bind_begin:.3f}s', flush=True)
            session.restart()
            inserted = settled(session.client, 'insert_source_trees',
                               {'batch_id': insert['batch_id'], 'status': True}, resume=False)
            if inserted['source_id'] != root:
                raise RuntimeError('Recovered insert changed the accepted root ID')
            bound = settled(session.client, 'bind_source_concepts',
                            {'batch_id': bind['batch_id'], 'status': True}, resume=False)
            print(f'Published insert and dependent bind in {time.monotonic()-begin:.2f}s including restart', flush=True)
        else:
            bound = settled(session.client, 'bind_source_concepts', bind)
        if bound['result'].get('completed_assignments') != leaves+1:
            raise RuntimeError('Missing assignments')
        session.restart()
        if async_writes:
            for tool, request in [('insert_source_trees', insert), ('bind_source_concepts', bind)]:
                replay = session.client.tool(tool, {'request': request})
                if replay.get('status') != 'accepted' or replay.get('source_ids') != [root]:
                    raise RuntimeError('Restarted async replay changed acceptance')
                settled(session.client, tool, {'batch_id': request['batch_id'], 'status': True}, resume=False)
        else:
            if settled(session.client, 'insert_source_trees', insert)['source_id'] != root:
                raise RuntimeError('Restarted insert replay changed root')
            settled(session.client, 'bind_source_concepts', bind)
        metadata = session.client.tool('get_source_metadata', {'request': {'source_id': root}})
        occurrences = metadata['occurrences']
        if (metadata['source_revision'] != 'content:' + root or len(occurrences) != 1
                or occurrences[0]['ingestion_timestamp']['basis'] != 'server_publication'
                or not occurrences[0]['ingestion_origin']['writer_principal'].startswith(ns)):
            raise RuntimeError('Source metadata did not survive publication, restart and replay')
        print('Verified the published source occurrence and writer attribution.', flush=True)
        lookup = session.client.tool('lookup_search_terms', {'request': {'terms': [
            {'ref': 'q', 'language': 'en', 'term': 'test engine qualification'}]}})
        candidates = lookup['records'][0]['candidates']
        if not candidates:
            raise RuntimeError('Missing synonym')
        request = {'search_tree': {'concept_id': candidates[0]['concept']['id']}}
        pages = []
        while True:
            page = session.client.tool('get_source_results', {'request': request})
            pages.extend(page.get('records', []))
            if not page.get('next_cursor'):
                break
            request = {'cursor': page['next_cursor']}
        if not any(row.get('source_id') == root and row.get('text') == content for row in pages):
            raise RuntimeError(f'Exact recall failed; page keys: {[list(p) for p in pages]}')
        print('Verified all bindings, restart, replay, synonym lookup and byte-exact large source recall.', flush=True)
        nested = support['acceptance']['run_nested'](session, run_id, namespace)
        print('Verified nested ingestion:', nested, flush=True)
        print('Verified guarded republication, both time filters, and retired synonyms:',
              check_republication(session.client, run_id), flush=True)
        return nested
    finally:
        session.client.close()


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--runtime', required=True, type=Path)
    p.add_argument('--transport-config', required=True, type=Path)
    p.add_argument('--workspace', required=True, type=Path)
    p.add_argument('--java', default='java')
    p.add_argument('--initialize-primary', action='store_true')
    p.add_argument('--proof', type=Path)
    p.add_argument('--probe-namespace', default='n2_probe_')
    p.add_argument('--run-id', default='qualification-fresh-v1')
    p.add_argument('--leaves',type=int,default=1)
    p.add_argument('--insert-only',action='store_true')
    p.add_argument('--async-writes', action='store_true')
    args = p.parse_args()
    if args.leaves < 1 or (args.insert_only and (args.proof or args.initialize_primary)):
        p.error('Benchmark needs positive leaf count and cannot issue commissioning proof')
    if args.async_writes and (args.insert_only or args.initialize_primary):
        p.error('Asynchronous qualification requires a full isolated write and recall exercise')
    if not re.fullmatch(r'n2_probe_(?:[0-9a-f]{12}_)?', args.probe_namespace):
        p.error('Probe namespace must be reserved for synthetic Neptune qualification')
    if args.initialize_primary and args.probe_namespace != 'n2_probe_':
        p.error('Primary initialization cannot also select a probe namespace')
    namespace = 'sol_n2_' if args.initialize_primary else args.probe_namespace
    args.workspace.mkdir(mode=0o700, parents=True, exist_ok=True)
    nested = verify(args.runtime, args.transport_config, args.workspace, args.java, namespace,
           args.initialize_primary, args.run_id, args.leaves, args.insert_only, args.async_writes)
    if args.proof:
        import hashlib
        from prototype_state import publish_json
        def digest(path):
            return hashlib.sha256(path.read_bytes()).hexdigest()
        publish_json(args.proof, {'verified': True, 'namespace': namespace,
                                  'nested_write': nested,
                                  'manifest': digest(args.runtime / 'manifest.json'),
                                  'transport': digest(args.transport_config)})
