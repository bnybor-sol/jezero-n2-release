#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Fresh synthetic fixtures for the namespace-only prototype build.
import hashlib, json, unicodedata

def qualified_hash(namespace, *fields):
    return namespace + hashlib.sha256(b''.join((len(f.encode()).to_bytes(8, 'big') + f.encode() for f in fields))).hexdigest()

def verify_source_identity(namespace, root, body, metadata, supplied):
    identity = metadata["source_identity"]
    occurrence = metadata["occurrences"][0]
    assert identity["source_metadata"] == supplied, identity
    assert identity["original_author"] == supplied.get("content_origin", {}).get("actor"), identity
    assert identity["original_timestamp"] == supplied.get("content_timestamp", {}).get("value"), identity
    assert identity["insertion_author"] == occurrence["ingestion_origin"]["writer_principal"], identity
    assert identity["insertion_author"].startswith(namespace), identity
    from datetime import datetime
    assert identity["insertion_timestamp"].endswith("Z"), identity
    datetime.fromisoformat(identity["insertion_timestamp"])
    encoded = json.dumps(identity, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    assert root == qualified_hash(namespace, "n2-source-root-provenance-v1", body, encoded), metadata
    return identity

def norm(s):
    return ' '.join(unicodedata.normalize('NFKC', s).lower().split())

def decode(x):
    if isinstance(x, dict) and '@value' in x:
        return decode(x['@value'])
    if isinstance(x, list):
        return [decode(y) for y in x]
    return x

def operations(client):

    def call(tool, request, error=False):
        return client().tool(tool, {'request': request}, error=error)

    def write(tool, request):
        value = call(tool, request)
        for _ in range(500):
            if value['status'] == 'complete':
                return value
            assert value['status'] == 'partial', value
            value = call(tool, {'operation_id': request['operation_id'], 'resume': True})
        raise AssertionError('Write did not finish')

    def pages(tool, value):
        rows = list(value['records'])
        for _ in range(1000):
            if value.get('next_cursor') is None:
                assert value['results_complete'], value
                return (rows, value)
            value = call(tool, {'cursor': value['next_cursor']})
            rows.extend(value['records'])
        raise AssertionError('Continuation did not finish')

    return call, write, pages

def run(session, prefix, namespace='sol_n2_'):
    call, write, pages = operations(lambda: session.client)

    def H(*fields):
        return qualified_hash(namespace, *fields)

    def query(text):
        return decode(session.client.tool('execute_gremlin', {
            'query': text.replace('sol_n2_', namespace)
        })['results'])
    catalog = session.client.rpc('tools/list', {})['tools']
    assert {x['name'] for x in catalog} == {
        'execute_gremlin', 'manage_graph', 'ingest_source_trees', 'insert_source_trees',
        'bind_source_concepts', 'get_source_concept_paths', 'get_source_results',
        'lookup_search_terms', 'assert_concept_synonym', 'get_source_metadata',
    }
    binding_schema = next((x for x in catalog if x['name'] == 'bind_source_concepts'))['inputSchema']['properties']['request']['properties']
    assert 'synonyms' in binding_schema['assignments']['items']['properties']
    assert binding_schema['assignments']['items']['properties']['selections']['maxItems'] == 1
    read_schema = next((x for x in catalog if x['name'] == 'get_source_concept_paths'))['inputSchema']['properties']['request']['properties']
    assert 'source_nodes' in read_schema and 'concept_nodes' in read_schema
    bodies = {'r1': prefix + ' — I eat hotdogs because I like hotdogs.', 'r2': prefix + ' — Frankfurters are enjoyable.', 'c1': prefix + ' — I like hotdogs', 'c2': prefix + ' — I enjoy frankfurters', 'w1': prefix + ' — hotdogs', 'w2': prefix + ' — frankfurters', 'w3': prefix + ' — sausages'}

    def vocabulary(body):
        return [{'term': body, 'language': 'en', 'relation': 'synonym'}]
    trees = []
    for n in [1, 2]:
        other = 2 if n == 1 else 1
        trees.append({'tree_ref': 'tree' + str(n), 'content': ' \t' + bodies['r' + str(n)] + '\r\n', 'vocabulary': vocabulary(bodies['r' + str(other)]), 'operations': [{'op': 'push', 'node_ref': 'clause', 'content': ' ' + bodies['c' + str(n)] + ' ', 'vocabulary': vocabulary(bodies['c' + str(other)])}, {'op': 'push', 'node_ref': 'word', 'content': bodies['w' + str(n)], 'vocabulary': vocabulary(bodies['w' + str(other)])}, {'op': 'pop'}, {'op': 'pop'}]})
    source_request = {'operation_id': prefix + ':source', 'trees': trees}
    source = write('insert_source_trees', source_request)
    rows, _ = pages('insert_source_trees', source)
    assert source['construction_complete'] and (not source['ingestion_complete'])
    assert source['contract'] == 'n2-bulk-v6'
    mapping = {(x['tree_ref'], x['node_ref']): x['id'] for x in rows if x['record_type'] == 'mapping'}
    assert len(mapping) == 6
    for tree in trees:
        root = mapping[tree['tree_ref'], 'root']
        branch = H('source_branch', H('source_edge', root, '0'), '0')
        leaf = H('source_leaf', H('source_edge', branch, '0'), '0')
        assert mapping[tree['tree_ref'], 'root'] == root and mapping[tree['tree_ref'], 'clause'] == branch and (mapping[tree['tree_ref'], 'word'] == leaf)
        metadata = call('get_source_metadata', {'source_id': root})
        assert metadata['source_revision'] == 'content:' + root
        assert len(metadata['occurrences']) == 1
        occurrence = metadata['occurrences'][0]
        assert occurrence['ingestion_timestamp']['basis'] == 'server_publication'
        assert occurrence['ingestion_origin']['writer_principal'].startswith(namespace)
        assert occurrence['content_timestamp'] is None
        verify_source_identity(namespace, root, tree['content'], metadata, {})
    defs = [{'ref': ref, 'node_type': 'concept_branch' if ref[0] in ['r', 'c'] else 'concept_leaf', 'content': body, 'language': 'en', 'vocabulary': []} for ref, body in bodies.items()]
    defs.append(dict(defs[5], ref='w2-alias'))
    concept = {
        d['ref']: H('n2-concept-sha256-v3', d['node_type'], d['language'], d['content'].strip())
        for d in defs
    }
    synonyms = {'r1': ['r2'], 'r2': ['r1'], 'c1': ['c2'], 'c2': ['c1'], 'w1': ['w2', 'w3', 'w1', 'w2-alias'], 'w2': ['w1', 'w3']}
    assignments = []
    for n in [1, 2]:
        for source_ref, kind in [('root', 'r'), ('clause', 'c'), ('word', 'w')]:
            alias = kind + str(n)
            assignments.append({'ref': alias, 'source_id': mapping['tree' + str(n), source_ref], 'selections': [{'new_ref': alias, 'relation': 'synonym'}], 'synonyms': [{'new_ref': x} for x in synonyms[alias]]})
    bind_request = {'operation_id': prefix + ':bind', 'language': 'en',
                    'new_concepts': defs, 'assignments': assignments}
    binding = write('bind_source_concepts', bind_request)
    bound, _ = pages('bind_source_concepts', binding)
    bindings = [x for x in bound if x['record_type'] == 'binding']
    aliases = [x for x in bound if x['record_type'] == 'concept_mapping']
    assert len(bindings) == 6 and len(aliases) == 8
    assert all((x['primary'] for x in bindings))
    assert {x['concept_id'] for x in aliases} == set(concept.values())
    assert len(set(concept.values())) == 7
    pairs = {H('n2-concept-synonym-v1', *sorted([concept[a], concept[b]])) for a, b in [('r1', 'r2'), ('c1', 'c2'), ('w1', 'w2'), ('w1', 'w3'), ('w2', 'w3')]}
    quoted = ','.join((json.dumps(x) for x in sorted(pairs)))
    assert query("g.E().has('sol_n2_edge_id',within(" + quoted + ')).count()') == [5]
    for row in bindings:
        found = query("g.V().has('sol_n2_node_id'," + json.dumps(row['source_id']) + ").outE('sol_n2_synonym','sol_n2_antonym').inV().has('sol_n2_node_type',within('sol_n2_concept_leaf','sol_n2_concept_branch')).values('sol_n2_node_id')")
        assert found == [row['concept_id']], found
    assert query("g.E().has('sol_n2_edge_type','sol_n2_synonym').where(__.outV().has('sol_n2_node_id'," + json.dumps(concept['w1']) + ")).where(__.inV().has('sol_n2_node_id'," + json.dumps(concept['w1']) + ')).count()') == [0]
    for alias in ['r1', 'r2', 'c1', 'c2', 'w1', 'w2', 'w3']:
        key = json.dumps(['en', norm(bodies[alias])], ensure_ascii=False, separators=(',', ':'))
        assert concept[alias] in query("g.V().has('sol_n2_lookup_key'," + json.dumps(key) + ").values('sol_n2_node_id')")
    after = write('insert_source_trees', dict(source_request, operation_id=prefix + ':candidates'))
    candidates, _ = pages('insert_source_trees', after)
    groups = [x for x in candidates if x['record_type'] == 'candidate_group']
    new_mapping = {(x['tree_ref'], x['node_ref']): x['id'] for x in candidates if x['record_type'] == 'mapping'}
    assert new_mapping.keys() == mapping.keys() and set(new_mapping.values()).isdisjoint(mapping.values())
    assert len(groups) == 6 and all(x['binding_status'] == 'unbound' and x['candidates'] for x in groups), groups
    assert after['construction_complete'] and not after['ingestion_complete']
    assert {x['source_type'] for x in groups} == {'source_root', 'source_branch', 'source_leaf'}
    conflict = call('bind_source_concepts', {'operation_id': prefix + ':conflict', 'language': 'en', 'assignments': [{'ref': 'bad', 'source_id': mapping['tree1', 'word'], 'selections': [{'concept_id': concept['w2'], 'relation': 'synonym'}]}]}, error=True)
    assert conflict.get('code') == 'PRIMARY_BINDING_CONFLICT', conflict
    selection = {'concept_nodes': [{'ref': 'word', 'id': concept['w1']}, {'ref': 'word-alias', 'id': concept['w1']}, {'ref': 'clause-alternate', 'id': concept['c2']}], 'source_nodes': [{'ref': 'root-seed', 'id': mapping['tree2', 'root']}]}
    first = call('get_source_concept_paths', selection)
    assert first.get('next_cursor')
    session.restart()
    recalled, last = pages('get_source_concept_paths', first)
    assert last['traversal_complete'], last
    nodes = [x for x in recalled if x['record_type'] == 'node']
    assert len(nodes) == 13 and len({x['id'] for x in nodes}) == 13
    assert last['expanded_nodes'] == 13 and last['skipped_revisits'] > 0
    for row in recalled:
        if 'nodes' in row:
            ids = [x['id'] for x in row['nodes']]
            assert len(ids) == len(set(ids)), row
    for root in [mapping['tree1', 'root'], mapping['tree2', 'root']]:
        assert any((x['record_type'] == 'source_path' and x['source_node_id'] == root and (x['origin']['id'] == concept['w1']) and (x['completion'] == 'root') for x in recalled))
    assert not any((x['record_type'] == 'association' and x['source_type'] == 'source_leaf' and (x['origin']['id'] in [concept['c2'], mapping['tree2', 'root']]) for x in recalled))
    assert any((x['record_type'] == 'recall_path' and x['origin']['refs'] == ['word', 'word-alias'] for x in recalled))
    assert any((x['record_type'] == 'relationship' and x.get('kind') == 'synonym' and x.get('assertions') for x in recalled))
    repeat = write('bind_source_concepts', {'operation_id': prefix + ':repeat', 'language': 'en', 'assignments': [{'ref': 'repeat', 'source_id': mapping['tree2', 'word'], 'selections': [{'concept_id': concept['w2'], 'relation': 'synonym'}], 'synonyms': [{'concept_id': concept['w1']}]}]})
    repeat_rows, _ = pages('bind_source_concepts', repeat)
    assert len([x for x in repeat_rows if x['record_type'] == 'binding']) == 1
    assert query("g.E().has('sol_n2_edge_id',within(" + quoted + ')).count()') == [5]
    assert write('bind_source_concepts', bind_request)['status'] == 'complete'
    return {'source_ids': {a + '/' + b: id for (a, b), id in mapping.items()}, 'concept_ids': concept, 'synonym_edge_ids': sorted(pairs), 'source_nodes': 6, 'concept_nodes': 7, 'synonym_edges': 5, 'primary_bindings': 6, 'expanded_nodes': 13, 'all_result_pages_consumed': True, 'restart_continuation_verified': True}

def run_boolean(client, prefix, require_slices=False):
    call, write, pages = operations(lambda: client)
    def push(ref, content):
        return {'op': 'push', 'node_ref': ref, 'content': content}

    pop = {'op': 'pop'}
    trees = [
        ('r1', ' \t' + prefix + ' — Bank, bank.\r\n', [
            push('bank1', 'Bank'), {'op': 'sibling', 'node_ref': 'bank2', 'content': 'bank'}, pop]),
        ('r2', prefix + ' — The bank financed the river cleanup.', [
            push('finance', 'bank financed'), push('loan', 'financed'), pop, pop,
            push('cleanup', 'river cleanup'), push('river', 'river'), pop, pop]),
        ('r3', prefix + ' — Banking institution, μετὰ.\n', [push('context', 'μετὰ'), pop]),
        ('r4', prefix + ' — River only.', [push('river', 'River'), pop]),
        ('r5', prefix + ' — Credit house only.', [push('context', 'Credit house'), pop]),
    ]
    def vocabulary(term):
        return [{'term': term, 'language': 'en', 'relation': 'synonym'}]

    forest = {'operation_id': prefix + ':boolean:forest', 'trees': [
        {'tree_ref': ref, 'content': body, 'operations': ops,
         'vocabulary': vocabulary('bank') if ref == 'r1' else []}
        for ref, body, ops in trees]}
    source, _ = pages('insert_source_trees', write('insert_source_trees', forest))
    mappings = {(r['tree_ref'], r['node_ref']): r['id'] for r in source if r['record_type'] == 'mapping'}
    bindings = {('r1', 'bank1'): 'bank', ('r1', 'bank2'): 'bank',
                ('r2', 'finance'): 'bank', ('r2', 'river'): 'river',
                ('r3', 'root'): 'institution', ('r4', 'river'): 'river', ('r5', 'root'): 'third'}
    definitions = {'bank': 'bank', 'institution': 'banking institution', 'third': 'credit house',
                   'river': 'river'}
    assignments = []
    for key, source_id in mappings.items():
        ref = '/'.join(key)
        selection = bindings.get(key, ref)
        definitions.setdefault(selection, prefix + ' fixture context ' + ref)
        assignment = {'ref': ref, 'source_id': source_id,
                      'selections': [{'new_ref': selection, 'relation': 'synonym'}]}
        if key in [('r1', 'bank1'), ('r3', 'root')]:
            assignment['synonyms'] = [{'new_ref': 'institution' if key[0] == 'r1' else 'third'}]
        assignments.append(assignment)
    request = {'operation_id': prefix + ':boolean:bind', 'assignments': assignments,
               'new_concepts': [{'ref': ref, 'content': text, 'language': 'en'}
                                for ref, text in definitions.items()]}
    bound, _ = pages('bind_source_concepts', write('bind_source_concepts', request))
    expected_concepts = {r['content']: r['concept_id'] for r in bound if r['record_type'] == 'concept_mapping'}

    term_request = {'terms': [{'ref': ref, 'term': term, 'language': 'en'}
                              for ref, term in [('b', 'bank'), ('r', 'river'), ('x', 'unknown term')]]}
    first = call('lookup_search_terms', term_request)
    if require_slices:
        assert first['next_cursor'] and not first['lookup_complete'], first
    discovery, last = pages('lookup_search_terms', first)
    assert last['lookup_complete'] and {r['ref'] for r in discovery} == {'b', 'r', 'x'}, discovery
    def group(rows, field, ref):
        return [item for r in rows if r.get('ref') == ref for item in r[field]]
    candidates = {r['concept']['content']: r['concept']['id'] for r in group(discovery, 'candidates', 'b')}
    assert candidates == {t: expected_concepts[t] for t in ('bank', 'banking institution')}
    assert len(group(discovery, 'candidates', 'b')) == 2
    river = group(discovery, 'candidates', 'r')
    assert [r['concept']['id'] for r in river] == [expected_concepts['river']]
    assert group(discovery, 'candidates', 'x') == []
    evidence = group(discovery, 'candidate_evidence', 'b')
    assert len(evidence) == 2, evidence
    assert any(r['kind'] == 'lexical' and r['term_relation'] == 'synonym'
               and r['concept_id'] == candidates['bank'] for r in evidence)
    assert any(r['kind'] == 'synonym' and r['seed_concept_id'] == candidates['bank']
               and r['concept_id'] == candidates['banking institution'] for r in evidence)
    parity, _ = pages('insert_source_trees', write('insert_source_trees',
                       dict(forest, operation_id=prefix + ':boolean:parity')))
    bank_groups = [r for r in parity if r.get('record_type') == 'candidate_group'
                   and r['tree_ref'] == 'r1' and r['node_ref'] == 'root']
    assert [c for r in bank_groups for c in r['candidates']] == group(discovery, 'candidates', 'b')
    assert [c for r in bank_groups for c in r['candidate_evidence']] == evidence

    namespace = mappings['r1', 'root'][:-64]
    writer = qualified_hash(namespace, 'n2-security-principal-v1', namespace, 'stdio')
    root_rows = {ref: {'source_id': mappings[ref, 'root'], 'text': body,
                       'writer_principal': writer, 'source_locator': None,
                       'original_author': None, 'original_timestamp': None}
                 for ref, body, _ in trees}
    bank = {'concept_id': candidates['bank']}
    institution = {'concept_id': candidates['banking institution']}
    river_seed = {'concept_id': river[0]['concept']['id']}
    case_root = lambda *children: {'node_type': 'source_root', 'children': list(children)}
    def exclude(required, denied):
        return dict(case_root(required), branches=[{'via': 'descendant', 'tree': denied, 'exclude': True}])

    cases = [
        (bank, ['r1', 'r2', 'r3']),
        (institution, ['r1', 'r2', 'r3', 'r5']),
        (case_root(bank, river_seed), ['r2']),
        (exclude(bank, river_seed), ['r1', 'r3']),
        (exclude(river_seed, bank), ['r4']),
        (exclude(bank, bank), []),
        (case_root(institution, river_seed), ['r2']),
    ]
    for query, expected in cases:
        first = call('get_source_results', {'search_tree': query})
        if require_slices:
            assert first['next_cursor'] and not first['traversal_complete'], first
            assert first['records'] == [], first
        rows, final = pages('get_source_results', first)
        assert final['traversal_complete'] and len(rows) == len(expected), (rows, expected)
        assert all(r['matched_root_ids'] for r in rows), rows
        assert all(r['stream'] == 'normal' and r['streams'] == ['normal'] for r in rows), rows
        assert {r['source_id']: {k: v for k, v in r.items() if k not in ('matched_root_ids', 'stream', 'streams')}
                for r in rows} == {
            root_rows[ref]['source_id']: root_rows[ref] for ref in expected}, rows
    bad = call('get_source_results', {'expression': [{'op': 'push', **bank}]}, error=True)
    validation = ' '.join(item.get('text', '') for item in bad.get('content', [])
                          if item.get('type') == 'text')
    assert (bad.get('code') == 'INVALID_REQUEST' or
            (bad.get('isError') is True and 'input validation failed' in validation and
             "property 'expression' is not defined" in validation)), bad
    return {'roots': root_rows, 'terms': {**candidates, 'river': river_seed['concept_id']},
            'verified_trees': len(cases), 'work_slices_verified': require_slices}



def run_query_priorities(client, fixture):
    call, _, pages = operations(lambda: client)
    bank = {"concept_id": fixture["terms"]["bank"]}
    river = {"concept_id": fixture["terms"]["river"]}
    tree = {"node_type": "source_root", "match": "any", "children": [
        dict(bank, priority=1), dict(river, priority=2)]}
    args = {"search_tree": tree, "max_roots": 1, "antonym_search": False,
            "compare_result_parents": False}
    first = call("get_source_results", args)
    assert first["next_cursor"] and first["records"] == [], first
    hits, end = pages("get_source_results", first)
    assert [row["source_id"] for row in hits] == [fixture["roots"]["r2"]["source_id"]], hits
    assert hits[0]["matched_priority_parts"] == [
        {"path": "/children/0", "priority": 1}, {"path": "/children/1", "priority": 2}], hits
    assert end["stop_reason"] == "max_roots", end

    excluded = dict(tree, branches=[{"via": "descendant", "exclude": True, "tree": bank}])
    hits, end = pages("get_source_results", call("get_source_results",
                      dict(args, search_tree=excluded, max_roots=5)))
    assert [row["source_id"] for row in hits] == [fixture["roots"]["r4"]["source_id"]], hits
    assert hits[0]["matched_priority_parts"] == [{"path": "/children/1", "priority": 2}], hits
    assert end["traversal_complete"] and end.get("coverage") != "partial", end
    return {"ranked_cutoff": True, "empty_work_page": True, "excluded_tier_fallback": True}


def run_compact(client, prefix):
    """Check language admission and the complete compact 48-node write round trip."""
    call, write, pages = operations(lambda: client)
    omitted = client.rpc("tools/call", {"name": "insert_source_trees", "arguments": {"request": {
        "operation_id": prefix + ":missing-language", "trees": [{
            "tree_ref": "check", "content": "Missing language fixture",
            "operations": [{"op": "push", "content": "N2"}, {"op": "pop"}]
        }]
    }}})
    assert omitted.get("isError") and "language" in json.dumps(omitted).lower(), omitted

    seed = {"operation_id": prefix + ":compact-seed", "language": "en", "compact": True,
            "trees": [{"tree_ref": "seed", "content": "N2", "operations": [
                {"op": "push", "content": "Seed context"}, {"op": "pop"}]}]}
    seed_rows, _ = pages("insert_source_trees", write("insert_source_trees", seed))
    seed_root = seed_rows[0]["source_id"]
    write("bind_source_concepts", {"operation_id": prefix + ":compact-seed-bind",
                                  "language": "en", "source_id": seed_root,
                                  "bindings": [True, None]})
    terms, _ = pages("lookup_search_terms", call("lookup_search_terms", {
        "terms": [{"language": "en", "term": "N2", "ref": "n2"}]}))
    anchor = next(candidate["concept"]["id"]
                  for row in terms for candidate in row["candidates"]
                  if candidate["concept"]["content"] == "N2")

    text = "Operator:\nIs N2 accepting requests?\n\nAssistant:\n" + "One diagnostic observation. " * 27
    insert = {"operation_id": prefix + ":compact-turn", "language": "en", "compact": True,
              "trees": [{"tree_ref": "turn", "content": text, "operations": [
                  {"op": "push", "content": "Opening clause"}, {"op": "push", "content": "N2"},
                  *({"op": "sibling", "content": f"Distinct source expression {i}"} for i in range(3, 48)),
                  {"op": "pop"}, {"op": "pop"}
              ]}]}
    inserted = write("insert_source_trees", insert)
    rows, _ = pages("insert_source_trees", inserted)
    assert len(rows) == 2 and rows[0]["source_nodes"] == 48, rows
    assert rows[1]["ordinal"] == 2 and {"id": anchor} in rows[1]["candidates"], rows
    bind = {"operation_id": prefix + ":compact-bind", "source_id": rows[0]["source_id"],
            "language": "en", "bindings": [True, True, anchor] + [True] * 45}
    bound = write("bind_source_concepts", bind)
    assert bound["completed_assignments"] == 48 and bound["records"] == [], bound
    recalled, _ = pages("get_source_results", call("get_source_results", {
        "search_tree": {"concept_id": anchor}
    }))
    assert {record["text"] for record in recalled} == {"N2", text}, recalled
    sizes = [len(json.dumps(item, ensure_ascii=False, separators=(",", ":")).encode())
             for item in (insert, inserted, bind, bound)]
    assert sum(sizes) < 9000, sizes
    return {"source_nodes": 48, "payload_bytes": sizes, "total_bytes": sum(sizes),
            "explicit_language_required": True, "body_candidate_found": True}


def run_nested(session, prefix, namespace):
    """Qualify the ordinary nested route on isolated storage, including durable replay."""
    import time

    call, _, pages = operations(lambda: session.client)
    catalog = {tool["name"] for tool in session.client.rpc("tools/list", {})["tools"]}
    assert "ingest_source_trees" in catalog
    text = f"Nested N2 synthetic verification {prefix}.\r\nThe backup was checked twice. 🧪 "
    locator = prefix + ":nested-fixture"
    supplied = {
        "content_origin": {"actor": "fixture author", "locator": locator},
        "content_timestamp": {"value": "2025-01-02", "precision": "day",
                              "basis": "synthetic fixture date", "estimated": False},
    }
    request = {
        "batch_id": prefix + ":nested",
        "language": "en",
        "roots": [{
            "ref": "source",
            "text": text,
            "source_metadata": supplied,
            "is": "nested release test",
            "parts": [{
                "quote": "The backup was checked twice.",
                "is": "repeat verification of a backup",
                "parts": [{"quote": "checked twice", "is": "repeat verification",
                           "also": ["double checking"]}],
            }],
        }],
    }
    first = call("ingest_source_trees", request)
    assert first["status"] == "accepted" and len(first["source_ids"]) == 1, first
    root_id = first["source_ids"][0]
    session.restart()

    def result(batch_id, source_id):
        control = {"batch_id": batch_id, "status": True}
        deadline = time.monotonic() + 240
        while True:
            reply = call("ingest_source_trees", control)
            if reply["status"] == "complete":
                row = reply["results"][0]
                assert row["ref"] == "source" and row["source_id"] == source_id and row["root_complete"], reply
                assert reply["results_complete"] and reply["next_cursor"] is None, reply
                assert row["result"]["status"] == "complete", row
                assert row["result"]["completed_assignments"] == 3 and row["result"]["ingestion_complete"], row
                return
            assert reply["status"] == "in_progress" and time.monotonic() < deadline, reply
            time.sleep(0.25)

    result(request["batch_id"], root_id)
    replay = call("ingest_source_trees", request)
    assert replay["status"] == "accepted" and replay["source_ids"] == [root_id], replay
    result(request["batch_id"], root_id)
    metadata = call("get_source_metadata", {"source_id": root_id})
    assert len(metadata["occurrences"]) == 1, metadata
    assert metadata["occurrences"][0]["content_origin"]["locator"] == locator, metadata
    identity = verify_source_identity(namespace, root_id, text, metadata, supplied)
    fresh_request = dict(request, batch_id=prefix + ":nested-republication")
    fresh = call("ingest_source_trees", fresh_request)
    assert fresh["status"] == "accepted" and len(fresh["source_ids"]) == 1, fresh
    new_root = fresh["source_ids"][0]
    assert new_root != root_id, fresh
    result(fresh_request["batch_id"], new_root)
    fresh_metadata = call("get_source_metadata", {"source_id": new_root})
    fresh_identity = verify_source_identity(namespace, new_root, text, fresh_metadata, supplied)
    assert fresh_identity["insertion_timestamp"] != identity["insertion_timestamp"]
    terms, _ = pages("lookup_search_terms", call("lookup_search_terms", {
        "terms": [{"ref": "lookup", "term": "double checking", "language": "en"}],
    }))
    anchor = qualified_hash(namespace, "n2-concept-sha256-v3", "concept_leaf", "en", "repeat verification")
    assert any(row["concept"]["id"] == anchor for term in terms for row in term.get("candidates", [])), terms
    roots, _ = pages("get_source_results", call("get_source_results", {
        "search_tree": {"concept_id": anchor},
    }))
    assert {root_id, new_root}.issubset(row["source_id"] for row in roots if row["text"] == text), roots
    for row in roots:
        if row["source_id"] not in (root_id, new_root):
            continue
        assert row["source_locator"] == locator, row
        assert row["original_author"] == "fixture author", row
        assert row["original_timestamp"] == "2025-01-02", row
    return {"source_nodes_per_root": 3, "restart_and_replay": True,
            "exact_text_and_synonym": True, "identical_text_republication": True,
            "source_result_provenance": True}


def run_phrase_parents(session, prefix, namespace):
    """Exercise evidence-backed concept links through the installed managed writer."""
    import time

    call, _, pages = operations(lambda: session.client)

    def concept(label):
        return prefix + ":phrase-parent:" + label

    def concept_id(label):
        return qualified_hash(namespace, "n2-concept-sha256-v3", "concept_leaf", "en", concept(label))

    roots = {}
    memory_forms = {"left": "memory", "right": "Memory", "decoy": "MEMORY"}
    for example, context in (("left", "recall"), ("right", "recall"), ("decoy", "heap")):
        batch = prefix + ":phrase-parent:" + example
        sentence = "N2 memory " + context
        accepted = call("ingest_source_trees", {"batch_id": batch, "language": "en", "roots": [{
            "ref": example, "text": example + ": " + sentence, "is": concept("root:" + example),
            "parts": [{"quote": sentence, "is": concept(example), "parts": [
                {"quote": "N2 memory", "is": concept("phrase"), "parts": [
                    {"quote": "N2", "is": concept("N2")},
                    {"quote": "memory", "is": concept(memory_forms[example])}]},
                {"quote": context, "is": concept(context)},
            ]}],
        }]})
        assert accepted["status"] == "accepted", accepted
        deadline = time.monotonic() + 90
        while True:
            result = call("ingest_source_trees", {"batch_id": batch, "status": True})
            if result["status"] == "complete":
                assert result["results"][0]["result"]["status"] == "complete", result
                roots[example] = result["results"][0]["source_id"]
                break
            assert result["status"] == "in_progress" and time.monotonic() < deadline, result
            time.sleep(0.1)

    edge_role = namespace + "phrase_parent_match"
    edge_key = namespace + "edge_id"

    def edge_ids():
        traversal = f"g.E().hasLabel('{edge_role}').values('{edge_key}')"
        return decode(session.client.tool("execute_gremlin", {"query": traversal})["results"])

    def phrase(memory):
        return {"node_type": "source_branch", "children": [{"concept_id": concept_id("N2")}, memory]}

    variants = [{"concept_id": concept_id(label)} for label in memory_forms.values()]
    request = {"search_tree": {"node_type": "source_root", "children": [
        phrase({"match": "any", "children": variants})]}, "antonym_search": False}
    off = dict(request, compare_result_parents=False)
    rows, final = pages("get_source_results", call("get_source_results", off))
    assert {r["source_id"] for r in rows} == set(roots.values()), rows
    assert "parent_comparison" not in final and edge_ids() == [], final
    expanded = dict(off, search_tree={"node_type": "source_root", "match": "any",
                                     "children": [phrase(alternative) for alternative in variants]})
    expanded_rows, _ = pages("get_source_results", call("get_source_results", expanded))
    assert {r["source_id"] for r in expanded_rows} == {r["source_id"] for r in rows}, expanded_rows
    rows, final = pages("get_source_results", call("get_source_results", request))
    assert {r["source_id"] for r in rows} == set(roots.values()), rows
    assert final["parent_comparison"]["status"] in ("accepted", "complete"), final
    session.restart()
    expected = qualified_hash(namespace, "n2-phrase-parent-match-v1",
                              *sorted((concept_id("left"), concept_id("right"))))
    deadline = time.monotonic() + 90
    while edge_ids() != [expected]:
        assert time.monotonic() < deadline, edge_ids()
        time.sleep(0.1)
    walk = {"search_tree": {"node_type": "concept", "branches": [{"via": "phrase_parent_match",
             "tree": {"concept_id": concept_id("left")}}]}, "antonym_search": False}
    rows, _ = pages("get_source_results", call("get_source_results", walk))
    assert [r["source_id"] for r in rows] == [roots["right"]], rows
    return {"default_match_verified": True, "opt_out_verified": True, "nested_alternatives_verified": True,
            "restart_and_ordinary_traversal_verified": True}
