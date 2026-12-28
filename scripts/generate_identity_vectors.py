#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (c) 2026 Robyn Kirkman
"""Independent Python/hashlib vectors for the current namespace-only contracts."""
import hashlib
import json
from pathlib import Path

BODIES = ["A", "alpha beta", "αβ\r\n🩷", "a\0b", "\ufeffhello", "é", "e\u0301", " leading\t internal  space \n", "line\n", "line\r\n"]

def framed(prefix, *fields):
    data = b"".join(len(field.encode()).to_bytes(8, "big") + field.encode() for field in fields)
    return prefix + hashlib.sha256(data).hexdigest()

def vectors():
    result = []
    for prefix in ("sol_n2_", "puppis_", "puppis_a_", "puppis_b_"):
        for body in BODIES:
            root = framed(prefix, "source_root", body)
            link = framed(prefix, "source_edge", root, "0")
            leaf = framed(prefix, "source_leaf", link, "0")
            concept = framed(prefix, "n2-concept-sha256-v3", "concept_leaf", "und", body)
            foreign = framed("puppis_c_", "n2-concept-sha256-v3", "concept_branch", "und", body)
            marker = framed(prefix, "n2-source-tree-v1", root)
            edge = lambda direction, a, b: prefix + hashlib.sha256(("n2-source-edge-v1\0" + direction + "\0" + a + "\0" + b).encode()).hexdigest()
            scope = framed(prefix, "n2-operation-scope-v1", "target", "principal", "bind_source_concepts", body)
            pair = framed(prefix, "n2-concept-synonym-v1", *sorted((concept, foreign)))
            binding = framed(prefix, "n2-primary-binding-edge-v1", root, foreign, "synonym")
            origin = framed(prefix, "n2-recall-origin-v1", "source", root)
            hop = framed(prefix, "n2-recall-hop-v1", "binding", root, foreign, binding)
            result.append(dict(prefix=prefix, body=body, concept_leaf=concept,
                concept_branch=framed(prefix, "n2-concept-sha256-v3", "concept_branch", "und", body),root=root,link=link,leaf=leaf,
                branch=framed(prefix,"source_branch",link,"0"),link12=framed(prefix,"source_edge",root,"12"),
                edge_out=edge("out",root,link),edge_in=edge("in",link,leaf),marker=marker,
                foreign_concept=foreign,pair_foreign=pair,
                pair_marker=framed(prefix, "n2-concept-synonym-identity-v1", pair),
                primary_binding=binding,
                primary_marker=framed(prefix, "n2-primary-binding-v1", root),
                control=framed(prefix, "n2-bulk-control-v1"),
                source_claim=framed(prefix, "n2-source-edge-claim-v1", edge("out",root,link)),
                source_receipt=framed(prefix, "n2-source-receipt-v1", scope, body, root),
                operation_scope=scope,
                binding_receipt=framed(prefix, "n2-binding-receipt-v1", scope, *sorted((root,leaf))),
                foreign_vocabulary=framed(prefix, "n2-vocabulary-assertion-v1", foreign),
                raw_vertex=framed(prefix, "n2-raw-vertex-v1", "concept_edge", body),
                raw_edge=framed(prefix, "n2-raw-edge-v1", "concept_edge", concept, foreign, body),
                recall_origin=origin,
                recall_hop=hop,
                recall_frontier=framed(prefix, "n2-recall-frontier-v1", root, foreign, binding, "role_filter"),
                recall_path=framed(prefix, "n2-recall-path-v1", origin, foreign, hop),
                concept_path=framed(prefix, "n2-concept-path-v1", origin, foreign, hop),
                source_path=framed(prefix, "n2-source-path-v1", origin, foreign, hop),
                journal_hash=prefix+hashlib.sha256(json.dumps(body,ensure_ascii=False,separators=(",",":")).encode()).hexdigest()))
    return result

if __name__ == "__main__":
    path=Path(__file__).resolve().parents[1]/"jezero/src/test/resources/typed-id-vectors.json"
    path.write_text(json.dumps(vectors(),ensure_ascii=False,indent=2)+"\n")
    print(f"Wrote {len(vectors())} independent qualified-identity vectors")
