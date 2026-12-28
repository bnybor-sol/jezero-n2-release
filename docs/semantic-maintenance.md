# N2 semantic maintenance

Maintenance uses the installation's configured graph view. A visible source from
another installation can be reviewed locally. Review receipts and resulting typed
relationships are owned by the reviewing installation, so another installation's
review does not remove the source from the local pending feed.

The OAuth management endpoint exposes the three semantic maintenance tools.
A non-root maintainer uses a verified subject on the management audience
for the configured primary namespace and sees only maintenance tools there.
Root can also use the maintenance tools when enabled. Root-only tools such
as `execute_gremlin` and `manage_security_principals` remain separate.
Tokens, sessions and continuations bind their original audience, principal
and namespace view.

The typed maintenance grant selects the installation's primary namespace. An
admitted maintainer can list, inspect and review any published, fully bound
source owned by that namespace, regardless of who recorded or bound it. The
maintainer's principal still scopes review operation IDs and continuations.

The ordinary endpoint retains `get_connection_metadata`, `manage_graph`, `insert_source_trees`,
`bind_source_concepts`, `lookup_search_terms`, `get_source_results` and
`get_source_concept_paths`. `manage_graph` requires its own administrator
privilege. Ordinary callers can retrieve sources using reviewed relationships.

## Inputs and progress

Each tool takes one outer `request` object. The optional `namespace` must match
the admitted maintenance grant.

| Tool | Initial request | Response records |
| --- | --- | --- |
| `list_semantic_maintenance_work` | `{}` | `source_id` and `review_revision` for each eligible unreviewed root |
| `inspect_semantic_maintenance_source` | `source_id`, `expected_review_revision` | Source rows with text, parent, index, primary binding and recorded binding languages. Concept bodies, vocabulary and typed witness records. |
| `review_source_concepts` | `operation_id`, `source_id`, `expected_review_revision`, `outcome`, `assertions` and optional `concepts` | `review_id`, `receipt_id`, review revision and outcome, concept alias mappings and witness IDs |

Pass `{"cursor":"…"}` to the same listing or inspection tool to continue.
The origin indexes each published or rebound root in the installation's private bulk
journal. A background backfill seeds existing roots. Subsequent listings seek a
bounded change batch from the saved position and consult the receiving installation's
own pending index. An idle poll performs bounded index lookups. Index updates and
consumer positions survive restart. Each graph remains authoritative for source
content, bindings and completed reviews. Preserve the SQLite review projection
with the bulk journals. Rebuilding it rederives work from the graph.

Work discovery is at least once. Independent reviews of the same source revision may add supported assertions. Exact retries use the original operation ID. Result and task order have no semantic meaning.
Use the stored sibling index on a source decomposition link to recover child position.
The server fills each listing page within its work and response budgets.
Continue while `cursor` has a value, including on empty pages. A source that
exhausts the read budget on its own appears in `blocked_sources` and stays
unreviewed. A null cursor ends the scan. Report any blocked sources with the
results of the batch. Inspection splits text at Unicode code-point boundaries and supplies
`text_offset` and `text_complete`. The review revision covers the source manifest,
publication identity, primary bindings and their recorded normalized languages.
A new publication of the same tree or a newly asserted language on a primary
binding makes it eligible for review again. An empty `binding_languages` list
means the binding predates language recording. An empty string in the list is
the explicitly recorded default language. The revision change queues existing
eligible roots for a fresh review and preserves earlier reviews and witnesses.
Listing cursors follow pending entries added during catch-up. A reset or change of
authorized view requires a fresh listing. Source inspection is fenced to the observed
graph revision.
Collect the intended work before reviewing,
and start a fresh listing after write operations change the revision. Restarting enumeration also discovers
earlier sources that became fully bound after a previous pass. Progress advances
only after a verified review or a recorded abstention.

Use `outcome: "reviewed_no_assertions"` and `assertions: []` to record an
abstention. For assertions, use `outcome: "asserted"`. Retain the operation ID
with the exact intent for replay and use `{"operation_id":"…","status":true}`
to query an accepted operation. An unknown response can be reconciled or resumed
using the same operation. A changed payload with the same ID conflicts. A stale
review revision requires fresh inspection. Complete reviews publish their
concepts, witnesses and progress together through the managed write workflow.

## Batch inspection and review

Gather the work list through its null cursor. Select about 100 roots at a time
as the workload permits. Submit source IDs and their exact listed revisions
in one `inspect_semantic_maintenance_source` request with
`batch: [{source_id, expected_review_revision}, …]`. Read the complete
inspection for each successful root before deciding its review. Follow
`next_cursor` on the same tool with `{cursor}`. Each result carries the
input `index`, `source_id`, `root_complete`, and a nested `result` with the
root's status and detail records. A stale root revision reports
`REVIEW_CONFLICT` for that root. If the graph view changes during pagination,
restart the batch inspection using current listing revisions.

Submit completed reviews to `review_source_concepts` with a stable
`batch_id` and a `batch` array. Each item has `source_id`,
`expected_review_revision`, `outcome`, `assertions`, and optional `concepts`.
Include abstentions as `reviewed_no_assertions` with an empty assertions array.
Concept aliases and atomic review limits apply per root. Review commits and
receipts are independent. A failed or stale review leaves that root unreviewed
by the submitted operation, and other roots can complete.

Use the write status, resume and result cursor workflow documented in
[Batch independent source roots](bulk-api.md#batch-independent-source-roots).
Check every root outcome and collect its review receipt or failure. Use a new
batch ID for corrected reviews once their earlier outcomes are settled.
Report blocked listing sources and unresolved review failures with the run's
results. The single-root forms remain available.

## Assertions and ordinary recall

| Kind | Input endpoints | Stored direction | Ordinary recall |
| --- | --- | --- | --- |
| `composition` | `whole`, `component`, `role` | Whole → component | Component → whole |
| `category` | `narrower`, `broader` | Narrower → broader | Broader → narrower |
| `ordering` | `earlier`, `later` | Earlier occurrence → later occurrence | Context in maintenance inspection |

Composition and category accept full concept IDs or request-local aliases.
A concept definition supplies `ref` and `body`, with optional `language` and
`node_type` (default `concept_leaf`). Its indexed stored body uses the same
content identity rules as ordinary binding. The default composition roles are
`member`, `cause`, `effect`, `subject`, and `object`. The installed
`bulk.composition-roles` can specify the allowed set.

Each assertion names an `evidence` array that includes the source under review.
Ordering endpoints are distinct full IDs of semantic source occurrences.
Evidence must also include each endpoint's published source root. Use the
original source to decide which relations are supported. Evidence is added to
the stable witness for the kind, endpoints and role. Other assertion kinds can
reuse the same endpoints and the primary source binding remains singular.

For a bound source about “previous conversation history,” inspect the exact
text and binding. Define the indexed concepts “previous conversation” and
“conversation.” If the text supports them, submit a composition from the
bound history concept to “previous conversation” with role `subject`, and a
category from “previous conversation” to “conversation.” Cite the inspected
root in both. In a fresh ordinary session, use `lookup_search_terms` on
“conversation,” then use the qualified concept ID in `get_source_results`.
The original root and exact body appear once. In a search tree, use typed
category and composition branches to request those relationships.
`get_source_concept_paths` provides the diagnostic witnesses.

## Categorize source nodes

Give a source node a `category` edge to a shared concept when the node is
an instance of a recognizable class. For example, a report root can belong
to “Bug report” and a branch within it can belong to “Workaround”. A root,
branch, or leaf can belong to multiple categories. Use the same concept
across records so an ordinary concept search can retrieve matching sources.

In `review_source_concepts`, set `source_id` to the published root and
`narrower` to the qualified ID of the root, branch, or leaf being categorized.
Set `broader` to a category concept ID or item-local alias, and cite the
root as evidence. For classification independent of binding review, use
`content:<source_id>` as the expected revision. Submit one assertion per
source-node and category pair.

```json
{
  "request": {
    "operation_id": "categorize-bug-report-1",
    "source_id": "<published-report-root>",
    "expected_review_revision": "content:<published-report-root>",
    "outcome": "asserted",
    "assertions": [{
      "kind": "category",
      "narrower": "<published-report-root>",
      "broader": "<bug-report-concept>",
      "evidence": ["<published-report-root>"]
    }]
  }
}
```

The edge points from the source node to the broader concept. Ordinary
source search can start at the concept and returns the enclosing published
root. A tree query can also require the edge with a `via: "category"` branch.
Review verifies the node belongs to the reviewed tree and the published root
matches its content address.

## Source annotations

A subject describes what a source is about. A genre describes what the source
is. A request for a fable can have the subject “fables” and the work written
in response can have the genre “fables.” Preserve this distinction even when
both should answer the same search.

Use the management tool `review_source_concepts` with the target's qualified
`source_id`. A content-addressed review uses `content:<source_id>` as
`expected_review_revision`. This form accepts source annotations and
categories of nodes in the reviewed tree. It
checks published root text against the root's content address and works
independently of decomposition or primary-binding review. It leaves the
ordinary binding-review queue and existing primary bindings intact. The same
assertions can accompany a normal reviewed-tree revision. Standard operation
identity, replay, per-root batch progress and write grants apply.

```json
{
  "request": {
    "operation_id": "annotate-fable-1",
    "source_id": "<work-root>",
    "expected_review_revision": "content:<work-root>",
    "outcome": "asserted",
    "concepts": [{"ref":"fable","language":"en","body":"fables"}],
    "assertions": [{
      "kind":"source_annotation","role":"genre","concept":"fable",
      "evidence":["<work-root>","<commissioning-request-root>"]
    }]
  }
}
```

Use a qualified existing concept ID or an item-local concept definition.
Evidence must include the annotated published root. Include other published N2
roots that support the assertion. Repeated assertions add support to the same
source/role/concept witness. `external_refs` is an optional list of opaque
provenance locators. N2 never resolves an external reference or requires an
external store. For a supervised transfer from another system, verify the
original text against its N2 content address, read the actual source and
supporting records, then supply the corresponding published N2 root IDs.

`provenance_concept` declares that a concept denotes source metadata, such
as a particular imported speaker label. This is a declaration about that
concept throughout the view. Only the owning namespace may make it.
A person's name alone does not establish such a role. Use `subject` and
`genre` for root-local positive claims. Inspect a published root and its
visible annotation witnesses with `inspect_semantic_maintenance_source` and
its `content:<source_id>` revision. The ordinary scored explanation returns
the same witnesses for contributing classifications.
