# N2 bulk source and concept API

Search result sets have unspecified order. Follow continuations to collect the
complete selection and use qualified IDs to identify results. Source decomposition
links carry their own sibling position in `source_index`.

The ordinary data tools include `ingest_source_trees`, `insert_source_trees`, `bind_source_concepts`,
`lookup_search_terms`, `get_source_results` and `get_source_concept_paths`. The ordinary endpoint
also exposes the separately privileged `manage_graph`. Each takes
exactly one structured `request` object. Raw `execute_gremlin` is available only
on the [separate root management endpoint](management-endpoint.md).
The envelope contract is `n2-bulk-v6`. Source writes use
`source_contract: "n2-source-sha256-v3"`. Concepts use
`n2-concept-sha256-v3` throughout. Their IDs include the canonical language,
concept type and stored body. Every N2 identity and hash is namespace-qualified.
The data API uses `api_revision: "n2-namespaces-v3"`.

During normal operation, committed nodes are never removed or merged. Multiple
source nodes may bind to one independent concept node. Reusing an existing
canonical ID does not combine or delete source paths or coalesce graph vertices.
Explicit development resets are administrative operations, outside the bulk API.

The caller prepares semantic atoms and vocabulary, selects explicit concept expressions between the
first two operations, and supplies lexical polarity explicitly. These tools do
not atomize text, generate synonyms, disambiguate senses, synthesize concept
compositions, or call a model/search API.

## Namespaces

All five ordinary data tools accept optional `request.namespace` and return
the resolved prefix as `namespace` on successful results, including pages
and operation status. Omission selects the authenticated principal's
configured default. Keep the same selector for insertion, binding, lookup,
recall, status, resume and every cursor page. A qualified element ID does
not change the selected profile.

An explicit `namespace.primary-prefix` is required. Configure optional
`namespace.read-prefixes` as a comma-separated list; the effective set is its
sorted union with the primary. Prefixes are exact, case-sensitive nonempty ASCII
schema identifiers; whitespace, empty entries and actual physical mapping
collisions are rejected. See [namespace behavior](namespaces.md) for the complete
ownership, qualified-hash, shared-backend, recovery and read-view contract.

All structured field/type names remain logical. Returned IDs and fingerprints
retain their full owner prefixes. Physical keys, types, edge labels, index names,
internal witnesses and controls derive from the exact owning prefix. Raw Gremlin
uses those physical names directly. No prefix substitution is performed in query
strings or user content. A readable foreign concept can be selected explicitly;
new definitions and every new assertion belong to the primary. Foreign source
assignment and foreign property/schema mutations are rejected.

A relationship is visible only when its owner and both endpoint owners are in
the read set. A source whose reserved primary target is excluded reports
`bound_outside_view`, retains its reservation and cannot acquire a replacement.
All data pages are bound to the view generation and a revision vector over every
readable namespace. A read-set change invalidates old cursors even after a
remove/re-add cycle or restart. Status/reconciliation can report historical
commit facts without presenting an excluded cached graph page as current data.

## Deployment prerequisites

Bulk tools require `bulk.enabled=true`, a private durable journal, and prepared
indexes/control state. One managed writer owns each physical graph and primary
namespace. Its graph admission record binds the matching durable journal. An
exclusive file lock prevents overlapping opens of that journal. Preserve the
matching graph and unfinished/recent journal state across a restart within a build. Full
requests, plans, inverse effects and results are retained only through the bounded terminal
replay window. After that window the graph's terminal lifecycle vertex is the compact
idempotency receipt and filesystem detail is removed. Quiesce the
previous writer and its submitted native work before starting a replacement.
Completed inserts retain each root ID and semantic node count in the receipt,
including inserts originally submitted in full format. Compacted replay returns
these source summaries with `REPLAY_COMPACTED` after the original mapping and
candidate details expire. For earlier full-format receipts, replay the identical
request to recover the root IDs if a status-only request returns no records.
Different namespaces can share one physical backend with separate journals.
Binding replans use content-addressed frozen-plan backing. Equivalent replans reuse one
file; when a changed plan is durably published, its superseded backing is removed. Root
result delivery and unpaginated direct terminal replies retire the current plan, intent,
unit and result detail immediately. A caller that disappears before delivery, or abandons
a direct result cursor, uses the bounded fallback window.

For JanusGraph with BerkeleyDB or HBase, an administrator can set
`bulk.bootstrap-schema=true` during startup. This uses native management to
prepare these exact composite indexes and verify `ENABLED` readiness:

| Index | Field | Uniqueness |
| --- | --- | --- |
| `example_n2_by_node_id` | `example_n2_node_id`, String/SINGLE | Unique, native LOCK |
| `example_n2_by_lookup_key` | `example_n2_lookup_key`, String/SET | Nonunique |
| `example_n2_by_edge_id` | Edge `example_n2_edge_id`, String/SINGLE | Nonunique lookup; unique native claim/CAS |

The `bulk_revision` property also uses native LOCK consistency. Ordinary
tool requests never execute management DDL. With bootstrap disabled, missing or
incorrect index definitions/readiness fail preflight with `INDEX_NOT_READY`.

Neptune uses its automatic property indexes and a guarded target control vertex,
not JanusGraph DDL. Before enabling bulk mode on an isolated **writer endpoint**,
an administrator initializes exactly one control vertex:

```gremlin
g.addV('example_n2_control').iterate()
```

The root-only raw bootstrap command uses `Q("example_n2_", "n2-bulk-control-v1")`
as the canonical control ID and
reuses compatible existing control state without resetting its revision. All N2 bulk and ordinary Gremlin mutations change the control revision
in their native transaction. Every bulk unit uses a revision/identity guard.
Multiple statements in a Neptune sessionless request share one native transaction;
see the [Neptune transaction contract](https://docs.aws.amazon.com/neptune/latest/userguide/access-graph-gremlin-transactions.html)
and [mutation isolation](https://docs.aws.amazon.com/neptune/latest/userguide/transactions-neptune.html).
Out-of-band writers must participate in this revision protocol. Read replicas
cannot provide the required write/readback fence. No cluster is provisioned.

Example configuration additions, using installation-specific paths:

```properties
bulk.enabled=true
namespace.primary-prefix=example_n2_
namespace.read-prefixes=example_n2_,example_peer_a_,example_peer_b_
bulk.state-directory=../data/example-bulk-v6
# Administrator startup provisioning, JanusGraph only:
bulk.bootstrap-schema=true
```

If omitted on JanusGraph, the journal defaults to the storage directory plus
`.bulk`. Neptune requires an explicit journal path. Existing bearer/OAuth/stdio
admission applies. These tools need normal data access, without `graph:manage`.
The current service grants admitted users access to its configured graph; this
release does not add per-element authorization. Cursors and operation records are
bound to the verified OAuth subject, configured bearer identity, or local stdio
principal, never to caller-supplied client information.

## Batch independent source roots

Submit one request per phase. Use about 100 source roots as a workload target.
The request still has to fit the installation's encoded MCP byte limit. Tree
size, assignment count and vocabulary affect how many roots fit. Jezero
runs independent roots concurrently. Insert, bind, inspect and review batches
share a process-wide limit equal to the CPU count available to the JVM.
Roots may finish in any order. Result rows retain their input order, and each
successful write commits independently.

| Tool | Batch request |
| --- | --- |
| `insert_source_trees` | `{batch_id, language, compact?, batch: [tree, …]}` with the same tree fields as in `trees` |
| `bind_source_concepts` | `{batch_id, language, compact?, batch: [{source_id, assignments, new_concepts?}, …]}` or the positional `{source_id, bindings}` item shape |

Prepare each tree's decomposition, bindings and synonyms using the same
semantic requirements as a single source. After insertion, collect mappings for
successful roots before preparing bindings. Concept aliases are local to each
binding item. Define a reused concept in each item or use its known qualified
ID. A subsequent item selecting the same root fails with `DUPLICATE_ROOT`.

Supply a stable `batch_id` and retain the original ordered request. If the tool
returns `in_progress`, accepted work continues on the server. Poll the same
tool with `{batch_id, status: true}`. If it reports `resume_required`, call
`{batch_id, resume: true}` or resend the exact original request. This also
recovers interrupted batches after restart. Changed intent under the same
batch ID conflicts. To correct a settled failure, send the corrected root
with a fresh batch ID. Successful roots have already committed independently.

A settled batch returns `results` rows with zero-based input `index`,
`source_id` when available, `root_complete`, and `result`. The nested result
carries the root's status, data or error. Check each outcome even when the
batch status is `complete`. If a root spans pages, collect all its fragments
until `root_complete: true`. The outer `next_cursor` advances through both
root outcomes and detail records. Pass only `{cursor}` on the same tool and
keep the original namespace selection. A null cursor ends the result walk.
The batch language can be overridden by an item. New lexical writes require an
explicit effective language. Previously admitted writes can finish or replay
using their original request and operation ID.

## Ingest a nested source tree and its bindings

Use the ordinary `ingest_source_trees` tool to queue one source tree and all
its bindings. Each new submission is asynchronous and takes exactly one root
with a stable `batch_id`. Supply the exact root text and place concept choices
and synonyms beside the parts they describe. The write scheduler splits large
trees into durable construction, binding, verification, and publication units.
Previously accepted batch identities retain their existing status and resume
workflow.

```json
{
  "request": {
    "batch_id": "backup-turn-7",
    "language": "en",
    "roots": [
      {
        "ref": "request",
        "source_metadata": {"content_origin": {"actor": "requester", "locator": "turn:7:request"}},
        "text": "We verified the backup before restarting the service. We verified the backup afterward.",
        "is": "backup verification around a service restart",
        "parts": [
          {
            "quote": "We verified the backup before restarting the service.",
            "is": "backup check before service restart",
            "parts": [{"quote": "verified the backup", "is": "checking a backup"}]
          },
          {
            "quote": "We verified the backup afterward.",
            "is": "backup check after service restart",
            "parts": [{"quote": "afterward", "also": ["after the restart"]}]
          }
        ]
      }
    ]
  }
}
```

Every root needs at least one part. `quote` is a literal substring of the
parent's resolved slice, with exact case, punctuation, line endings and
whitespace. A longer quote or a positive, one-based `occurrence` resolves
ambiguity. Occurrences are counted by start position inside the parent,
including overlapping matches. Child storage applies the normal outer-body
trimming to the exact slice. Input order defines sibling positions. Gaps,
overlap and equal sibling spans are allowed.

Root and branch concepts are explicit. `is` accepts wording or an object with
`content` or `concept_id`. New definitions can select `node_type`, and choices
can supply a language. An omitted leaf concept uses the stored words with their
case preserved. `also` supplies explicit concept synonyms and works on
self-bound leaves. Language defaults to the request or root, with an explicit
choice override. Include known attribution with normal `source_metadata`.
The recorded ingestion writer comes from the authenticated connection.

Poll with `{batch_id,status:true}` and follow the same tool's `next_cursor`
until null. On interruption use `{batch_id,resume:true}` or replay the exact
original request. Keep the same namespace and principal. An accepted response
records durable queue admission. A binding dependency group can expand well
beyond the incoming request size. N2 journals the expanded plan and submits
its individually guarded effects in provider transactions. Publication waits
for the whole root. The service splits native groups after confirmed external
capacity rejections when their effects can run separately. An indivisible
native effect can still hit the provider's limit. When the transport limit is
known, diagnostics include the measured and allowed bytes.

Each released write receipt finalizes its root
as it arrives. Batch results retain their original input order, and a batch
marked complete has terminal results for all roots. Check each `result.status` and collect all fragments through
`root_complete:true`. Root results contain `ref`, its qualified ID when known,
and completed source and assignment counts or path-based diagnostics. The
complete root, primary bindings, explicit synonym assertions and occurrence
metadata publish behind one operation fence. Successful native writes advance
the journal directly. Interrupted submissions reconcile their original receipts
and frozen effects. Shared deterministic concept identities keep the existing
ownerless lifecycle.

A repeat operation replays its original outcome. Reusing an operation ID with
changed intent conflicts. A fresh publication uses a new insertion timestamp
and gets its own root even when the text is byte-for-byte identical. If the
full source identity matches a published root, reuse requires matching structure,
bindings, synonyms and provenance. An incompatible occupied root returns
`SOURCE_CONFLICT` for that root. Other roots can finish. The separate typed
binding and metadata tools support their existing additive workflows. The flat
insert and bind routes also remain available for non-verbatim decompositions
and workflows that inspect insert candidates. Quote resolution in this route
supports literal contiguous spans. Source locators in metadata preserve
provenance and the caller supplies the exact root text.

#### Replace a published source

Set `replaces` on the new nested root to the qualified ID of the current
version. Send the complete new tree and bindings, including any desired
synonyms. The predecessor must be published in the selected namespace and
owned by the same recorded writer. The publication transaction claims its
single `source_mutation` edge to the replacement. Concurrent attempts cannot
fork the chain. If the claimed predecessor has already been replaced, the
root result reports `STALE_SOURCE_VERSION` with no visible effects. Retry an
interrupted submission with its original batch ID. A new attempt against a
new head is a new batch.

The new root reports `replaces`. Read any version with `get_source_metadata`
to see its adjacent `replaces` and `replaced_by` IDs, when present. Source
search matches current roots and their trees. Source-scoped synonym assertions
participate while their source version is current. Standalone assertions keep
their independent provenance. A source-version change invalidates an
in-flight tree search or term-lookup cursor with `GRAPH_CHANGED`. Start the
original query again to match the new head.

## Insert a forest and discover candidates

```json
{
    "request": {
        "operation_id": "forest-example-1",
        "language": "en",
        "trees": [
            {
                "tree_ref": "document-a",
                "content": "Original complete source text, including its whitespace.",
                "vocabulary": [{"term":"whole-expression alias","relation":"synonym","language":"en"}],
                "operations": [
                    {"op": "push", "node_ref": "phrase", "content": "a prepared phrase", "vocabulary":[{"term":"phrase alias","relation":"synonym","language":"en"}]},
                    {
                        "op": "push",
                        "node_ref": "atom",
                        "content": "bank",
                        "vocabulary": [
                            {"term": "bank", "relation": "synonym", "language": "en"}
                        ]
                    },
                    {"op": "pop"},
                    {"op": "pop"}
                ]
            }
        ]
    }
}
```

Each tree starts at its root. `push` creates a child and descends, `sibling`
creates the next child of the current parent, and `pop` ascends. A stream must end
back at its root. Root-only streams, root siblings, over-pops, unfinished descent,
duplicate references, unknown fields, empty trimmed
content and punctuation-only leaves reject the full forest before mutation.
Tree references are unique within a request; node references are unique within
their tree. The root reference defaults to `root` and may be supplied as
`root_ref`. Correlation references and operation IDs have at most 256 characters.
Navigation and schemas are flat, including for deeply nested source trees.

Root text is preserved exactly. Branch/leaf outer Unicode whitespace is trimmed,
with internal text preserved. The caller chooses atoms; child concatenation need
not reconstruct a parent's text. Vocabulary does not change a source atom into
a branch. Ill-formed Unicode is rejected before effects.

All canonical source and concept IDs are the exact owner prefix followed by
64 lowercase SHA-256 hex characters. For each field, encode an **8-byte unsigned
big-endian UTF-8 byte length** followed by those bytes. Define
`Q(P, fields) = P + lowercase_hex(SHA256(framed_fields))`:

- Language-qualified concept: `Q(P, ["n2-concept-sha256-v3", "concept_leaf" or "concept_branch", language, stored_body])`.
- Historical v2 concept: `Q(P, ["concept_leaf" or "concept_branch", stored_body])`.
- New source root: `Q(P, ["n2-source-root-provenance-v1", exact_root_body, canonical_identity_json])`.
- Historical source root: `Q(P, ["source_root", exact_root_body])`.
- Link at position `i`: `Q(P, ["source_edge", FULL_parent_ID, decimal(i)])`.
- Child: `Q(P, [inferred_source_type, FULL_link_ID, "0"])`.

Infer branch/leaf types from the complete validated flat input before addressing.
Their own text is not a positional identity input. Parent/link references are
complete qualified strings, never stripped suffixes or raw digest bytes. Logical
type strings participate in framing; physical schema names are resolved separately.

Physical source edges use
`P + hex(SHA256("n2-source-edge-v1" + NUL + direction + NUL + FULL_out_ID + NUL + FULL_in_ID))`.
NUL is byte 0x00. Links retain `source_index=i` and `parent -> link -> child`
topology with `out` then `in` direction. Witnesses, claims, markers, controls and receipts use qualified SHA-256 IDs. Backend-native handles remain private. Bare/unversioned identities and
noncanonical physical mappings are rejected rather than adapted.

Source identity combines exact text and the frozen provenance object returned as
`source_identity` by `get_source_metadata`. Encode the object as compact JSON
with recursively sorted object keys. It contains `original_author` from
`content_origin.actor`, `original_timestamp` from `content_timestamp.value`,
the authenticated `insertion_author` principal, the UTC `insertion_timestamp`
sampled at admission, and the complete validated `source_metadata` object.
Unknown original fields are null. The service binds this identity once per
accepted intent and retains it on restart. Every input alias keeps its mapping.
Vocabulary, local references and operation IDs do not participate in tree identity.
Changed content, type, position, endpoints or managed child sets at an occupied
address produce `SOURCE_CONFLICT`; no overwrite or random fallback occurs.
Creation provenance stays with the original creator; each operation retains its
own correlations. Hash identity does not create an utterance-occurrence subsystem.

This contract starts from corrected typed identities. Unsupported source contract
names and prefixed UUID references fail before effects. Wrongly occupied
hashes produce conflicts; normal operations never rekey, merge, remove or repair
those vertices. Reset disposable development data administratively when needed.

Results contain `mapping` records for every source node and `candidate_group`
records for every semantic root, branch and leaf. Mapping fingerprints can be
supplied later as `expected_hash`. Each group correlates `tree_ref`, `node_ref`
and `source_id`. For groups split across pages, assemble the ordered `part`
records for that correlation. `group_complete` marks its final part.

The caller supplies the language for each tree, either on the request or on the
tree. A non-pop operation can override the tree language. Insert searches the
body of every semantic node as well as any supplied vocabulary. A vocabulary
item can override the node language. Missing or blank effective languages
return `INVALID_REQUEST` before a new write is admitted. Direct hits use JSON
`[language, term]` keys after
Unicode NFKC normalization, whitespace collapse and locale-independent
lowercasing. Language remains part of the key. Each visible concept linked to
a direct hit by an explicit concept-to-concept synonym qualifies in either
direction. Expansion starts only at direct hits and takes one hop. Antonyms
and structural edges do not expand candidates. Dangling or excluded references
supply no evidence.

Each concept appears once in `candidates`, as an object with a `concept` carrying
its qualified ID, type and stored body. The group's `candidate_evidence` entries
refer to it by `concept_id`. A `kind: "lexical"` entry retains the supplied query
term and language, matched indexed term and language, `query_relation`,
`term_relation`, `index_witness`, and any parent and parent witness. A
`kind: "synonym"` entry carries the direct `seed_concept_id` and
`synonym_edge_id`. Multiple terms, parents, seeds and witnesses retain distinct
evidence. A later part may carry only evidence for candidates declared earlier.
An empty group has both arrays empty. The results suggest choices for a
subsequent bind request, where the caller specifies target and polarity.

Source insertion uses bounded native element/ownership transactions, not a
whole-tree transaction. A durable normalized manifest precedes effects. Native
root reservations follow deterministic root order; compatible foreign active work
returns `in_progress`, incompatible manifests conflict. Native identity guards
prevent duplicate canonical edges. Each change checks the root lifecycle and
current revision. Actual after-images and receipts reconcile interrupted writes.

Root lifecycle is building or complete; operation conflicts are
also durable. Publication requires full vertex, edge, sibling-order and incoming/
outgoing managed edge-set verification under one revision, followed by guarded
completion publication. Building trees are visible to raw observation, but typed
binding/path/candidate access returns `INCOMPLETE_TREE`. Candidate discovery and
result pagination does not rematerialize complete trees. Source results report
completed elements and roots. All effects become eligible together when the
operation publishes its committed lifecycle.
`construction_complete` describes source publication. Each candidate group adds
`source_type`, `binding_status` and `primary_concept_id`. `ingestion_complete`
reflects whether **all semantic subjects in this observed forest** were bound;
structural completion alone does not finish ingestion. Candidate coverage is a
frozen observation, not a fresh audit when replayed.

## Bind one primary concept and assert its explicit synonym set

Every semantic `source_root`, `source_branch` and `source_leaf` needs exactly one
primary concept when ingestion is finished. Physical source/concept relationship
intermediates and operational records are excluded. Source construction and
binding remain separate logical operations. A bind that depends on provisional
construction follows managed ancestry and rollback rules.
Omitted source nodes remain work. A complete bind result covers the **submitted
assignments**, with `completion_scope: "submitted_assignments"` and global
`ingestion_complete: null`; it never claims a corpus-wide ingestion audit.

```json
{
  "request": {
    "operation_id": "bind-all-levels-1",
    "new_concepts": [
      {"ref":"selected-clause", "node_type":"concept_branch",
       "content":"I like hotdogs", "language":"en", "vocabulary":[]},
      {"ref":"clause-alternative", "node_type":"concept_branch",
       "content":"I enjoy frankfurters", "language":"en", "vocabulary":[]}
    ],
    "assignments": [{
      "ref":"clause-choice", "source_id":"<actual returned branch ID>",
      "selections":[{"new_ref":"selected-clause", "relation":"synonym"}],
      "synonyms":[{"new_ref":"clause-alternative"}]
    }]
  }
}
```

Use actual typed IDs in place of angle-bracket placeholders. Every assignment has
exactly one selection, naming one existing `concept_id` or `new_ref`, with explicit
`synonym` or `antonym` binding polarity. New definitions accept `node_type` as
`concept_leaf` (default) or `concept_branch`. The semantic caller chooses the type;
source position and word count do not. A primary fixes its target and polarity;
a different target or polarity conflicts rather than adding a second primary or
replacing/deleting the first. Native unique source reservations plus revision and
identity guards enforce this across workers. Same choice repeats idempotently.
`expected_hash` optionally freezes a source observation.

`assignments[].synonyms` names explicit concept references, each with exactly one
`concept_id` or `new_ref`. Omitted sets default to no additional assertions;
`binding.synonyms_supplied` reports whether a set was actually supplied. Empty
sets are valid, and a later smaller set removes nothing. Resolve aliases before
set deduplication. The primary appearing in its own set is a no-op; no self-loop.
Aliases still all receive `concept_mapping` rows.

Each anchor/member pair creates or reuses **one symmetric logical synonym
relationship**, with a stable physical witness and deterministic additive
per-operation assertion provenance. Storage orientation is immaterial to recall.
Native node-ID claims and revision guards prevent concurrent forward/reverse
assertions from creating duplicate pairs. A/B and B/C assertions do not write
A/C; no clique, component merge, automatic synonym generation or polarity
inference occurs. Endpoint types distinguish concept/concept synonyms from
source/concept primary bindings even though both can use the `synonym` label.

V3 concept identity includes type, explicit stored language and stored body.
Language tags are case-insensitive and retain their subtags. Two definitions
with the same type and body in different languages have separate identities.
Every selection of a v3 concept supplies its stored language. Bodies are outer-trimmed. Internal
whitespace, case, Unicode form, BOM and newlines remain exact. Blank/ill-formed
bodies reject. Previous sense-key fields are rejected. Same-type/body definitions
reuse the same node across sources, aliases, workers and restarts. Original
creation provenance stays original; managed body/type/hash mismatches conflict.
No concept-composition relationships are inferred or created by this tool.

Every selected and synonym-member expression is indexed, including its stored
body, using the explicit language on the reference, its referenced definition,
or the request, in that order. Additional vocabulary inherits the definition’s
language when a request language is supplied. Otherwise each vocabulary item
needs its own language. Use `und` for text whose language is unknown. Queries for `und` also
search vocabulary indexed under the former empty-language key. Additional supplied vocabulary remains
a deterministic additive set of original term/language/polarity records; lookup
keys retain the independent NFKC/whitespace/lowercase policy. Per-operation
vocabulary and relationship assertions are retained as deterministic JSON sets.
Vocabulary/index/provenance changes do not change content identity. Returned
fingerprints are observations of content plus metadata, not identity hashes.

One source binding, its required concept creations, explicit synonym edges and
metadata and index contributions publish with their introducing write. Shared definitions form
indivisible groups; independent completed groups survive a later failure. A
received native abort can replan pending additive assertions against fresh
metadata, retaining frozen source observations and existing relationship identity/
assertion preconditions. A vanished observed binding is not recreated by replan.
Ambiguous outcomes reconcile the original receipt before mutation. Later additive
assertions do not invalidate that commit-time proof.

Results contain `binding`, `synonym` and `concept_mapping` rows. Binding rows
include source/concept types, primary identity/polarity, witness and resolved
synonym IDs. Synonym rows retain assignment/anchor/member/witness correlation;
several rows may refer to the one pair witness. Mapping rows cover every supplied
alias and return the actual stored body/type. Consumers select by `record_type`.

The public `TypedIds` ordinary-code helper provides framing, accepted body
preparation, source addressing, and indexed `lookup(reader, type, body)` with exact
type/body verification. A hit is an entry candidate, not a sense or truth verdict.

## Recall original source text

### Write compact source turns

Set `compact: true` on an insert request to receive each root’s ID and semantic
node count plus nonempty candidate groups. A candidate group identifies the
source by its zero-based preorder `ordinal`. The root is position zero, and
the remaining positions follow the order of `push` and `sibling` operations.
Compact navigation permits omitting `node_ref`. Return to the detailed insert
format or use `lookup_search_terms` when candidate wording and evidence are
needed. Follow normal result cursors for groups that span pages.

Send the root ID once to bind by ordinal. The `bindings` array has exactly one
entry for every semantic source node. Use `null` for an intentional omission,
`true` to use the stored source body, or a qualified concept ID to select an
existing concept. An object lets the caller specify a custom concept body or
type, polarity, language, vocabulary, or explicit synonyms.

```json
{"request":{"operation_id":"compact-bind-example","source_id":"<qualified root ID>","language":"en","bindings":[
  true,
  "<qualified existing concept ID>",
  {"content":"past due invoice","synonyms":["overdue invoice"]}
]}}
```

For an object choice, supply exactly one of `source_body: true`, `content`,
and `concept_id`. `node_type` defaults to `concept_leaf` for new definitions.
`relation` defaults to `synonym`. Explicit synonyms can be literal concept
bodies or objects selecting an existing `concept_id` or defining a custom
`content`. Jezero resolves ordinals against the published source tree and uses
the standard guarded binding planner. Positional writes default to compact
results with the number of completed assignments. Set `compact: false` for full
results, or use `compact: true` with detailed assignments to reduce only the
reply. A compact receipt retains root IDs and binding counts after detail is
retired. A replay with retired insert detail flags candidate discovery as
incomplete so it cannot be mistaken for a new lexical observation.

### Discover and select concepts

Call `lookup_search_terms` with one or more unique caller refs. No graph IDs
are required. Specify `language` for every term.

```json
{"request":{"terms":[{"ref":"b","term":"bank","language":"en"},{"ref":"r","term":"river","language":"en"}]}}
```

Each `term_group` preserves the submitted ref, text and language. Its
`candidates` carry readable concept IDs, types and stored bodies.
`candidate_evidence` carries direct lexical evidence with the matched
vocabulary polarity, plus evidence from one visible explicit synonym hop in
either direction. Set `follow_synonyms: false` on an individual term to keep its direct
indexed matches and skip the explicit synonym hop. Other terms use their own
settings. An unmatched ref still returns its group with empty arrays.
Normalize and resolve terms under the same rules as insert. The read creates
no graph records. Assemble successive group `part` records by ref through
`group_complete`. `lookup_complete` marks completion of all term discovery,
and `results_complete` marks the final result page.

### Match a search tree

Send `get_source_results` a `search_tree` whose leaves anchor to concepts
selected by `lookup_search_terms` or another verified source. Use full
namespace-qualified concept IDs. A single concept leaf is a valid search tree.

```json
{
  "request": {
    "search_tree": {
      "children": [
        {"concept_id": "<speaker concept ID>", "follow_synonyms": false},
        {"concept_id": "<topic concept ID>"},
        {"concept_id": "<Story concept ID>"}
      ]
    },
    "source_filter": {"min_depth": 2}
  }
}
```

An internal node matches a real concept or source node. Each child must match
at a proper descendant of that node. Each path can have a different length.
For `(A, (B, C), (D, E))`, the two inner groups must each match somewhere
below the outer match. Their leaves can lie at different depths below their
respective matches. The two groups can share a landing if it satisfies both
patterns.

Descendant paths use logical source decomposition, positive primary bindings
from source nodes to concepts, concept composition from whole to component,
category edges from any source node to a concept, and published subject or
genre annotations from a source root to a concept. A search anchored directly
on a category concept can return the published sources containing matches.
Explicit synonyms are symmetric. Each route can use one synonym hop before
its next structural step. The anchor and all its direct synonyms are eligible
at the same position. Arriving through a synonym consumes that hop. A structural
edge such as composition restores it. Query grouping and `self` preserve the
route's allowance, including at the final concept landing. A proper descendant
requires a structural step. The read view and publication checks apply to every
step.

Set `follow_synonyms: false` on a concept leaf to match its exact concept ID
without lateral synonym hops or thesaurus synonym candidates on that branch.
Structural relationships and positive source bindings still apply. Other
leaves can expand independently. Antonym substitutions are controlled
separately by `antonym_search`. Set it to false when you want only ordinary
matches.

A node can specify `node_type` as `source`, `concept`, or a concrete type such
as `source_root`. `match` defaults to `all`. Set `match` to `any` to accept
any positive child or branch. The optional `branches` list adds typed conditions
alongside `children`. Each branch uses `via`, `tree`, optional `direction`
(default `out`), and an optional relationship `role`. With `exclude: true`,
a witnessed branch disqualifies the candidate node at that same scope. At least
one positive condition is required. Direction is described from the candidate
parent toward the child match.

A `source_branch` whose children are concept leaves or untyped `any` groups of
concept leaves treats each child as one phrase slot. An `any` slot succeeds
when one of its alternatives matches as a proper descendant of the phrase
branch. This also supports `any` groups nested within a slot, preserving each
alternative's synonym setting and position for contrast substitutions.
A `source_root` query for one such phrase checks the candidate trees
independently. It can return verified roots while more trees are being checked,
including when the caller requests a bounded number of results.

| `via` | Direction described as `out` |
| --- | --- |
| `descendant` | Any proper structural descendant, as for a bare child. |
| `source_child` | One logical source parent-to-child link. |
| `source_descendant` | Zero or more logical source parent-to-child links. |
| `binding` | A published source node to its positive primary concept. |
| `composition` | Concept whole to component. A role can select a named component. |
| `category` | Narrower concept or node in a published source tree to broader concept. |
| `ordering` | Explicit earlier source occurrence to later occurrence. |
| `source_annotation` | Published source root to its annotated `subject` or `genre` concept. The role is required. |
| `self` | The same graph node. |

Composition branches with `cause` and `effect` in an `all` group require a
shared review scope and published evidence root. This tests the stored
assertion context. Bare source decomposition does not establish a causal role.

Each source result contains `source_id`, exact `text`, recorded writer
attribution where present, and `matched_root_ids`. The latter is the distinct
list of source or concept nodes where the full query matched and which lead
to that source. Source matches ascend the source-parent chain, with the root
itself included when it matches. Concept matches reach source occurrences
through their positive bindings, then ascend the same chain. A source appears
once per fully qualified ID. Each hit carries the witnesses known when it is
delivered. Later pages can attach more evidence to that source ID.

Every source result carries `source_locator`, `original_author`, and
`original_timestamp`. These are the stored root identity's
`source_metadata.content_origin.locator`, `original_author`, and
`original_timestamp`. Each unknown value is `null`. The timestamp describes the
original content. A root with additional occurrences retains its original
identity values in search results. Use `get_source_metadata` on the owning
installation for the full occurrence list. A result read through an overlay
includes these fields within the same visibility boundary as its source text.
The fields appear on the first page and all continuation pages of a search
started with this result format.

Tree requests accept the following Boolean options.

| Field | Default | Effect |
| --- | --- | --- |
| `antonym_search` | `true` | Add contrast matches based on explicit outgoing concept antonyms. |
| `thesaurus` | `false` | Add local English synonym candidates to normal matching and local English antonym candidates to enabled contrast matching. |
| `compare_result_parents` | `true` | Compare the source parents of ordinary phrase hits and record supported links between their bound concepts. Pass `false` to skip comparison and writes. |

### Set query priorities

Set `priority` to a positive integer on a term, group, or typed branch that
is an immediate positive arm of `match: "any"`. A marked group or typed
branch counts once when its complete constraint matches. A marked arm's
descendants and excluded branches cannot carry marks. Unmarked optional arms
come after every explicit tier. Searches without marks use the ordinary
streaming order. Use unmarked searches for untargeted start-of-turn recall.

```json
{
  "request": {
    "search_tree": {
      "node_type": "source_root",
      "match": "any",
      "children": [
        {"concept_id": "<rank results concept>", "priority": 1},
        {"concept_id": "<query terms concept>", "priority": 1},
        {"concept_id": "<N2 concept>", "priority": 2}
      ]
    },
    "max_roots": 5
  }
}
```

The highest tier with an eligible hit supplies the sources. Normal and enabled
contrast variants use the same discovery tier. N2 checks lower priorities
within each candidate's source tree. It tries the next tier only after the
current tier is exhausted and no candidate passes the complete tree, exclusions,
and source filters. An empty work page or partial coverage does not establish
that a tier is empty.

Within each stream, the number of matched arms at priority 1 is compared first,
then priority 2, and so on, with qualified source ID as the last tie-break.
Synonym matches earn the same credit as direct matches. Contrast substitutions
inherit the priority of their query occurrence. Each contrast score comes
from one matching substitution. Normal and contrast results alternate, starting
with normal, and a source still consumes one position. Result rows report
`matched_priority_parts` as `{path, priority}` entries for explicitly marked
arms in the stream and variant that supplied the result. The path is a JSON
Pointer into the original `search_tree`.

`max_roots` and `max_bytes` apply to the resulting sequence. N2 can return
empty pages with a continuation while it verifies candidates and settles the
order. Common top-tier terms can increase the wait for the first result.

### Compare phrase parents

A phrase for this comparison is a `source_branch` group of positive descendant
concept anchors, used as the tree or as a direct descendant group of its outer
`source_root`. N2 takes the innermost matching branches in the source results
delivered by the search, including continued pages. At least two distinct
returned roots must supply matches for the same phrase. A disjunctive group
compares hits that satisfy a shared child anchor. The ordinary stream supplies
the evidence.

N2 aligns the immediate parents at the matching branch's position. It requires
at least one other child and agreement of the ordered sibling concepts by
exact binding or one explicit synonym hop. For two distinct positively bound
parent concepts it records a symmetric `phrase_parent_match` edge, with the
source roots, parents, phrase branches and sibling bindings as evidence.
Repeated searches reuse the same concept-pair edge and deduplicate identical
evidence. Use a typed `via: "phrase_parent_match"` branch to traverse supported
links in either direction. This is an explicit search relationship.

On managed deployments the final result page reports `parent_comparison` with
the durable operation ID and an `accepted` or `complete` status when work was
submitted. Publication follows the managed writer and may finish after the
search results. `error` reports an admission failure separately from the search
results. Publishing requires the ordinary write grant for the selected
namespace. Read-only grants retain ordinary search.

Each contrast variant substitutes one concept occurrence in a positive branch.
The rest of the tree, including typed branch roles and scoped exclusions, and
the source filters apply to every variant. A textual negation creates no
antonym relation. Normal matching and each contrast variant use the same
tree matcher.

Verified hits are delivered in alternating normal and contrast turns, starting
with normal. When the next stream is still searching, its turn waits even if
the other stream has hits queued. Once the next stream is exhausted, the other
stream can deliver its remaining hits. Unmarked searches deliver in arrival
order within each stream. Each cursor preserves its own delivered order.
Duplicates consume no result slots. `stream` identifies the stream that
provided the result at its position, and `streams` lists known origins.
Contrast results include `antonym_substitutions` with the JSON Pointer to the
occurrence in `search_tree` and its old and new concept IDs. Evidence identifies
the explicit graph edge as `antonym_edge_id` and the offline resource as
`thesaurus_resource` when each contributed.

If more witnesses, origins, or substitutions are found for a delivered source,
a later page can include a `provenance_updates` entry keyed by `source_id`.
Merge its cumulative `matched_root_ids`, `streams`, and
`antonym_substitutions` into the earlier hit. Updates carry no source text,
consume no result slots, and can arrive on a page with an empty `records`
array. Once the search reaches a requested limit, it can stop looking for
additional evidence.

Independent tree steps can run concurrently. Ordinary and contrast variants
reuse the matching work for branches that have identical constraints. The
matcher starts workers for ready steps within the existing per-call work budget.
An installation can set `bulk.tree-search-parallelism` to cap workers per request.
A value of one runs the same plan serially.

`source_filter.min_depth` is optional and inclusive. It counts logical links
along the longest root-to-leaf path in the published source decomposition.
A root with no children has depth zero. The filter is checked before
`max_roots`, `max_bytes`, or pagination. `max_bytes` counts exact source
text in UTF-8. `max_roots` and `max_bytes` limit the delivered prefix of the
search's result order.
A limit can end a search before traversal is complete. If additional matches
are still unknown, `more_available` is null.
Jezero packs result pages and returns an opaque continuation when more
matching or delivery work remains. Follow empty work pages through
`results_complete`. Start a fresh tree search if you have an old postfix
cursor.

Apply a date interval with, for example,
`"source_filter":{"time_range":{"clock":"source","from":"2026-12-05","before":"2026-12-07"}}`.
Use at least one bound. `from` is inclusive and `before` is exclusive. A
bound is an ISO calendar date (midnight UTC) or a UTC instant ending in `Z`.
`clock` defaults to `source`, the recorded content timestamp. A replacement
without a supplied content timestamp inherits its predecessor's available
source time. Select `publication` for when the particular version first
became available in N2. A date-only source observation matches a range that
overlaps that UTC date. Roots without a known timestamp for the selected
clock are omitted during matching, before result limits. Existing timestamp
metadata is used as recorded. A time-range query does not change stored data.

#### Provision the offline English thesaurus

Generate the local artifact using the pinned [Open English WordNet 2025
release](https://github.com/globalwordnet/english-wordnet/releases/tag/2025-edition).

```sh
python3 scripts/prepare-thesaurus.py /path/to/thesaurus.tsv
```

The preparation script verifies the source archive and license by SHA-256.
It extracts same-synset lemma pairs and explicit sense-level antonyms, and
carries the Open English WordNet and Princeton WordNet attribution and license
notices in the artifact. The derived dataset is available under CC BY 4.0 and
the underlying Princeton WordNet License. Use `--xml` and `--wordnet-license`
to prepare from already downloaded files.

For an immutable deployment, include the generated artifact with its
attribution and license notices. The runtime default is
`current/thesaurus.tsv` relative to the service working directory. Use
`bulk.thesaurus-file` for another installation layout. Lookup uses that local
file and does not contact the network. An explicitly enabled tree search fails
with `THESAURUS_CONFIGURATION` if the file is missing, unreadable, or malformed.
A disabled search does not open the file.

Dictionary alternatives are resolved through exact, language-qualified
N2 vocabulary matches. English regional tags may also resolve through
`en`. If a lemma has multiple senses or several existing graph candidates,
the matcher considers those candidates under the original query constraints.
The resource name in the response identifies the local dataset used. No
dictionary match creates a graph assertion.

### Use explicit seed recall

For upward and lateral recall, supply the same
`source_nodes`, `concept_nodes` and optional `traversal` selection described
below to `get_source_results`. This seed-based request form is separate from `search_tree`. A readable, complete root used as a seed
also counts as a match. Explicit seeds can
select concept roles, lexical relations, or source siblings.

```json
{"request":{"concept_nodes":[{"ref":"selected","id":"<qualified concept ID>"}]}}
```

In explicit seed recall, each record contains `source_id`, exact `text` and `score`. Attributed
records also include `writer_principal`. Legacy records created before writer
attribution omit that field, and `get_source_attribution` reports `unattributed`
for their visible elements. All records also carry the same `source_locator`,
`original_author`, and `original_timestamp` fields as tree-search results.
Text comes from the stored source root and preserves
whitespace, punctuation, line endings and Unicode.
The walk returns a root once per full qualified ID across seeds, routes and
pages. Separate readable namespaces with identical root text still produce
separate matches. With no reachable roots the completed result has an empty
`records` array. Unavailable or invalid seeds keep the existing recall errors.

The envelope includes `status`, `traversal_complete`, `results_complete`,
`offset`, `safe_continuation`, `next_cursor` and the contract markers. While the
bounded walk is in progress, a page may contain few or no roots. Follow
`next_cursor` with a cursor-only request until it is null. Lookup and recall
continuations keep the same signed selection, principal and readable namespace
generation. Each page may observe the graph at a different time. A data write
does not invalidate the cursor, even when it changes what a fresh search would
find. If an expected source disappears before a page reads it, that page skips
it. Recall can use the indexed portion of the current corpus during a rebuild.
`coverage: "partial"` marks known omissions. `results_complete` says the
iterator has finished delivering its selected records. A root that cannot fit within
the configured response budget produces `RESULT_TOO_LARGE`. Start a fresh
search if the result schema has changed since its continuation was issued.

## Verify who wrote a source element

Call `get_source_attribution` on the ordinary OAuth endpoint with qualified
vertex and edge IDs. Each request reads up to 128 elements in the connection's
selected namespace view.

```json
{"request":{"elements":[{"kind":"vertex","id":"<qualified source vertex ID>"},
                        {"kind":"edge","id":"<qualified source edge ID>"}]}}
```

The server supplies `writer_principal` on new source-tree vertices and edges,
and on new concept vertices and binding or synonym edges created by ordinary
binding writes. Reused identities retain their creation attribution. Callers
supply source content and semantic selections through the ordinary write
schemas. Those schemas reserve attribution for the server.

Compare `writer_principal` with `equivalent_principals` from
`get_connection_metadata` for the element's owning namespace. A match to
`principal` identifies the connected principal. A match to another item in the
list identifies a linked principal. Normal source search requires a writer hash
on every root. In the exact-element lookup, `unattributed` identifies a readable
element without writer metadata, such as some concept vertices.
Missing and invisible IDs return `missing_or_forbidden`. A structural
`source_edge` vertex also returns the IDs of its physical source edges.

The same hash rule is used by attribution and connection metadata. It prefixes
the exact namespace to the lowercase SHA-256 digest of the length-framed UTF-8
fields `n2-security-principal-v1`, the namespace, and the exact principal ID.
Each field uses an unsigned eight-byte big-endian UTF-8 byte length. Use the
hash as an identifier within its namespace.

## Explain a scored root

Call `get_source_concept_paths` with `explain_root` and the explicit
`concept_nodes` or `source_nodes` seed selection used for scored recall. Results include the
combined `root_score`, per-operand membership, score and strongest activation,
and the strongest path for every distinct contributing bound concept. Each
`contribution` names its bound source node. Each `scoring_edge` identifies the
operand, binding, endpoints, type, factor and witness. A contribution or winning witness with `annotations` identifies the role,
assertion edge, supporting N2 roots and any supplied external references. The
witness for an inferred step is a visible root containing both concepts. Follow cursors through
completion. Requests using the existing diagnostic seed form without
`explain_root` keep the general-purpose witness graph described below.

```json
{"request":{"explain_root":"<source root ID>","concept_nodes":[{"ref":"seed","id":"<concept ID>"}]}}
```

## Retrieve a bounded upward/lateral witness graph without node retraversal

```json
{
  "request": {
    "concept_nodes":[{"ref":"clause-alternative", "id":"<typed concept ID>"}],
    "source_nodes":[{"ref":"known-root", "id":"<typed source-root ID>"}],
    "traversal":{
      "concept_roles":["cause","effect","member"],
      "lexical":[{"role":"synonym","direction":"both"}],
      "source_siblings":false
    }
  }
}
```

Both `source_nodes` and `concept_nodes` accept every semantic level. Previous
seed field names are rejected. At least one array must be nonempty. Duplicate
IDs retain all input correlation aliases.

The iterative walk follows explicit concept synonyms laterally in both directions,
crosses between concepts and every bound source occurrence, ascends ordered
source parent links to exact roots, and can move through higher-level bindings
and synonyms. It never descends source decomposition implicitly. The explicit
`source_siblings` option remains scoped lateral context. Explicit concept-role
ascent uses stored `concept_edge` intermediates; compositions are not inferred.
Concept synonyms default to symmetric traversal; physical `in`/`out` orientation
cannot restrict their symmetry. Explicit antonym selection retains directional
polarity and is not synonym-cluster membership.

A global stable-ID ledger admits each logical source/concept node for graph
expansion once, including across pages/restart. Revisits are observed/skipped,
not expanded again and not automatically classified as missing information.
After adjacency is recorded, bounded correlation bookkeeping propagates seed
aliases and witness arrivals over that fixed record without additional graph
expansions. Canonical returned routes are simple, and a source path has one
validated parent at each step. Source ascent is the acyclic portion; malformed
source parent/link/cycle state is an integrity error. Synonym cycles terminate.

Outputs are `node`, `relationship`, `arrival`, `recall_path`, `concept_path`,
`source_path`, `source_status`, `association` and `frontier` records. Node rows
occur once per expansion; relationship/arrival rows retain alternative witness
correlations even when one canonical route first reached a shared node. Recall
paths can mix source/concept levels. Concept paths expose their valid concept
segment and any source-binding `entry`. Source paths ascend toward actual source
roots. `root_kind` distinguishes a source root from a concept context. Every path
has no repeated logical node. Associations explicitly name their origin, source,
primary concept/polarity, binding witness and path IDs; never zip unrelated arrays.
Unbound source statuses report remaining ingestion work. Physical source/concept
intermediates stay out of node sequences, retaining indexes/roles/witnesses.

This is not exhaustive enumeration of all simple paths and not a full-query-tree
matcher. Role/depth/time/byte constraints remain explicit frontiers or physical
errors. A skipped revisit alone is not a frontier. `expanded_nodes`,
`skipped_revisits`, current work `phase`, and pending work describe progress.
`adjacency_edges_examined` counts validated concept adjacency edges across slices,
including progress within a concept whose expansion has yet to finish.
Walking, correlation and result publication all resume through signed cursors.
`traversal_complete` and result-page `results_complete` are separate. A graph
change in any readable namespace invalidates a continuation before cached
pages are returned. Read-set changes rotate a persistent configuration generation,
so remove/re-add cycles cannot resurrect old cursors. Large multi-seed correlation state may exceed its configured byte
budget rather than silently dropping origins or roots.

## Asynchronous insert and bind batches

Set `async: true` alongside `batch_id` and `batch` on `insert_source_trees`
or `bind_source_concepts`. N2 persists the ordered intent and adds it to its
local durable queue before replying with `status: "accepted"` and `batch_id`.
The acknowledgement includes planned `source_ids` in input order when they fit
the response budget. The IDs are addresses, and ordinary reads can use the
effects after publication. Invalid input rows appear as per-root errors in the
final result. An overloaded queue returns `QUEUE_FULL` before accepting new work.

```json
{"request":{"batch_id":"bind-17","async":true,"after_insert_batch":"insert-17",
  "language":"en","compact":true,"batch":[{"source_id":"<accepted source ID>","bindings":[true,true]}]}}
```

`after_insert_batch` names a previously accepted async insert by the same
principal in the same namespace. The bind may be queued immediately. Each bind
root becomes ready when its own insert succeeds, even if another root in that
insert batch is still building. A failed insert produces `DEPENDENCY_FAILED`
for its dependent bind root. Roots outside the named insert batch are rejected.
A bind without this field selects already published sources.

Sol enables `bulk.single-root-source-writes` to require one root for new flat
source-write batches and direct tree inserts. Binding units within a tree can
still be submitted separately. The constraint applies at admission, so
previously accepted work can finish under its original identity.

Ready inserts and binds share a write queue per namespace. Workers take
durable units of source construction, concept binding, effect verification, or
rollback. An operation with work remaining returns to the end of the ready
queue. Set `bulk.write-workers` to a positive integer to configure the write
scheduler pool at service startup. Providers with independent managed writes
default to four workers per available core. Native transaction admission has
its own provider limit. Earlier operations on the same root keep precedence,
and a unit waiting on a dependency yields its worker.
Source construction uses postorder so a chunk can contain subtree vertices and
their internal edges. A small tree can reserve its ID and write its data in one
native transaction. Larger trees reserve first. Independent writes from one root can run together
on providers that support them. Cross-chunk edges wait for their endpoint
chunks, and a unit's receipt is written after its chunks settle. Binding
chunks can carry a concept together with its primary assignment.
BerkeleyDB can pack up to 64 source elements into a guarded construction unit.
Each source is verified before publication. Rollback retracts dependent writes
before their producers and walks each operation's units in reverse order.
Startup resumes incomplete operations and accepted batches from the matching
journal. Keep the journal and graph together across deployments.

The [standing N2 concurrency rule](../AGENTS.md#n2-concurrency) sets the threshold for global locks and retry.
N2 runs independent graph reads and typed writes in separate native transactions.
Deterministic addresses, native uniqueness constraints and receipts handle
collisions on the same facts. A known abort can be retried with the same intent
and ID. An unknown outcome first requires reconciliation against the original
receipt. Concurrent requests using the same result cursor can return
`GRAPH_BUSY`. Retrying that cursor preserves its position and replay behavior.
Each namespace uses one durable write journal to recover accepted operations and
their dependencies. Journal ownership and metadata synchronization cover that
journal. Once startup recovery finishes, native transactions and network reads
run outside its coordination.

Deterministic concept leaves and branches are ownerless. Their typed identity
lets writes complete a partial concept or reuse its full image. Vocabulary
and assertion metadata merge additively. Source trees and binding edges retain
their operation owners and publication rules. A binding rollback retracts its
owned effects and leaves the shared concept identity available.
Give queued work time to drain before rolling back to a release without this API.
Reusing the same batch ID and request returns `accepted` again without repeating
completed effects. Changing the request conflicts. Clients can skip polling when
durable handoff is sufficient. For status and verified per-root results, use
`{ "batch_id": "bind-17", "status": true }` and follow any `next_cursor`.
The batch's `complete` status means all roots settled. Check each root's result
for success or failure. N2 verifies effects before an individual root reports
`complete`. The compact batch receipt is retained for repeat status and for
dependent binds; detailed child results follow the existing retention window.

## Durable progress, results and limits

Write operation IDs bind canonical intent, caller, tool, target and contract.
Set `request.on_failure` to `rollback` (the default) or `retry`. Omitting it and
sending `"rollback"` identify the same intent. A changed policy or intent under
the same ID returns `OPERATION_CONFLICT`.

```json
{"request": {"operation_id": "forest-example-1", "status": true}}
```

The original insert or bind waits for a terminal result. A reconnecting caller
can resubmit the original request or send `{"request":{"operation_id":"forest-example-1","resume":true}}`.
A status request can observe `in_progress` with pending effects while the writer
continues bounded work. Losing a client connection does not cancel admitted work.

The writer records admission order and parents durably. Using an earlier local
provisional fact registers a dependency. A child may finish physical work while
a parent is pending. The server releases terminal results in ancestor order.
Disjoint writes may return first. A foreign fact becomes available after its
owner commits it under the current read-prefix rules.

Native effect batches use deterministic identities and frozen, fsynced intents.
An effect points to its graph-backed introducing operation from creation.
Readers expose committed effects. The owner may project earlier local
provisional facts for dependent writes. Updates to vocabulary and relationship
assertions are separate additive contributions. Index lookups project only the
visible contributions. Neither a receipt nor an elapsed deadline proves that a
missing physical effect was applied.

A successful write returns `status: "complete"` and verified result records.
A failed accepted operation normally returns `status: "rolled_back"` and its
failure code, with `effects: "none"`. Automatic rollback marks the operation
nonpublishable, propagates the decision through dependents, then retracts
descendants before their producers. It removes owned provisional effects and
retracts only their contributions to shared records. An ancestor-induced result
uses `ANCESTOR_ROLLBACK` and provides the cause's operation ID when both calls
have the same authenticated principal. A child with `retry` still rolls back if an
ancestor fails. A committed result remains final.

Use `retry` to reconcile a recoverable failure of the same write from its frozen
effects. Native multi-row atomicity is optional. Retry verifies existing images,
fills missing effects and preserves prior provenance. A genuine conflict
continues to fail. The writer resumes recorded aborts and inverse work from the
matching journal after restart. Retired effects stay hidden and can be reclaimed
under the original ownership guard when their deterministic address is reused.

Source-tree verification checks the tree's own manifest and reservation.
Native managed writes check deterministic effect addresses and the affected
operation's publication state. The namespace revision is outside that write
path. Candidate discovery collects suggestions independently for each source
node. A visibility change or outage can omit suggestions and sets
`candidate_discovery_incomplete` with `ingestion_complete=false`. The insert still
returns its verified source mappings. Insert result cursors retain their offsets
across data writes. An unavailable export can remove candidates from a page
while the same cursor continues.

Result paging is separate from write completion. Submit only the opaque cursor:

```json
{"request": {"cursor": "<next-cursor>"}}
```

`records`, `offset`, `results_complete`, and `next_cursor` describe the result
page. Completed write cursors page the frozen terminal result during the configured replay
window. In normal root-batch use, each child write's full detail is retired as soon as its
terminal row is assembled into a response page; the configured window is only a fallback for
abandoned or never-collected results. Root-batch continuations are one-shot and completed batch selections are retired.
After compaction, replay returns terminal status with `replay_compacted:true` and
`results_code:"REPLAY_COMPACTED"`, without historical detail records. A replay
after a changed read-authorization view preserves the terminal status, filters
excluded references, and invalidates the old page cursor. No caller page-size
or batch-count knob exists. Arbitrary management Gremlin does not use typed
rollback.

Path continuations retain the traversal frontier as the graph changes. A cursor
walk may omit additions, skip removed records, or contain observations made
before and after a related update. Cached pages can replay results already
observed. A changed authorization view requires a new read selection.
Insert discovery retains the completed portion of its observations across graph changes. SHA-256 source result cursors retain immutable page snapshots,
within the current contract. Cursor MACs
bind caller/target/tool/selection/contract, expire after one hour, and survive
restart with the private cursor key. Preserve the journal and its key together.

## Database preservation

A routine deployment, restart or compatible rollback retains the graph generation,
semantic data, namespace controls, unfinished/recent bulk state, management journals and
cursor keys. The bulk journal is recovery state, not a permanent operation archive.
Use an explicitly requested management reset to clear an installation. Root
admission, shutdown and empty-state verification apply only to that operation.

Incomplete source operations resume from their frozen plans and native receipts
when those journals remain compatible. Normal data tools reject `cleanup` and
preserve committed nodes.

| Configuration | Default | Purpose |
| --- | --- | --- |
| `mcp.max-request-bytes` | 1048576 | Transport budget for the incoming MCP message. Both N2 development installations configure 1048576. |
| `mcp.max-response-bytes` | 1048576 | Transport budget for the encoded MCP response. Jezero packs pages within it and sends structured data once if a duplicate text copy would exceed it. |
| `bulk.work-visits` | 1000 | Work to attempt per continuation. Searches and writes carry progress to the next step. |
| `bulk.terminal-retention-ms` | 3600000 | Full terminal detail before graph-backed compaction. |

The MCP budgets measure the messages on the connector, including their
envelopes. Expanded source or binding plans do not count as incoming messages.
BerkeleyDB uses its native transaction and storage constraints. Neptune
requests through synchronous Lambda use AWS's 6 MiB invocation payload
limit. N2 measures the actual encoded Lambda event. Native providers can also
reject a transaction at their own memory, size, or execution limit.

Bulk depth, atomic-plan size, adjacency, hydration, durable-state size,
queue length and local operation time no longer reject work. Old values for
`bulk.max-depth`, `bulk.atomic-max-bytes`, `bulk.max-adjacency`,
`bulk.hydration-bytes`, `bulk.state-max-bytes`, `bulk.work-timeout-ms`,
`bulk.response-bytes`, and the former local query and Neptune payload settings
are ignored by the runtime. Page sizes, native batching, provider admission,
and cache eviction still manage how work progresses.

`bulk.unconstrained-local-resources=true` enables virtual-thread scheduling
for independent native work and more concurrent Neptune prefetch. The
standard scheduling mode uses the provider's working concurrency and queues
additional work. Both scheduling modes accept the same semantic workloads.

An installation can set `neptune.max-concurrent-writes` to match the configured
external write admission limit. The configured Neptune writer endpoint shares the
gate across namespace profiles, Gremlin mutations and openCypher mutations.
Plan preparation and ordinary reads remain concurrent. A value of zero or an
absent setting leaves write admission to the provider. Graph providers that do not support independent writes retain their
provider-specific ordering. Ordinary bounded profiles remain available.

## Validation coverage

The independent Python `hashlib` golden vectors are published in
[`typed-id-vectors.json`](../jezero/src/test/resources/typed-id-vectors.json),
including equal-body type separation, Unicode, NUL, BOM, framing, physical positions, whitespace and CRLF/LF distinctions. Core tests interrupt
each native write/progress/publication boundary and resume persisted manifests.

The BerkeleyDB contract tests read actual graph effects, native indexes and
receipts, including ambiguity, shared bindings, multiple path witnesses, cycles,
invalid topology, partial progress, replay/restart, and oversized units. Neptune
protocol fixtures execute the real generated requests against a local Gremlin
engine and inject lost HTTP acknowledgements. They verify adapter/compiler
behavior and do not establish live Neptune engine parity. No isolated live
Neptune target is provisioned by this change. Existing authentication, management,
ordinary Gremlin, deadlines and request/response HTTP regression tests remain.

Prepared-query scope and the concrete, unadopted matcher proposal are in
[query-preparation.md](query-preparation.md). The deployed path enumerator is not
a full-query-tree matcher, and this release contains no model/API worker.

## Semantic maintenance

See [Semantic maintenance](semantic-maintenance.md) for the OAuth management tools,
review receipts and the relationship types used during ordinary recall.

## Source metadata

Each fresh managed insert records a provenance occurrence when its root becomes
readable. Ordinary insert and async batch tree items accept an optional
`source_metadata` object. The service records the authenticated
`ingestion_origin.writer_principal` and samples `ingestion_timestamp` as it
submits the successful publication transaction. The insertion timestamp used
in the root ID is the earlier admission timestamp. Exact retries retain both
timestamps and the original root ID. A new publication receives a new root.
Historical backfill occurrences remain attached to their original roots.

The caller can supply `content_timestamp` with `value`, `basis`, `precision`,
and the Boolean `estimated`. Use YYYY-MM-DD for `day` or a UTC instant ending
in Z for `minute`, `second`, `millisecond`, or `instant`. Attribute the
observation or estimate in `basis`. `content_origin` accepts `actor`, `system`,
and `locator`. `ingestion_origin` accepts `connector`, `import_run`, and
`basis`. Omit values that you cannot substantiate.

On the ordinary endpoint, `get_source_metadata` accepts
`{source_id}` in the selected owning namespace. It returns an immutable
`source_revision`, the original root writer if recorded, the `source_identity`
for roots that include provenance in their IDs, and the occurrence rows.
Missing occurrence fields are null and roots without metadata have an empty list.
Copy `next_after_occurrence_id` into `after_occurrence_id` with the same root to
continue. Each page reads current published data. Root and occurrence IDs are
fully namespace-qualified.

For an exact publication check, supply `source_id` and
`content_origin_locators`, an array of distinct nonblank locator strings.
The response includes the root ID, source revision and `matches_locator`,
which is true when any supplied string equals a published occurrence's
`content_origin.locator`. This form returns a Boolean and takes no occurrence
cursor. With `bulk.cache-published-locators=true`, a verified match can reuse an
in-memory positive observation. The switch defaults to the runtime's
`bulk.unconstrained-local-resources` setting. Misses read the current published
metadata.

On the installation’s management endpoint, start `list_source_roots` with
`{}` and pass the returned `cursor` in the next request until it is null,
including after an empty page. The list returns fully qualified `source_id`
and `source_revision` for each published root in the owning namespace.
Roots are included regardless of existing metadata, bindings or review status.
If the root inventory is still preparing, retry the same request after
`GRAPH_BUSY`. The cursor is a live, signed ID position. Metadata backfills can
run between pages. Start a fresh pass to include sources published behind a
cursor during a walk.

On that management endpoint, `backfill_source_metadata` takes
`operation_id`, `source_id`, `expected_source_revision`, a stable
`occurrence_key`, and `source_metadata`. The fields are the same as for insert
with the addition of an evidence-backed historical `ingestion_timestamp`.
For example, use a stable upstream record reference or import ledger row for
the occurrence key. Reconcile a lost response using the same operation ID and
`status: true` or retry the identical intent. An unchanged occurrence can be
submitted again. Changed values at the same key conflict. Backfill stores its
authenticated writer separately from historical origins. It leaves the
published root, decomposition, existing writer attribution and bindings intact.
