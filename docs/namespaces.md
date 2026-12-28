# N2 namespace contract

`namespace.primary-prefix` is mandatory. `namespace.read-prefixes` is an optional
comma-separated list. The effective read set is the sorted, deduplicated union
with the primary. Empty read configuration means primary-only; individual empty
entries, whitespace/control characters, invalid schema identifiers and actual
physical-name collisions fail before graph effects. Prefix spelling and case are
preserved exactly. No legacy unqualified fallback exists.

```properties
namespace.primary-prefix=example_n2_
namespace.read-prefixes=example_n2_,example_peer_a_,example_peer_b_
```

A prefix owns its managed vertices, edges, control/revision, native schema and
indexes, identity claims, receipts, assertions and private journal target.
Normal writes change only the primary's records. Reading a foreign record does
not authorize modifying its vocabulary, definition fingerprint, provenance,
control or schema. An explicitly chosen readable foreign concept remains that
same full ID. Additional lexical expressions/languages are primary-owned indexed
assertion records referring to the foreign concept. Source assignment requires
ownership of the source. A relationship may be primary-owned even when neither
endpoint is primary-owned.

The central `Namespaces` resolver maps logical basenames to physical names.
Examples are `example_n2_node_id`, `example_n2_node_type`, `example_n2_namespace`,
`example_n2_source_root`, `example_n2_synonym`, and `example_n2_by_node_id`. Logical structured
API keys and type enums remain unchanged. The historical internal key
`n2_namespace` denotes an encoding contract and maps physically to
`example_n2_contract`; it is distinct from the exact owner metadata
`example_n2_namespace=example_n2_`. Native element handles remain backend-private.
Overlapping prefixes such as `example_peer_` and `example_peer_a_` are parsed using fixed-size
identity suffixes and exact metadata, not longest-prefix guessing.

## Qualified identities

For strings in order, encode each exact UTF-8 field as an unsigned eight-byte
big-endian byte length followed by its bytes. Let `F` be this framing:

```
Q(P, fields) = P + lowercase_hex(SHA256(F(fields)))
concept = Q(P, logical_concept_type, stored_body)
root    = Q(P, "source_root", exact_root_body)
link    = Q(P, "source_edge", FULL_parent_ID, decimal_sibling_index)
child   = Q(P, inferred_source_type, FULL_link_ID, "0")
```

Physical source edges retain their separate encoding:

```
P + lowercase_hex(SHA256("n2-source-edge-v1" + NUL + direction + NUL
                        + FULL_out_ID + NUL + FULL_in_ID))
```

Every stored N2 vertex and edge uses this qualified SHA-256 format. The following
recipes use `Q` above and full IDs wherever they name graph elements. Unless
listed otherwise, the creating namespace owns the result.

| Element or derived reference | Framed fields after the owner prefix |
| --- | --- |
| Namespace control | `n2-bulk-control-v1` |
| Source publication marker | `n2-source-tree-v1`, root ID (root owner) |
| Source edge claim | `n2-source-edge-claim-v1`, physical source edge ID (edge owner) |
| Primary binding marker | `n2-primary-binding-v1`, source ID (source owner) |
| Primary binding edge | `n2-primary-binding-edge-v1`, source ID, concept ID, polarity (source owner) |
| Concept synonym edge | `n2-concept-synonym-v1`, lower concept ID, higher concept ID (asserting owner) |
| Synonym pair marker | `n2-concept-synonym-identity-v1`, synonym edge ID (edge owner) |
| Foreign vocabulary assertion | `n2-vocabulary-assertion-v1`, foreign concept ID (asserting owner) |
| Operation scope | `n2-operation-scope-v1`, target identity, principal, tool, operation ID |
| Managed writer claim | `n2-write-admission-v1`, control ID |
| Graph write lifecycle | The writer's scoped operation ID |
| Staged update witness | `n2-write-effect-v1`, operation scope, frozen unit receipt ID, target ID, element kind |
| Source receipt | `n2-source-receipt-v1`, operation scope, action kind, subject ID |
| Binding receipt | `n2-binding-receipt-v1`, operation scope, sorted source IDs in the dependency group |
| Generic raw vertex or composition occurrence | `n2-raw-vertex-v1`, logical label, immutable key |
| Generic raw edge | `n2-raw-edge-v1`, logical label, ordered out and in IDs, immutable key |
| Recall origin | `n2-recall-origin-v1`, seed kind, seed ID |
| Recall hop | `n2-recall-hop-v1`, relationship kind, from ID, to ID, witness ID |
| Recall frontier | `n2-recall-frontier-v1`, at ID, to ID, witness ID, reason |
| Public path | `n2-recall-path-v1`, `n2-source-path-v1` or `n2-concept-path-v1`, origin ID, endpoint ID, ordered hop IDs |

The source action key distinguishes reserve and publish by root ID, and node,
edge and claim actions by the addressed element. The receipt separately stores a
hash of intended effects. Creation provenance, later assertions, revisions and
pagination state do not determine element addresses. For generic composition,
use an occurrence key unique to the parent and slot. Use distinct keys for
legitimate parallel edges. Database-native handles and opaque session and
journal freshness values serve their own protocols.

Source root text stays exact. Other bodies retain established outer trimming.
Fingerprints, manifest and intent hashes remain qualified. Foreign endpoints
keep their own IDs even when the writer owns the assertion.

Current contracts are `n2-bulk-v6`, `api_revision=n2-namespaces-v3`,
`n2-source-sha256-v3`, and `n2-concept-sha256-v3`. Incompatible installations
require a reset and backfill with the current contract. Tool-free Java
preparation uses an explicit `new Namespaces(prefix, reads).run(...)` scope with
`TypedIds`/`SourceIds`; no process-wide default or inherited worker scope exists.

## Read views and recovery

An edge is visible exactly when its owner and both endpoint owners are readable
and its visible endpoints resolve validly. Apply this before adjacency expansion,
candidate publication, source association and path correlation. Excluded
endpoints are outside the logical view. They are not missing committed topology.
A source with an excluded primary target reports `bound_outside_view`; its
reservation and ingestion accounting remain intact and a second primary fails.
Remove/re-add changes visibility without deleting or merging any records.

Ordinary reads use the current authorized namespace view and may observe data
writes between pages. Typed native transactions check the specific addresses
they create or change and the affected operation's lifecycle. Derived recall
indexes track publication changes independently of the public cursor contract.
Visited and correlation keys retain full qualified identities, so equal digest
suffixes in different owners expand independently.

Private journals bind immutable backend, primary and encoding contracts separately
from the mutable read view. A durable configuration generation changes whenever
the observed read set changes. Cursors bind that generation, principal, target,
contract and selection, and are checked before any cached page. Restart does not
revive a cursor invalidated by a remove/re-add cycle.

An admitting writer binds a durable local journal to each graph and primary
namespace. A lifecycle vertex carries the authoritative publish decision, and
every staged record or contribution refers to it. Local reads hide unresolved
and retired effects. Typed writers may use earlier local provisional facts after
durably registering their producers. Cross-prefix references require committed
foreign facts. A rollback retracts its own contribution records, preserving
committed vocabulary, assertions, and ownership in shared records. Native
batches may be atomic, and each effect is verified even on partial-write stores.
Within one build, restart uses the same journal, graph admission record, and
frozen deterministic effect addresses.

## Raw traversal and management boundaries

Raw Gremlin keeps physical names. JanusGraph uses a structural subgraph strategy
and native mutation events/guards; every mutation name is prevalidated before
native schema inference. Owned mutations cannot delete incident foreign edges.
The remote compiler inserts view filters at parsed element-producing steps.
Remote raw mutation shapes that cannot be safely scoped (including arbitrary
edge creation/removal and complex nested mutation pipelines) reject before
submission. Structured source/binding/synonym operations remain the complete
cross-prefix write path. General Groovy, caller lambdas, reflection, IO and
transaction-control escape routes remain unavailable.

Management retains separate administrator admission. Only primary-owned DDL and
index lifecycle changes are permitted; readable foreign schema can be inspected
for compatibility without being bootstrapped. Unique native indexes retain LOCK
consistency. Namespace functionality does not claim a broader per-element ACL.

Embedded BerkeleyDB sharing uses one actual open native Graph handle with
independent logical service instances, settings, journals and cursor keys.
Independent processes must use a genuine remote backend instead of concurrently
opening one BDB directory. Generated Neptune protocol tests are not live-engine
parity evidence. No new cloud infrastructure is required by these tests.

## Commissioning

Rehearse a release using a quiesced copy, preserve the configured namespaces and
database generation, and verify the live graph after activation.

Keep request, hydration, and query time budgets explicit. For example, use
a 1 MiB request limit, an 8 MiB hydration profile, and a 30-second query
timeout, then validate those limits against your own dataset. The supported
hydration maximum is 64 MiB.
Qualified IDs do not authorize concealing payload growth by changing those
budgets. Commissioning requires installed MCP source insertion and all-level
binding in the same acceptance run, native identity/index readback, complete
result-page consumption and immutable release/configuration evidence.

## Database lifecycle

Routine upgrades and compatible rollbacks retain all namespaces, graph data and
matching operation journals. A first activation establishes a new generation. The
root-only explicit reset independently clears the selected N2 installation.

## Principal-scoped profiles

Set `namespace.policy` to a single JSON object with `profiles` and
`principals`. Keys in `profiles` are exact primary prefixes. Each profile
has a fixed `read` array of prefixes, including its primary implicitly.
Set `namespace.primary-prefix` to the root Gremlin profile and omit the
legacy `namespace.read-prefixes` option in scoped mode.

```properties
namespace.primary-prefix=example_peer_
namespace.policy={"profiles":{"example_peer_":{"read":["example_peer_"]}},"principals":{"provider|owner":{"default":"example_peer_","read":["example_peer_"],"write":["example_peer_"]}}}
```

The policy keys principals by the immutable subject verified at the transport.
Every principal needs an explicit readable default. Each write grant requires
read access to the same profile. Profiles, grants and all derived names are
validated at load. Related profiles share the local provider connection and
each primary has one managed coordinator and its own journal. A profile
selector cannot cross an endpoint, backend or installation.

Add optional `request.namespace` to select a profile on an ordinary bulk
or structured management call. Every successful result includes the
resolved `namespace`. Repeat a nondefault selector on every continuation,
status and resume. The server denies unknown and ungranted valid selectors
before accessing the graph or journal. Cursors bind principal, target,
view and the durable policy generation. Restart after a policy
transition invalidates prior cursors, including a revoke and re-add.
