# Graph management and operations

`manage_graph` takes one `request` object. Its nested JSON Schema has an
operation-specific `oneOf`; runtime validation also rejects unknown fields and
invalid combinations before provider work. `manage_graph` is available on the
ordinary endpoint. Raw `execute_gremlin`, with one `query` string, is available
only on the separate root management endpoint; see
[the endpoint and admission contract](management-endpoint.md).

The MCP endpoint supports `POST` tool traffic and `DELETE` session cleanup.
Authenticated `GET` requests return `405` and `Allow: POST, DELETE`, avoiding
unneeded standalone SSE streams that could hold shared proxy connections open.
The SDK still delivers tool results in finite SSE responses to `POST` requests;
server-initiated messages are not used and their keep-alive scheduler is disabled.

```json
{
    "name": "manage_graph",
    "arguments": {
        "request": {
            "operation": "capabilities"
        }
    }
}
```

Every management call, including capabilities, inspection, and operation status,
requires administrative authority. HTTP OAuth requires normal admission plus the
**delegated** `graph:execute` and `graph:manage` scopes, and membership in
`oauth.management-subjects`. A token's `permissions` array, email or role hint is
not a substitute for a delegated scope. All token checks run on every HTTP
request; changing the token inside an MCP session changes its effective authority.
For bearer HTTP or stdio, `management.enabled=true` explicitly grants the trusted
local credential/process management authority. Its default is false.

Protected-resource discovery lists the extra supported scope. Ordinary initial
sign-in challenges and execute tool metadata still request only configured
`oauth.authorization-scopes` (normally `graph:execute offline_access`). A denied
management call has HTTP 403 and a tool-level `mcp/www_authenticate` challenge
naming the extra scope; JSON-RPC identity is preserved. Do not put `graph:manage`
in global required/sign-in scopes. Add it through management-specific consent.
Refresh credentials remain with the client, not this server.

## Namespace ownership

Every service requires `namespace.primary-prefix`; effective reads include it and
all configured `namespace.read-prefixes`. Management responses expose this
configuration, logical-to-physical mappings, and the applicable persistent bulk
view generation. Schema/index inspection covers readable physical namespaces.
DDL and lifecycle maintenance accept only primary-owned physical names and keys;
foreign readiness inspection never provisions or changes a foreign namespace.
For example, use `example_n2_person`, `example_n2_knows`, `example_n2_name`, and
`example_n2_by_name` for the corresponding logical names under `example_n2_`.

Both management and bulk journals bind their immutable backend, primary and
contract target. Changing the primary requires a matching new state directory.
A read-set change preserves write intent but rotates the durable view generation;
old data-page cursors cannot be resurrected by restoring the former read list.
Existing admission and index-readiness requirements continue to apply.

## Inputs

All names and operation IDs are nonempty strings, at most 256 characters.

| Operation | Other fields inside `request` |
| --- | --- |
| `capabilities` | None |
| `inspect_schema` | None |
| `inspect_indexes` | None |
| `ensure_schema` | `operation_id`, `schema` |
| `ensure_index` | `operation_id`, `index` |
| `maintain_index` | `operation_id`, `name`, optional `relation`, `action`, `expect` |
| `get_operation` | `operation_id` |

`schema` has optional arrays `vertices`, `edges`, and `properties`. Definitions:

```json
{
    "operation": "ensure_schema",
    "operation_id": "example-schema-v1",
    "schema": {
        "vertices": [
            {
                "name": "person"
            }
        ],
        "edges": [
            {
                "name": "knows",
                "multiplicity": "MULTI"
            }
        ],
        "properties": [
            {
                "name": "name",
                "type": "string",
                "cardinality": "SINGLE"
            },
            {
                "name": "tag",
                "type": "string",
                "cardinality": "SET"
            }
        ]
    }
}
```

Supported property types: `string`, `boolean`, `integer`, `long`, `float`,
`double`, `date`, `uuid`. Cardinalities: `SINGLE`, `SET`, `LIST`. Edge multiplicities:
`MULTI`, `SIMPLE`, `MANY2ONE`, `ONE2MANY`, `ONE2ONE`. All definitions are checked
before native mutation, including JanusGraph reserved-name checks across the
complete request. Identical definitions remain unchanged; incompatible
names/types/cardinalities/options conflict. No migration, rename, or deletion of
content schema is implemented.

`index` requires `name`, `kind` (`composite`, `mixed`, `relation`), `element`
(`vertex`, `edge`, `property`), nonempty distinct `keys`, and boolean `unique`.
Composite/mixed indexes may specify a `label` restriction. Mixed indexes also
require a configured `backend` and cannot claim uniqueness. Relation indexes
require `relation`, `direction` (`OUT`, `IN`, `BOTH`), and `order` (`asc`, `desc`);
they cannot specify uniqueness, label restriction, or a mixed backend. Property
relation indexes use `OUT` direction.

```json
{
    "operation": "ensure_index",
    "operation_id": "example-index-v1",
    "index": {
        "name": "byName",
        "kind": "composite",
        "element": "vertex",
        "keys": [
            "name"
        ],
        "unique": false
    }
}
```

Native JanusGraph composite/mixed graph index keys form an **unordered key set**;
the list does not request a lexicographic sort order. Relation-index key order and
sort order are meaningful and preserved. The provider never substitutes index
kinds or silently downgrades uniqueness. Unique composite indexes use native
`LOCK` consistency. Mixed creation requires an already installed/configured
compatible external indexing provider; it does not install a search service.

A newly created index is registered and reindexed as needed over existing data,
and `ENABLED` is verified before the creation operation succeeds. An existing
identical definition is returned unchanged, including its actual current
readiness: `completion=definition_verified` is not a claim to have enabled it.
Use explicit maintenance for existing definitions in a nonready state.

`inspect_indexes` includes native states, usability, a definition/incarnation
fingerprint, and native ownership. For maintenance copy that fingerprint and
complete state set into `expect`. Choose `register`, `reindex`, `enable`,
`disable`, or `remove`:

```json
{
    "operation": "maintain_index",
    "operation_id": "example-reindex-v1",
    "name": "byName",
    "action": "reindex",
    "expect": {
        "fingerprint": "<observed fingerprint>",
        "states": [
            "DISABLED"
        ]
    }
}
```

The server rechecks incarnation/definition and initial native state, sequences
required transitions, and verifies the intended final state. Removal disables,
discards physical index entries, and drops only the named index. It does not
delete graph data or unrelated schema. Native lifecycle jobs can take time.

## Results, jobs, and recovery

Results have `backend`, a stable opaque configured `target`, `status`, `changed`,
and `data`. `changed` is boolean for verified outcomes and null while work is
accepted/running or its outcome is unknown. Errors, unsupported features and
unavailable configuration are not reported as successful changes.

Mutations use `operation_id`. A canonical request is durably bound to the target
before native work starts. Equivalent replays return its evidence; changed intent
under the same ID conflicts. State is fsynced and atomically published in
`management.state-directory`. For the BDB provider its default is the configured
storage directory plus `.management`. For HBase, set the journal directory
explicitly to enable management mutations. Its target binds the native cluster
ID, table, and primary namespace. Restrict this directory to the service
user and keep it outside immutable release directories. Retain matching database
and journal state only for restart/reconciliation within the current build;
every new prototype build discards the entire database and all journals without
preservation or restoration. Do not share the journal between different configured databases. A process
holds an exclusive journal lock. Small bounded queues reject excess work before
admission.

Calls return quickly with `running` and an operation ID when native work
continues. `get_operation` reports durable state, the bound request, timestamps,
and last native progress. Completion requires verified native evidence. A crash
between native commit and journal completion returns `outcome_unknown` on restart;
it never reruns the mutation. Inspect native definitions/states and reconcile the
original identity before deciding how to recover. No automatic cross-request
rollback or cancellation is promised. Finished historical receipts are commit-time
evidence, not a fresh audit of definitions changed later.

Ordinary queries and management serialize through one backend gate. Query work
runs on a separate bounded worker that is never interrupted/cancelled when the
request times out. Traversal-step and materialization deadlines are cooperative;
a blocking native I/O call can finish before cleanup. Close waits for native work.
A supervisor that kills the process can leave an unknown management outcome.

## Neptune

The same tool reports real provider capabilities. Standard SPOG/POGS/GPSO indexes
are classified `automatically_managed`, with their AWS documentation basis.
Optional OSGP stays unknown: product documentation does not prove this target's
configuration. Custom schema, uniqueness, composite/relation/mixed-index DDL and
lifecycle mutations return `unsupported` without sending mutation requests.

Set `neptune.metadata.enabled=true` only when the target supports the read-only
`GET /status` and `GET /pg/statistics/summary?mode=detailed` APIs and its configured
credentials have the required data-plane permissions. Requests reuse TLS,
SigV4, response-byte and deadline bounds. Version information is returned only
when observed. Schema inspection returns descriptive statistics with their
reported computation time/coverage, never enforced property declarations. Missing
or forbidden statistics produce `unavailable`, not an empty schema. No implicit
whole-graph scans or cloud control-plane mutations are performed.

In a bulk-enabled namespace, managed write admission and management mutations
use the same primary writer gate. Raw mutations and schema/index changes are
rejected while typed work is pending. An admitted native management mutation
retains the gate until its worker has resolved the operation.

## Query compatibility

General Groovy has been removed for **every** caller, including administrators.
The complete request is parsed with TinkerPop 3.8.2's ANTLR grammar and checked
against the closed allowlist in `query/SafeGremlin.java` before any statement is
executed. Only `g` is a root; anonymous nested traversals use `__` (or supported
anonymous grammar forms). Multiple traversals are allowed and validated together.
JanusGraph processes the statements before submitting its transaction. BerkeleyDB
can roll the transaction back. HBase guarantees atomicity per row and can apply
some rows if a multi-row commit fails. Inspect native state before retrying an
HBase commit with an unknown outcome.
Neptune receives the validated text and retains its own transaction semantics.

For a generic raw creation, add a literal nonblank identity key as its next
step. A JanusGraph edge uses the same form before its endpoint modulators.

```gremlin
g.addV('example_n2_person').property('example_n2_identity_key','person:example').iterate()
g.V().has('example_n2_identity_key','person:example').addE('example_n2_knows')
  .property('example_n2_identity_key','membership:1')
  .to(__.V().has('example_n2_identity_key','person:other')).iterate()
```

The server assigns the qualified ID from the label, key, and ordered endpoints
for a generic edge. Native JanusGraph synonym and primary binding edges between
recognized N2 endpoint types use the corresponding semantic recipes. Bulk
source and concept vertices use their typed authoring tools. Raw creation
rejects an occupied address. Identity properties are immutable. Neptune keeps
its existing restrictions on raw edge creation and uses its dedicated control
bootstrap command before typed writes are enabled.

Supported traversal steps are the literal `SafeGremlin.STEPS` set, including
vertex/edge CRUD, SINGLE/SET/LIST property updates, navigation, supported
predicates, projections, aggregation, ordering, and traversal-based branching and
loops. Terminal methods: `next`, `hasNext`, `iterate`, `toList`, `toSet`. Predicate
allowlist: equality/comparison, range/membership, and literal text prefix/suffix/
containment. Native enum values supported by these rules are parsed, not evaluated
as classes. Unsupported grammar is an error, never a Groovy fallback.

Assignments, imports, executable lambdas, reflection/classes, `graph`, `getGraph`,
transaction control, traversal-source strategies/configuration, IO, service calls,
regex predicates and alternative script engines are not available. Ordinary
JanusGraph automatic schema inference remains governed by its configuration;
blocking explicit administration does not disable that inference. Queries still
may mutate graph data; there is no per-element authorization in this release.

## Issuance and rollout

Auth0 must enforce RBAC (or an equivalent administrator-controlled issuance
policy). A client grant is only an application ceiling. Register `graph:manage`,
grant `graph:execute` to all currently entitled users **before** enabling RBAC,
and grant `graph:manage` only to designated administrators. Requesting consent is
not entitlement. Review Actions for scope overrides. Preserve existing audiences,
client identities, refresh settings, unrelated resources and grants.

`scripts/configure-auth0-management.py` prepares a current-state plan and private
snapshot by default. `--apply` performs the scoped API/user/client-grant changes
and verifies preserved fields. Pass immutable subjects explicitly from the
reviewed deployment configuration; it never resolves administrators by email or
opens server admission for testing. Keep its snapshot directory private.

Build with `mvn clean verify`, then smoke-test the actual packaged classpaths for
the affected providers. Stage a new immutable release and complete hash manifest. Retain
the old release and configuration; guard their current hashes/pointer before
activation. Configure administrator subjects and a persistent journal path,
atomically select the new release, and restart only the intended N2 service.
Verify discovery, ordinary execution, management scope denial, the new tool
catalog and installed artifacts. Auth0 configuration changes require their own
before/after snapshots. Rollback restores the exact prior service pointer/config;
provider rollback uses the recorded API/grant settings and removes only newly
assigned permissions. Keep matching database/management state together for additive code rollback. N2
prototype resets may discard data under the explicit development policy in
bulk-api.md; never open a fresh database with stale operation journals or replay
old intent under changed semantics. Accepted runtime budget overrides and actual
current config hashes take precedence over historical release manifests.
