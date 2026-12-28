# Separate management endpoint

The ordinary endpoint can serve source ingestion, recall, and structured
graph management. Raw `execute_gremlin` is available only on the separate
root management surface. For example, an installation at `https://n2.example.com`
can use `/mcp` for ordinary clients and `/management/mcp` for administrators.
Both servlets use the same configured backend and database.

Use `get_connection_metadata` to retrieve the authenticated principal's
namespace-qualified identifier and its equivalent identifiers. It accepts an
optional readable `namespace` and requires the ordinary `graph:execute` scope.
For semantic review on the management surface, see
[batch inspection and review](semantic-maintenance.md#batch-inspection-and-review).

## Root and request admission

The structured `manage_graph` request accepts optional `namespace` after
the normal administrator checks, with the same profile grants as the bulk
tools. Results report the effective namespace. Native operation IDs are
isolated by principal under scoped policies. The separate raw surface
always uses the server's configured root profile.

Raw reads can run alongside ordinary N2 work. A raw mutation can affect any
matching record in its primary namespace, including facts on which a pending
typed operation depends. Its namespace reserves mutation admission while that
request runs. If a conflicting write is active, retry after it finishes. Reads
and status checks stay available during the reservation. Schema and index
operations coordinate on the selected definitions. Index lifecycle changes
still follow JanusGraph's native readiness checks.

Every request validates its current credential. OAuth requires the configured
issuer, RS256 signature/JWKS, expiry, allowed immutable subject, exact surface
audience and `graph:execute`. The management surface additionally requires
membership in `oauth.root-subjects`. It does not infer root from `graph:manage`,
`oauth.management-subjects`, client grants, an email, a role claim or a session.
Missing/empty root configuration grants no raw execution. Activating changed
configuration by restarting the service discards sessions and uses the new root
set. Session identifiers are bound separately to each surface and principal.
A replacement access token for the same principal remains usable. An unknown
session ID returns HTTP 404 so the client can initialize another MCP session
using its current valid token. A known session presented by a different
principal returns HTTP 403.

Configure an immutable subject in the ordinary admission list and explicitly
grant it root authority on the separate management surface. Keep actual
subjects in installation configuration.
`manage_graph` stays on the ordinary route, with its existing delegated
`graph:manage`, `graph:execute` and `oauth.management-subjects` checks.

Static bearer mode requires the explicit `root.principals` entry
`bearer:<SHA-256 of exact token UTF-8>`. `management.enabled` alone never grants
raw execution. Local stdio may
explicitly use `root.principals=stdio` for commissioning/maintenance. Without it,
stdio exposes the ordinary catalog. Root stdio keeps the local typed graph tools
too. Database reset requires the managed OAuth management endpoint.

Management calls emit bounded JSON audit fields: principal, tool, outcome and
generated request correlation. They contain no query body or credentials.

## Link and unlink security principals

Call `manage_security_principals` on the installation's OAuth management
connection with an explicitly admitted root principal. Supply a stable
operation ID and two principal hashes in the primary namespace. Root operators
can also supply exact OAuth subjects, including historical subjects.

```json
{
  "operation_id": "link-identities-1",
  "action": "link",
  "principals": ["<first principal hash>", "<second principal hash>"]
}
```

`link` creates a symmetric pair. `unlink` removes that explicit pair. If the
subjects are still connected through other links, both remain in the same
equivalence list. The result returns the two namespace-qualified hashes and
reports whether the explicit pair changed. Retry
an uncertain request with the same operation ID and intent. The service replays
its recorded result, including after a later unlink. Pair order does not affect
operation identity.

Jezero uses the active OAuth subject to admit each request and scope its sessions,
graph permissions, review receipts, and continuations. Equivalence applies to
the connection metadata returned to members of the linked set. In the managed
installations, links and receipts live in the private
`config/principal-equivalence-v1.json`, outside the graph data directory. They
survive restarts, routine releases, and prototype database resets. Each file
is bound to its OAuth issuer and ordinary resource. Use separate files for separate installations.

## OAuth and ingress

Configure `mcp.management-path`, `oauth.management-resource`, and
`oauth.management-audience` for the management route. Its audience must differ
from the ordinary audience. Publish each surface's own OAuth protected-resource
metadata and forward the host and HTTPS scheme from the reverse proxy.
Keep administrator audiences and immutable subject grants in private
installation configuration.

The optional [Auth0 setup helper](../scripts/configure-management-surface.py)
takes explicit resource URLs, the admitted owner subject, and a private snapshot
directory. Read its help and inspect its plan before applying it to a tenant.

## Managed database reset

The standalone build exposes no database reset tools by default. The server
supports a separately installed coordinator on the root management surface. It
is enabled only when the launcher supplies `jezero.reset.config` and
`jezero.reset.target` as JVM system properties, the configuration path matches
exactly, and the installation provides `current/scripts/database_reset.py`.
Keep the coordinator and its target-specific safeguards with the installation.
Ordinary source operations do not require it.
