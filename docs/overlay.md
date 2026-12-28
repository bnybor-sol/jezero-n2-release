# N2 endpoint overlays

An overlay contributes published records from an upstream installation to the
receiving installation's typed graph view. One receiver can enable several
upstreams. If an upstream itself has an overlay, eligible origins in that
overlay are included in the receiving view. Diamond paths contribute each
origin once.

Ordinary callers use the existing N2 tools, fully qualified IDs and normal
continuations. Original source text, IDs, and writer attribution follow the
origin. New writes and maintenance records belong to the installation that
accepts them. Typed relationships can link independently owned endpoints;
their stored references are fenced by each foreign endpoint's database
generation. Each origin supplies its own review feed, and each receiver keeps
its own review progress.

## Topology

Run `scripts/overlay-coordinator.py CONFIG.json` with the local deployment
coordinator configuration. Each primary has a distinct profile name, graph ID,
namespace, loopback port, and key file. Each gateway identifies a profile and its
admin subjects, with its own key file.

Set `upstreams` to map each receiver to the names of its allowed upstream peers.
The coordinator rejects cycles and duplicate primary identities at startup. This
example has two direct peers for `receiver` and two paths to `origin`.

```json
{
  "upstreams": {
    "receiver": ["middle", "sibling"],
    "middle": ["origin"],
    "sibling": ["origin"]
  }
}
```

Set `policy_file` to the SQLite file for revision-guarded enablement.
When expanding an existing topology, point the coordinator at the existing
policy file to retain its direct links and revision. Keep other historical
policy files in place. The legacy `overlays` configuration is used when
`upstreams` is omitted.

## Export permissions

Each primary's owner publishes its outbound grants with `overlay-policy.py`.
A grant identifies the receiving graph, its namespace, the authorized admin
subjects, and the exported scope. The receiving admin who enables the link must
be authorized by that grant. Graph views require an enabled full export.

Use `--kind primary-exports` for a grant list. Set `transitive: true` to allow
a grant to be used past the first hop. With the default value of `false`, an
enabled full grant is available only to its immediate recipient. A chained
origin needs a forwarding grant on every hop after the receiver's first hop.

```json
{
  "grants": [
    {
      "graph_id": "middle-graph",
      "namespace": "middle_",
      "subjects": ["middle-admin-subject"],
      "enabled": true,
      "all_records": true,
      "ids": [],
      "transitive": true
    },
    {
      "graph_id": "sibling-graph",
      "namespace": "sibling_",
      "subjects": ["sibling-admin-subject"],
      "enabled": true,
      "all_records": true,
      "ids": []
    }
  ]
}
```

Pass the observed policy revision to `--expect`. Existing single-recipient
files use `--kind primary-export` and can also set `transitive`. Optional
`overlay.export-recipient-graph` and `overlay.export-recipient-namespace`
properties pin a primary to one recipient. Use an owner-managed grant list
without those pins for several recipients.

Policy checks cover the reachable grants, enablement revisions and origin
generations. Revocation or unavailability of a grant required by the active
view yields a graph error. A changed view invalidates its earlier cursors.
Qualified references remain scoped to visible owners and endpoints.

## Administration

The owner-authenticated `/admin/mcp` audience exposes `n2_overlay`.

| Operation | Fields |
| --- | --- |
| `get_state` | Returns the receiver's revision and configured upstreams with their enabled state. |
| `set_enabled` | Takes `enabled` (Boolean), `expected_revision`, and optional `peer` (upstream profile name). Omit `peer` to apply the change to all configured peers. |

A multi-link change validates its grants before publishing one new policy
revision. Read current state after an ambiguous activation result. Ordinary
and management tool requests use the resulting view directly.

## Service configuration

A standalone service requires no overlay properties.

| Property | Value |
| --- | --- |
| `overlay.primary-port` | Dedicated loopback-only read listener |
| `overlay.primary-key-file` | This primary's private loopback service key |
| `overlay.graph-id` | Stable primary identity |
| `overlay.local-subjects` | Verified subjects eligible for the primary bridge |
| `overlay.generation-file` | Installation reset generation metadata |
| `overlay.export-file` | Owner-managed export policy file |
| `overlay.export-recipient-graph`, `overlay.export-recipient-namespace` | Optional exact recipient pins |
| `overlay.coordinator-port`, `overlay.gateway-key-file` | Private coordinator port and gateway key |
| `overlay.gateway-subjects`, `overlay.mcp-path` | Admin allowlist and distinct MCP resource path |

Keep the coordinator and primary listeners outside the reverse proxy. The
coordinator routes requests directly to the authorized origins and merges
owner-scoped pages without recursive calls back through another gateway.

For preserving upgrades, retain the databases, generations, journals, keys,
grant files and policy revision. The coordinator and gateways support the
original configuration during rollout. Restart the coordinator on the
installed release script. The original acceptance fixture uses
`scripts/test-overlay-metal.py CLASSPATH`. The four-primary fixture uses
`scripts/test-overlay-metal.py CLASSPATH --chained` and covers forwarding,
multi-peer administration, reset fencing, and recall across a diamond.
