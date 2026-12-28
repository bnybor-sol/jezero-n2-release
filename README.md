# Jezero N2

Jezero N2 is a Java 21 MCP server for finding original sources by meaning.
A client supplies a source and a tree of its passages, binds them to concepts,
and can record synonyms. At search time the client supplies a tree of concepts
and the server finds matching passages and returns the original text.

The server supports JanusGraph with BerkeleyDB JE or Apache HBase and Amazon
Neptune over HTTPS. Each installation has an explicit primary namespace.
A separate, explicitly authorized management surface provides administrator
tools. See the [bulk API](docs/bulk-api.md), [namespace rules](docs/namespaces.md)
and [management endpoint](docs/management-endpoint.md).

## Try it with synthetic data

With JDK 21+, Maven, and Python 3 installed, run from the repository root:

```sh
mvn -B -DskipTests package
python3 scripts/package-smoke.py
```

Maven builds the five module JARs and places runtime dependencies in the
provider modules' `target/lib/` directories. The smoke demo starts an isolated
BerkeleyDB installation, exercises source insertion, concept binding and recall
with invented text, and tests the Neptune provider with a local HTTP fixture.
It uses temporary directories and requires no network credentials.

The cookie demo prints the exact passages it retrieves:

```text
culprit + cookies -> Somebody ate half the dough before the oven was hot.
misshapen + cookies -> The first tray came out round. The second tray came out Ohio.
culprit + ornament -> (no matches)
```

The source trees record `culprit` as a synonym of `somebody`, `cookies` as a
synonym of `dough` and `tray`, and `misshapen` as a synonym of `Ohio` for this
fixture. Each query requires both concepts under the same source root.

For your own MCP client, start an instance with an example configuration
below. Typed source tools require bulk operation support to be enabled and
its schema to be initialized. See [bulk API setup](docs/bulk-api.md) for the
configuration and source-tree requests.

## JanusGraph with BerkeleyDB

```sh
cp config/janusgraph.properties.example config/janusgraph.local.properties
export JEZERO_TOKEN="$(openssl rand -hex 32)"
java -cp 'jezero-jg-bdb/target/jezero-jg-bdb-0.1.0-SNAPSHOT.jar:jezero-jg-bdb/target/lib/*' \
  us.solkirkman.jezero.JezeroN2 --config config/janusgraph.local.properties
```

The example binds to `127.0.0.1:8080/mcp`. An HTTP client supplies
`Authorization: Bearer <the configured token>`. Change the host, port, endpoint,
allowed hostnames, allowed origins and token in the configuration for deployment.
Public HTTPS can be supplied by a reverse proxy that forwards the configured
bearer header. Browser origins are denied unless explicitly listed.

HTTP uses request/response mode: authenticated `GET` requests to the MCP endpoint
return `405` with `Allow: POST, DELETE`. N2 does not need a standalone SSE listening
stream for server-initiated messages. Tool results still use finite SSE responses
to `POST` requests, and clients can delete their sessions normally. This avoids
holding idle connections in a shared reverse proxy during bulk ingestion.

For ChatGPT or another OAuth MCP client, set `mcp.auth=oauth2` and use the
settings in [config/oauth.properties.example](config/oauth.properties.example)
alongside either backend's configuration. OAuth mode replaces the static token.
It verifies RS256 signatures against cached/rotating HTTPS JWKS, exact issuer and
audience, expiry, not-before, required scopes, and an explicit immutable subject
allowlist. Allowed subjects receive ordinary transport admission;
this is transport admission, not per-element graph authorization.

The server publishes public protected-resource metadata at
`/.well-known/oauth-protected-resource<the configured MCP path>`. Forward that
path through the HTTPS proxy too. Missing/invalid credentials return 401;
missing scopes return 403, with discovery headers and ChatGPT authentication
metadata. Temporary key-service failures return 503 without prompting a new
login. The tool advertises OAuth scopes in its metadata. Refresh tokens remain
with the OAuth client; the resource server accepts replacement access tokens
on every request, including an existing MCP session.

Register the exact resource audience with the authorization provider, enable
authorization-code/refresh-token grants for the client, and enable offline
access for the API. When renewable access is wanted, configure the ChatGPT
app's always-requested scopes to include the required scope and `offline_access`.
`oauth.authorization-scopes` advertises that request in discovery, sign-in
challenges and tool metadata without requiring access
tokens to contain `offline_access`. Keep client credentials in the client and
deployment-specific issuer, audience, subject IDs and URLs in configuration.

`janusgraph.storage.directory` is required. Relative storage paths are resolved
against the configuration file's directory. The sample uses `data/graph` under
the project root. Queries are materialized and serialized before the current
transaction is committed; failures roll back the current transaction. Database
files survive process restarts. Other JanusGraph options are passed through by
removing the `janusgraph.` prefix. Explicit transaction control and general
Groovy scripting are not exposed; the request owns the transaction boundary.

For stdio, copy `config/janusgraph-stdio.properties.example` instead. Stdio uses
local process access rather than HTTP bearer headers. The CLI reserves stdout
for MCP and routes diagnostics to stderr. General script output is no longer
available through the constrained query language.
On Windows use `;` instead of `:` in the classpath.

## JanusGraph with Apache HBase

Use an existing HBase cluster reachable from Jezero, including ZooKeeper and the
HBase servers advertised to clients. Choose the ZooKeeper quorum and client port
in `janusgraph.storage.hostname` and `janusgraph.storage.port`. Set
`janusgraph.storage.hbase.table` to the graph's table. JanusGraph can create the
table and column families if the HBase account has the required permissions.
Client settings can come from a classpath `hbase-site.xml` or from
`janusgraph.storage.hbase.ext.*` properties. See the
[JanusGraph HBase guide](https://docs.janusgraph.org/storage-backend/hbase/).

```sh
cp config/janusgraph-hbase.properties.example config/janusgraph-hbase.local.properties
java -cp 'jezero-jg-hbase/target/jezero-jg-hbase-0.1.0-SNAPSHOT.jar:jezero-jg-hbase/target/lib/*' \
  us.solkirkman.jezero.JezeroN2 --config config/janusgraph-hbase.local.properties
```

The sample uses trusted local stdio. For HTTP, use the transport and access
settings above and in the [management endpoint guide](docs/management-endpoint.md).
Gremlin reads and writes and structured schema/index management use the same
JanusGraph adapter as BerkeleyDB. Set `management.state-directory` for
management writes. Jezero binds this local journal to the HBase cluster ID,
table, and primary namespace.

To use typed writes and recall, enable `bulk.enabled` and configure a private
`bulk.state-directory`. Set `bulk.bootstrap-schema=true` for administrator
commissioning of a fresh table, or prepare its indexes before starting the
writer. HBase provides [row-level atomicity](https://hbase.apache.org/acid-semantics/).
The typed writer journals, verifies and publishes effects through the scoped
operation lifecycle. Arbitrary Gremlin writes retain native commit behavior.

## Neptune

```sh
cp config/neptune.properties.example config/neptune.local.properties
# Set JEZERO_TOKEN, NEPTUNE_ENDPOINT and AWS_REGION to deployment-specific values.
# NEPTUNE_ENDPOINT is the complete HTTPS query URI, including /gremlin.
java -cp 'jezero-neptune/target/jezero-neptune-0.1.0-SNAPSHOT.jar:jezero-neptune/target/lib/*' \
  us.solkirkman.jezero.JezeroN2 --config config/neptune.local.properties
```

Neptune uses its [HTTPS Gremlin API](https://docs.aws.amazon.com/neptune/latest/userguide/access-graph-gremlin-rest.html)
with HTTP/1.1 and GraphSON 3. This avoids a Java Gremlin-driver/engine-version
coupling; query syntax still needs to match the configured Neptune engine.
For IAM-enabled clusters set `neptune.auth=iam` and `neptune.region`. Credentials
come from the AWS SDK provider chain, a configured `neptune.aws.profile`, or
configured access-key/secret/session-token properties. Configuration supports
`${ENVIRONMENT_VARIABLE}` placeholders; missing variables fail startup. For an
IAM-disabled cluster use `neptune.auth=none`. TLS certificate validation stays on.
`neptune.allow-http=true` is an explicit option for local protocol fixtures.
The configured endpoint must be reachable from the server, including any required
VPC networking. Configuration creates the client; its first query exercises the
connection and credential provider.

The repository includes generic examples only. Deployment endpoints, credentials,
filesystem locations and other installation-specific settings belong in the
properties file or its referenced environment variables. `*.local.properties`
and the sample `data/` directory are Git-ignored.

## Tool contract and limits

Root management graph execution:

```json
{
    "name": "execute_gremlin",
    "arguments": {
        "query": "g.V().limit(1)"
    }
}
```

Successful calls return structured content of the form `{"results":[...]}` and
an equivalent JSON text block. Results retain GraphSON 3 type information for
numbers, vertices, edges, maps and other graph values. Failed calls have
`isError=true`. Resources and prompts are not advertised.

`mcp.max-request-bytes` and `mcp.max-response-bytes` bound the transport
envelopes. A result over the response budget is rejected rather than silently
truncated. Queries may mutate data. After an interrupted request or a response
that exceeded the budget, inspect native state before retrying a mutation.

Embedded raw traversals run to completion and the service does not interrupt
BerkeleyDB I/O threads. Keep raw management access restricted to trusted
operators and use bounded traversals. Caller-side timeouts do not establish
that a backend mutation was rolled back. Queries use a parsed traversal
allowlist without arbitrary script execution.

## Bulk source and concept operations

See [the bulk API contract](docs/bulk-api.md) for forest insertion and indexed
concept candidates, explicit semantic bindings, and correlated context paths.
The tools are `insert_source_trees`, `bind_source_concepts`, `lookup_search_terms`, `get_source_results`
for original source recall, and `get_source_concept_paths` for path inspection. Enable them with prepared native indexes/control state
and a durable private bulk journal. They use ordinary graph admission and keep
semantic choices in the caller. The current `n2-bulk-v6` / `n2-namespaces-v3`
prototype uses fully qualified framed SHA-256 source/concept IDs, writer-owned
vocabulary assertions and resumable materialization. Normal bulk operations
retain source and concept identities. Routine deployments preserve installed data and matching journals.

Use the [root batch forms](docs/bulk-api.md#batch-independent-source-roots) to
submit independent insertions and bindings. [Typed maintenance batches](docs/semantic-maintenance.md#batch-inspection-and-review)
support both inspection and review submission on the management endpoint.

## Management

See [the management contract and operations guide](docs/management.md) for all
seven operations, exact request/result fields, query compatibility, durable job
reconciliation, provider differences, and rollout/rollback procedures.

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

All management operations require `graph:manage` in addition to normal OAuth
admission and `graph:execute`, plus an explicitly configured administrator subject.
Ordinary login and graph execution do not require the additional scope. Static
bearer/stdio management privilege is disabled unless `management.enabled=true`.
Management never provides a shell or arbitrary script evaluator.

## Modules and provider discovery

| Module | Role |
| --- | --- |
| `jezero-pom` | Parent/aggregator; shared Java, version and license settings |
| `jezero` | Config loading, MCP transports, `api.Backend` and `BackendLoader` |
| `jezero-jg` | `api.JanusGraphBackend`, local Gremlin evaluation, and `jg.api` SPI |
| `jezero-jg-bdb` | `jg.api.BerkeleyDBBackend` graph factory and its service registration |
| `jezero-jg-hbase` | `jg.api.HBaseBackend` graph factory and its service registration |
| `jezero-neptune` | `api.NeptuneBackend` HTTPS adapter and IAM signing |

The namespace is `us.solkirkman.jezero`. `BackendLoader.load()` uses ServiceLoader
and requires exactly one `Backend` implementation. The JanusGraph adapter uses
`jg.api.JanusGraphBackendLoader` to find exactly one storage provider. Both reject
zero or multiple providers with `ServiceConfigurationError` before instantiation.
Use the classpath for the selected runtime; including both top-level provider
JARs is a configuration error.

`Backend` declares `boolean configure(Properties config)`,
`List<Object> executeGremlin(String query)`, `manageGraph(Map<String,Object>)`,
and an `AutoCloseable` lifecycle. Shared management types remain independent of
JanusGraph and AWS classes.
The configuration method returns false on invalid configuration and emits a
bounded diagnostic to stderr. The process refuses to start in that case.

## Verification

The test suite exercises authenticated MCP initialization/tool discovery/calls,
Host/Origin rejection, invalid configuration, response bounds, real embedded graph
writes, rollback, edges and persistence after reopening, execution deadlines,
stdio output isolation, Neptune JSON requests, IAM signing, error/no-retry and
bounded-response behavior. Neptune protocol fixtures run locally; a live Neptune
cluster is not required by the test suite. No test uses an installed personal
Neptune instance or real cloud credentials.
OAuth fixtures additionally check signed-token expiry/renewal, audience/issuer/
subject denial, required scopes, key rotation, unavailable keys, public discovery
and authentication challenges before any backend execution.

To exercise real HBase, point the opt-in integration test at a disposable HBase
cluster. It creates uniquely named test tables and checks writes, reopening and
management journal binding.

```sh
mvn -pl jezero-jg-hbase -am test -Dtest=HBaseBackendTest,HBaseRollbackTest \
  -Dsurefire.failIfNoSpecifiedTests=false -Djezero.test.hbase.port=2181
```

Use `-Djezero.test.hbase.host` to override the test's default of `127.0.0.1`.

## Eclipse

Import this directory using **File → Import → Maven → Existing Maven Projects**.
All six projects include Eclipse configuration: the parent is Maven-only, and
five children use Java 21/JDT/m2e with standard source/resource directories.
After importing or changing POMs use **Maven → Update Project**. Run the
`us.solkirkman.jezero.JezeroN2` main class with the chosen provider projects on its
classpath and `--config <your-properties-file>` as the program arguments.

## License

Project code is [MIT licensed](LICENSE.txt), with the full license in every Java
source file and each project's `LICENSE.txt`. Module JARs include
`META-INF/LICENSE.txt`; dependency JARs retain their own licenses and notices.

## Separate management endpoint and deployment

See [the endpoint/deployment guide](docs/management-endpoint.md) for the two
catalogs, explicit root mapping, distinct OAuth audiences, one-time setup and
repeatable laptop-local SSH deployment. `execute_gremlin` is absent from ordinary
HTTP discovery and dispatch, including for root. A `graph:manage` administrator
is not automatically root. Static bearer and stdio have no implicit root grant.
