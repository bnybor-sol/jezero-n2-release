// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Robyn Kirkman
package us.solkirkman.jezero;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import com.auth0.jwk.Jwk;
import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import io.modelcontextprotocol.client.*;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;
import java.net.http.HttpRequest;
import java.nio.file.Path;
import java.security.*;
import java.security.interfaces.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.api.JanusGraphBackend;
import us.solkirkman.jezero.auth.HttpAuthorization;
import us.solkirkman.jezero.bulk.SemanticMaintenance;
import us.solkirkman.jezero.bulk.SourceIds;
import us.solkirkman.jezero.bulk.TypedIds;
import us.solkirkman.jezero.bulk.WriteProvenance;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.json.Json;

class PrincipalNamespaceTest {
    private static final String SOL = "sol_n2_", PUP = "puppis_";
    private static final String OPERATOR = "test|operator", PUPPIS = "test|puppis",
            SECOND = "test|second", UNASSIGNED = "test|unassigned";
    private static final String ISSUER = "https://login.test/", GRAPH = "https://graph.test";
    private static final String ORDINARY = "/mcp", MANAGEMENT = "/management/mcp";
    @TempDir Path directory;

    private Properties config(boolean allowPuppis) {
        var c = new Properties();
        c.setProperty(Configuration.DIRECTORY, directory.toString());
        c.setProperty("namespace.primary-prefix", SOL);
        var grants = m(OPERATOR, m("default", SOL, "read", List.of(SOL, PUP), "write", List.of(SOL, PUP)),
                SECOND, m("default", PUP, "read", List.of(PUP), "write", List.of(PUP)));
        if (allowPuppis) grants.put(PUPPIS, m("default", PUP, "read", List.of(PUP), "write", List.of(PUP)));
        c.setProperty("namespace.policy", Json.string(m("profiles", m(SOL, m(), PUP, m()), "principals", grants)));
        c.setProperty("janusgraph.storage.directory", "native");
        c.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        c.setProperty("bulk.enabled", "true");
        c.setProperty("bulk.bootstrap-schema", "true");
        c.setProperty("bulk.state-directory", "bulk");
        c.setProperty("management.state-directory", "management");
        c.setProperty("bulk.work-visits", "3");
        c.setProperty("mcp.port", "0");
        c.setProperty("mcp.auth", "oauth2");
        c.setProperty("oauth.issuer", ISSUER);
        c.setProperty("oauth.resource", GRAPH + ORDINARY);
        c.setProperty("oauth.allowed-subjects", String.join(",", OPERATOR, PUPPIS, SECOND, UNASSIGNED));
        c.setProperty("oauth.management-subjects", OPERATOR);
        c.setProperty("oauth.root-subjects", OPERATOR);
        return c;
    }

    private JezeroServer open(Properties c, KeyPair key) throws Exception {
        var pub = (RSAPublicKey) key.getPublic();
        var n = pub.getModulus().toByteArray();
        if (n[0] == 0) n = Arrays.copyOfRange(n, 1, n.length);
        var jwk = Jwk.fromValues(Map.of("kid", "fixture", "kty", "RSA", "alg", "RS256", "use", "sig",
                "n", Base64.getUrlEncoder().withoutPadding().encodeToString(n), "e", "AQAB"));
        return JezeroServer.start(c, new JanusGraphBackend(), System.out, new HttpAuthorization(c, kid -> jwk));
    }

    private McpSyncClient client(JezeroServer server, KeyPair key, String subject, String scope) {
        return client(server, key, subject, scope, ORDINARY);
    }

    private McpSyncClient client(JezeroServer server, KeyPair key, String subject, String scope,
                                 String endpoint) {
        String token = JWT.create().withKeyId("fixture").withIssuer(ISSUER).withAudience(GRAPH + endpoint)
                .withSubject(subject).withExpiresAt(Instant.now().plusSeconds(300)).withClaim("scope", scope)
                .sign(Algorithm.RSA256((RSAPublicKey) key.getPublic(), (RSAPrivateKey) key.getPrivate()));
        var transport = HttpClientStreamableHttpTransport.builder("http://127.0.0.1:" + server.port())
                .endpoint(endpoint)
                .requestBuilder(HttpRequest.newBuilder().header("Authorization", "Bearer " + token)).build();
        var c = McpClient.sync(transport).requestTimeout(Duration.ofSeconds(60)).build();
        c.initialize();
        return c;
    }

    private Map<String, Object> call(McpSyncClient client, String tool, Map<String, Object> request, boolean error) {
        var result = client.callTool(new McpSchema.CallToolRequest(tool, m("request", request)));
        assertEquals(error, Boolean.TRUE.equals(result.isError()), Json.string(result));
        return obj(result.structuredContent());
    }

    private Map<String, Object> request(String profile, Map<String, Object> args) {
        if (profile != null) args.put("namespace", profile);
        return args;
    }

    private List<Map<String, Object>> write(McpSyncClient client, String tool, String selection, String resolved,
                                             Map<String, Object> args) {
        var value = call(client, tool, request(selection, args), false);
        for (int i = 0; i < 1000 && !"complete".equals(value.get("status")); i++) {
            assertEquals(resolved, value.get("namespace"), Json.string(value));
            value = call(client, tool, request(selection, m("operation_id", args.get("operation_id"), "resume", true)), false);
        }
        var rows = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 1000; i++) {
            assertEquals("complete", value.get("status"), Json.string(value));
            assertEquals(resolved, value.get("namespace"));
            rows.addAll(objects(value.get("records")));
            if (!(value.get("next_cursor") instanceof String cursor)) {
                assertEquals(true, value.get("results_complete"));
                return rows;
            }
            value = call(client, tool, request(selection, m("cursor", cursor)), false);
        }
        throw new AssertionError("Write results did not finish");
    }

    private List<Map<String, Object>> ingest(McpSyncClient client, String selection, String resolved, String body) {
        var rows = write(client, "insert_source_trees", selection, resolved,
                m("language", "und", "operation_id", "same-forest", "trees", List.of(m("language", "und", "tree_ref", "test", "content", body,
                        "operations", List.of(m("op", "push", "node_ref", "clause", "content", "Aster clause"),
                                m("op", "push", "node_ref", "atom", "content", "Finch atom"),
                                m("op", "pop"), m("op", "pop"))))));
        assertEquals(3, rows.stream().filter(x -> "mapping".equals(x.get("record_type"))).count());
        return rows.stream().filter(x -> "mapping".equals(x.get("record_type"))).toList();
    }

    private String bind(McpSyncClient client, String selection, String prefix, List<Map<String, Object>> mappings) {
        var assignments = mappings.stream().map(x -> m("ref", text(x, "node_ref"), "source_id", text(x, "id"),
                "selections", List.of(m("new_ref", "c", "relation", "synonym")))).toList();
        var rows = write(client, "bind_source_concepts", selection, prefix,
                m("language", "und", "operation_id", "same-bind", "new_concepts", List.of(m("ref", "c", "content", "Aster Finch")),
                        "assignments", assignments));
        assertEquals(3, rows.stream().filter(x -> "binding".equals(x.get("record_type"))
                && text(x, "source_id").startsWith(prefix)).count());
        return rows.stream().filter(x -> "concept_mapping".equals(x.get("record_type")))
                .map(x -> text(x, "concept_id")).findFirst().orElseThrow();
    }

    private List<Map<String,Object>> pendingMaintenance(McpSyncClient client) {
        var records = new java.util.ArrayList<Map<String,Object>>();
        var request = m();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45);
        do {
            var page = call(client, SemanticMaintenance.LIST, request, false);
            assertEquals(PUP, page.get("namespace"));
            records.addAll(objects(page.get("records")));
            if (page.get("cursor") == null) return records;
            request = m("cursor", page.get("cursor"));
        } while (System.nanoTime() < deadline);
        throw new AssertionError("Maintenance listing did not finish");
    }

    @Test
    void maintenanceGrantReviewsSourcesWrittenByAnotherPrincipalInItsNamespace() throws Exception {
        var config = config(false);
        config.setProperty("namespace.primary-prefix", PUP);
        config.setProperty("oauth.semantic-maintenance-namespace", PUP);
        config.setProperty("oauth.semantic-maintenance-subjects", PUPPIS);
        var key = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        String body = "Aster finch is a bird.";
        try (var server = open(config, key);
                var writer = client(server, key, SECOND, "graph:execute");
                var foreignWriter = client(server, key, OPERATOR, "graph:execute");
                var maintainer = client(server, key, PUPPIS, "graph:execute", MANAGEMENT);
                var maintainerOrdinary = client(server, key, PUPPIS, "graph:execute")) {
            var local = ingest(writer, null, PUP, body);
            var foreign = ingest(foreignWriter, SOL, SOL, body);
            String root = text(local.getFirst(), "root_id");
            String foreignRoot = text(foreign.getFirst(), "root_id");
            String concept = bind(writer, null, PUP, local);
            bind(foreignWriter, SOL, SOL, foreign);
            var pending = pendingMaintenance(maintainer);
            assertEquals(List.of(root), pending.stream().map(row -> text(row, "source_id")).toList());
            String revision = text(pending.getFirst(), "review_revision");
            var inspection = call(maintainer, SemanticMaintenance.INSPECT,
                    m("source_id", root, "expected_review_revision", revision), false);
            assertTrue(objects(inspection.get("records")).stream().anyMatch(row -> body.equals(row.get("text"))));
            var excluded = call(maintainer, SemanticMaintenance.INSPECT,
                    m("source_id", foreignRoot, "expected_review_revision", revision), true);
            assertFalse(excluded.containsKey("records"));
            assertEquals("NAMESPACE_DENIED", call(maintainerOrdinary, LOOKUP_TERMS,
                    m("terms", List.of(m("language", "und", "ref", "f", "term", "Aster Finch"))), true).get("code"));

            var review = m("operation_id", "cross-principal-review", "source_id", root,
                    "expected_review_revision", revision, "outcome", "asserted",
                    "concepts", List.of(m("ref", "broader", "body", "bird")),
                    "assertions", List.of(m("kind", "category", "narrower", concept,
                            "broader", "broader", "evidence", List.of(root))));
            var receipt = call(maintainer, SemanticMaintenance.REVIEW, review, false);
            assertEquals("complete", receipt.get("status"), Json.string(receipt));
            var replay = call(maintainer, SemanticMaintenance.REVIEW, review, false);
            assertEquals("complete", replay.get("status"));
            assertEquals(true, replay.get("replay_compacted"));
            assertEquals(List.of(), pendingMaintenance(maintainer));
        }
    }

    @Test
    void sharedNativeGraphEnforcesIndependentAuthenticatedViewsAndRestartFences() throws Exception {
        var key = KeyPairGenerator.getInstance("RSA").generateKeyPair();
        String cursor;
        try (var server = open(config(true), key);
             var op = client(server, key, OPERATOR, "graph:execute graph:manage");
             var pup = client(server, key, PUPPIS, "graph:execute");
             var other = client(server, key, SECOND, "graph:execute");
             var unassigned = client(server, key, UNASSIGNED, "graph:execute");
             var pool = Executors.newFixedThreadPool(3)) {
            var a = pool.submit(() -> ingest(op, null, SOL, "same exact root"));
            var b = pool.submit(() -> ingest(pup, null, PUP, "same exact root"));
            var c = pool.submit(() -> ingest(other, PUP, PUP, "Independent Puppis root"));
            var sol = a.get(90, TimeUnit.SECONDS);
            var puppis = b.get(90, TimeUnit.SECONDS);
            var more = c.get(90, TimeUnit.SECONDS);
            String solId = text(sol.getFirst(), "root_id"), pupId = text(puppis.getFirst(), "root_id");
            assertNotEquals(solId.substring(SOL.length()), pupId.substring(PUP.length()),
                    "Different insertion principals produce distinct source identities");
            String solConcept = bind(op, null, SOL, sol);
            String localConcept = bind(pup, PUP, PUP, puppis);
            assertEquals(localConcept, bind(other, null, PUP, more));
            assertEquals(localConcept, bind(op, PUP, PUP, more));
            String recordHash = TypedIds.securityPrincipal(PUP, PUPPIS);
            String link = TypedIds.child("source_edge", pupId, 0);
            String edge = SourceIds.edge("out", pupId, link);
            var provenance = call(other, WriteProvenance.TOOL, m("elements", List.of(
                    m("kind", "vertex", "id", pupId), m("kind", "vertex", "id", link),
                    m("kind", "edge", "id", edge), m("kind", "vertex", "id", localConcept),
                    m("kind", "vertex", "id", solId))), false);
            var entries = objects(provenance.get("records"));
            for (var entry : entries.subList(0, 4)) {
                assertEquals(recordHash, entry.get("writer_principal"), Json.string(entry));
                assertFalse(entry.containsKey("writer_attribution"));
            }
            assertTrue(list(entries.get(1).get("source_edge_ids")).contains(edge));
            assertEquals("missing_or_forbidden", entries.get(4).get("status"));
            var connected = pup.callTool(new McpSchema.CallToolRequest("get_connection_metadata", m()));
            assertEquals(recordHash, obj(connected.structuredContent()).get("principal"));
            var rejectedAttribution = pup.callTool(new McpSchema.CallToolRequest("insert_source_trees",
                    m("request", m("language", "und", "operation_id", "spoof-writer", "writer_principal", recordHash,
                            "trees", List.of()))));
            assertTrue(Boolean.TRUE.equals(rejectedAttribution.isError()));
            assertEquals("NAMESPACE_DENIED", call(pup, LOOKUP_TERMS,
                    request(SOL, m("terms", List.of(m("language", "und", "ref", "f", "term", "Aster Finch")))), true).get("code"));
            assertEquals("NAMESPACE_DENIED", call(unassigned, LOOKUP_TERMS,
                    m("terms", List.of(m("language", "und", "ref", "f", "term", "Aster Finch"))), true).get("code"));
            var foreign = call(pup, SOURCE_RESULTS, m("search_tree", m("concept_id", solConcept)), true);
            assertEquals("CONFLICT", foreign.get("code"));
            var missing = call(pup, SOURCE_RESULTS, m("search_tree", m("concept_id", SOL + "0".repeat(64))), true);
            assertEquals(foreign.get("code"), missing.get("code"));
            assertFalse(foreign.containsKey("records"));
            var results = call(pup, SOURCE_RESULTS, m("source_nodes",
                    List.of(m("id", solId, "ref", "foreign"))), true);
            assertEquals("CONFLICT", results.get("code"));
            var discovery = call(pup, LOOKUP_TERMS, m("terms", List.of(
                    m("language", "und", "ref", "a", "term", "Aster Finch"), m("language", "und", "ref", "b", "term", "missing"),
                    m("language", "und", "ref", "c", "term", "missing"), m("language", "und", "ref", "d", "term", "missing"))), false);
            assertTrue(Json.string(discovery).contains(localConcept));
            assertFalse(Json.string(discovery).contains(solConcept));
            cursor = text(discovery, "next_cursor");
            assertEquals("INVALID_CURSOR", call(op, LOOKUP_TERMS, m("namespace", PUP, "cursor", cursor), true).get("code"));
            assertEquals("NAMESPACE_DENIED", call(pup, LOOKUP_TERMS, m("namespace", SOL, "cursor", cursor), true).get("code"));
            var mgmt = call(op, "manage_graph", m("namespace", PUP, "operation", "capabilities"), false);
            assertEquals(PUP, mgmt.get("namespace"));
            assertThrows(io.modelcontextprotocol.client.transport.McpHttpClientTransportAuthorizationException.class,
                    () -> pup.callTool(new McpSchema.CallToolRequest("manage_graph",
                            m("request", m("namespace", PUP, "operation", "capabilities")))));
        }
        try (var server = open(config(false), key); var pup = client(server, key, PUPPIS, "graph:execute")) {
            assertEquals("NAMESPACE_DENIED", call(pup, LOOKUP_TERMS, m("cursor", cursor), true).get("code"));
        }
        try (var server = open(config(true), key); var pup = client(server, key, PUPPIS, "graph:execute")) {
            assertEquals("INVALID_CURSOR", call(pup, LOOKUP_TERMS, m("cursor", cursor), true).get("code"));
        }
    }
}
