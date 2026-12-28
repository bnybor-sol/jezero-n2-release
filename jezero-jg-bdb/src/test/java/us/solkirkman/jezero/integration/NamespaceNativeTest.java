/*
 * MIT License
 *
 * Copyright (c) 2026 Robyn Kirkman
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package us.solkirkman.jezero.integration;

import static org.junit.jupiter.api.Assertions.*;

import static us.solkirkman.jezero.bulk.Bulk.*;

import io.modelcontextprotocol.client.*;
import io.modelcontextprotocol.client.transport.HttpClientStreamableHttpTransport;
import io.modelcontextprotocol.spec.McpSchema;

import org.apache.tinkerpop.gremlin.structure.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.*;
import us.solkirkman.jezero.api.JanusGraphBackend;
import us.solkirkman.jezero.bulk.*;
import us.solkirkman.jezero.config.*;
import us.solkirkman.jezero.jg.api.BerkeleyDBBackend;
import us.solkirkman.jezero.json.Json;

import java.net.http.HttpRequest;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;

/** Independent native oracle plus complete logical MCP services over ONE actual BDB graph. */
class NamespaceNativeTest {
    @TempDir Path directory;
    BerkeleyDBBackend storage;
    final List<Instance> instances = new ArrayList<>();

    Properties config(String prefix, String reads) {
        var c = new Properties();
        c.setProperty(Configuration.DIRECTORY, directory.toString());
        c.setProperty("namespace.primary-prefix", prefix);
        c.setProperty("namespace.read-prefixes", reads);
        c.setProperty("janusgraph.storage.directory", "shared-db");
        c.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        c.setProperty("bulk.enabled", "true");
        c.setProperty("bulk.bootstrap-schema", "true");
        c.setProperty("bulk.state-directory", directory.resolve(prefix + "bulk-v5").toString());
        c.setProperty(
                "management.state-directory",
                directory.resolve(prefix + "management-v5").toString());
        c.setProperty("bulk.hydration-bytes", "8388608");
        c.setProperty("mcp.max-request-bytes", "1048576");
        c.setProperty("query.timeout-ms", "30000");
        c.setProperty("mcp.max-response-bytes", "6280");
        c.setProperty("mcp.port", "0");
        c.setProperty("mcp.bearer-token", prefix + "test-token");
        c.setProperty("management.enabled", "true");
        return c;
    }

    @BeforeEach
    void open() {
        storage = new BerkeleyDBBackend();
        assertTrue(storage.configure(config("sol_n2_", "")));
    }

    @AfterEach
    void close() {
        for (var i : instances.reversed()) i.close();
        storage.graph().tx().rollback();
        storage.close();
    }

    final class Instance implements AutoCloseable {
        final Properties config;
        final JanusGraphBackend backend;
        final JezeroServer server;
        final McpSyncClient client;
        final McpSyncClient rootClient;
        boolean closed;

        Instance(String prefix, String reads) throws Exception {
            config = config(prefix, reads);
            backend = new JanusGraphBackend(storage.graph());
            config.setProperty(
                    "root.principals",
                    us.solkirkman.jezero.auth.HttpAuthorization.create(config)
                            .principal("Bearer " + config.getProperty("mcp.bearer-token")));
            server = JezeroServer.start(config, backend);
            var transport =
                    HttpClientStreamableHttpTransport.builder("http://127.0.0.1:" + server.port())
                            .requestBuilder(
                                    HttpRequest.newBuilder()
                                            .header(
                                                    "Authorization",
                                                    "Bearer "
                                                            + config.getProperty(
                                                                    "mcp.bearer-token")))
                            .build();
            client = McpClient.sync(transport).requestTimeout(Duration.ofSeconds(60)).build();
            client.initialize();
            var rootTransport =
                    HttpClientStreamableHttpTransport.builder("http://127.0.0.1:" + server.port())
                            .endpoint("/management/mcp")
                            .requestBuilder(
                                    HttpRequest.newBuilder()
                                            .header(
                                                    "Authorization",
                                                    "Bearer "
                                                            + config.getProperty(
                                                                    "mcp.bearer-token")))
                            .build();
            rootClient =
                    McpClient.sync(rootTransport).requestTimeout(Duration.ofSeconds(60)).build();
            rootClient.initialize();
            instances.add(this);
        }

        Map<String, Object> call(String tool, Map<String, Object> req) {
            var result =
                    (tool.equals("execute_gremlin") ? rootClient : client)
                            .callTool(
                                    new McpSchema.CallToolRequest(
                                            tool,
                                            tool.equals("execute_gremlin")
                                                    ? req
                                                    : m("request", req)));
            assertFalse(Boolean.TRUE.equals(result.isError()), Json.string(result));
            return obj(result.structuredContent());
        }

        Map<String, Object> error(String tool, Map<String, Object> request) {
            var result =
                    client.callTool(new McpSchema.CallToolRequest(tool, m("request", request)));
            assertTrue(Boolean.TRUE.equals(result.isError()), Json.string(result));
            return obj(result.structuredContent());
        }

        List<Map<String, Object>> complete(String tool, Map<String, Object> req) {
            var first = call(tool, req);
            for (int i = 0;
                    i < 1000
                            && Set.of("partial", "outcome_unknown", "in_progress")
                                    .contains(first.get("status"));
                    i++)
                if (isRecall(tool)) break;
                else first = call(tool, m("operation_id", req.get("operation_id"), "resume", true));
            var rows = new ArrayList<>(objects(first.get("records")));
            var page = first;
            for (int i = 0; i < 10000 && page.get("next_cursor") != null; i++) {
                page = call(tool, m("cursor", page.get("next_cursor")));
                assertNotEquals("error", page.get("status"), Json.string(page));
                rows.addAll(objects(page.get("records")));
            }
            assertEquals("complete", page.get("status"), Json.string(page));
            assertTrue(Boolean.TRUE.equals(page.get("results_complete")), Json.string(page));
            return rows;
        }

        public void close() {
            if (!closed) {
                closed = true;
                rootClient.close();
                client.close();
                server.close();
            }
        }
    }

    Map<String, Object> tree(String ref, String body) {
        return m(
                "language", "und",
                "tree_ref",
                ref,
                "content",
                body,
                "operations",
                List.of(m("op", "push", "node_ref", "leaf", "content", body), m("op", "pop")));
    }

    List<String> insert(Instance i, String op, String body) {
        return i
                .complete(
                        "insert_source_trees",
                        m("language", "und", "operation_id", op, "trees", List.of(tree("root", body))))
                .stream()
                .filter(r -> "mapping".equals(r.get("record_type")))
                .map(r -> text(r, "id"))
                .toList();
    }

    String define(Instance i, String op, List<String> sources, String body) {
        return define(i, op, sources, body, "und");
    }

    String define(Instance i, String op, List<String> sources, String body, String language) {
        var defs = List.of(m("ref", "c", "content", body));
        var assignments = new ArrayList<Map<String, Object>>();
        for (String s : sources)
            assignments.add(
                    m(
                            "ref",
                            s,
                            "source_id",
                            s,
                            "selections",
                            List.of(m("new_ref", "c", "relation", "synonym"))));
        return i
                .complete(
                        "bind_source_concepts",
                        m("language", language, "operation_id", op, "new_concepts", defs, "assignments", assignments))
                .stream()
                .filter(r -> "concept_mapping".equals(r.get("record_type")))
                .map(r -> text(r, "concept_id"))
                .findFirst()
                .orElseThrow();
    }

    Map<String, Object> bind(String op, String source, String target, String lang, String synonym) {
        return m(
                "language", "und",
                "operation_id",
                op,
                "assignments",
                List.of(
                        m(
                                "ref",
                                "a",
                                "source_id",
                                source,
                                "selections",
                                List.of(
                                        m(
                                                "concept_id",
                                                target,
                                                "relation",
                                                "synonym",
                                                "language",
                                                lang.isEmpty() ? "und" : lang)),
                                "synonyms",
                                synonym == null ? List.of() : List.of(m("concept_id", synonym)))));
    }

    String image(String prefix) {
        var g = storage.graph();
        g.tx().rollback();
        var all = new ArrayList<Object>();
        for (var v : g.traversal().V().has(prefix + "namespace", prefix).toList()) {
            var map = new TreeMap<String, Object>();
            for (String k : v.keys()) {
                var a = new ArrayList<Object>();
                v.values(k).forEachRemaining(a::add);
                a.sort(Comparator.comparing(Object::toString));
                map.put(k, a);
            }
            all.add(map);
        }
        for (var e : g.traversal().E().has(prefix + "namespace", prefix).toList()) {
            var map = new TreeMap<String, Object>();
            e.properties().forEachRemaining(p -> map.put(p.key(), p.value()));
            map.put("label", e.label());
            all.add(map);
        }
        g.tx().rollback();
        all.sort(Comparator.comparing(Json::string));
        return Json.string(all);
    }

    private static List<Map<String, Object>> sourceText(List<Map<String, Object>> rows) {
        return sourceText(rows, "score");
    }

    private static List<Map<String, Object>> sourceText(List<Map<String, Object>> rows, String resultField) {
        return rows.stream().map(row -> {
            String id = text(row, "source_id");
            assertEquals(Namespaces.owner(id), Namespaces.owner(text(row, "writer_principal")));
            var fields = new HashSet<>(Set.of("source_id", "text", "writer_principal", resultField,
                    "source_locator", "original_author", "original_timestamp"));
            if ("matched_root_ids".equals(resultField)) {
                fields.add("stream");
                fields.add("streams");
                assertEquals("normal", row.get("stream"));
                assertEquals(List.of("normal"), row.get("streams"));
            }
            assertEquals(fields, row.keySet());
            return m("source_id", id, "text", text(row, "text"));
        }).toList();
    }

    @Test
    void fullSharedHttpIsolationCrossBindingsVisibilityAndRestart() throws Exception {
        var b = new Instance("puppis_a_", "");
        var a = new Instance("sol_n2_", "puppis_a_");
        var c = new Instance("puppis_c_", "sol_n2_,puppis_a_");
        var oldAlias =
                a.client.callTool(
                        new McpSchema.CallToolRequest(
                                "get_source_concept_paths",
                                m("request", m("concept_leaves", List.of()))));
        assertTrue(Boolean.TRUE.equals(oldAlias.isError()));
        assertEquals(
                "INVALID_ID",
                a.error(
                                "get_source_concept_paths",
                                m("concept_nodes", List.of(m("ref", "bare", "id", "a".repeat(64)))))
                        .get("code"));
        var bs = insert(b, "same-operation", "shared body");
        String bc = define(b, "same-bind", bs, "shared concept", "fr");
        var as = insert(a, "same-operation", "shared body");
        String ac = define(a, "same-bind", as, "shared concept");
        assertNotEquals(as, bs);
        assertNotEquals(as.getFirst().substring(7), bs.getFirst().substring(9),
                "Source identity includes the namespace-qualified insertion principal");
        assertNotEquals(ac, bc);
        String before = image("puppis_a_");
        var more = insert(a, "foreign-source", "foreign binding source");
        a.complete("bind_source_concepts", bind("foreign-bind", more.getFirst(), bc, "fr", ac));
        assertEquals(
                before,
                image("puppis_a_"),
                "Foreign vertices, edges, control and lexical metadata must remain byte-for-byte"
                        + " unchanged");
        // A's expression assertion is searchable, while B remains immutable.
        var candidateTree = tree("q", "query");
        candidateTree.put(
                "vocabulary",
                List.of(m("term", "shared concept", "language", "fr", "relation", "synonym")));
        var candidate =
                a.complete(
                        "insert_source_trees",
                        m("language", "und", "operation_id", "candidate", "trees", List.of(candidateTree)));
        assertTrue(Json.string(candidate).contains(bc));
        var walk =
                a.complete(
                        "get_source_concept_paths",
                        m(
                                "concept_nodes",
                                List.of(m("id", ac, "ref", "concept")),
                                "source_nodes",
                                List.of()));
        assertTrue(Json.string(walk).contains(bc));
        assertTrue(Json.string(walk).contains(more.getFirst()));
        String original = "   retained,\r\nδύο 🩷 \r\n ";
        var exact = insert(a, "original-root-recall", original);
        var ordinary = a.complete("get_source_results", m(
                "concept_nodes", List.of(m("ref", "foreign", "id", bc)),
                "source_nodes", List.of(m("ref", "precise", "id", exact.getFirst()),
                        m("ref", "root", "id", as.getFirst()),
                        m("ref", "repeat", "id", as.getFirst()))));
        assertEquals(4, ordinary.size(), Json.string(ordinary));
        assertEquals(Set.of(m("source_id", bs.getFirst(), "text", "shared body"),
                m("source_id", as.getFirst(), "text", "shared body"),
                m("source_id", more.getFirst(), "text", "foreign binding source"),
                m("source_id", exact.getFirst(), "text", original)), new HashSet<>(sourceText(ordinary)));
        var treeRoots = a.complete("get_source_results", m("search_tree", m("match", "any", "branches", List.of(
                m("via", "self", "tree", m("concept_id", ac)),
                m("via", "self", "tree", m("concept_id", bc))))));
        assertEquals(3, treeRoots.size(), Json.string(treeRoots));
        assertEquals(Set.of(m("source_id", as.getFirst(), "text", "shared body"),
                m("source_id", bs.getFirst(), "text", "shared body"),
                m("source_id", more.getFirst(), "text", "foreign binding source")),
                new HashSet<>(sourceText(treeRoots, "matched_root_ids")));
        // C-owned edge between visible A/B endpoints is excluded from A's read view.
        String nativeEdge = new Namespaces("puppis_c_", List.of()).run(
                () -> us.solkirkman.jezero.bulk.Bindings.pair(ac, bc));
        c.call(
                "execute_gremlin",
                m(
                        "query",
                        "g.V().has('sol_n2_node_id',"
                                + Json.string(ac)
                                + ").addE('puppis_c_synonym').property('puppis_c_identity_key','excluded-pair').to(__.V().has('puppis_a_node_id',"
                                + Json.string(bc)
                                + "))"));
        assertFalse(
                Json.string(
                                a.complete(
                                        "get_source_concept_paths",
                                        m("concept_nodes", List.of(m("id", ac, "ref", "concept")))))
                        .contains(nativeEdge));
        var foreignMutation =
                a.rootClient.callTool(
                        new McpSchema.CallToolRequest(
                                "execute_gremlin",
                                m(
                                        "query",
                                        "g.V().has('puppis_a_node_id',"
                                                + Json.string(bc)
                                                + ").property('sol_n2_bad','x')")));
        assertTrue(Boolean.TRUE.equals(foreignMutation.isError()));
        var schema = storage.graph().openManagement();
        try {
            assertNull(schema.getPropertyKey("sol_n2_bad"),
                    "Rejected property write must not infer a schema key");
        } finally {
            schema.rollback();
        }
        assertEquals(before, image("puppis_a_"));
        a.close();
        var ownOnly = new Instance("sol_n2_", "");
        var republished = insert(ownOnly, "republish-in-local-view", "foreign binding source");
        assertNotEquals(more.getFirst(), republished.getFirst());
        var hiddenPaths =
                ownOnly.complete(
                        "get_source_concept_paths",
                        m(
                                "source_nodes",
                                List.of(m("id", more.getFirst(), "ref", "hidden-primary"))));
        assertTrue(Json.string(hiddenPaths).contains("bound_outside_view"));
        assertFalse(Json.string(hiddenPaths).contains(bc));
        var localResults = ownOnly.complete("get_source_results",
                m("source_nodes", List.of(m("id", more.getFirst(), "ref", "only-visible-root"))));
        assertEquals(List.of(m("source_id", more.getFirst(), "text", "foreign binding source")),
                sourceText(localResults));
        assertFalse(Json.string(localResults).contains(bc));
        assertEquals("CONFLICT", ownOnly.error("get_source_results", m("search_tree", m("concept_id", bc))).get("code"));
        var localTerms = ownOnly.complete("lookup_search_terms", m("terms",
                List.of(m("ref", "shared", "term", "shared concept", "language", "fr"))));
        assertFalse(Json.string(localTerms).contains(bc));
        var replacement =
                ownOnly.error(
                        "bind_source_concepts", bind("replacement", more.getFirst(), ac, "und", null));
        assertEquals("rolled_back", replacement.get("status"));
        assertEquals("PRIMARY_BINDING_CONFLICT", replacement.get("code"));
        ownOnly.close();
        var restored = new Instance("sol_n2_", "puppis_a_");
        assertTrue(
                Json.string(
                                restored.complete(
                                        "get_source_concept_paths",
                                        m("concept_nodes", List.of(m("id", ac, "ref", "concept")))))
                        .contains(bc));
        assertEquals(before, image("puppis_a_"));
        // A page can be replayed after a readable peer writes, including a binding
        // that would change the paths selected by a fresh search.
        var selected = m("concept_nodes", List.of(m("id", ac, "ref", "seed")));
        var first = restored.call("get_source_concept_paths", selected);
        assertNotNull(first.get("next_cursor"), Json.string(first));
        String staleCursor = text(first, "next_cursor");
        var previousPage = restored.call("get_source_concept_paths", m("cursor", staleCursor));
        var bs2 = insert(b, "second-source", "second B body");
        String bc2 = define(b, "second-bind", bs2, "second B concept");
        var related = insert(b, "related-source", "related B body");
        b.complete("bind_source_concepts", bind("related-bind", related.getFirst(), bc, "fr", null));
        assertEquals(previousPage, restored.call("get_source_concept_paths", m("cursor", staleCursor)));
        restored.close();
        var removedB = new Instance("sol_n2_", "");
        assertEquals(
                "INVALID_CURSOR",
                removedB.error("get_source_concept_paths", m("cursor", staleCursor)).get("code"));
        removedB.close();
        var returnedB = new Instance("sol_n2_", "puppis_a_");
        assertEquals(
                "INVALID_CURSOR",
                returnedB.error("get_source_concept_paths", m("cursor", staleCursor)).get("code"));
        String bStable = image("puppis_a_"), aStable = image("sol_n2_");
        // Another primary may independently assert a pair whose two endpoints are foreign.
        var d = new Instance("puppis_b_", "sol_n2_,puppis_a_");
        var ds = insert(d, "same-operation", "shared body");
        d.complete("bind_source_concepts", bind("foreign-pair", ds.getFirst(), ac, "und", bc));
        assertEquals(bStable, image("puppis_a_"));
        assertEquals(aStable, image("sol_n2_"));
        // Exact owner parsing also works when a readable namespace textually extends the primary.
        var overlap = new Instance("puppis_", "puppis_a_");
        var os = insert(overlap, "same-operation", "shared body");
        String oc = define(overlap, "same-bind", os, "shared concept");
        assertEquals("puppis_", Namespaces.owner(oc));
        assertNotEquals(oc, bc);
        assertEquals(bStable, image("puppis_a_"));
        assertEquals(
                "rolled_back",
                returnedB
                        .error(
                                "bind_source_concepts",
                                bind("foreign-source-reject", bs.getFirst(), ac, "", null))
                        .get("status"));
        var badDdl =
                returnedB.client.callTool(
                        new McpSchema.CallToolRequest(
                                "manage_graph",
                                m(
                                        "request",
                                        m(
                                                "operation",
                                                "ensure_schema",
                                                "operation_id",
                                                "foreign-ddl",
                                                "schema",
                                                m(
                                                        "properties",
                                                        List.of(
                                                                m(
                                                                        "name",
                                                                        "puppis_a_forbidden",
                                                                        "type",
                                                                        "string",
                                                                        "cardinality",
                                                                        "SINGLE")))))));
        assertTrue(Boolean.TRUE.equals(badDdl.isError()));
        assertEquals(bStable, image("puppis_a_"));
        // Native loss between commit and progress: reconcile owned receipts with B excluded,
        // retain the pending frozen foreign unit, then resume it after restoring the same view.
        var dmore = insert(d, "recovery-sources", "D recovery one");
        var dmore2 = insert(d, "recovery-sources-2", "D recovery two");
        d.close();
        var cfg = config("puppis_b_", "sol_n2_,puppis_a_");
        var mgmt =
                new us.solkirkman.jezero.jg.management.JanusManagement(storage.graph(), cfg);
        var adapter =
                new us.solkirkman.jezero.jg.bulk.JanusBulkGraph(storage.graph(), mgmt, cfg);
        var failure = new java.util.concurrent.atomic.AtomicBoolean(true);
        var intent =
                m(
                        "language", "und",
                        "operation_id",
                        "lost-response",
                        "assignments",
                        List.of(
                                objects(
                                                bind("x", dmore.getFirst(), bc, "fr", null)
                                                        .get("assignments"))
                                        .getFirst(),
                                new LinkedHashMap<>(
                                        objects(
                                                        bind("x", dmore2.getFirst(), bc2, "", null)
                                                                .get("assignments"))
                                                .getFirst())));
        objects(intent.get("assignments")).get(1).put("ref", "b");
        intent.put("on_failure", "retry");
        try (var faulted =
                BulkService.managed(adapter, cfg, Path.of(cfg.getProperty("bulk.state-directory")),
                        point -> {
                            if (point.equals("after_native_commit") && failure.getAndSet(false))
                                throw new AssertionError("simulate service loss after native effects");
                        })) {
            assertThrows(IllegalStateException.class,
                    () -> faulted.handleData("bind_source_concepts", intent, "test-principal"));
            assertEquals("in_progress", faulted.handleData("bind_source_concepts",
                    m("operation_id", "lost-response", "status", true), "test-principal").get("status"));
        }
        mgmt.close();
        mgmt = new us.solkirkman.jezero.jg.management.JanusManagement(storage.graph(), cfg);
        adapter = new us.solkirkman.jezero.jg.bulk.JanusBulkGraph(storage.graph(), mgmt, cfg);
        try (var resumed = BulkService.managed(adapter, cfg, Path.of(cfg.getProperty("bulk.state-directory")))) {
            var done = resumed.handleData("bind_source_concepts", intent, "test-principal");
            assertEquals("complete", done.get("status"), Json.string(done));
            assertEquals(1, ((Number) done.get("completed_units")).intValue());
        }
        mgmt.close();
        assertEquals(bStable, image("puppis_a_"));
    }
}
