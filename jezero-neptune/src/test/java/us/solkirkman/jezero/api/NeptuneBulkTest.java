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

package us.solkirkman.jezero.api;

import static org.junit.jupiter.api.Assertions.*;

import static us.solkirkman.jezero.bulk.Bulk.*;

import com.sun.net.httpserver.HttpServer;

import org.apache.tinkerpop.gremlin.language.grammar.*;
import org.apache.tinkerpop.gremlin.process.traversal.Traversal;
import org.apache.tinkerpop.gremlin.structure.*;
import org.apache.tinkerpop.gremlin.structure.io.graphson.*;
import org.apache.tinkerpop.gremlin.tinkergraph.structure.TinkerGraph;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.bulk.*;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.net.*;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/**
 * Executes the real generated HTTP requests on a local language engine, not a live Neptune cluster.
 */
class NeptuneBulkTest {
    private static final String SOURCE_PROJECTION =
            "g.V().has(" + Json.string(Namespaces.name("sol_n2_", "n2_source_root")) + ",within(";

    @Test
    @Timeout(15)
    void independentPrefetchWindowsOverlapAndFailedWindowsFallBackToPointReads() {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty("bulk.unconstrained-local-resources", "true");
        var both = new CountDownLatch(2);
        var pointReads = new AtomicInteger();
        var store = new us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph(query -> {
            if (query.contains("within(")) {
                try {
                    both.countDown();
                    assertTrue(both.await(5, TimeUnit.SECONDS), "independent windows must overlap");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(e);
                }
                if (query.contains("\"sol_n2_node_id\",within("))
                    throw new IllegalStateException("Prefetch interrupted");
            } else pointReads.incrementAndGet();
            return List.of();
        }, "parallel-prefetch-test", config);
        String id = TypedIds.hashFields("prefetch-test", "node");
        store.readReviewProjection(reader -> {
            reader.prefetch(List.of(id), List.of(), List.of("test-key"));
            assertNull(reader.node(id));
            assertTrue(reader.find("lookup_key", "test-key").isEmpty());
            return null;
        });
        assertEquals(1, pointReads.get());
    }

    @Test
    void readinessChecksOverlappingNamespacesWithIndexedLookups() {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        var candidate = "sol_n2_source_";
        var addressed = new ArrayList<String>();
        var store = new us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph(query -> {
            assertTrue(query.startsWith("g.V().has("));
            assertTrue(query.endsWith(".limit(1).id()"));
            addressed.add(query);
            if (query.contains(Namespaces.control(candidate))) return List.of("foreign-native-id");
            return List.of();
        }, "readiness-test", config);

        var conflict = assertThrows(IllegalArgumentException.class, store::ready);
        assertTrue(conflict.getMessage().contains("Namespace physical-name collision"));
        assertTrue(addressed.stream().anyMatch(query -> query.contains(Namespaces.control(candidate))));
    }

    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    @TempDir Path directory;
    TinkerGraph graph;
    HttpServer http;
    ExecutorService httpWorkers;
    NeptuneBackend backend;
    AtomicBoolean loseAck = new AtomicBoolean();
    AtomicInteger mutations = new AtomicInteger();
    AtomicInteger loseAt = new AtomicInteger(-1);
    AtomicBoolean rejectBefore = new AtomicBoolean();
    AtomicBoolean unavailableObservation = new AtomicBoolean();
    AtomicBoolean advanceDuringProjection = new AtomicBoolean();
    AtomicBoolean advanceDuringLookup = new AtomicBoolean();
    volatile java.util.function.Consumer<String> beforeNative = script -> {};
    java.util.function.Predicate<String> nativeMemoryLimit = query -> false;
    List<String> scripts = new ArrayList<>();

    @BeforeEach
    void open() throws Exception {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
        graph = TinkerGraph.open();
        for (String key : List.of("node_id", "lookup_key"))
            graph.createIndex("sol_n2_" + key, Vertex.class);
        graph.addVertex(
                T.id,
                Namespaces.current().control(),
                "sol_n2_node_id",
                Namespaces.current().control(),
                "sol_n2_namespace",
                "sol_n2_",
                "sol_n2_node_type",
                "sol_n2_control",
                "sol_n2_contract",
                CONTRACT,
                "sol_n2_bulk_revision",
                uuid());
        var mapper = GraphSONMapper.build().version(GraphSONVersion.V3_0).create().createMapper();
        String control = Namespaces.current().control();
        http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        httpWorkers = Executors.newVirtualThreadPerTaskExecutor();
        http.setExecutor(httpWorkers);
        http.createContext(
                "/gremlin",
                exchange -> {
                    String script = text(Json.object(new String(exchange.getRequestBody().readAllBytes(),
                            java.nio.charset.StandardCharsets.UTF_8)), "gremlin");
                    beforeNative.accept(script);
                    synchronized (graph) {
                        try {
                            scripts.add(script);
                            if (nativeMemoryLimit.test(script)) {
                                byte[] body = Json.string(m("code", "MemoryLimitExceededException",
                                        "requestId", "injected-native-read")).getBytes();
                                exchange.sendResponseHeaders(500, body.length);
                                exchange.getResponseBody().write(body);
                                return;
                            }
                            if (script.startsWith("g.V().has(\"sol_n2_node_id\"")
                                    && script.contains(".limit(2).valueMap(true)")
                                    && unavailableObservation.compareAndSet(true, false)) {
                                exchange.sendResponseHeaders(503, -1);
                                return;
                            }
                            boolean mutation =
                                    script.endsWith("g.inject(1)")
                                            || script.contains(".property(single,\"sol_n2_bulk_revision\"");
                            if (mutation) mutations.incrementAndGet();
                            if (mutation && script.contains("sol_n2_write_owner")
                                    && rejectBefore.compareAndSet(true, false)) {
                                exchange.close();
                                return;
                            }
                            Object value =
                                    GremlinQueryParser.parse(
                                            script, new GremlinAntlrToJava(graph.traversal()));
                            List<?> values =
                                    value instanceof Traversal<?, ?> traversal
                                            ? traversal.toList()
                                            : value instanceof List<?> list
                                                    ? list
                                                    : Collections.singletonList(value);
                            if (script.startsWith(SOURCE_PROJECTION)
                                    && advanceDuringProjection.compareAndSet(true, false))
                                graph.traversal().V(control).property(VertexProperty.Cardinality.single,
                                        "sol_n2_bulk_revision", "sol_n2_fixture-projection-change").iterate();
                            if (script.startsWith("g.V().has(\"sol_n2_lookup_key\"")
                                    && advanceDuringLookup.compareAndSet(true, false))
                                graph.traversal().V(control).property(VertexProperty.Cardinality.single,
                                        "sol_n2_bulk_revision", "sol_n2_fixture-lookup-change").iterate();
                            if (mutation
                                    && ((script.contains("sol_n2_write_owner") && loseAck.compareAndSet(true, false))
                                            || (script.contains("sol_n2_write_owner")
                                                    && mutations.get() == loseAt.get()))) {
                                exchange.close();
                                return;
                            }
                            byte[] body =
                                    Json.string(
                                                    m(
                                                            "status",
                                                            m("code", 200),
                                                            "result",
                                                            m(
                                                                    "data",
                                                                    Json.parse(
                                                                            mapper
                                                                                    .writeValueAsString(
                                                                                            values)))))
                                            .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                            exchange.getResponseHeaders().set("Content-Type", "application/json");
                            exchange.sendResponseHeaders(200, body.length);
                            exchange.getResponseBody().write(body);
                        } catch (Exception error) {
                            if (error.toString().contains("N2_NATIVE_GUARD")) {
                                byte[] body = Json.string(m("code", "FailureByQueryException", "detailedMessage",
                                        "N2_NATIVE_GUARD", "requestId", "fixture-abort")).getBytes();
                                exchange.sendResponseHeaders(400, body.length);
                                exchange.getResponseBody().write(body);
                                return;
                            }
                            byte[] body =
                                    Json.string(
                                                    m(
                                                            "status",
                                                            m(
                                                                    "code",
                                                                    500,
                                                                    "message",
                                                                    error.toString()),
                                                            "result",
                                                            m("data", List.of())))
                                            .getBytes();
                            exchange.sendResponseHeaders(200, body.length);
                            exchange.getResponseBody().write(body);
                        } finally {
                            exchange.close();
                        }
                    }
                });
        http.start();
        configureBackend(null);
    }

    private void configureBackend(EndpointGraph endpointGraph) {
        configureBackend(endpointGraph, false);
    }

    private void configureBackend(EndpointGraph endpointGraph, boolean backgroundRecall) {
        configureBackend(endpointGraph, backgroundRecall, 1000);
    }

    private void configureBackend(EndpointGraph endpointGraph, boolean backgroundRecall, int workVisits) {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty(
                "neptune.endpoint", "http://127.0.0.1:" + http.getAddress().getPort() + "/gremlin");
        config.setProperty("neptune.allow-http", "true");
        config.setProperty("neptune.auth", "none");
        config.setProperty("bulk.enabled", "true");
        config.setProperty("bulk.recall-background", Boolean.toString(backgroundRecall));
        config.setProperty("bulk.work-visits", Integer.toString(workVisits));
        config.setProperty("bulk.state-directory", directory.resolve("bulk").toString());
        config.setProperty("query.timeout-ms", "10000");
        backend = new NeptuneBackend();
        if (endpointGraph != null) backend.configureEndpointGraph(endpointGraph);
        assertTrue(backend.configure(config));
    }

    @Test
    @Timeout(30)
    void backgroundRecallRetainsPeerIndependentFactsAcrossAnOverlayRevision() throws Exception {
        backend.close();
        var peerRevision = new AtomicInteger();
        configureBackend(() -> new EndpointGraph.View() {
            private final int observed = peerRevision.get();
            public String namespace() { return "puppis_"; }
            public String generation() { return "peer-generation"; }
            public String policyVersion() { return "peer-policy"; }
            public String revision() { return "peer-revision-" + observed; }
            public Map<String, Object> reviewChanges(long after, int limit) { return Map.of(); }
            public Map<String, Object> reviewTree(String root, boolean exact) { return null; }
            public Map<String, Object> node(String id, boolean includeRootText) { return null; }
            public List<Map<String, Object>> find(String key, String value) { return List.of(); }
            public List<Map<String, Object>> edges(String id, boolean out) { return List.of(); }
            public List<String> rootIdsAfter(String after, int limit) { return List.of(); }
            public void verify() {
                if (observed != peerRevision.get()) fail("GRAPH_CHANGED", "Fixture overlay changed");
            }
        }, true);
        var inserted = call("insert_source_trees", m("language", "und", "operation_id", "warm-source",
                "trees", List.of(tree("root", "warm evidence"))));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        String root = insertedRoot(inserted, "root");
        var leaf = objects(inserted.get("records")).stream()
                .filter(row -> "source_leaf".equals(row.get("node_type"))).findFirst().orElseThrow();
        var bound = call("bind_source_concepts", sharedBinding("warm-bind", text(leaf, "id"), "warm evidence", "synonym"));
        assertEquals("complete", bound.get("status"), Json.string(bound));
        String concept = objects(bound.get("records")).stream().filter(x -> "binding".equals(x.get("record_type")))
                .map(x -> text(x, "concept_id")).findFirst().orElseThrow();

        awaitProjectedRoot(root, 0);
        synchronized (graph) { scripts.clear(); }
        peerRevision.incrementAndGet();
        awaitProjectedRoot(root, 1);
        synchronized (graph) {
            assertFalse(scripts.stream().anyMatch(q -> q.startsWith(SOURCE_PROJECTION)),
                    "The peer-only change must not reproject the local source tree");
        }
        var recalled = recallResults(m("search_tree", m("concept_id", concept)));
        assertEquals("original warm evidence", recalled.getFirst().get("text"));
    }

    private void awaitProjectedRoot(String root, int peerRevision) throws Exception {
        String scope = hash(List.of("puppis_", "peer-generation", "peer-policy", "peer-revision-" + peerRevision));
        String url = "jdbc:sqlite:" + directory.resolve("bulk/recall-index-v3.sqlite");
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(10);
        do {
            try (var db = java.sql.DriverManager.getConnection(url);
                    var query = db.prepareStatement("SELECT facts FROM roots, fence WHERE root=? AND scope=?")) {
                query.setString(1, root);
                query.setString(2, scope);
                try (var rows = query.executeQuery()) {
                    if (rows.next() && rows.getString(1) != null
                            && Boolean.TRUE.equals(Json.object(rows.getString(1)).get("peer_independent"))) return;
                }
            }
            Thread.sleep(50);
        } while (System.nanoTime() < deadline);
        org.junit.jupiter.api.Assertions.fail("Background index did not publish the expected root and peer scope");
    }

    @Test
    void aKnownWriteDuringNativeProjectionDefersOnlyAffectedRoots() throws Exception {
        var inserted = call("insert_source_trees", m("language", "und", "operation_id", "projection-roots",
                "trees", List.of(tree("stable", "first"), tree("moving", "second"))));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        String stable = insertedRoot(inserted, "stable"), moving = insertedRoot(inserted, "moving");
        var field = NeptuneBackend.class.getDeclaredField("namespaceGraph");
        field.setAccessible(true);
        var provider = (BulkGraph) field.get(backend);
        advanceDuringProjection.set(true);
        var snapshots = new ArrayList<RecallSnapshot>();
        assertTrue(provider.scanRecallSnapshots(List.of(stable, moving), snapshots::add,
                (before, after) -> {
                    assertNotEquals(before, after);
                    return Set.of(moving);
                }));
        assertFalse(advanceDuringProjection.get());
        var snapshot = snapshots.stream().filter(s -> s.node(stable) != null).findFirst().orElseThrow();
        var deferred = RecallSnapshot.class.getDeclaredMethod("slowRoots");
        deferred.setAccessible(true);
        assertEquals(Set.of(moving), deferred.invoke(snapshot));
    }

    @AfterEach
    void close() {
        if (backend != null) backend.close();
        if (http != null) http.stop(0);
        if (httpWorkers != null) httpWorkers.close();
        if (graph != null) graph.close();
    }

    private static String insertedRoot(Map<String, Object> response, String ref) {
        return objects(response.get("records")).stream()
                .filter(row -> ref.equals(row.get("tree_ref")) && "source_root".equals(row.get("node_type")))
                .map(row -> text(row, "id")).findFirst().orElseThrow();
    }

    Map<String, Object> tree(String ref, String text) {
        return m(
                "language", "und",
                "tree_ref",
                ref,
                "content",
                "original " + text,
                "operations",
                List.of(
                        m(
                                "op",
                                "push",
                                "node_ref",
                                "atom",
                                "content",
                                text,
                                "vocabulary",
                                List.of()),
                        m("op", "pop")));
    }

    Map<String, Object> call(String tool, Map<String, Object> request) {
        return backend.dataOperation(tool, request, "owner");
    }

    @Test
    void readsWideEffectLookupsAndKeepsAdjacencyPagesOrderedUnderNativeMemoryPressure() throws Exception {
        String prefix = "sol_n2_";
        String anchor = prefix + "f".repeat(64);
        String lookup = "n2-write-effect:" + anchor;
        var concept = graph.addVertex(T.id, anchor, T.label, prefix + "concept_leaf",
                prefix + "node_id", anchor, prefix + "namespace", prefix);
        var expected = new ArrayList<String>();
        for (int i = 7; i >= 0; i--) {
            String address = prefix + Integer.toHexString(i) + "0".repeat(63);
            expected.addFirst(address);
            var neighbor = graph.addVertex(T.id, address, T.label, prefix + "concept_leaf",
                    prefix + "node_id", address, prefix + "namespace", prefix, prefix + "lookup_key", lookup);
            neighbor.addEdge(prefix + "synonym", concept, T.id, address,
                    prefix + "edge_id", address, prefix + "namespace", prefix);
        }
        nativeMemoryLimit = query -> query.contains("between(\"sol_n2_\",\"sol_n2_g\")")
                || (query.startsWith("g.V().has(\"sol_n2_lookup_key\"") && query.endsWith(".id()")
                    && !query.contains("between("));
        var field = NeptuneBackend.class.getDeclaredField("namespaceGraph");
        field.setAccessible(true);
        var store = (BulkGraph) field.get(backend);
        store.readBooleanTopology(reader -> {
            assertEquals(expected, reader.find("lookup_key", lookup).stream()
                    .map(Bulk::nodeId).sorted().toList());
            var seen = new ArrayList<String>();
            String after = "";
            for (int page = 0; page < 3; page++) {
                var result = reader.recallPage(anchor, false, after, 3, true);
                result.edges().forEach(row -> seen.add(text(row, "id")));
                after = result.after();
            }
            assertNull(after);
            assertEquals(expected, seen);
            return null;
        });
    }

    @Test
    void projectsPublishedRecallTopologyAndPagesConceptAdjacency() throws Exception {
        var inserted = call("insert_source_trees",
                m("language", "und", "operation_id", "recall-source", "trees", List.of(tree("root", "evidence"))));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        var source = objects(inserted.get("records")).stream()
                .filter(row -> "mapping".equals(row.get("record_type")))
                .collect(java.util.stream.Collectors.toMap(row -> text(row, "node_type"), row -> text(row, "id")));
        String root = source.get("source_root"), leaf = source.get("source_leaf");
        var bound = call("bind_source_concepts", sharedBinding("recall-bind", leaf, "evidence", "synonym"));
        assertEquals("complete", bound.get("status"), Json.string(bound));
        String concept = objects(bound.get("records")).stream().filter(x -> "binding".equals(x.get("record_type")))
                .map(x -> text(x, "concept_id")).findFirst().orElseThrow();
        var field = NeptuneBackend.class.getDeclaredField("namespaceGraph");
        field.setAccessible(true);
        var provider = (us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph) field.get(backend);
        var snapshots = new ArrayList<RecallSnapshot>();
        assertTrue(provider.scanRecallSnapshots(snapshots::add));
        var view = snapshots.stream().filter(x -> x.node(root) != null).findFirst().orElseThrow();
        assertNotNull(view.node(SourceIds.marker(root)));
        assertNotNull(view.node(Bindings.primaryMarker(leaf)));
        assertEquals(concept, view.edges(leaf, true).getFirst().get("in"));

        var selection = m("concept_nodes", List.of(m("id", concept, "ref", "seed")),
                "include_witnesses", true);
        var before = recallResults(selection);
        assertEquals(root, text(before.getFirst(), "source_id"));
        var beforeWitness = objects(before.getFirst().get("witnesses")).getFirst();
        assertTrue(objects(beforeWitness.getOrDefault("annotations", List.of())).isEmpty());

        var review = backend.semanticMaintenanceOperation(SemanticMaintenance.REVIEW,
                m("operation_id", "recall-annotation", "source_id", root,
                        "expected_review_revision", "content:" + root, "outcome", "asserted",
                        "assertions", List.of(m("kind", "source_annotation", "role", "subject",
                                "concept", concept, "evidence", List.of(root)))), "owner", "sol_n2_");
        assertEquals("complete", review.get("status"), Json.string(review));

        synchronized (graph) { scripts.clear(); }
        var after = recallResults(selection);
        assertEquals(1, after.size());
        assertEquals(before.getFirst().get("text"), after.getFirst().get("text"));
        var witness = objects(after.getFirst().get("witnesses")).getFirst();
        assertEquals(List.of(root), objects(witness.get("annotations")).getFirst().get("evidence"));
        synchronized (graph) {
            assertTrue(scripts.stream().anyMatch(q -> q.startsWith("g.V().has(\"sol_n2_write_target\",within(")));
            assertFalse(scripts.stream().anyMatch(q -> q.startsWith("g.V().hasLabel(\"sol_n2_write_effect\")")));
        }

        var bulk = NeptuneBackend.class.getDeclaredField("bulk");
        bulk.setAccessible(true);
        var managedField = BulkService.class.getDeclaredField("graph");
        managedField.setAccessible(true);
        var managed = managedField.get(bulk.get(backend));
        var coldFacts = managed.getClass().getDeclaredMethod("coldFacts", List.class, java.util.function.IntConsumer.class);
        coldFacts.setAccessible(true);
        var facts = coldFacts.invoke(managed, List.of(root), (java.util.function.IntConsumer) ignored -> {});
        var data = facts.getClass().getDeclaredMethod("data", String.class);
        data.setAccessible(true);
        var projected = obj(data.invoke(facts, root));
        assertTrue(obj(projected.get("bindings")).containsKey(concept));
        var annotation = objects(projected.get("annotations")).getFirst();
        assertEquals(concept, annotation.get("concept_id"));
        assertEquals(List.of(root), annotation.get("evidence"));

        synchronized (graph) { scripts.clear(); }
        var page = call("get_source_concept_paths", m("concept_nodes", List.of(m("id", concept, "ref", "seed"))));
        var records = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 20; i++) {
            assertNotEquals("error", page.get("status"), Json.string(page));
            records.addAll(objects(page.get("records")));
            if (page.get("next_cursor") == null) break;
            page = call("get_source_concept_paths", m("cursor", page.get("next_cursor")));
        }
        assertTrue(Boolean.TRUE.equals(page.get("results_complete")), Json.string(page));
        assertTrue(((Number) page.get("adjacency_edges_examined")).intValue() > 0);
        assertTrue(records.stream().anyMatch(x -> "source_path".equals(x.get("record_type"))));
        synchronized (graph) {
            assertTrue(scripts.stream().anyMatch(q -> q.startsWith("g.V(\"" + concept + "\").inE(")
                    && q.endsWith(".id()")));
            assertFalse(scripts.stream().anyMatch(q -> q.contains("\"" + concept + "\").inE()")));
        }
    }

    @Test
    void treeRecallBatchesSourceSuccessorChecksForMatchedRoots() {
        String namespace = "sol_n2_";
        String term = "waking fixture";
        var roots = new TreeSet<String>();
        String concept = null;
        for (int i = 0; i < 5; i++) {
            var inserted = call("insert_source_trees", m("operation_id", "source-window-" + i,
                    "language", "und", "trees", List.of(tree("root", "A published root " + i))));
            assertEquals("complete", inserted.get("status"), Json.string(inserted));
            roots.add(insertedRoot(inserted, "root"));
            String leaf = objects(inserted.get("records")).stream()
                    .filter(row -> "source_leaf".equals(row.get("node_type")))
                    .map(row -> text(row, "id")).findFirst().orElseThrow();
            var bound = call("bind_source_concepts", sharedBinding("source-window-bind-" + i, leaf, term, "synonym"));
            assertEquals("complete", bound.get("status"), Json.string(bound));
            concept = objects(bound.get("records")).stream().filter(row -> "binding".equals(row.get("record_type")))
                    .map(row -> text(row, "concept_id")).findFirst().orElseThrow();
        }
        String control = TypedIds.hashFieldsFor(namespace, "n2-source-versions-v1");
        synchronized (graph) {
            graph.addVertex(T.id, control, T.label, namespace + "write_operation",
                    namespace + "node_id", control, namespace + "namespace", namespace,
                    namespace + "node_type", namespace + "write_operation",
                    namespace + "write_payload", "fixture publication revision");
            scripts.clear();
        }
        var matched = recallResults(m("search_tree", m("node_type", "source_root",
                "children", List.of(m("concept_id", concept, "follow_synonyms", false)))));
        assertEquals(roots, matched.stream().map(row -> text(row, "source_id"))
                .collect(java.util.stream.Collectors.toSet()));
        var successors = roots.stream()
                .map(root -> TypedIds.hashFieldsFor(namespace, "n2-source-successor-v1", root)).toList();
        String anchor = concept;
        String synonymFilter = ".not(has(" + Json.string(Namespaces.name(namespace, "n2_relation_kind"))
                + "," + Json.string(Namespaces.name(namespace, "concept_synonym")) + "))";
        synchronized (graph) {
            assertTrue(scripts.stream().anyMatch(q -> q.startsWith("g.E().has(\"sol_n2_edge_id\",within(")
                    && successors.stream().allMatch(q::contains)),
                    "The descendant scan must batch missing source successor edges");
            assertTrue(scripts.stream().anyMatch(q -> q.startsWith("g.V(" + Json.string(anchor) + ").inE(")
                    && q.contains(synonymFilter)),
                    "The native page should leave lateral synonyms out of exact descendant recall");
        }
    }

    @Test
    void defaultTreeParallelismDoesNotCapIndependentBranchesAtFour() {
        int branches = 5;
        var operations = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < branches; i++)
            operations.add(m("op", i == 0 ? "push" : "sibling",
                    "node_ref", "leaf-" + i, "content", "Branch source " + i));
        operations.add(m("op", "pop"));
        var inserted = call("insert_source_trees", m("operation_id", "parallel-tree-source",
                "language", "und", "trees", List.of(m("tree_ref", "root",
                        "content", "Five independent tree conditions", "operations", operations))));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        String root = insertedRoot(inserted, "root");
        var leaves = objects(inserted.get("records")).stream()
                .filter(row -> "source_leaf".equals(row.get("node_type")))
                .map(row -> text(row, "id")).toList();
        assertEquals(branches, leaves.size());

        var concepts = new ArrayList<String>();
        for (int i = 0; i < leaves.size(); i++) {
            String name = "branch " + i;
            var binding = sharedBinding("parallel-leaf-bind-" + i, leaves.get(i), name, "synonym");
            objects(binding.get("new_concepts")).getFirst().put("content", name);
            var bound = call("bind_source_concepts", binding);
            assertEquals("complete", bound.get("status"), Json.string(bound));
            concepts.add(objects(bound.get("records")).stream()
                    .filter(row -> "binding".equals(row.get("record_type")))
                    .map(row -> text(row, "concept_id")).findFirst().orElseThrow());
        }
        assertEquals(branches, new HashSet<>(concepts).size());

        var arrived = new CountDownLatch(branches);
        var seen = ConcurrentHashMap.<String>newKeySet();
        var overlap = new AtomicBoolean(true);
        beforeNative = query -> {
            for (String concept : concepts) {
                if (!query.startsWith("g.V(" + Json.string(concept) + ").outE(") || !seen.add(concept))
                    continue;
                arrived.countDown();
                try {
                    if (!arrived.await(3, TimeUnit.SECONDS)) overlap.set(false);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    overlap.set(false);
                }
            }
        };
        var matches = recallResults(m("search_tree", m("node_type", "source_root",
                "children", concepts.stream().map(id -> m("concept_id", id)).toList()),
                "antonym_search", false));
        assertEquals(List.of(root), matches.stream().map(row -> text(row, "source_id")).toList());
        assertEquals(Set.copyOf(concepts), seen);
        assertTrue(overlap.get(), "All ready branch reads should overlap by default");
    }

    private List<Map<String, Object>> recallResults(Map<String, Object> request) {
        var records = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 20; i++) {
            var page = call("get_source_results", request);
            assertNotEquals("error", page.get("status"), Json.string(page));
            records.addAll(objects(page.get("records")));
            if (page.get("next_cursor") == null) {
                assertEquals(Boolean.TRUE, page.get("results_complete"), Json.string(page));
                return records;
            }
            request = m("cursor", page.get("next_cursor"));
        }
        return fail("Scored recall did not finish");
    }

    @Test
    void reviewFeedUsesAnUnorderedInventoryOnceAndThenSeeksChanges() throws Exception {
        var inserted=call("insert_source_trees",m("language", "und", "operation_id","nf-source","trees",List.of(tree("tree","subject"))));
        assertEquals("complete",inserted.get("status"),inserted.toString());
        var assignments=new ArrayList<Map<String,Object>>();
        for(var row:objects(inserted.get("records")))
            if("mapping".equals(row.get("record_type")))
                assignments.add(m("ref",row.get("node_ref"),"source_id",row.get("id"),
                        "selections",List.of(m("new_ref","term","relation","synonym"))));
        var bound=call("bind_source_concepts",m("language", "und", "operation_id","nf-bind","assignments",assignments,
                "new_concepts",List.of(m("ref","term","content","subject"))));
        assertEquals("complete",bound.get("status"),bound.toString());
        var received=new HashSet<String>();
        Map<String,Object> request=m();
        long end=System.nanoTime()+60_000_000_000L;
        while(true) {
            var page=backend.semanticMaintenanceOperation(SemanticMaintenance.LIST,request,"owner","sol_n2_");
            assertEquals("complete",page.get("status"),page.toString());
            for(var root:objects(page.get("records"))) received.add(text(root,"source_id"));
            if(page.get("cursor")==null) break;
            assertTrue(System.nanoTime()<end,"Feed failed to catch up");
            Thread.sleep(20);
            request=m("cursor",page.get("cursor"));
        }
        assertEquals(Set.of(insertedRoot(inserted, "tree")),received);
        synchronized(graph) { scripts.clear(); }
        var repeat=backend.semanticMaintenanceOperation(SemanticMaintenance.LIST,m(),"owner","sol_n2_");
        assertNull(repeat.get("cursor"));
        assertEquals(1,objects(repeat.get("records")).size());
        synchronized(graph) { assertFalse(scripts.stream().anyMatch(q->q.contains("between(")||q.contains(".order()"))); }
    }

    @Test
    void bootstrapAndRawCreationUseDeterministicNativeAddresses() {
        String control = Namespaces.current().control();
        graph.traversal().V(control).drop().iterate();
        assertEquals(List.of(), backend.executeGremlin("g.addV('sol_n2_control').iterate()"));
        assertEquals(List.of(), backend.executeGremlin("g.addV('sol_n2_control').iterate()"));
        assertEquals(1L, graph.traversal().V(control).count().next());
        assertEquals(CONTRACT, graph.traversal().V(control).values("sol_n2_contract").next());

        String create = "g.addV('sol_n2_ordinary').property('sol_n2_identity_key','key:🩷')"
                + ".values('sol_n2_node_id')";
        String id = TypedIds.rawVertex("sol_n2_", "ordinary", "key:🩷");
        var result = backend.executeGremlin(create);
        assertEquals(List.of(id), result.stream()
                .map(us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph::decode).toList());
        assertThrows(RuntimeException.class, () -> backend.executeGremlin(create));
        assertEquals(1L, graph.traversal().V(id).count().next());
        assertEquals(1L, graph.traversal().V().has("sol_n2_node_id", id).count().next());
    }

    @Test
    void generatedRequestsImplementForestBindingsPathsAndRawWriteFences() {
        String dangerous = "a'); g.V().drop(); //";
        var result =
                call(
                        "insert_source_trees",
                        m(
                                "language", "und",
                                "operation_id",
                                "remote-forest",
                                "trees",
                                List.of(tree("a", dangerous), tree("b", "another atom"))));
        assertEquals("complete", result.get("status"), Json.string(result));
        var mappings =
                objects(result.get("records")).stream()
                        .filter(x -> "source_leaf".equals(x.get("node_type")))
                        .toList();
        assertEquals(2, mappings.size());
        var assignments = new ArrayList<Map<String, Object>>();
        for (var leaf : mappings)
            assignments.add(
                    m(
                            "ref",
                            leaf.get("tree_ref"),
                            "source_id",
                            leaf.get("id"),
                            "selections",
                            List.of(m("new_ref", "sense", "relation", "synonym"))));
        var input =
                m(
                        "language", "und",
                        "operation_id",
                        "remote-bind",
                        "new_concepts",
                        List.of(
                                m(
                                        "ref",
                                        "sense",
                                        "content",
                                        "same selected sense",
                                        "vocabulary",
                                        List.of(
                                                m(
                                                        "term",
                                                        "ALPHA",
                                                        "relation",
                                                        "synonym",
                                                        "language",
                                                        "en")))),
                        "assignments",
                        assignments);
        var binding = call("bind_source_concepts", input);
        assertEquals("complete", binding.get("status"), Json.string(binding));
        var pairs =
                objects(binding.get("records")).stream()
                        .filter(x -> "binding".equals(x.get("record_type")))
                        .toList();
        assertEquals(2, pairs.size());
        assertEquals(pairs.get(0).get("concept_id"), pairs.get(1).get("concept_id"));
        var bindingReplay = call("bind_source_concepts", input);
        assertEquals("complete", bindingReplay.get("status"));
        assertEquals(true, bindingReplay.get("replay_compacted"));
        assertEquals(List.of(), bindingReplay.get("records"));
        String concept = text(pairs.getFirst(), "concept_id");
        var paths =
                call(
                        "get_source_concept_paths",
                        m("concept_nodes", List.of(m("ref", "shared", "id", concept))));
        assertEquals("complete", paths.get("status"), Json.string(paths));
        assertEquals(
                2,
                objects(paths.get("records")).stream()
                        .filter(x -> "association".equals(x.get("record_type")))
                        .count());
        assertEquals(
                2,
                graph.traversal()
                        .V()
                        .has(
                                Namespaces.current().name("node_type"),
                                Namespaces.current().name("source_root"))
                        .count()
                        .next());
        assertEquals(
                dangerous,
                graph.traversal()
                        .V()
                        .has(Namespaces.current().name("node_id"), mappings.getFirst().get("id"))
                        .values(Namespaces.current().name("node_content"))
                        .next());
        var original = call("get_source_results",
                m("concept_nodes", List.of(m("ref", "shared", "id", concept))));
        assertEquals("complete", original.get("status"), Json.string(original));
        var roots = objects(original.get("records"));
        assertEquals(2, roots.size());
        assertEquals(Set.of("original " + dangerous, "original another atom"),
                new HashSet<>(roots.stream().map(r -> text(r, "text")).toList()));
        assertTrue(roots.stream().allMatch(r -> r.keySet().equals(
                Set.of("source_id", "text", "writer_principal",
                        "score", "source_locator", "original_author", "original_timestamp"))));
        var matched = recallResults(m("search_tree", m("concept_id", concept)));
        assertEquals(
                new HashSet<>(roots.stream().map(row -> row.get("source_id")).toList()),
                new HashSet<>(matched.stream().map(row -> row.get("source_id")).toList()));
        assertTrue(matched.stream()
                .allMatch(row -> List.of(concept).equals(row.get("matched_root_ids"))));
        var terms = call("lookup_search_terms", m("terms", List.of(m("ref", "alpha",
                "term", "ALPHA", "language", "en"))));
        assertTrue(objects(terms.get("records")).stream()
                .flatMap(x -> objects(x.get("candidates")).stream())
                .anyMatch(x -> concept.equals(obj(x.get("concept")).get("id"))));
        // The physical edge has a native endpoint handle but no eligible logical concept.
        String dangling = TypedIds.concept("concept_leaf", "missing logical endpoint");
        var orphanHandle = graph.addVertex(T.id, dangling);
        graph.traversal().V(concept).next().addEdge("sol_n2_synonym", orphanHandle,
                T.id, Bindings.pair(concept, dangling), "sol_n2_edge_id", Bindings.pair(concept, dangling),
                "sol_n2_namespace", "sol_n2_", "sol_n2_edge_type", "sol_n2_synonym");
        var more = tree("candidate", "display");
        obj(list(more.get("operations")).getFirst())
                .put(
                        "vocabulary",
                        List.of(m("term", "alpha", "relation", "antonym", "language", "EN")));
        var found =
                call(
                        "insert_source_trees",
                        m("language", "und", "operation_id", "remote-candidates", "trees", List.of(more)));
        assertEquals("complete", found.get("status"), Json.string(found));
        var group =
                objects(found.get("records")).stream()
                        .filter(
                                x ->
                                        "candidate_group".equals(x.get("record_type"))
                                                && !objects(x.get("candidates")).isEmpty())
                        .findFirst()
                        .orElseThrow();
        assertEquals(1, objects(group.get("candidates")).size());
        assertFalse(Json.string(group).contains(dangling));
        var candidate = objects(group.get("candidate_evidence")).getFirst();
        assertEquals("antonym", candidate.get("query_relation"));
        assertEquals("synonym", candidate.get("term_relation"));
        assertNull(candidate.get("parent"));
        String before =
                graph.traversal()
                        .V()
                        .has(Namespaces.current().name("node_id"), Namespaces.current().control())
                        .values(Namespaces.current().name("bulk_revision"))
                        .next()
                        .toString();
        String raw = uuid();
        var returned =
                backend.executeGremlin(
                        "g.addV('sol_n2_ordinary').property('sol_n2_identity_key','fixture-1').property('sol_n2_note','"
                                + raw
                                + "').values('sol_n2_note')");
        assertEquals(
                List.of(raw),
                returned.stream()
                        .map(us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph::decode)
                        .toList());
        assertNotEquals(
                before,
                graph.traversal()
                        .V()
                        .has(Namespaces.current().name("node_id"), Namespaces.current().control())
                        .values(Namespaces.current().name("bulk_revision"))
                        .next());
        var managed = scripts.stream().filter(script -> script.endsWith("g.inject(1)")).toList();
        assertFalse(managed.isEmpty());
        assertTrue(managed.stream().noneMatch(script -> script.contains("sol_n2_bulk_revision")));
        assertTrue(managed.stream().anyMatch(script -> script.contains(".fail('N2_NATIVE_GUARD').iterate();")));
    }

    @Test
    @Timeout(25)
    void nativeCompletionRemovesOwnershipFromAPartialDeterministicConcept() {
        String body = "canonical shared concept";
        String concept = TypedIds.concept("concept_leaf", "und", body);
        String prior = TypedIds.hashFields("staged-concept-producer");
        graph.addVertex(T.id, concept, T.label, "sol_n2_concept_leaf",
                "sol_n2_node_id", concept, "sol_n2_namespace", "sol_n2_",
                "sol_n2_node_type", "sol_n2_concept_leaf", "sol_n2_write_owner", prior);
        var inserted = call("insert_source_trees", m("operation_id", "ownerless-source",
                "language", "und", "trees", List.of(tree("ownerless", "ownerless test source"))));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        String source = insertedRoot(inserted, "ownerless");
        var bound = call("bind_source_concepts", m("operation_id", "complete-partial-concept",
                "language", "und", "new_concepts", List.of(m("ref", "concept", "content", body)),
                "assignments", List.of(m("ref", "attach", "source_id", source,
                        "selections", List.of(m("new_ref", "concept", "relation", "synonym"))))));
        assertEquals("complete", bound.get("status"), Json.string(bound));
        assertEquals(body, graph.traversal().V(concept).values("sol_n2_node_content").next());
        assertFalse(graph.traversal().V(concept).has("sol_n2_write_owner").hasNext());
        assertTrue(graph.traversal().V(source).has("sol_n2_write_owner").hasNext());
        assertTrue(graph.traversal().V(source).outE().has("sol_n2_write_owner")
                .inV().hasId(concept).hasNext());
    }

    @Test
    @Timeout(30)
    void anIndependentWriteAndReadFinishWhileNativeSourceConstructionIsPaused() throws Exception {
        var paused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        beforeNative = script -> {
            if (!script.endsWith("g.inject(1)") || !script.contains("original held source")) return;
            paused.countDown();
            try {
                if (!release.await(15, TimeUnit.SECONDS)) throw new AssertionError("Fixture write was never released");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = clients.submit(() -> call("insert_source_trees", m("operation_id", "held-native",
                    "language", "und", "trees", List.of(tree("held", "held source")))));
            try {
                assertTrue(paused.await(5, TimeUnit.SECONDS));
                var second = clients.submit(() -> call("insert_source_trees", m("operation_id", "disjoint",
                        "language", "und", "trees", List.of(tree("other", "disjoint source")))))
                        .get(8, TimeUnit.SECONDS);
                assertEquals("complete", second.get("status"), Json.string(second));
                var read = call(SourceMetadata.READ, m("source_id", insertedRoot(second, "other")));
                assertEquals("complete", read.get("status"), Json.string(read));
                assertFalse(first.isDone());
            } finally {
                release.countDown();
            }
            var finished = first.get(8, TimeUnit.SECONDS);
            assertEquals("complete", finished.get("status"), Json.string(finished));
        }
    }

    @Test
    @Timeout(30)
    void concurrentPublicationsOfIdenticalTextHaveIndependentRoots() throws Exception {
        var paused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var firstSubmission = new AtomicBoolean(true);
        beforeNative = script -> {
            if (!script.endsWith("g.inject(1)") || !script.contains("original equal source")
                    || !firstSubmission.compareAndSet(true, false)) return;
            paused.countDown();
            try {
                if (!release.await(15, TimeUnit.SECONDS)) throw new AssertionError("Fixture write was never released");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            String secondRoot;
            var first = clients.submit(() -> call("insert_source_trees", m("operation_id", "same-first",
                    "language", "und", "trees", List.of(tree("one", "equal source")))));
            try {
                assertTrue(paused.await(5, TimeUnit.SECONDS));
                var second = clients.submit(() -> call("insert_source_trees", m("operation_id", "same-second",
                        "language", "und", "trees", List.of(tree("two", "equal source")))))
                        .get(8, TimeUnit.SECONDS);
                assertEquals("complete", second.get("status"), Json.string(second));
                secondRoot = insertedRoot(second, "two");
            } finally {
                release.countDown();
            }
            var result = first.get(8, TimeUnit.SECONDS);
            assertEquals("complete", result.get("status"), Json.string(result));
            String firstRoot = insertedRoot(result, "one");
            assertNotEquals(firstRoot, secondRoot);
            var firstMetadata = call(SourceMetadata.READ, m("source_id", firstRoot));
            var secondMetadata = call(SourceMetadata.READ, m("source_id", secondRoot));
            assertEquals(1, objects(firstMetadata.get("occurrences")).size(), Json.string(firstMetadata));
            assertEquals(1, objects(secondMetadata.get("occurrences")).size(), Json.string(secondMetadata));
            assertNotEquals(obj(firstMetadata.get("source_identity")).get("insertion_timestamp"),
                    obj(secondMetadata.get("source_identity")).get("insertion_timestamp"));
            assertEquals(2L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
        }
    }

    @Test
    @Timeout(45)
    void aReplayDuringNativeSubmissionSharesTheSameOperation() throws Exception {
        var paused = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var delayed = new AtomicBoolean(true);
        beforeNative = script -> {
            if (!script.endsWith("g.inject(1)") || !script.contains("original delayed source")
                    || !delayed.compareAndSet(true, false)) return;
            paused.countDown();
            try {
                if (!release.await(35, TimeUnit.SECONDS)) throw new AssertionError("Fixture write was never released");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        };
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var request = m("operation_id", "late", "language", "und",
                    "trees", List.of(tree("late", "delayed source")));
            var first = clients.submit(() -> call("insert_source_trees", request));
            java.util.concurrent.Future<Map<String, Object>> replay;
            try {
                assertTrue(paused.await(5, TimeUnit.SECONDS));
                var retryStarted = new CountDownLatch(1);
                replay = clients.submit(() -> {
                    retryStarted.countDown();
                    return call("insert_source_trees", request);
                });
                assertTrue(retryStarted.await(5, TimeUnit.SECONDS));
                assertThrows(java.util.concurrent.TimeoutException.class,
                        () -> first.get(100, TimeUnit.MILLISECONDS));
            } finally {
                release.countDown();
            }
            var result = first.get(15, TimeUnit.SECONDS);
            var repeated = replay.get(15, TimeUnit.SECONDS);
            assertEquals("complete", result.get("status"), Json.string(result));
            assertEquals("complete", repeated.get("status"), Json.string(repeated));
            String admitted = insertedRoot(result, "late");
            assertEquals(admitted, insertedRoot(repeated, "late"));
            assertEquals(1L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
            var replacement = call("insert_source_trees", m("operation_id", "takeover",
                    "language", "und", "trees", List.of(tree("reused", "delayed source"))));
            assertEquals("complete", replacement.get("status"), Json.string(replacement));
            assertNotEquals(admitted, insertedRoot(replacement, "reused"));
            assertEquals(2L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
        }
    }

    @Test
    void ordinaryLookupSurvivesWritesDuringLookupAndBetweenPages() {
        backend.close();
        configureBackend(null, false, 1);
        advanceDuringLookup.set(true);
        var first = call("lookup_search_terms", m("terms", List.of(
                m("ref", "a", "term", "first entry", "language", "en"),
                m("ref", "b", "term", "second entry", "language", "en"))));
        assertFalse(advanceDuringLookup.get());
        assertEquals("partial", first.get("status"), Json.string(first));
        assertEquals("a", text(objects(first.get("records")).getFirst(), "ref"));
        assertNotNull(first.get("next_cursor"));

        var append = call("insert_source_trees", m("language", "und", "operation_id", "lookup-interleaved",
                "trees", List.of(tree("independent", "independent source"))));
        assertEquals("complete", append.get("status"), Json.string(append));

        var second = call("lookup_search_terms", m("cursor", first.get("next_cursor")));
        assertEquals(true, second.get("results_complete"), Json.string(second));
        assertEquals("b", text(objects(second.get("records")).getFirst(), "ref"));
        assertNull(second.get("next_cursor"));
    }

    @Test
    @Timeout(45)
    void nestedIngestionPublishesSourceBindingsAndMetadataThroughNeptune() throws Exception {
        String body = "  Nested Neptune fixture 🧪\r\nkeeps exact text.  ";
        var nested = m("batch_id", "nested-neptune", "language", "en", "roots", List.of(
                m("ref", "synthetic", "text", body, "is", "neptune verification",
                        "source_metadata", m("content_origin", m("locator", "g0:S123456")),
                        "parts", List.of(m("quote", "fixture 🧪", "is", "synthetic fixture",
                                "also", List.of("test case")), m("quote", "exact text")))));
        var accepted = call(INGEST, nested);
        assertEquals("accepted", accepted.get("status"));
        Map<String, Object> result;
        do {
            Thread.sleep(20);
            result = call(INGEST, m("batch_id", "nested-neptune", "status", true));
        } while ("in_progress".equals(result.get("status")));
        assertEquals("complete", result.get("status"), Json.string(result));
        var row = objects(result.get("results")).getFirst();
        var root = obj(row.get("result"));
        assertEquals("complete", root.get("status"), Json.string(root));
        assertEquals(3, ((Number) root.get("completed_assignments")).intValue());
        String rootId = text(row, "source_id");
        assertEquals(List.of(rootId), accepted.get("source_ids"));
        assertEquals(body, graph.traversal().V(rootId).values("sol_n2_node_content").next());
        var metadata = call(SourceMetadata.READ, m("source_id", rootId));
        var occurrence = objects(metadata.get("occurrences")).getFirst();
        assertEquals("g0:S123456", obj(occurrence.get("content_origin")).get("locator"));
        String key = TypedIds.hashFields("n2-g0-source-lookup-v1", "S123456", body);
        assertEquals(List.of(rootId), graph.traversal().V().hasLabel("sol_n2_source_root")
                .has("sol_n2_lookup_key", key).id().toList());
        assertEquals("server_publication", obj(occurrence.get("ingestion_timestamp")).get("basis"));
    }

    @Test
    void transientObservationDoesNotRollBackSourceInsert() {
        unavailableObservation.set(true);
        var inserted = call("insert_source_trees", m("language", "und",
                "operation_id", "temporary-read-outage", "trees", List.of(tree("a", "retry observation"))));
        assertFalse(unavailableObservation.get());
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        assertEquals(1L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
        String root = insertedRoot(inserted, "a");
        var metadata = call(SourceMetadata.READ, m("source_id", root));
        assertEquals("complete", metadata.get("status"), Json.string(metadata));
        var original = objects(metadata.get("occurrences")).getFirst();
        assertEquals("server_publication", obj(original.get("ingestion_timestamp")).get("basis"));
        var backfill = backend.semanticMaintenanceOperation(SourceMetadata.BACKFILL,
                m("operation_id", "publication-test-backfill", "source_id", root,
                        "expected_source_revision", metadata.get("source_revision"),
                        "occurrence_key", "legacy:fixture",
                        "source_metadata", m("content_origin", m("system", "fixture"))),
                "owner", "sol_n2_");
        assertEquals("complete", backfill.get("status"), Json.string(backfill));
        var updated = objects(call(SourceMetadata.READ, m("source_id", root)).get("occurrences"));
        assertEquals(2, updated.size());
        assertTrue(updated.contains(original));
    }

    @Test
    @Timeout(20)
    void publishesLocalSourceMetadataWithAnActivePeerRevision() {
        backend.close();
        configureBackend(() -> new EndpointGraph.View() {
            public String namespace() { return "puppis_"; }
            public String generation() { return "peer-generation"; }
            public String policyVersion() { return "peer-policy"; }
            public String revision() { return "peer-revision"; }
            public Map<String, Object> reviewChanges(long after, int limit) { return Map.of(); }
            public Map<String, Object> reviewTree(String root, boolean exact) { return null; }
            public Map<String, Object> node(String id, boolean includeRootText) { return null; }
            public List<Map<String, Object>> find(String key, String value) { return List.of(); }
            public List<Map<String, Object>> edges(String id, boolean out) { return List.of(); }
            public void verify() {}
        });
        var inserted = call("insert_source_trees", m("language", "und",
                "operation_id", "peer-metadata", "trees", List.of(tree("a", "with an active peer"))));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        String root = insertedRoot(inserted, "a");
        var metadata = call(SourceMetadata.READ, m("source_id", root));
        assertEquals("complete", metadata.get("status"), Json.string(metadata));
        var occurrences = objects(metadata.get("occurrences"));
        assertEquals(1, occurrences.size());
        assertEquals("server_publication", obj(occurrences.getFirst().get("ingestion_timestamp")).get("basis"));
    }

    @Test
    void retryReconcilesLostRemoteAcknowledgementWithinTheOriginalCall() {
        var request = m("language", "und", "operation_id", "lost-remote-ack", "on_failure", "retry",
                "trees", List.of(tree("a", "durable source")));
        loseAck.set(true);
        var result = call("insert_source_trees", request);
        assertEquals("complete", result.get("status"), Json.string(result));
        assertFalse(loseAck.get());
        int submitted = mutations.get();
        var replay = call("insert_source_trees", request);
        assertEquals("complete", replay.get("status"));
        assertEquals(true, replay.get("replay_compacted"));
        assertEquals(submitted, mutations.get());
        assertEquals(1L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
        assertEquals("OPERATION_CONFLICT", call("insert_source_trees",
                m("language", "und", "operation_id", "lost-remote-ack", "trees", List.of(tree("a", "changed")))).get("code"));
    }

    @Test
    void disconnectedPartialRemoteEffectsRetryByDefault() {
        loseAck.set(true);
        var request = m("language", "und", "operation_id", "remote-rollback", "trees", List.of(tree("a", "disconnected")));
        var result = call("insert_source_trees", request);
        assertEquals("complete", result.get("status"), Json.string(result));
        assertFalse(loseAck.get());
        int submitted = mutations.get();
        var replay = call("insert_source_trees", request);
        assertEquals("complete", replay.get("status"));
        assertEquals(true, replay.get("replay_compacted"));
        assertEquals(submitted, mutations.get());
        assertEquals(1L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
    }

    @Test
    void disconnectedSubmissionRetriesEvenWhenNoEffectReachedTheStore() {
        rejectBefore.set(true);
        var request = m("language", "und", "operation_id", "remote-absent", "trees", List.of(tree("a", "not submitted")));
        var result = call("insert_source_trees", request);
        assertEquals("complete", result.get("status"), Json.string(result));
        assertFalse(rejectBefore.get());
        var replay = call("insert_source_trees", m("operation_id", "remote-absent", "status", true));
        assertEquals("complete", replay.get("status"));
        assertEquals(true, replay.get("replay_compacted"));
        String admitted = insertedRoot(result, "a");
        assertEquals(admitted, objects(replay.get("records")).getFirst().get("source_id"));
        assertEquals(1L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
        var fresh = call("insert_source_trees",
                m("language", "und", "operation_id", "new-after-rollback", "trees", List.of(tree("a", "not submitted"))));
        assertEquals("complete", fresh.get("status"), Json.string(fresh));
        assertNotEquals(admitted, insertedRoot(fresh, "a"));
        assertEquals(2L, graph.traversal().V().has("sol_n2_node_type", "sol_n2_source_root").count().next());
    }

    Map<String, Object> sharedBinding(String op, String source, String term, String relation) {
        return m(
                "language", "und",
                "operation_id",
                op,
                "new_concepts",
                List.of(
                        m(
                                "ref",
                                "shared",
                                "content",
                                " alpha beta ",
                                "vocabulary",
                                List.of(m("term", term, "language", "en", "relation", relation)))),
                "assignments",
                List.of(
                        m(
                                "ref",
                                "source",
                                "source_id",
                                source,
                                "selections",
                                List.of(m("new_ref", "shared", "relation", "synonym")))));
    }

    @Test
    void typedVocabularyUnionUsesNativeAtomicUpdatesAndPreservesCreationProvenance() {
        var inserted =
                call(
                        "insert_source_trees",
                        m("language", "und", "operation_id", "union-source", "trees", List.of(tree("a", "atom"))));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        assertEquals(TypedIds.SOURCE, inserted.get("source_contract"));
        String source =
                objects(inserted.get("records")).stream()
                        .filter(x -> "source_leaf".equals(x.get("node_type")))
                        .map(x -> text(x, "id"))
                        .findFirst()
                        .orElseThrow();
        var first =
                call("bind_source_concepts", sharedBinding("union-a", source, "First", "synonym"));
        assertEquals("complete", first.get("status"), Json.string(first));
        assertEquals(TypedIds.CONCEPT, first.get("concept_contract"));
        var second =
                call("bind_source_concepts", sharedBinding("union-b", source, "Second", "antonym"));
        assertEquals("complete", second.get("status"), Json.string(second));
        String id = TypedIds.concept("concept_leaf", "alpha beta");
        var vertex = graph.traversal().V().has(Namespaces.current().name("node_id"), id).next();
        assertEquals("union-a", vertex.value(Namespaces.current().name("n2_operation_id")));
        var candidates = call("insert_source_trees", m("language", "und", "operation_id", "union-lookup", "trees",
                List.of(m("language", "und", "tree_ref", "test", "content", "lookup source",
                        "vocabulary", List.of(m("term", "Second", "language", "en", "relation", "synonym")),
                        "operations", List.of(m("op", "push", "node_ref", "leaf", "content", "atom"),
                                m("op", "pop"))))));
        assertEquals("complete", candidates.get("status"), Json.string(candidates));
        assertTrue(Json.string(candidates.get("records")).contains(id));
        assertEquals(
                1,
                graph.traversal()
                        .V()
                        .has(Namespaces.current().name("node_id"), source)
                        .outE(Namespaces.current().name("synonym"))
                        .count()
                        .next());
    }

    @Test
    void lostTypedBindingAcknowledgementReconcilesAfterLaterVocabularyUnion() {
        var inserted =
                call(
                        "insert_source_trees",
                        m("language", "und", "operation_id", "ack-source", "trees", List.of(tree("a", "atom"))));
        String source =
                objects(inserted.get("records")).stream()
                        .filter(x -> "source_leaf".equals(x.get("node_type")))
                        .map(x -> text(x, "id"))
                        .findFirst()
                        .orElseThrow();
        loseAck.set(true);
        var request = sharedBinding("ack-a", source, "First", "synonym");
        request.put("on_failure", "retry");
        assertEquals("complete", call("bind_source_concepts", request).get("status"));
        assertFalse(loseAck.get());
        var other =
                call("bind_source_concepts", sharedBinding("ack-b", source, "Second", "antonym"));
        assertEquals("complete", other.get("status"), Json.string(other));
        int before = mutations.get();
        var resumed = call("bind_source_concepts", m("operation_id", "ack-a", "resume", true));
        assertEquals("complete", resumed.get("status"), Json.string(resumed));
        assertEquals(before, mutations.get());
    }

    @Test
    void allLevelsAndSymmetricSynonymsUseOneIdempotentNativePair() {
        var tree =
                m(
                        "language", "und",
                        "tree_ref",
                        "nested",
                        "content",
                        "Neptune whole source",
                        "vocabulary",
                        List.of(
                                m(
                                        "term",
                                        "neptune alternate",
                                        "language",
                                        "en",
                                        "relation",
                                        "synonym")),
                        "operations",
                        List.of(
                                m(
                                        "op",
                                        "push",
                                        "node_ref",
                                        "branch",
                                        "content",
                                        "Neptune phrase",
                                        "vocabulary",
                                        List.of(
                                                m(
                                                        "term",
                                                        "neptune alternate",
                                                        "language",
                                                        "en",
                                                        "relation",
                                                        "synonym"))),
                                m("op", "push", "node_ref", "one", "content", "first atom"),
                                m("op", "sibling", "node_ref", "two", "content", "second atom"),
                                m("op", "pop"),
                                m("op", "pop")));
        var inserted =
                call(
                        "insert_source_trees",
                        m("language", "und", "operation_id", "all-level-source", "trees", List.of(tree)));
        assertEquals("complete", inserted.get("status"), Json.string(inserted));
        var ids = new HashMap<String, String>();
        for (var row : objects(inserted.get("records")))
            if ("mapping".equals(row.get("record_type")))
                ids.put(text(row, "node_ref"), text(row, "id"));
        assertEquals(4, ids.size());
        var defs =
                List.of(
                        m(
                                "ref",
                                "root",
                                "node_type",
                                "concept_branch",
                                "content",
                                "neptune root",
                                "language",
                                "en"),
                        m(
                                "ref",
                                "branch",
                                "node_type",
                                "concept_branch",
                                "content",
                                "neptune clause",
                                "language",
                                "en"),
                        m("ref", "word", "content", "neptune word", "language", "en"),
                        m(
                                "ref",
                                "alternate",
                                "node_type",
                                "concept_branch",
                                "content",
                                "neptune alternate",
                                "language",
                                "en"));
        var assignments = new ArrayList<Map<String, Object>>();
        for (String source : List.of("root", "branch", "one", "two")) {
            String target =
                    source.equals("one") ? "word" : source.equals("two") ? "alternate" : source;
            assignments.add(
                    m(
                            "ref",
                            source,
                            "source_id",
                            ids.get(source),
                            "selections",
                            List.of(m("new_ref", target, "relation", "synonym")),
                            "synonyms",
                            List.of(m("new_ref", source.equals("two") ? "root" : "alternate"))));
        }
        var bound =
                call(
                        "bind_source_concepts",
                        m(
                                "language", "und",
                                "operation_id",
                                "all-level-bind",
                                "new_concepts",
                                defs,
                                "assignments",
                                assignments));
        assertEquals("complete", bound.get("status"), Json.string(bound));
        String root = TypedIds.concept("concept_branch", "en", "neptune root"),
                branch = TypedIds.concept("concept_branch", "en", "neptune clause"),
                alt = TypedIds.concept("concept_branch", "en", "neptune alternate");
        String pair = Bindings.pair(root, alt);
        assertEquals(
                3,
                graph.traversal()
                        .E()
                        .has(
                                Namespaces.current().name("n2_relation_kind"),
                                Namespaces.current().name("concept_synonym"))
                        .count()
                        .next());
        assertEquals(
                1,
                graph.traversal()
                        .E()
                        .has(Namespaces.current().name("edge_id"), pair)
                        .count()
                        .next());
        assertFalse(
                graph.traversal()
                        .E()
                        .has(Namespaces.current().name("edge_id"), Bindings.pair(root, branch))
                        .hasNext());
        var repeat =
                m(
                        "language", "en",
                        "operation_id",
                        "reverse-again",
                        "assignments",
                        List.of(
                                m(
                                        "ref",
                                        "reverse",
                                        "source_id",
                                        ids.get("two"),
                                        "selections",
                                        List.of(m("concept_id", alt, "relation", "synonym")),
                                        "synonyms",
                                        List.of(m("concept_id", root)))));
        var repeated = call("bind_source_concepts", repeat);
        assertEquals("complete", repeated.get("status"), Json.string(repeated));
        var query =
                call(
                        "get_source_concept_paths",
                        m(
                                "concept_nodes",
                                List.of(m("ref", "alt", "id", alt), m("ref", "alias", "id", alt)),
                                "source_nodes",
                                List.of(m("ref", "root", "id", ids.get("root")))));
        assertEquals("complete", query.get("status"), Json.string(query));
        var nodes =
                objects(query.get("records")).stream()
                        .filter(x -> "node".equals(x.get("record_type")))
                        .toList();
        assertEquals(8, nodes.size());
        assertEquals(8, nodes.stream().map(x -> x.get("id")).distinct().count());
        for (var row : objects(query.get("records")))
            if (row.containsKey("nodes")) {
                var path = objects(row.get("nodes")).stream().map(x -> x.get("id")).toList();
                assertEquals(path.size(), new HashSet<>(path).size());
            }        assertTrue(objects(query.get("records")).stream().anyMatch(row ->
                pair.equals(row.get("witness"))
                        && row.get("assertions") instanceof List<?> assertions && assertions.size() == 3));

    }
}
