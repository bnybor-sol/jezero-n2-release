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

package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;

import static us.solkirkman.jezero.bulk.Bulk.*;

import org.apache.tinkerpop.gremlin.structure.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.jg.api.BerkeleyDBBackend;
import us.solkirkman.jezero.jg.bulk.JanusBulkGraph;
import us.solkirkman.jezero.jg.management.JanusManagement;
import us.solkirkman.jezero.json.Json;

import java.nio.file.*;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.*;
import java.util.concurrent.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class AllLevelsNativeTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    @TempDir static Path directory;
    Properties config;
    BerkeleyDBBackend storage;
    JanusManagement management;
    JanusBulkGraph graph;
    BulkService service;

    @BeforeAll
    void open() {
        config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty(Configuration.DIRECTORY, directory.toString());
        config.setProperty("janusgraph.storage.directory", "db");
        config.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        config.setProperty("bulk.bootstrap-schema", "true");
        config.setProperty(
                "management.state-directory", directory.resolve("management").toString());
        config.setProperty("bulk.hydration-bytes", "8388608");
        config.setProperty("mcp.max-request-bytes", "1048576");
        storage = new BerkeleyDBBackend();
        assertTrue(storage.configure(config));
        management = new JanusManagement(storage.graph(), config);
        graph = new JanusBulkGraph(storage.graph(), management, config);
        service = new BulkService(graph, config, directory.resolve("bulk"));
    }

    @AfterAll
    void close() {
        if (service != null) service.close();
        if (management != null) management.close();
        if (storage != null) storage.close();
    }

    @AfterEach
    void clearFixtureRead() {
        storage.graph().tx().rollback();
    }

    Map<String, Object> complete(BulkService s, String tool, Map<String, Object> request) {
        var v = s.handleData(tool, request, "owner");
        for (int i = 0;
                i < 1000 && Set.of("partial", "outcome_unknown").contains(v.get("status"));
                i++)
            v =
                    s.handleData(
                            tool,
                            m("operation_id", request.get("operation_id"), "resume", true),
                            "owner");
        assertEquals("complete", v.get("status"), Json.string(v));
        return v;
    }

    List<Map<String, Object>> pages(BulkService s, String tool, Map<String, Object> first) {
        var rows = new ArrayList<>(objects(first.get("records")));
        var v = first;
        for (int i = 0; i < 10000 && v.get("next_cursor") != null; i++) {
            v = s.handleData(tool, m("cursor", v.get("next_cursor")), "owner");
            assertNotEquals("error", v.get("status"), Json.string(v));
            rows.addAll(objects(v.get("records")));
        }
        assertNull(v.get("next_cursor"));
        assertTrue(Boolean.TRUE.equals(v.get("results_complete")), Json.string(v));
        return rows;
    }

    Map<String, Object> definition(String ref, String type, String body) {
        return m(
                "ref",
                ref,
                "node_type",
                type,
                "content",
                body,
                "language",
                "en",
                "vocabulary",
                List.of());
    }

    @Test
    @Order(4)
    void semanticReviewSurvivesRestartAndMakesBroadConceptRecallExact() {
        var journal = directory.resolve("semantic-test-journal");
        String body = "The previous conversation history was missing.";
        String root;
        String broad;
        Map<String, Object> intent;
        Map<String, Object> receipt;
        try (var runtime = BulkService.managed(graph, config, journal)) {
            var inserted = complete(runtime, "insert_source_trees", m("language", "und", "operation_id", "review-source", "trees",
                    List.of(m("language", "und", "tree_ref", "review", "content", body, "operations", List.of(
                            m("op", "push", "node_ref", "atom", "content", "conversation history was missing"),
                            m("op", "pop"))))));
            var mappings = pages(runtime, "insert_source_trees", inserted);
            root = text(mappings.stream().filter(row -> "source_root".equals(row.get("node_type")))
                    .findFirst().orElseThrow(), "id");
            String leaf = text(mappings.stream().filter(row -> "source_leaf".equals(row.get("node_type")))
                    .findFirst().orElseThrow(), "id");
            var pending = runtime.handleData(SemanticMaintenance.LIST, m(), "owner");
            assertTrue(objects(pending.get("records")).stream().noneMatch(row -> root.equals(row.get("source_id"))));
            var bound = complete(runtime, "bind_source_concepts", m("language", "und", "operation_id", "review-binding",
                    "new_concepts", List.of(definition("history", "concept_leaf", "previous conversation history")),
                    "assignments", List.of(choice("root", root, "history", List.of()),
                            choice("leaf", leaf, "history", List.of()))));
            String revision = revisionFor(runtime, root);
            var inspected = complete(runtime, SemanticMaintenance.INSPECT,
                    m("source_id", root, "expected_review_revision", revision));
            assertTrue(objects(inspected.get("records")).stream().anyMatch(row -> body.equals(row.get("text"))));
            String history = TypedIds.concept("concept_leaf", "en", "previous conversation history");
            intent = m("operation_id", "review-this-source", "source_id", root,
                    "expected_review_revision", revision, "outcome", "asserted",
                    "concepts", List.of(m("ref", "prior", "body", "previous conversation", "language", "en"),
                            m("ref", "general", "body", "conversation", "language", "en")),
                    "assertions", List.of(m("kind", "composition", "whole", history, "component", "prior",
                                    "role", "subject", "evidence", List.of(root)),
                            m("kind", "category", "narrower", "prior", "broader", "general", "evidence", List.of(root))));
            receipt = complete(runtime, SemanticMaintenance.REVIEW, intent);
            assertEquals(2, list(receipt.get("witness_ids")).size());
            broad = text(obj(receipt.get("concept_aliases")), "general");
            assertEquals("complete", bound.get("status"));
        }
        try (var restarted = BulkService.managed(graph, config, journal)) {
            var replay = complete(restarted, SemanticMaintenance.REVIEW, intent);
            assertEquals(true, replay.get("replay_compacted"));
            var changed = new LinkedHashMap<>(intent);
            changed.put("expected_review_revision", "changed-intent");
            assertEquals("OPERATION_CONFLICT", restarted.handleData(SemanticMaintenance.REVIEW, changed, "owner").get("code"));
            var hit = complete(restarted, LOOKUP_TERMS, m("terms", List.of(m("ref", "general", "term", "conversation", "language", "en"))));
            assertTrue(Json.string(hit).contains(broad));
            var selection = m("search_tree", m("branches", List.of(m("via", "composition", "role", "subject", "tree",
                    m("branches", List.of(m("via", "category", "tree", m("concept_id", broad))))))));
            var matches = pages(restarted, SOURCE_RESULTS, complete(restarted, SOURCE_RESULTS, selection));
            long recallDeadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
            while (matches.isEmpty() && System.nanoTime() < recallDeadline) {
                java.util.concurrent.locks.LockSupport.parkNanos(
                        java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(50));
                matches = pages(restarted, SOURCE_RESULTS, complete(restarted, SOURCE_RESULTS, selection));
            }
            var expected = m("source_id", root, "text", body,
                            "stream", "normal", "streams", List.of("normal"),
                            "matched_root_ids",
                            List.of(TypedIds.concept("concept_leaf", "en", "previous conversation history")),
                            "writer_principal",
                    TypedIds.securityPrincipal("sol_n2_", "owner"));
            assertEquals(List.of(expected), matches);
            try (var probe =
                    new BulkJournal(
                            directory.resolve("cold-projection-check"), graph.target())) {
                var fixture =
                        new ManagedGraph(graph, Namespaces.current(), probe, new Object(), null);
                var cold = fixture.coldFacts(ignored -> {});
                assertNotNull(cold);
                assertTrue(cold.roots().containsKey(root));
                var walk = new RecallCatalog.Walk(root);
                fixture.readBooleanTopology(
                        r -> {
                            walk.advance(r, Long.MAX_VALUE);
                            return null;
                        });
                assertEquals(walk.bindings, cold.roots().get(root));
            }
            var paths = complete(restarted, "get_source_concept_paths", m("concept_nodes", List.of(m("ref", "broad", "id", broad))));
            String serializedPaths = Json.string(pages(restarted, "get_source_concept_paths", paths));
            for (Object id : list(receipt.get("witness_ids"))) assertTrue(serializedPaths.contains((String) id));

            String second = prepareMaintenanceSource(restarted, "second", "A second conversation followed the previous conversation.");
            String secondRevision = revisionFor(restarted, second);
            var ordering = complete(restarted, SemanticMaintenance.REVIEW, m("operation_id", "record-order",
                    "source_id", second, "expected_review_revision", secondRevision, "outcome", "asserted",
                    "assertions", List.of(m("kind", "ordering", "earlier", root, "later", second,
                            "evidence", List.of(root, second)))));
            assertEquals(1, list(ordering.get("witness_ids")).size());
            String third = prepareMaintenanceSource(restarted, "third", "The referent is unresolved.");
            complete(restarted, SemanticMaintenance.REVIEW, m("operation_id", "empty-review", "source_id", third,
                    "expected_review_revision", revisionFor(restarted, third), "outcome", "reviewed_no_assertions",
                    "assertions", List.of()));
            var finalFeed = complete(restarted, SemanticMaintenance.LIST, m());
            assertTrue(objects(finalFeed.get("records")).stream().noneMatch(row ->
                    Set.of(root, second, third).contains(row.get("source_id"))));
            var result = complete(restarted, SOURCE_RESULTS, selection);
            assertEquals(List.of(expected), pages(restarted, SOURCE_RESULTS, result));
        }
    }

    private String prepareMaintenanceSource(BulkService runtime, String ref, String body) {
        var source = complete(runtime, "insert_source_trees", m("language", "und", "operation_id", "insert-" + ref,
                "trees", List.of(m("language", "und", "tree_ref", ref, "content", body, "operations", List.of(
                        m("op", "push", "node_ref", "atom", "content", body), m("op", "pop"))))));
        var mappings = pages(runtime, "insert_source_trees", source);
        String root = text(mappings.stream().filter(row -> "source_root".equals(row.get("node_type")))
                .findFirst().orElseThrow(), "id");
        String leaf = text(mappings.stream().filter(row -> "source_leaf".equals(row.get("node_type")))
                .findFirst().orElseThrow(), "id");
        complete(runtime, "bind_source_concepts", m("language", "und", "operation_id", "bind-" + ref,
                "new_concepts", List.of(definition("context", "concept_leaf", body)),
                "assignments", List.of(choice("root", root, "context", List.of()), choice("leaf", leaf, "context", List.of()))));
        return root;
    }

    private String revisionFor(BulkService runtime, String root) {
        var page = complete(runtime, SemanticMaintenance.LIST, m());
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (true) {
            assertTrue(System.nanoTime()<deadline,"Source did not reach the review index");
            var row = objects(page.get("records")).stream().filter(value -> root.equals(value.get("source_id"))).findFirst();
            if (row.isPresent()) return text(row.get(), "review_revision");
            assertNotNull(page.get("cursor"), "Pending source missing from the feed");
            java.util.concurrent.locks.LockSupport.parkNanos(1_000_000L);
            page = complete(runtime, SemanticMaintenance.LIST, m("cursor", page.get("cursor")));
        }
    }

    Map<String, Object> choice(
            String ref, String source, String alias, List<Map<String, Object>> synonyms) {
        return m(
                "ref",
                ref,
                "source_id",
                source,
                "selections",
                List.of(m("new_ref", alias, "relation", "synonym")),
                "synonyms",
                synonyms);
    }

    Map<String, Object> syn(String alias) {
        return m("new_ref", alias);
    }

    List<Map<String, Object>> smallForest(String op) {
        return smallForest(op, op);
    }

    List<Map<String, Object>> smallForest(String op, String document) {
        var tree =
                m(
                        "language", "und",
                        "tree_ref",
                        document,
                        "content",
                        "Native source " + document,
                        "vocabulary",
                        List.of(
                                m(
                                        "term",
                                        "native root alias",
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
                                        "clause",
                                        "content",
                                        "native clause",
                                        "vocabulary",
                                        List.of(
                                                m(
                                                        "term",
                                                        "native clause alias",
                                                        "language",
                                                        "en",
                                                        "relation",
                                                        "synonym"))),
                                m("op", "push", "node_ref", "word", "content", "native word"),
                                m("op", "pop"),
                                m("op", "pop")));
        var inserted =
                complete(
                        service,
                        "insert_source_trees",
                        m("language", "und", "operation_id", op, "trees", List.of(tree)));
        return pages(service, "insert_source_trees", inserted);
    }

    String mapped(List<Map<String, Object>> rows, String ref) {
        return rows.stream()
                .filter(
                        r ->
                                "mapping".equals(r.get("record_type"))
                                        && ref.equals(r.get("node_ref")))
                .map(r -> text(r, "id"))
                .findFirst()
                .orElseThrow();
    }

    @Test
    @Order(1)
    void nativeAllLevelsSynonymsAndSinglePrimary() {
        var rows = smallForest("native-all");
        var ids = new HashMap<String, String>();
        for (String ref : List.of("root", "clause", "word")) ids.put(ref, mapped(rows, ref));
        var defs =
                List.of(
                        definition("root", "concept_branch", "native root expression"),
                        definition("root-alt", "concept_branch", "native root alias"),
                        definition("clause", "concept_branch", "native clause expression"),
                        definition("clause-alt", "concept_branch", "native clause alias"),
                        definition("word", "concept_leaf", "native word"),
                        definition("word-alt", "concept_leaf", "native alternate"));
        var request =
                m(
                        "language", "und",
                        "operation_id",
                        "native-all-bind",
                        "new_concepts",
                        defs,
                        "assignments",
                        List.of(
                                choice("r", ids.get("root"), "root", List.of(syn("root-alt"))),
                                choice(
                                        "b",
                                        ids.get("clause"),
                                        "clause",
                                        List.of(syn("clause-alt"))),
                                choice("w", ids.get("word"), "word", List.of(syn("word-alt")))));
        var bound = complete(service, "bind_source_concepts", request);
        assertEquals(
                3,
                objects(bound.get("records")).stream()
                        .filter(x -> "binding".equals(x.get("record_type")))
                        .count());
        for (String id : ids.values())
            assertNotNull(graph.read(r -> Bindings.primary(r, id).get("concept_id")));
        String alternate = TypedIds.concept("concept_branch", "en", "native clause alias");
        var result =
                service.handleData(
                        "get_source_concept_paths",
                        m("concept_nodes", List.of(m("ref", "alternate", "id", alternate))),
                        "owner");
        var recalled = pages(service, "get_source_concept_paths", result);
        assertTrue(
                recalled.stream()
                        .filter(x -> "source_path".equals(x.get("record_type")))
                        .anyMatch(
                                x ->
                                        ids.get("clause").equals(x.get("source_node_id"))
                                                && "root".equals(x.get("completion"))
                                                && ids.get("root")
                                                        .equals(
                                                                objects(x.get("nodes"))
                                                                        .getLast()
                                                                        .get("id"))));
        var conflict =
                m(
                        "language", "en",
                        "operation_id",
                        "native-conflicting-primary",
                        "assignments",
                        List.of(
                                m(
                                        "ref",
                                        "bad",
                                        "source_id",
                                        ids.get("word"),
                                        "selections",
                                        List.of(
                                                m(
                                                        "concept_id",
                                                        alternate,
                                                        "relation",
                                                        "synonym")))));
        assertEquals(
                "PRIMARY_BINDING_CONFLICT",
                service.handleData("bind_source_concepts", conflict, "owner").get("code"));
        var again = smallForest("native-all-candidates", "native-all");
        var groups =
                again.stream().filter(x -> "candidate_group".equals(x.get("record_type"))).toList();
        assertEquals(3, groups.size());
        assertFalse(
                objects(
                                groups.stream()
                                        .filter(x -> "root".equals(x.get("node_ref")))
                                        .findFirst()
                                        .orElseThrow()
                                        .get("candidates"))
                        .isEmpty());
    }

    @Test
    @Order(2)
    void nativeForwardReverseAssertionsAndPrimaryReservationsSurviveWorkers() throws Exception {
        List<Map<String, Object>> first = smallForest("race-one"), second = smallForest("race-two");
        String s1 = mapped(first, "word"), s2 = mapped(second, "word");
        var defs =
                List.of(
                        definition("a", "concept_leaf", "native race alpha"),
                        definition("b", "concept_leaf", "native race beta"));
        var one =
                m(
                        "language", "und",
                        "operation_id",
                        "native-race-a",
                        "new_concepts",
                        defs,
                        "assignments",
                        List.of(choice("a", s1, "a", List.of(syn("b")))));
        var two =
                m(
                        "language", "und",
                        "operation_id",
                        "native-race-b",
                        "new_concepts",
                        defs,
                        "assignments",
                        List.of(choice("b", s2, "b", List.of(syn("a")))));
        var otherConfig = new Properties();
        otherConfig.setProperty("namespace.primary-prefix", "sol_n2_");
        otherConfig.putAll(config);
        otherConfig.setProperty("bulk.bootstrap-schema", "false");
        var otherGraph =
                new JanusBulkGraph(storage.graph(), management, otherConfig);
        try (var a = new BulkService(graph, config, directory.resolve("worker-a"));
                var b = new BulkService(otherGraph, otherConfig, directory.resolve("worker-b"));
                var pool = Executors.newFixedThreadPool(2)) {
            var start = new CountDownLatch(1);
            var fa =
                    pool.submit(
                            () -> {
                                start.await();
                                try {
                                    a.handleData("bind_source_concepts", one, "owner");
                                } catch (RuntimeException unknown) {
                                }
                                return true;
                            });
            var fb =
                    pool.submit(
                            () -> {
                                start.await();
                                try {
                                    b.handleData("bind_source_concepts", two, "owner");
                                } catch (RuntimeException unknown) {
                                }
                                return true;
                            });
            start.countDown();
            fa.get();
            fb.get();
            complete(a, "bind_source_concepts", m("operation_id", "native-race-a", "resume", true));
            complete(b, "bind_source_concepts", m("operation_id", "native-race-b", "resume", true));
        }
        String a = TypedIds.concept("concept_leaf", "en", "native race alpha"),
                b = TypedIds.concept("concept_leaf", "en", "native race beta"),
                pair = Bindings.pair(a, b);
        var edge = graph.read(r -> r.edge(pair));
        assertNotNull(edge);
        assertEquals(2, Bindings.assertions(edge).size());
        assertEquals(
                1,
                graph.read(r -> r.edges(a, true)).stream()
                                .filter(e -> pair.equals(e.get("id")))
                                .count()
                        + graph.read(r -> r.edges(a, false)).stream()
                                .filter(e -> pair.equals(e.get("id")))
                                .count());
        // Racing different primaries for the same previously unbound source must select one only.
        String source = mapped(first, "clause");
        var ra =
                m(
                        "language", "und",
                        "operation_id",
                        "one-primary-a",
                        "new_concepts",
                        List.of(definition("c", "concept_leaf", "primary option a")),
                        "assignments",
                        List.of(choice("a", source, "c", List.of())));
        var rb =
                m(
                        "language", "und",
                        "operation_id",
                        "one-primary-b",
                        "new_concepts",
                        List.of(definition("c", "concept_leaf", "primary option b")),
                        "assignments",
                        List.of(choice("b", source, "c", List.of())));
        var boundary = graph.read(BulkGraph.Reader::revision);
        var ua =
                graph.read(
                        r ->
                                objects(
                                                TypedBindingPlan.prepare(
                                                                r,
                                                                m(
                                                                        "language", "und",
                                                                        "concept_contract",
                                                                        TypedIds.CONCEPT,
                                                                        "operation_id",
                                                                        ra.get("operation_id"),
                                                                        "new_concepts",
                                                                        ra.get("new_concepts"),
                                                                        "assignments",
                                                                        ra.get("assignments")),
                                                                text(ra, "operation_id"),
                                                                Long.MAX_VALUE)
                                                        .get("units"))
                                        .getFirst());
        var ub =
                graph.read(
                        r ->
                                objects(
                                                TypedBindingPlan.prepare(
                                                                r,
                                                                m(
                                                                        "language", "und",
                                                                        "concept_contract",
                                                                        TypedIds.CONCEPT,
                                                                        "operation_id",
                                                                        rb.get("operation_id"),
                                                                        "new_concepts",
                                                                        rb.get("new_concepts"),
                                                                        "assignments",
                                                                        rb.get("assignments")),
                                                                text(rb, "operation_id"),
                                                                Long.MAX_VALUE)
                                                        .get("units"))
                                        .getFirst());
        try (var pool = Executors.newFixedThreadPool(2)) {
            var latch = new CountDownLatch(1);
            var fa =
                    pool.submit(
                            () -> {
                                latch.await();
                                try {
                                    graph.commit(ua, boundary);
                                } catch (RuntimeException unknown) {
                                }
                                return true;
                            });
            var fb =
                    pool.submit(
                            () -> {
                                latch.await();
                                try {
                                    otherGraph.commit(ub, boundary);
                                } catch (RuntimeException unknown) {
                                }
                                return true;
                            });
            latch.countDown();
            fa.get();
            fb.get();
        }
        assertNotNull(graph.read(r -> Bindings.primary(r, source).get("concept_id")));
        assertEquals(
                1,
                graph.read(r -> r.edges(source, true)).stream()
                        .filter(e -> LEXICAL.contains(e.get("label")))
                        .count());
    }

    @Test
    @Order(3)
    void preparedHundredSourceCorpusFitsAcceptedBudgetsAndAllLevels() {
        var trees = new ArrayList<Map<String, Object>>();
        var definitions = new LinkedHashMap<String, Map<String, Object>>();
        var semanticRefs = new LinkedHashMap<String, String>();
        int branchCount = 0, leafCount = 0;
        for (int i = 0; i < 100; i++) {
            String treeRef = "scale-" + i,
                    rootBody =
                            "  Scale root "
                                    + i
                                    + " "
                                    + "explicit source context ".repeat(24)
                                    + "\n ";
            var ops = new ArrayList<Map<String, Object>>();
            definitions.put("root-" + i, definition("root-" + i, "concept_branch", rootBody));
            semanticRefs.put(treeRef + "/root", "root-" + i);
            int branches = 6 + (i < 22 ? 1 : 0);
            for (int j = 0; j < branches; j++) {
                String branchRef = "branch-" + j,
                        body = "Scale clause " + i + " " + j + " " + "explicit context ".repeat(4),
                        alias = "clause-" + i + "-" + j;
                definitions.put(alias, definition(alias, "concept_branch", body));
                semanticRefs.put(treeRef + "/" + branchRef, alias);
                ops.add(
                        m(
                                "op",
                                "push",
                                "node_ref",
                                branchRef,
                                "content",
                                body,
                                "vocabulary",
                                List.of(m("term", body, "language", "en", "relation", "synonym"))));
                int children = 2 + (branchCount < 31 ? 1 : 0);
                branchCount++;
                for (int k = 0; k < children; k++) {
                    String ref = "word-" + j + "-" + k,
                            word = "scale word " + (leafCount % 50),
                            wAlias = "word-concept-" + (leafCount % 50),
                            alt = "word-alternate-" + (leafCount % 50);
                    definitions.putIfAbsent(wAlias, definition(wAlias, "concept_leaf", word));
                    definitions.putIfAbsent(
                            alt,
                            definition(alt, "concept_leaf", "scale alternate " + (leafCount % 50)));
                    semanticRefs.put(treeRef + "/" + ref, wAlias);
                    ops.add(
                            m(
                                    "op",
                                    k == 0 ? "push" : "sibling",
                                    "node_ref",
                                    ref,
                                    "content",
                                    word,
                                    "vocabulary",
                                    List.of(
                                            m(
                                                    "term",
                                                    word,
                                                    "language",
                                                    "en",
                                                    "relation",
                                                    "synonym"))));
                    leafCount++;
                }
                ops.add(m("op", "pop"));
                ops.add(m("op", "pop"));
            }
            trees.add(
                    m(
                            "language", "und",
                            "tree_ref",
                            treeRef,
                            "content",
                            rootBody,
                            "vocabulary",
                            List.of(m("term", rootBody, "language", "en", "relation", "synonym")),
                            "operations",
                            ops));
        }
        assertEquals(622, branchCount);
        assertEquals(1275, leafCount);
        var insertion =
                m(
                        "language", "und",
                        "operation_id",
                        "hundred-source-corpus",
                        "source_contract",
                        SourceIds.SCHEME,
                        "trees",
                        trees);
        assertTrue(Json.bytes(insertion) < 1048576);
        var admissionClock = Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);
        var frozenInsertion = new LinkedHashMap<>(insertion);
        SourceIdentity.freezeTrees(frozenInsertion, "owner", admissionClock.instant());
        var plan = SourcePlan.prepare(frozenInsertion, Long.MAX_VALUE);
        assertEquals(100, objects(plan.get("roots")).size());
        assertEquals(1997, objects(plan.get("mappings")).size());
        // Preload the prepared corpus using its real normalized source plan. The API under scale
        // test is all-level binding/indexing/recall, not thousands of repeated source-fsync writes.
        for (var root : objects(plan.get("roots"))) {
            var tx = storage.graph().newTransaction();
            try {
                var vertices = new HashMap<String, Vertex>();
                for (var n : objects(root.get("nodes"))) {
                    var v = tx.addVertex(T.label, Namespaces.current().name(type(n)));
                    for (var field : n.entrySet())
                        v.property(
                                Namespaces.current().name(field.getKey()),
                                Namespaces.current().storedValue(field.getKey(), field.getValue()));
                    v.property(
                            Namespaces.current().name("namespace"), Namespaces.current().primary);
                    v.property(Namespaces.current().name("n2_source_root"), root.get("root_id"));
                    v.property(
                            Namespaces.current().name("n2_creation_owner"),
                            Namespaces.current().hash("scale-fixture"));
                    v.property(Namespaces.current().name("n2_operation_id"), "scale-fixture");
                    v.property(Namespaces.current().name("n2_namespace"), SourceIds.SCHEME);
                    vertices.put(nodeId(n), v);
                }
                for (var e : objects(root.get("edges"))) {
                    var edge =
                            vertices.get(text(e, "out"))
                                    .addEdge(
                                            Namespaces.current().name(text(e, "label")),
                                            vertices.get(text(e, "in")));
                    edge.property(Namespaces.current().name("edge_id"), text(e, "id"));
                    edge.property(
                            Namespaces.current().name("namespace"), Namespaces.current().primary);
                    obj(e.get("properties"))
                            .forEach(
                                    (k, v) ->
                                            edge.property(
                                                    Namespaces.current().name(k),
                                                    Namespaces.current().storedValue(k, v)));
                }
                var marker = tx.addVertex(T.label, Namespaces.current().name("_n2_source_tree"));
                SourceIds.markerImage(
                                text(root, "root_id"),
                                text(root, "manifest_hash"),
                                Namespaces.current().hash("scale-fixture"),
                                "complete")
                        .forEach(
                                (k, v) ->
                                        marker.property(
                                                Namespaces.current().name(k),
                                                Namespaces.current().storedValue(k, v)));
                marker.property(
                        Namespaces.current().name("namespace"), Namespaces.current().primary);
                tx.traversal()
                        .V()
                        .has(Namespaces.current().name("node_id"), Namespaces.current().control())
                        .next()
                        .property(Namespaces.current().name("bulk_revision"), uuid());
                tx.commit();
            } finally {
                if (tx.isOpen()) tx.rollback();
            }
        }
        var assignments = new ArrayList<Map<String, Object>>();
        var sourceIds = new HashSet<String>();
        for (var m : objects(plan.get("mappings"))) {
            String alias = semanticRefs.get(text(m, "tree_ref") + "/" + text(m, "node_ref"));
            var synonyms =
                    alias.startsWith("word-concept-")
                            ? List.of(syn(alias.replace("word-concept-", "word-alternate-")))
                            : List.<Map<String, Object>>of();
            assignments.add(
                    choice("selection-" + assignments.size(), text(m, "id"), alias, synonyms));
            sourceIds.add(text(m, "id"));
        }
        var request =
                m(
                        "language", "und",
                        "operation_id",
                        "hundred-all-level-bind",
                        "new_concepts",
                        new ArrayList<>(definitions.values()),
                        "assignments",
                        assignments);
        int bytes = Json.bytes(request);
        assertTrue(
                bytes < 1048576, "Complete semantic bind must fit accepted wire budget: " + bytes);
        long started = System.nanoTime();
        var result = complete(service, "bind_source_concepts", request);
        var rows = pages(service, "bind_source_concepts", result);
        assertEquals(
                1997, rows.stream().filter(x -> "binding".equals(x.get("record_type"))).count());
        for (String id : sourceIds)
            assertNotNull(graph.read(r -> Bindings.primary(r, id).get("concept_id")));
        try (var reader = new BulkService(
                graph, config, directory.resolve("scale-discovery"), ignored -> {},
                false, null, admissionClock)) {
            var reused = complete(reader, "insert_source_trees", insertion);
            var candidateRows =
                    pages(reader, "insert_source_trees", reused).stream()
                            .filter(x -> "candidate_group".equals(x.get("record_type")))
                            .toList();
            assertEquals(1997, candidateRows.size());
            assertTrue(Boolean.TRUE.equals(reused.get("ingestion_complete")));
            assertTrue(candidateRows.stream().allMatch(x -> !objects(x.get("candidates")).isEmpty()));
        }
        var seeds = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 50; i += 10)
            seeds.add(
                    m(
                            "ref",
                            "entry-" + i,
                            "id",
                            TypedIds.concept("concept_leaf", "en", "scale alternate " + i)));
        var query =
                service.handleData("get_source_concept_paths", m("concept_nodes", seeds), "owner");
        var recalled = pages(service, "get_source_concept_paths", query);
        var nodes = recalled.stream().filter(x -> "node".equals(x.get("record_type"))).toList();
        assertEquals(nodes.size(), nodes.stream().map(x -> x.get("id")).distinct().count());
        var roots =
                new HashSet<>(
                        objects(plan.get("roots")).stream().map(x -> text(x, "root_id")).toList());
        var reached = new HashSet<String>();
        for (var row : recalled)
            if ("source_path".equals(row.get("record_type"))
                    && "root".equals(row.get("completion")))
                reached.add(text(objects(row.get("nodes")).getLast(), "id"));
        assertTrue(reached.containsAll(roots));
        System.out.println(
                "Prepared100source scale: roots100 branches622 leaves1275 primarybindings1997"
                        + " bindbytes="
                        + bytes
                        + " queryexpanded="
                        + nodes.size()
                        + " elapsed_ms="
                        + (System.nanoTime() - started) / 1000000L);
    }
}
