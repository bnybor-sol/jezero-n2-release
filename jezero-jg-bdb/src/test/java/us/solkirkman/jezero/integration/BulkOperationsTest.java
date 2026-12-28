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

import org.apache.tinkerpop.gremlin.structure.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.bulk.*;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.jg.api.BerkeleyDBBackend;
import us.solkirkman.jezero.jg.bulk.JanusBulkGraph;
import us.solkirkman.jezero.jg.management.JanusManagement;
import us.solkirkman.jezero.json.Json;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class BulkOperationsTest {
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
        config.setProperty(
                "management.state-directory", directory.resolve("management").toString());
        config.setProperty("bulk.bootstrap-schema", "true");
        config.setProperty("mcp.max-response-bytes", "9472");
        config.setProperty("bulk.work-visits", "2");
        storage = new BerkeleyDBBackend();
        assertTrue(storage.configure(config));
        management = new JanusManagement(storage.graph(), config);
        graph = new JanusBulkGraph(storage.graph(), management, config);
        service = new BulkService(graph, config, directory.resolve("bulk"));
    }

    @AfterEach
    void releaseRawFixtureRead() {
        storage.graph().tx().rollback();
    }

    @AfterAll
    void close() {
        if (service != null) service.close();
        if (management != null) management.close();
        if (storage != null) storage.close();
    }

    Map<String, Object> execute(String tool, Map<String, Object> request) {
        var r = service.handle(tool, request, "owner");
        for (int i = 0; i < 2000 && r.get("status").equals("partial"); i++)
            r =
                    service.handle(
                            tool,
                            m("operation_id", request.get("operation_id"), "resume", true),
                            "owner");
        assertEquals("complete", r.get("status"), Json.string(r));
        return r;
    }

    List<Map<String, Object>> records(String tool, Map<String, Object> first) {
        assertNotEquals("error", first.get("status"), Json.string(first));
        var result = new ArrayList<>(objects(first.get("records")));
        var r = first;
        for (int i = 0; r.get("next_cursor") != null && i < 10000; i++) {
            String cursor = text(r, "next_cursor");
            r = service.handle(tool, m("cursor", cursor), "owner");
            assertNotEquals("error", r.get("status"), Json.string(r));
            result.addAll(objects(r.get("records")));
        }
        assertNull(r.get("next_cursor"));
        return tool.equals("bind_source_concepts")
                ? result.stream().filter(x -> "binding".equals(x.get("record_type"))).toList()
                : result;
    }

    Map<String, Object> tree(String ref, String text, List<Map<String, Object>> vocabulary) {
        return m(
                "language", "und",
                "tree_ref",
                ref,
                "content",
                "  original " + text + " " + ref + " \n",
                "operations",
                List.of(
                        m(
                                "op",
                                "push",
                                "node_ref",
                                "atom",
                                "content",
                                "  " + text + "  ",
                                "vocabulary",
                                vocabulary),
                        m("op", "pop")));
    }

    List<Map<String, Object>> forest(String operation, List<Map<String, Object>> trees) {
        return records(
                "insert_source_trees",
                execute("insert_source_trees", m("language", "und", "operation_id", operation, "trees", trees)));
    }

    String leaf(List<Map<String, Object>> records, String tree) {
        return records.stream()
                .filter(
                        x ->
                                "mapping".equals(x.get("record_type"))
                                        && tree.equals(x.get("tree_ref"))
                                        && "source_leaf".equals(x.get("node_type")))
                .map(x -> text(x, "id"))
                .findFirst()
                .orElseThrow();
    }

    String root(List<Map<String, Object>> records, String tree) {
        return records.stream()
                .filter(
                        x ->
                                "mapping".equals(x.get("record_type"))
                                        && tree.equals(x.get("tree_ref"))
                                        && "source_root".equals(x.get("node_type")))
                .map(x -> text(x, "id"))
                .findFirst()
                .orElseThrow();
    }

    Vertex nativeVertex(Object... pairs) {
        var ns = Namespaces.current();
        String type = "fixture";
        for (int i = 0; i < pairs.length; i += 2)
            if (pairs[i].equals("node_type")) type = (String) pairs[i + 1];
        var v = storage.graph().addVertex(T.label, ns.name(type));
        v.property(ns.name("namespace"), ns.primary);
        if (Set.of("concept_leaf", "concept_branch").contains(type)) {
            v.property(ns.name("n2_concept_contract"), TypedIds.CONCEPT);
            v.property(ns.name("concept_language"), "und");
            v.property(ns.name("n2_namespace"), TypedIds.CONCEPT);
        }
        for (int i = 0; i < pairs.length; i += 2) {
            String k = (String) pairs[i];
            v.property(ns.name(k), ns.storedValue(k, pairs[i + 1]));
        }
        return v;
    }

    Edge nativeEdge(Vertex from, String label, Vertex to, Object... pairs) {
        var ns = Namespaces.current();
        var e = from.addEdge(ns.name(label), to);
        e.property(ns.name("namespace"), ns.primary);
        for (int i = 0; i < pairs.length; i += 2) {
            String k = (String) pairs[i];
            e.property(ns.name(k), ns.storedValue(k, pairs[i + 1]));
        }
        return e;
    }

    Map<String, Object> scopedUnit(
            List<Map<String, Object>> nodes,
            List<Map<String, Object>> edges,
            List<Map<String, Object>> checks) {
        return Namespaces.from(config).run(() -> unit(
                TypedIds.hashFields("n2-test-unit-v1", hash(nodes), hash(edges), hash(checks)),
                nodes, edges, checks));
    }

    long count(String type) {
        try {
            return storage.graph()
                    .traversal()
                    .V()
                    .has(Namespaces.current().name("node_type"), Namespaces.current().name(type))
                    .count()
                    .next();
        } finally {
            storage.graph().tx().rollback();
        }
    }

    @Test
    @Order(1)
    void forestCreatesIndependentOrderedPhysicalTreesAndRejectsInvalidInput() {
        long roots = count("source_root"),
                leaves = count("source_leaf"),
                links = count("source_edge");
        storage.graph().tx().rollback();
        var input =
                m(
                        "language", "und",
                        "operation_id",
                        "two-trees",
                        "trees",
                        List.of(tree("a", "same", List.of()), tree("b", "same", List.of())));
        obj(list(input.get("trees")).get(1))
                .put("content", obj(list(input.get("trees")).get(0)).get("content"));
        var result = execute("insert_source_trees", input);
        var rows = records("insert_source_trees", result);
        assertEquals(leaf(rows, "a"), leaf(rows, "b"));
        assertEquals(root(rows, "a"), root(rows, "b"));
        assertEquals(roots + 1, count("source_root"));
        assertEquals(leaves + 1, count("source_leaf"));
        assertEquals(links + 1, count("source_edge"));
        storage.graph().tx().rollback();
        graph.read(
                r -> {
                    var n = r.node(root(rows, "a"));
                    assertEquals("  original same a \n", n.get("node_content"));
                    var path = BulkTopology.sourcePath(r, leaf(rows, "a")).getFirst();
                    assertEquals(2, objects(path.get("nodes")).size());
                    assertEquals(
                            0,
                            ((Number) objects(path.get("hops")).getFirst().get("source_index"))
                                    .intValue());
                    return null;
                });
        assertEquals(rows, records("insert_source_trees", execute("insert_source_trees", input)));
        assertEquals(
                "OPERATION_CONFLICT",
                service.handle(
                                "insert_source_trees",
                                m(
                                        "language", "und",
                                        "operation_id",
                                        "two-trees",
                                        "trees",
                                        List.of(tree("a", "changed", List.of()))),
                                "owner")
                        .get("code"));
        long before = count("source_root");
        storage.graph().tx().rollback();
        for (var bad :
                List.of(
                        List.of(m("op", "pop")),
                        List.of(m("op", "sibling", "node_ref", "x", "content", "x")),
                        List.of(m("op", "push", "node_ref", "x", "content", "x")),
                        List.of(m("op", "push", "node_ref", "x", "content", "!!!"), m("op", "pop")),
                        List.of(
                                m("op", "push", "node_ref", "x", "content", "x"),
                                m("op", "sibling", "node_ref", "x", "content", "y"),
                                m("op", "pop")))) {
            var invalid =
                    service.handle(
                            "insert_source_trees",
                            m(
                                    "language", "und",
                                    "operation_id",
                                    uuid(),
                                    "trees",
                                    List.of(
                                            tree("good", "good", List.of()),
                                            m(
                                                    "language", "und",
                                                    "tree_ref",
                                                    "bad",
                                                    "content",
                                                    "root",
                                                    "operations",
                                                    bad))),
                            "owner");
            assertEquals("error", invalid.get("status"));
            assertEquals("none", invalid.get("effects"));
        }
        assertEquals(before, count("source_root"));
        storage.graph().tx().rollback();
    }

    List<Map<String, Object>> term(String text) {
        return List.of(m("term", text, "relation", "synonym"));
    }

    String concept(String content, String term, String type) {
        String id = TypedIds.concept(type, content);
        var values = vocabulary(term == null ? List.of() : term(term));
        var v =
                nativeVertex(
                        "node_id",
                        id,
                        "node_type",
                        type,
                        "node_content",
                        content,
                        "vocabulary",
                        Json.string(values),
                        "definition_hash",
                        hash(m("content", content, "vocabulary", values)));
        for (var t : values)
            v.property(
                    VertexProperty.Cardinality.set,
                    Namespaces.current().name("lookup_key"),
                    t.get("key"));
        JanusBulkGraph.advanceRevision(storage.graph(), Namespaces.current());
        storage.graph().tx().commit();
        return id;
    }

    void parent(String parent, String child, String role) {
        var g = storage.graph().traversal();
        var p = g.V().has(Namespaces.current().name("node_id"), parent).next();
        var c = g.V().has(Namespaces.current().name("node_id"), child).next();
        var ns = Namespaces.current();
        String linkId = TypedIds.rawVertex(ns.primary, "concept_edge",
                Json.string(List.of(parent, child, role)));
        var link = nativeVertex("node_id", linkId, "node_type", "concept_edge", "concept_role", role);
        nativeEdge(
                p,
                "concept_edge",
                link,
                "edge_id",
                TypedIds.rawEdge(ns.primary, "concept_edge", parent, linkId, "out"),
                "edge_type",
                "concept_edge",
                "edge_direction",
                "out");
        nativeEdge(
                link,
                "concept_edge",
                c,
                "edge_id",
                TypedIds.rawEdge(ns.primary, "concept_edge", linkId, child, "in"),
                "edge_type",
                "concept_edge",
                "edge_direction",
                "in");
        JanusBulkGraph.advanceRevision(storage.graph(), Namespaces.current());
        storage.graph().tx().commit();
    }

    void lexical(String from, String to, String role) {
        var g = storage.graph().traversal();
        nativeEdge(
                g.V().has(Namespaces.current().name("node_id"), from).next(),
                role,
                g.V().has(Namespaces.current().name("node_id"), to).next(),
                "edge_id",
                from.compareTo(to) == 0 || !role.equals("synonym")
                        ? TypedIds.rawEdge(Namespaces.current().primary, role, from, to, "lexical")
                        : Bindings.pair(from, to),
                "edge_type",
                role);
        JanusBulkGraph.advanceRevision(storage.graph(), Namespaces.current());
        storage.graph().tx().commit();
    }

    @Test
    @Order(2)
    void candidatesPrimarySynonymsAndCorrelatedPathsPreserveRolesAndWitnesses() {
        String river = concept("river bank", "bank", "concept_leaf"),
                finance = concept("financial institution", "bank", "concept_leaf"),
                alone = concept("standalone", "alone", "concept_leaf");
        String rc = concept("river context", null, "concept_branch"),
                oc = concept("another river context", null, "concept_branch"),
                fc = concept("finance context", null, "concept_branch");
        parent(rc, river, "member");
        parent(oc, river, "member");
        parent(fc, finance, "member");
        var rows =
                forest(
                        "contexts",
                        List.of(
                                tree("a", "bank", term("bank")),
                                tree("b", "bank", term("bank")),
                                tree("root-concept", "alone", term("alone")),
                                tree("unbound", "no hit", term("not-present"))));
        var groups =
                rows.stream().filter(x -> "candidate_group".equals(x.get("record_type"))).toList();
        assertEquals(
                2,
                groups.stream()
                        .filter(x -> "a".equals(x.get("tree_ref")))
                        .mapToInt(x -> objects(x.get("candidates")).size())
                        .sum());
        assertEquals(
                3,
                groups.stream()
                        .filter(x -> "a".equals(x.get("tree_ref")))
                        .mapToInt(x -> objects(x.get("candidate_evidence")).size())
                        .sum());
        assertTrue(
                groups.stream()
                        .filter(x -> "unbound".equals(x.get("tree_ref")))
                        .allMatch(x -> objects(x.get("candidates")).isEmpty()));
        String one = leaf(rows, "a"), two = leaf(rows, "b");
        var request =
                m(
                        "language", "und",
                        "operation_id",
                        "semantic-primary",
                        "new_concepts",
                        List.of(
                                m(
                                        "ref",
                                        "fresh",
                                        "content",
                                        "selected common expression",
                                        "vocabulary",
                                        List.of())),
                        "assignments",
                        List.of(
                                m(
                                        "ref",
                                        "one",
                                        "source_id",
                                        one,
                                        "selections",
                                        List.of(m("new_ref", "fresh", "relation", "synonym")),
                                        "synonyms",
                                        List.of(m("concept_id", finance))),
                                m(
                                        "ref",
                                        "two",
                                        "source_id",
                                        two,
                                        "selections",
                                        List.of(m("new_ref", "fresh", "relation", "synonym")),
                                        "synonyms",
                                        List.of(m("concept_id", river)))));
        var pairs = records("bind_source_concepts", execute("bind_source_concepts", request));
        assertEquals(2, pairs.size());
        String fresh = text(pairs.getFirst(), "concept_id");
        assertEquals(fresh, pairs.getLast().get("concept_id"));
        assertEquals(
                pairs, records("bind_source_concepts", execute("bind_source_concepts", request)));
        var repeat =
                m(
                        "language", "und",
                        "operation_id",
                        "repeat-primary",
                        "assignments",
                        List.of(
                                m(
                                        "ref",
                                        "again",
                                        "source_id",
                                        one,
                                        "selections",
                                        List.of(m("concept_id", fresh, "relation", "synonym")),
                                        "synonyms",
                                        List.of(
                                                m("concept_id", finance),
                                                m("concept_id", river)))));
        execute("bind_source_concepts", repeat);
        graph.read(
                r -> {
                    assertEquals(
                            1,
                            r.edges(one, true).stream()
                                    .filter(
                                            e ->
                                                    fresh.equals(e.get("in"))
                                                            && "synonym".equals(e.get("label")))
                                    .count());
                    assertNotNull(r.edge(Bindings.pair(fresh, finance)));
                    assertNotNull(r.edge(Bindings.pair(fresh, river)));
                    assertNull(r.edge(Bindings.pair(finance, river)));
                    return null;
                });
        String context = concept("shared role context", null, "concept_branch");
        parent(context, fresh, "cause");
        parent(context, fresh, "effect");
        String cycle = concept("cycle fixture", null, "concept_leaf");
        lexical(fresh, cycle, "synonym");
        lexical(cycle, river, "synonym");
        var selected =
                m(
                        "concept_nodes",
                        List.of(m("ref", "first", "id", fresh), m("ref", "alias", "id", fresh)),
                        "source_nodes",
                        List.of(m("ref", "unbound", "id", leaf(rows, "unbound"))));
        var first = service.handle("get_source_concept_paths", selected, "owner");
        String cursor = text(first, "next_cursor");
        assertEquals(
                "INVALID_CURSOR",
                service.handle("get_source_concept_paths", m("cursor", cursor), "other")
                        .get("code"));
        String tampered =
                cursor.substring(0, cursor.length() / 2)
                        + "x"
                        + cursor.substring(cursor.length() / 2 + 1);
        assertEquals(
                "INVALID_CURSOR",
                service.handle("get_source_concept_paths", m("cursor", tampered), "owner")
                        .get("code"));
        var result = records("get_source_concept_paths", first);
        var expanded = result.stream().filter(x -> "node".equals(x.get("record_type"))).toList();
        assertEquals(expanded.size(), expanded.stream().map(x -> x.get("id")).distinct().count());
        var witnessed =
                result.stream()
                        .filter(
                                x ->
                                        "relationship".equals(x.get("record_type"))
                                                && "composition".equals(x.get("kind"))
                                                && fresh.equals(x.get("from"))
                                                && context.equals(x.get("to")))
                        .toList();
        assertEquals(2, witnessed.size());
        assertEquals(
                Set.of("cause", "effect"),
                new HashSet<>(witnessed.stream().map(x -> x.get("role")).toList()));
        for (var path : result)
            if (path.containsKey("nodes")) {
                var ids = objects(path.get("nodes")).stream().map(x -> x.get("id")).toList();
                assertEquals(ids.size(), new HashSet<>(ids).size());
                assertTrue(
                        objects(path.get("nodes")).stream()
                                .noneMatch(
                                        x ->
                                                Set.of("source_edge", "concept_edge")
                                                        .contains(x.get("type"))));
            }
        assertTrue(
                result.stream()
                                .filter(x -> "association".equals(x.get("record_type")))
                                .map(x -> x.get("source_node_id"))
                                .distinct()
                                .count()
                        >= 2);
        assertTrue(
                result.stream()
                        .anyMatch(
                                x ->
                                        "source_status".equals(x.get("record_type"))
                                                && "unbound".equals(x.get("binding_status"))));
        var sourceOnly =
                records(
                        "get_source_concept_paths",
                        service.handle(
                                "get_source_concept_paths",
                                m("source_nodes", List.of(m("ref", "source", "id", one))),
                                "owner"));
        assertTrue(
                sourceOnly.stream()
                        .anyMatch(
                                x ->
                                        "concept_path".equals(x.get("record_type"))
                                                && x.get("entry") instanceof Map<?, ?>));
        String link =
                graph.read(
                        r ->
                                text(
                                        BulkTopology.parents(r, one, "source_edge").getFirst(),
                                        "witness"));
        var bad =
                service.handle(
                        "bind_source_concepts",
                        m(
                                "language", "und",
                                "operation_id",
                                "not-semantic-source",
                                "assignments",
                                List.of(
                                        m(
                                                "ref",
                                                "bad",
                                                "source_id",
                                                link,
                                                "selections",
                                                List.of(
                                                        m(
                                                                "concept_id",
                                                                finance,
                                                                "relation",
                                                                "synonym"))))),
                        "owner");
        assertEquals("WRONG_TYPE", bad.get("code"));
    }

    @Test
    @Order(3)
    void deepFlatInputPaginationAndOversizedAtomicUnits() {
        var operations = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 40; i++)
            operations.add(
                    m(
                            "op",
                            "push",
                            "node_ref",
                            "n" + i,
                            "content",
                            i == 39 ? "the entire indivisible expression" : "branch " + i));
        for (int i = 0; i < 40; i++) operations.add(m("op", "pop"));
        var rows =
                forest(
                        "deep",
                        List.of(
                                m(
                                        "language", "und",
                                        "tree_ref",
                                        "deep",
                                        "content",
                                        "original source need not equal child concatenation",
                                        "operations",
                                        operations)));
        String seed =
                rows.stream()
                        .filter(x -> "source_leaf".equals(x.get("node_type")))
                        .map(x -> text(x, "id"))
                        .findFirst()
                        .orElseThrow();
        service.close();
        config.setProperty("mcp.max-response-bytes", "66816");
        service = new BulkService(graph, config, directory.resolve("bulk"));
        var paths =
                records(
                        "get_source_concept_paths",
                        service.handle(
                                "get_source_concept_paths",
                                m("source_nodes", List.of(m("ref", "deep", "id", seed))),
                                "owner"));
        service.close();
        config.setProperty("mcp.max-response-bytes", "9472");
        service = new BulkService(graph, config, directory.resolve("bulk"));
        assertEquals(
                41,
                objects(
                                paths.stream()
                                        .filter(
                                                x ->
                                                        "source_path".equals(x.get("record_type"))
                                                                && seed.equals(
                                                                        x.get("source_node_id")))
                                        .findFirst()
                                        .orElseThrow()
                                        .get("nodes"))
                        .size());
        long before = count("source_root");
        storage.graph().tx().rollback();
        var oversized = tree("huge", "small atom", List.of());
        oversized.put("content", "x".repeat(200000));
        var error =
                service.handle(
                        "insert_source_trees",
                        m(
                                "language", "und",
                                "operation_id",
                                "oversized",
                                "trees",
                                List.of(tree("small", "valid", List.of()), oversized)),
                        "owner");
        assertEquals("ATOMIC_ELEMENT_TOO_LARGE", error.get("code"));
        assertEquals("none", error.get("effects"));
        assertEquals(before, count("source_root"));
        storage.graph().tx().rollback();
        for (int i = 0; i < 40; i++)
            concept(
                    "candidate description " + i + " " + "context ".repeat(15),
                    "many",
                    "concept_leaf");
        var request =
                m(
                        "language", "und",
                        "operation_id",
                        "large-candidates",
                        "trees",
                        List.of(tree("many", "many", term("many"))));
        var first = execute("insert_source_trees", request);
        assertNotNull(first.get("next_cursor"));
        var candidates =
                records("insert_source_trees", first).stream()
                        .filter(x -> "candidate_group".equals(x.get("record_type")))
                        .toList();
        assertEquals(
                40, candidates.stream().mapToInt(x -> objects(x.get("candidates")).size()).sum());
        assertTrue(candidates.size() > 1);
        assertTrue(Boolean.TRUE.equals(candidates.getLast().get("group_complete")));
    }

    @Test
    @Order(4)
    void sourceSiblingHopsIntegrityAndLiveContinuations() {
        var rows =
                forest(
                        "siblings",
                        List.of(
                                m(
                                        "language", "und",
                                        "tree_ref",
                                        "siblings",
                                        "content",
                                        "source",
                                        "operations",
                                        List.of(
                                                m(
                                                        "op",
                                                        "push",
                                                        "node_ref",
                                                        "a",
                                                        "content",
                                                        "first"),
                                                m(
                                                        "op",
                                                        "sibling",
                                                        "node_ref",
                                                        "b",
                                                        "content",
                                                        "second"),
                                                m("op", "pop")))));
        String a = leaf(rows, "siblings");
        var paths =
                records(
                        "get_source_concept_paths",
                        service.handle(
                                "get_source_concept_paths",
                                m(
                                        "source_nodes",
                                        List.of(m("ref", "a", "id", a)),
                                        "traversal",
                                        m("source_siblings", true)),
                                "owner"));
        assertEquals(
                2,
                paths.stream()
                        .filter(
                                x ->
                                        "source_path".equals(x.get("record_type"))
                                                && objects(x.get("nodes")).size() > 1)
                        .count());
        assertTrue(
                paths.stream()
                        .filter(x -> x.containsKey("hops"))
                        .anyMatch(
                                x ->
                                        objects(x.get("hops")).stream()
                                                .anyMatch(
                                                        h ->
                                                                "source_sibling"
                                                                                .equals(
                                                                                        h.get(
                                                                                                "kind"))
                                                                        && h.containsKey("parent")
                                                                        && h.containsKey(
                                                                                "from_index")
                                                                        && h.containsKey(
                                                                                "to_index"))));
        String orphan =
                TypedIds.child(
                        "source_leaf",
                        TypedIds.child("source_edge", TypedIds.root("orphan"), 0),
                        0);
        nativeVertex(
                "node_id",
                orphan,
                "node_type",
                "source_leaf",
                "node_content",
                "orphan",
                "n2_source_root",
                TypedIds.root("orphan"),
                "n2_namespace",
                SourceIds.SCHEME);
        JanusBulkGraph.advanceRevision(storage.graph(), Namespaces.current());
        storage.graph().tx().commit();
        var invalid =
                service.handle(
                        "get_source_concept_paths",
                        m("source_nodes", List.of(m("ref", "bad", "id", orphan))),
                        "owner");
        assertEquals("INCOMPLETE_TREE", invalid.get("code"));
        String c = concept("start", null, "concept_leaf"),
                p = concept("one", null, "concept_branch"),
                q = concept("two", null, "concept_branch"),
                root = concept("three", null, "concept_branch");
        parent(p, c, "member");
        parent(q, p, "member");
        parent(root, q, "member");
        var first =
                service.handle(
                        "get_source_concept_paths",
                        m("concept_nodes", List.of(m("ref", "start", "id", c))),
                        "owner");
        assertNotNull(first.get("next_cursor"));
        concept("another write", null, "concept_leaf");
        var afterWrite = service.handle("get_source_concept_paths",
                m("cursor", first.get("next_cursor")), "owner");
        assertNotEquals("error", afterWrite.get("status"), Json.string(afterWrite));
    }

    @Test
    @Order(5)
    void nativeReceiptsRecoverLostAcknowledgementsAndCommittedProgress() {
        for (String point : List.of("after_native_commit", "after_unit_recorded", "before_reply")) {
            String op = "crash-" + point;
            var request =
                    m(
                            "language", "und",
                            "operation_id",
                            op,
                            "trees",
                            List.of(
                                    tree("a", "recover a " + point, List.of()),
                                    tree("b", "recover b " + point, List.of())));
            long roots = count("source_root");
            storage.graph().tx().rollback();
            service.close();
            var fired = new AtomicBoolean();
            service =
                    new BulkService(
                            graph,
                            config,
                            directory.resolve("bulk"),
                            p -> {
                                if (p.equals(point) && fired.compareAndSet(false, true))
                                    throw new IllegalStateException("simulated lost process/ack");
                            });
            assertThrows(
                    IllegalStateException.class, () -> execute("insert_source_trees", request));
            service.close();
            service = new BulkService(graph, config, directory.resolve("bulk"));
            var result = execute("insert_source_trees", request);
            assertEquals("complete", result.get("status"), Json.string(result));
            var records = records("insert_source_trees", result);
            assertEquals(roots + 2, count("source_root"));
            storage.graph().tx().rollback();
            assertEquals(
                    records,
                    records("insert_source_trees", execute("insert_source_trees", request)));
        }
    }

    @Test
    @Order(6)
    void nativeAtomicRollbackAndConcurrentIdentityGuard() {
        String id = TypedIds.root("never committed");
        var good = node(id, "source_root", "never committed", "atomic-failure");
        var bad = node(TypedIds.child("source_leaf", id, 0), "source_leaf", "bad", "atomic-failure");
        bad.put("~reserved", "bad");
        var unit = scopedUnit(List.of(good, bad), List.of(), List.of());
        assertThrows(
                BulkService.KnownAbort.class,
                () -> graph.commit(unit, graph.read(BulkGraph.Reader::revision)));
        assertNull(graph.read(r -> r.node(id)));
        String key = "race-key", a = TypedIds.concept("concept_leaf", "one"), b = a;
        var one = node(a, "concept_leaf", "one", "race-a");
        var two = node(b, "concept_leaf", "two", "race-b");
        String boundary = graph.read(BulkGraph.Reader::revision);
        graph.commit(scopedUnit(List.of(one), List.of(), List.of()), boundary);
        assertThrows(
                BulkService.KnownAbort.class,
                () -> graph.commit(scopedUnit(List.of(two), List.of(), List.of()), boundary));
        assertEquals(1, graph.read(r -> r.find("node_id", a)).size());
    }

    @Test
    @Order(7)
    void concurrentNativeWorkersCannotClaimOneContentIdentity() throws Exception {
        var otherConfig = new Properties();
        otherConfig.setProperty("namespace.primary-prefix", "sol_n2_");
        otherConfig.putAll(config);
        otherConfig.setProperty("bulk.bootstrap-schema", "false");
        var other =
                new JanusBulkGraph(storage.graph(), management, otherConfig);
        String boundary = graph.read(BulkGraph.Reader::revision), key = "concurrent-sense";
        String identity = TypedIds.concept("concept_leaf", "parallel");
        var first = node(identity, "concept_leaf", "parallel", "parallel-a");
        var second = node(identity, "concept_leaf", "parallel", "parallel-b");
        var start = new java.util.concurrent.CountDownLatch(1);
        try (var threads = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var a =
                    threads.submit(
                            () -> {
                                start.await();
                                try {
                                    graph.commit(
                                            scopedUnit(List.of(first), List.of(), List.of()),
                                            boundary);
                                    return true;
                                } catch (BulkService.KnownAbort e) {
                                    return false;
                                }
                            });
            var b =
                    threads.submit(
                            () -> {
                                start.await();
                                try {
                                    other.commit(
                                            scopedUnit(List.of(second), List.of(), List.of()),
                                            boundary);
                                    return true;
                                } catch (BulkService.KnownAbort e) {
                                    return false;
                                }
                            });
            start.countDown();
            assertNotEquals(a.get(), b.get());
        }
        assertEquals(1, graph.read(r -> r.find("node_id", identity)).size());
        assertThrows(
                IllegalStateException.class,
                () -> new BulkService(graph, config, directory.resolve("bulk")));
    }

    @Test
    @Order(9)
    void databaseAndJournalReopenPreserveLogicalIdentities() {
        var request =
                m(
                        "language", "und",
                        "operation_id",
                        "database-restart",
                        "trees",
                        List.of(tree("persistent", "source survives restart", List.of())));
        var before = records("insert_source_trees", execute("insert_source_trees", request));
        service.close();
        management.close();
        storage.close();
        config.setProperty("bulk.bootstrap-schema", "false");
        storage = new BerkeleyDBBackend();
        assertTrue(storage.configure(config));
        management = new JanusManagement(storage.graph(), config);
        graph = new JanusBulkGraph(storage.graph(), management, config);
        service = new BulkService(graph, config, directory.resolve("bulk"));
        assertEquals(
                before, records("insert_source_trees", execute("insert_source_trees", request)));
        graph.read(
                r -> {
                    assertNotNull(r.node(leaf(before, "persistent")));
                    return null;
                });
    }

    @Test
    @Order(8)
    void retiredHydrationBudgetAllowsAllSourcePathsAcrossWorkPages() {
        var trees = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 4; i++) {
            var tree = tree("budget-" + i, "atom-" + i, List.of());
            tree.put("content", "original large root " + i + " " + "z".repeat(1500));
            trees.add(tree);
        }
        var inserted = forest("hydration-budget", trees);
        var selected =
                inserted.stream()
                        .filter(x -> "source_leaf".equals(x.get("node_type")))
                        .map(x -> m("ref", x.get("tree_ref"), "id", x.get("id")))
                        .toList();
        service.close();
        var limitedConfig = new Properties();
        limitedConfig.setProperty("namespace.primary-prefix", "sol_n2_");
        limitedConfig.putAll(config);
        limitedConfig.setProperty("bulk.bootstrap-schema", "false");
        limitedConfig.setProperty("bulk.hydration-bytes", "8192");
        limitedConfig.setProperty("bulk.work-visits", "2");
        var limitedGraph = new JanusBulkGraph(storage.graph(), management, limitedConfig);
        service = new BulkService(limitedGraph, limitedConfig, directory.resolve("bulk"));
        var first =
                service.handle("get_source_concept_paths", m("source_nodes", selected), "owner");
        assertEquals("partial", first.get("status"), Json.string(first));
        assertNotNull(first.get("next_cursor"));
        var paths = records("get_source_concept_paths", first);
        var leafPaths =
                paths.stream()
                        .filter(
                                x ->
                                        "source_path".equals(x.get("record_type"))
                                                && objects(x.get("nodes")).size() > 1)
                        .toList();
        assertEquals(4, leafPaths.size());
        assertEquals(4, leafPaths.stream().map(x -> x.get("path_id")).distinct().count());
        service.close();
        service = new BulkService(graph, config, directory.resolve("bulk"));
    }

    @Test
    @Order(8)
    void disappearingObservedBindingConflictsInsteadOfReturningANonexistentPair() {
        var rows = forest("stale-binding-forest", List.of(tree("stale", "atom", List.of())));
        String source = leaf(rows, "stale"), target = concept("selected", null, "concept_leaf");
        execute(
                "bind_source_concepts",
                m(
                        "language", "und",
                        "operation_id",
                        "stale-original",
                        "assignments",
                        List.of(
                                m(
                                        "ref",
                                        "one",
                                        "source_id",
                                        source,
                                        "selections",
                                        List.of(m("concept_id", target, "relation", "synonym"))))));
        service.close();
        var fired = new AtomicBoolean();
        service =
                new BulkService(
                        graph,
                        config,
                        directory.resolve("bulk"),
                        point -> {
                            if (point.equals("plan_persisted")
                                    && fired.compareAndSet(false, true)) {
                                var g = storage.graph().traversal();
                                g.V()
                                        .has(Namespaces.current().name("node_id"), source)
                                        .outE(Namespaces.current().name("synonym"))
                                        .drop()
                                        .iterate();
                                JanusBulkGraph.advanceRevision(
                                        storage.graph(), Namespaces.current());
                                storage.graph().tx().commit();
                            }
                        });
        var stale =
                service.handle(
                        "bind_source_concepts",
                        m(
                                "language", "und",
                                "operation_id",
                                "stale-repeat",
                                "assignments",
                                List.of(
                                        m(
                                                "ref",
                                                "one",
                                                "source_id",
                                                source,
                                                "selections",
                                                List.of(
                                                        m(
                                                                "concept_id",
                                                                target,
                                                                "relation",
                                                                "synonym"))))),
                        "owner");
        if ("partial".equals(stale.get("status")))
            stale =
                    service.handle(
                            "bind_source_concepts",
                            m("operation_id", "stale-repeat", "resume", true),
                            "owner");
        assertTrue(Set.of("conflict", "error").contains(stale.get("status")), Json.string(stale));
        assertEquals(
                "CONFLICT",
                stale.getOrDefault("code", obj(stale.get("error")).get("code")),
                Json.string(stale));
        assertEquals("none", stale.get("effects"));
        assertFalse(Boolean.TRUE.equals(stale.get("safe_continuation")));
        var g = storage.graph().traversal();
        var leafVertex = g.V().has(Namespaces.current().name("node_id"), source).next();
        String linkId = TypedIds.child("source_edge", source, 0);
        String childId = TypedIds.child("source_leaf", linkId, 0);
        var child =
                nativeVertex(
                        "node_id",
                        childId,
                        "node_type",
                        "source_leaf",
                        "node_content",
                        "unexpected child");
        var link = nativeVertex("node_id", linkId, "node_type", "source_edge", "source_index", 0);
        nativeEdge(
                leafVertex,
                "source_edge",
                link,
                "edge_id",
                SourceIds.edge("out", source, linkId),
                "edge_type",
                "source_edge",
                "edge_direction",
                "out");
        nativeEdge(
                link,
                "source_edge",
                child,
                "edge_id",
                SourceIds.edge("in", linkId, childId),
                "edge_type",
                "source_edge",
                "edge_direction",
                "in");
        JanusBulkGraph.advanceRevision(storage.graph(), Namespaces.current());
        storage.graph().tx().commit();
        var wrong =
                service.handle(
                        "bind_source_concepts",
                        m(
                                "language", "und",
                                "operation_id",
                                "not-really-leaf",
                                "assignments",
                                List.of(
                                        m(
                                                "ref",
                                                "one",
                                                "source_id",
                                                source,
                                                "selections",
                                                List.of(
                                                        m(
                                                                "concept_id",
                                                                target,
                                                                "relation",
                                                                "synonym"))))),
                        "owner");
        assertEquals("WRONG_TYPE", wrong.get("code"));

        service.close();
        service = new BulkService(graph, config, directory.resolve("bulk"));
    }

    Map<String, Object> hashFinish(BulkService worker, Map<String, Object> request) {
        if (request.containsKey("trees")) request.putIfAbsent("source_contract", SourceIds.SCHEME);
        var v = worker.handleData("insert_source_trees", request, "owner");
        for (int i = 0; i < 1000 && Set.of("partial", "in_progress").contains(v.get("status")); i++)
            v =
                    worker.handleData(
                            "insert_source_trees",
                            m("operation_id", request.get("operation_id"), "resume", true),
                            "owner");
        assertEquals("complete", v.get("status"), Json.string(v));
        return v;
    }

    @Test
    @Order(10)
    void independentWorkersCanRepublishExactTextAndBindThroughPaths() {
        String content = "native hash exact 🩷\r\n";
        var tree = tree("sha", content, List.of());
        long before = count("source_root");
        var first = hashFinish(service, m("language", "und", "operation_id", "sha-first", "trees", List.of(tree)));
        String rootId = text(objects(first.get("records")).stream()
                .filter(row -> "source_root".equals(row.get("node_type"))).findFirst().orElseThrow(), "id");
        assertEquals(before + 1, count("source_root"));
        String atom = leaf(objects(first.get("records")), "sha");
        assertEquals(
                TypedIds.child("source_leaf", TypedIds.child("source_edge", rootId, 0), 0), atom);
        var otherConfig = new Properties();
        otherConfig.setProperty("namespace.primary-prefix", "sol_n2_");
        otherConfig.putAll(config);
        otherConfig.setProperty("bulk.bootstrap-schema", "false");
        var otherGraph =
                new JanusBulkGraph(storage.graph(), management, otherConfig);
        try (var other =
                new BulkService(otherGraph, otherConfig, directory.resolve("sha-worker"))) {
            var second = hashFinish(other, m("language", "und", "operation_id", "sha-second", "trees", List.of(tree)));
            assertNotEquals(rootId, text(objects(second.get("records")).stream()
                    .filter(row -> "source_root".equals(row.get("node_type"))).findFirst().orElseThrow(), "id"));
            assertEquals(before + 2, count("source_root"));
        }
        var binding =
                execute(
                        "bind_source_concepts",
                        m(
                                "language", "und",
                                "operation_id",
                                "sha-bind",
                                "new_concepts",
                                List.of(
                                        m(
                                                "ref",
                                                "c",
                                                "content",
                                                "native hash concept",
                                                "vocabulary",
                                                List.of())),
                                "assignments",
                                List.of(
                                        m(
                                                "ref",
                                                "a",
                                                "source_id",
                                                atom,
                                                "selections",
                                                List.of(
                                                        m(
                                                                "new_ref",
                                                                "c",
                                                                "relation",
                                                                "synonym"))))));
        var result =
                service.handleData(
                        "get_source_concept_paths",
                        m("source_nodes", List.of(m("ref", "a", "id", atom))),
                        "owner");
        assertNotEquals("error", result.get("status"), Json.string(result));
        var rejected =
                service.handleData(
                        "insert_source_trees",
                        m("operation_id", "sha-first", "cleanup", true),
                        "owner");
        assertEquals("UNSUPPORTED_OPERATION", rejected.get("code"));
        assertNotNull(graph.read(rr -> rr.node(rootId)));
        assertFalse(objects(binding.get("records")).isEmpty());
        // Only corrected typed operations replay in the current contract.
        var replayInput =
                m(
                        "language", "und",
                        "operation_id",
                        "sha-replay",
                        "trees",
                        List.of(tree("replay", "typed IDs retained", List.of())));
        execute("insert_source_trees", replayInput);
        assertEquals(
                "complete",
                service.handleData("insert_source_trees", replayInput, "owner").get("status"));
    }

    @Test
    @Order(11)
    void nativePartialSourcesResumeWithoutRemovingNodes() {
        var tree = tree("partial", "append-only source", List.of());
        var request = m("language", "und", "operation_id", "native-append-only", "trees", List.of(tree));
        var partial = service.handleData("insert_source_trees", request, "owner");
        assertEquals("partial", partial.get("status"));
        String root = storage.graph().traversal().V().hasLabel("sol_n2_source_root")
                .has("sol_n2_node_content", text(tree, "content")).<String>values("sol_n2_node_id").next();
        storage.graph().tx().rollback();
        assertNotNull(graph.read(r -> r.node(root)));
        var invalid =
                service.handleData(
                        "get_source_concept_paths",
                        m(
                                "source_nodes",
                                List.of(
                                        m(
                                                "ref",
                                                "s",
                                                "id",
                                                TypedIds.child(
                                                        "source_leaf",
                                                        TypedIds.child("source_edge", root, 0),
                                                        0)))),
                        "owner");
        assertEquals("INCOMPLETE_TREE", invalid.get("code"));
        finishTyped(
                service,
                "insert_source_trees",
                m("operation_id", "native-append-only", "resume", true));
        assertNotNull(graph.read(r -> r.node(root)));
        assertEquals("complete", graph.read(r -> r.node(SourceIds.marker(root))).get("lifecycle"));
    }

    @Test
    @Order(12)
    void nativeSourceRootAndEdgeIdentityGuardsSerializeIndependentWorkers() throws Exception {
        var otherConfig = new Properties();
        otherConfig.setProperty("namespace.primary-prefix", "sol_n2_");
        otherConfig.putAll(config);
        otherConfig.setProperty("bulk.bootstrap-schema", "false");
        var other =
                new JanusBulkGraph(storage.graph(), management, otherConfig);
        String rootId = SourceIds.root("native root CAS");
        String rev = graph.read(BulkGraph.Reader::revision);
        var da = SourceDelta.empty("worker-a", rootId, "reserve", rootId, m());
        ((List<Object>) da.get("nodes"))
                .add(SourceIds.markerImage(rootId, "manifest", "worker-a", "building"));
        SourceDelta.seal(da);
        var db = SourceDelta.empty("worker-b", rootId, "reserve", rootId, m());
        ((List<Object>) db.get("nodes"))
                .add(SourceIds.markerImage(rootId, "manifest", "worker-b", "building"));
        SourceDelta.seal(db);
        var start = new java.util.concurrent.CountDownLatch(1);
        try (var threads = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var a =
                    threads.submit(
                            () -> {
                                start.await();
                                try {
                                    graph.commitSource(da, rev);
                                    return true;
                                } catch (RuntimeException e) {
                                    return false;
                                }
                            });
            var b =
                    threads.submit(
                            () -> {
                                start.await();
                                try {
                                    other.commitSource(db, rev);
                                    return true;
                                } catch (RuntimeException e) {
                                    return false;
                                }
                            });
            start.countDown();
            assertNotEquals(a.get(), b.get());
        }
        assertEquals(1, graph.read(rr -> rr.find("node_id", SourceIds.marker(rootId))).size());
        assertEquals(
                1,
                java.util.stream.Stream.of(da, db)
                        .filter(d -> graph.read(rr -> rr.node(text(d, "receipt"))) != null)
                        .count());
        var request =
                m(
                        "language", "und",
                        "operation_id",
                        "sha-edge-proof",
                        "trees",
                        List.of(tree("edge", "edge index lookup", List.of())));
        var result = hashFinish(service, request);
        String leafId = leaf(objects(result.get("records")), "edge");
        var incoming = graph.read(rr -> rr.edges(leafId, false));
        assertEquals(1, incoming.size());
        String edgeId = text(incoming.getFirst(), "id");
        assertEquals(incoming.getFirst(), graph.read(rr -> rr.edge(edgeId)));
    }

    Map<String, Object> finishTyped(BulkService worker, String tool, Map<String, Object> request) {
        var result = worker.handleData(tool, request, "owner");
        for (int i = 0;
                i < 1000
                        && Set.of("partial", "outcome_unknown", "in_progress")
                                .contains(result.get("status"));
                i++)
            result =
                    worker.handleData(
                            tool,
                            m("operation_id", request.get("operation_id"), "resume", true),
                            "owner");
        assertEquals("complete", result.get("status"), Json.string(result));
        return result;
    }

    String typedSource(String operation, String content) {
        var result =
                finishTyped(
                        service,
                        "insert_source_trees",
                        m(
                                "language", "und",
                                "operation_id",
                                operation,
                                "trees",
                                List.of(tree("typed", content, List.of()))));
        assertEquals(TypedIds.SOURCE, result.get("source_contract"));
        return leaf(objects(result.get("records")), "typed");
    }

    Map<String, Object> typedBind(
            String operation, String source, String body, String term, String relation) {
        return m(
                "language", "und",
                "operation_id",
                operation,
                "new_concepts",
                List.of(
                        m(
                                "ref",
                                "shared",
                                "content",
                                body,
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
    @Order(13)
    void typedConceptsShareVocabularyProvenanceAndCoherentPathsAcrossSourceContexts() {
        String source = typedSource("typed-context-one", "one context"),
                otherSource = typedSource("typed-context-two", "two context");
        var request = typedBind("typed-create", source, " alpha beta ", "Display", "synonym");
        var definitions = new ArrayList<>(objects(request.get("new_concepts")));
        definitions.add(
                m(
                        "ref",
                        "alias",
                        "content",
                        "alpha beta",
                        "vocabulary",
                        List.of(m("term", "DISPLAY", "language", "en", "relation", "antonym"))));
        request.put("new_concepts", definitions);
        var result = finishTyped(service, "bind_source_concepts", request);
        assertEquals(TypedIds.CONCEPT, result.get("concept_contract"));
        assertEquals(
                2,
                objects(result.get("records")).stream()
                        .filter(x -> "concept_mapping".equals(x.get("record_type")))
                        .count());
        String id = TypedIds.concept("concept_leaf", "alpha beta");
        var first = graph.read(r -> r.node(id));
        assertEquals("alpha beta", first.get("node_content"));
        assertEquals(3, terms(first).size());
        finishTyped(
                service,
                "bind_source_concepts",
                typedBind("typed-union", otherSource, "alpha beta", "Another", "synonym"));
        var actual = graph.read(r -> r.node(id));
        assertEquals("typed-create", actual.get("n2_operation_id"));
        assertEquals(4, terms(actual).size());
        assertEquals(4, TypedConcepts.assertions(actual).size());
        assertNotEquals(hash(first), hash(actual));
        assertEquals(1, graph.read(r -> r.find("node_id", id)).size());
        assertEquals(
                id,
                graph.read(r -> TypedIds.lookup(r, "concept_leaf", " alpha beta ").get("node_id")));
        assertNull(graph.read(r -> TypedIds.lookup(r, "concept_leaf", "absent typed body")));
        assertEquals(1, graph.read(r -> r.find("lookup_key", termKey("another", "en"))).size());
        var paths =
                service.handleData(
                        "get_source_concept_paths",
                        m("concept_nodes", List.of(m("ref", "shared", "id", id))),
                        "owner");
        assertNotEquals("error", paths.get("status"), Json.string(paths));
        var branch =
                node(
                        TypedIds.concept("concept_branch", "alpha beta"),
                        "concept_branch",
                        "alpha beta",
                        "typed-composition-fixture");
        branch.put("n2_concept_contract", TypedIds.CONCEPT);
        branch.put("concept_language", "und");
        graph.commit(
                scopedUnit(List.of(branch), List.of(), List.of()),
                graph.read(BulkGraph.Reader::revision));
        parent(nodeId(branch), id, "cause");
        var full =
                service.handleData(
                        "get_source_concept_paths",
                        m("concept_nodes", List.of(m("ref", "shared", "id", id))),
                        "owner");
        assertNotEquals("error", full.get("status"), Json.string(full));
        assertNotEquals(nodeId(branch), id);
        assertEquals(
                nodeId(branch),
                graph.read(r -> TypedIds.lookup(r, "concept_branch", "alpha beta").get("node_id")));
        var legacy = typedBind("typed-no-sense", source, "new body", "x", "synonym");
        objects(legacy.get("new_concepts")).getFirst().put("sense_key", "must-not-override");
        assertEquals(
                "INVALID_REQUEST",
                service.handleData("bind_source_concepts", legacy, "owner").get("code"));
    }

    @Test
    @Order(14)
    void booleanRecallPagesIncomingBindingsAboveTheSingleAdjacencyLimit() {
        String body = "high degree Boolean fixture";
        String concept = TypedIds.concept("concept_leaf", body);
        var expected = new TreeMap<String, String>();
        for (int i = 0; i < 5; i++) {
            String atom = "bounded recall " + i + " π".repeat(300);
            String source = typedSource("page-recall-" + i, atom);
            finishTyped(service, "bind_source_concepts",
                    typedBind("page-bind-" + i, source, body, body, "synonym"));
            String rootText = text(tree("typed", atom, List.of()), "content");
            expected.put(graph.readBooleanTopology(reader -> text(reader.node(source), "n2_source_root")), rootText);
            var topology = graph.readBooleanTopology(reader -> reader.node(source));
            assertFalse(topology.containsKey("node_content"));
        }
        var narrowConfig = new Properties();
        narrowConfig.putAll(config);
        narrowConfig.setProperty("bulk.max-adjacency", "2");
        var narrow = new JanusBulkGraph(storage.graph(), management, narrowConfig);
        assertEquals(expected.size(), narrow.read(reader -> reader.edges(concept, false).size()).intValue());
        try (var recall = new BulkService(narrow, narrowConfig, directory.resolve("bounded-recall"))) {
            var page = recall.handleData(SOURCE_RESULTS,
                    m("search_tree", m("concept_id", concept)), "owner");
            var results = new TreeMap<String, String>();
            while (true) {
                assertNotEquals("error", page.get("status"), Json.string(page));
                for (var row : objects(page.get("records"))) {
                    assertNull(results.put(text(row, "source_id"), text(row, "text")));
                }
                if (!(page.get("next_cursor") instanceof String cursor)) break;
                page = recall.handleData(SOURCE_RESULTS, m("cursor", cursor), "owner");
            }
            assertEquals(true, page.get("results_complete"));
            assertEquals(expected, results);
        }
    }

    @Test
    @Order(14)
    void separateNativeWorkersDeduplicateConceptAndMergeAfterGuardedContention() throws Exception {
        String source = typedSource("typed-concurrency-source", "concurrency context");
        var otherConfig = new Properties();
        otherConfig.setProperty("namespace.primary-prefix", "sol_n2_");
        otherConfig.putAll(config);
        otherConfig.setProperty("bulk.bootstrap-schema", "false");
        var otherGraph =
                new JanusBulkGraph(storage.graph(), management, otherConfig);
        try (var a = new BulkService(graph, config, directory.resolve("typed-worker-a"));
                var b =
                        new BulkService(
                                otherGraph, otherConfig, directory.resolve("typed-worker-b"));
                var threads = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var start = new java.util.concurrent.CountDownLatch(1);
            var ra = typedBind("typed-concurrent-a", source, "shared native body", "A", "synonym");
            var rb = typedBind("typed-concurrent-b", source, "shared native body", "B", "antonym");
            var fa =
                    threads.submit(
                            () -> {
                                start.await();
                                try {
                                    return a.handleData("bind_source_concepts", ra, "owner");
                                } catch (RuntimeException uncertain) {
                                    return m("status", "outcome_unknown");
                                }
                            });
            var fb =
                    threads.submit(
                            () -> {
                                start.await();
                                try {
                                    return b.handleData("bind_source_concepts", rb, "owner");
                                } catch (RuntimeException uncertain) {
                                    return m("status", "outcome_unknown");
                                }
                            });
            start.countDown();
            fa.get();
            fb.get();
            finishTyped(
                    a,
                    "bind_source_concepts",
                    m("operation_id", "typed-concurrent-a", "resume", true));
            finishTyped(
                    b,
                    "bind_source_concepts",
                    m("operation_id", "typed-concurrent-b", "resume", true));
            String id = TypedIds.concept("concept_leaf", "shared native body");
            assertEquals(1, graph.read(r -> r.find("node_id", id)).size());
            assertEquals(3, terms(graph.read(r -> r.node(id))).size());
            assertEquals(3, TypedConcepts.assertions(graph.read(r -> r.node(id))).size());
            assertEquals(
                    1,
                    graph.read(r -> r.edges(source, true)).stream()
                            .filter(e -> id.equals(e.get("in")) && "synonym".equals(e.get("label")))
                            .count());
        }
    }

    @Test
    @Order(15)
    void nativeVocabularyMergeAndBindingsAbortTogether() {
        String source = typedSource("typed-atomic-source", "atomic union context"),
                id = TypedIds.concept("concept_leaf", "alpha beta");
        var before = graph.read(r -> r.node(id));
        var after =
                TypedConcepts.withAssertions(
                        before,
                        vocabulary(List.of(m("term", "must-not-commit", "relation", "synonym"))),
                        "abort-union");
        var set = new LinkedHashMap<String, Object>();
        for (var f : after.entrySet())
            if (!Objects.equals(before.get(f.getKey()), f.getValue()))
                set.put(f.getKey(), f.getValue());
        var edge =
                m("id", Bindings.primaryEdge(source, id, "synonym"), "out", source, "in", id,
                        "label", "synonym", "properties",
                        m("edge_type", "synonym", "source_index", "invalid-integer"));
        var u = scopedUnit(List.of(), List.of(edge), graph.read(r -> checks(r, List.of(source))));
        u.put("concept_contract", TypedIds.CONCEPT);
        u.put(
                "updates",
                List.of(m("id", id, "before_hash", hash(before), "set", set, "after", after)));
        u.put(
                "concept_checks",
                List.of(m("id", id, "node_type", "concept_leaf", "node_content", "alpha beta")));
        u.remove("hash");
        u.put("hash", hash(u));
        assertThrows(
                RuntimeException.class,
                () -> graph.commit(u, graph.read(BulkGraph.Reader::revision)));
        assertEquals(hash(before), hash(graph.read(r -> r.node(id))));
        assertTrue(
                graph.read(r -> r.edges(source, true)).stream()
                        .noneMatch(e -> id.equals(e.get("in"))));
        assertNull(graph.read(r -> r.node(text(u, "receipt"))));
    }

    @Test
    @Order(16)
    void deterministicBindingRepairsEitherMissingHalfAndReplaysAfterReopen() throws Exception {
        var ns = Namespaces.current();
        String target = concept("deterministic acceptance target", null, "concept_leaf");
        String member = concept("deterministic acceptance synonym", null, "concept_leaf");
        String pair = Bindings.pair(target, member);
        String markerOnly = typedSource("ids-marker-only", "marker-only source");
        String edgeOnly = typedSource("ids-edge-only", "edge-only source");
        String occupied = typedSource("ids-occupied", "occupied address source");
        String markerId = Bindings.primaryMarker(markerOnly);
        String edgeOnlyId = Bindings.primaryEdge(edgeOnly, target, "synonym");
        var g = storage.graph().traversal();
        var targetVertex = g.V().has(ns.name("node_id"), target).next();
        nativeVertex("node_id", markerId, "node_type", "_n2_primary_binding",
                "source_id", markerOnly, "concept_id", target, "relation", "synonym");
        nativeEdge(g.V().has(ns.name("node_id"), edgeOnly).next(), "synonym", targetVertex,
                "edge_id", edgeOnlyId, "edge_type", "synonym", "n2_operation_id", "seed-edge-only");
        String occupiedId = Bindings.primaryEdge(occupied, target, "synonym");
        nativeEdge(targetVertex, "occupied_fixture", g.V().has(ns.name("node_id"), member).next(),
                "edge_id", occupiedId, "edge_type", "occupied_fixture");
        JanusBulkGraph.advanceRevision(storage.graph(), ns);
        storage.graph().tx().commit();

        var first = existingBinding("ids-repair-marker", markerOnly, target, "synonym", member);
        var second = existingBinding("ids-repair-edge", edgeOnly, target, "synonym", null);
        var firstRows = records("bind_source_concepts", execute("bind_source_concepts", first));
        var secondRows = records("bind_source_concepts", execute("bind_source_concepts", second));
        assertEquals(Bindings.primaryEdge(markerOnly, target, "synonym"), firstRows.getFirst().get("edge_id"));
        assertEquals(edgeOnlyId, secondRows.getFirst().get("edge_id"));

        // Same operation can be submitted concurrently after restart. The service journals
        // one intent while native readback confirms one physical pair.
        long vertices = physicalCount(false), edges = physicalCount(true);
        service.close();
        management.close();
        storage.close();
        config.setProperty("bulk.bootstrap-schema", "false");
        storage = new BerkeleyDBBackend();
        assertTrue(storage.configure(config));
        management = new JanusManagement(storage.graph(), config);
        graph = new JanusBulkGraph(storage.graph(), management, config);
        service = new BulkService(graph, config, directory.resolve("bulk"));
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            var a = pool.submit(() -> service.handle("bind_source_concepts", first, "owner"));
            var b = pool.submit(() -> service.handle("bind_source_concepts", first, "owner"));
            assertEquals(a.get(), b.get());
            assertEquals(firstRows, records("bind_source_concepts", a.get()));
        }
        for (var entry : List.of(first, second)) {
            assertEquals("complete", execute("bind_source_concepts", entry).get("status"));
            assertEquals("complete", execute("bind_source_concepts", entry).get("status"));
        }
        assertEquals(vertices, physicalCount(false));
        assertEquals(edges, physicalCount(true));
        String originalBinding = text(firstRows.getFirst(), "edge_id");
        var add = existingBinding("ids-repeat-new-operation", markerOnly, target, "synonym", member);
        var rows = records("bind_source_concepts", execute("bind_source_concepts", add));
        assertEquals(originalBinding, rows.getFirst().get("edge_id"));
        execute("bind_source_concepts", add);
        graph.read(r -> {
            for (String source : List.of(markerOnly, edgeOnly)) {
                var bound = Bindings.primary(r, source);
                assertEquals(1, objects(bound.get("edges")).size());
                assertEquals(Bindings.primaryMarker(source), nodeId(obj(bound.get("marker"))));
                assertEquals(1, r.find("node_id", Bindings.primaryMarker(source)).size());
            }
            assertEquals(2, Bindings.assertions(r.edge(originalBinding)).size());
            assertEquals(1, Bindings.assertions(r.edge(edgeOnlyId)).size());
            assertEquals("seed-edge-only", obj(r.edge(edgeOnlyId).get("properties")).get("n2_operation_id"));
            assertEquals(2, Bindings.assertions(r.edge(pair)).size());
            return null;
        });
        var recall = records("get_source_concept_paths", service.handle("get_source_concept_paths",
                m("source_nodes", List.of(m("ref", "accepted", "id", markerOnly))), "owner"));
        assertTrue(recall.stream().anyMatch(row -> originalBinding.equals(row.get("binding_edge_id"))));

        vertices = physicalCount(false);
        edges = physicalCount(true);
        assertBindingConflict("PRIMARY_BINDING_CONFLICT",
                existingBinding("ids-conflict-target", markerOnly, member, "synonym", null));
        assertBindingConflict("PRIMARY_BINDING_CONFLICT",
                existingBinding("ids-conflict-polarity", markerOnly, target, "antonym", null));
        assertBindingConflict("PRIMARY_BINDING_CONFLICT",
                existingBinding("ids-conflict-address", occupied, target, "synonym", null));
        assertBindingConflict("OPERATION_CONFLICT",
                existingBinding("ids-repair-marker", markerOnly, member, "synonym", null));
        assertEquals(vertices, physicalCount(false));
        assertEquals(edges, physicalCount(true));
        assertNull(graph.read(r -> r.node(Bindings.primaryMarker(occupied))));

        // Inspect every physically stored element, including witnesses and receipts.
        g = storage.graph().traversal();
        var nodeIds = g.V().has(ns.name("namespace"), ns.primary).values(ns.name("node_id")).toList();
        var edgeIds = g.E().has(ns.name("namespace"), ns.primary).values(ns.name("edge_id")).toList();
        assertEquals(vertices, nodeIds.size());
        assertEquals(edges, edgeIds.size());
        for (var ids : List.of(nodeIds, edgeIds)) {
            assertTrue(ids.stream().allMatch(id -> id instanceof String s && Namespaces.hashId(s) && ns.owned(s)));
            assertEquals(ids.size(), new HashSet<>(ids).size());
        }
    }

    private long physicalCount(boolean edges) {
        try (var g = storage.graph().traversal()) {
            return (edges ? g.E().count() : g.V().count()).next();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        } finally {
            storage.graph().tx().rollback();
        }
    }

    private Map<String, Object> existingBinding(
            String operation, String source, String target, String relation, String member) {
        return m("language", "und", "operation_id", operation, "assignments", List.of(
                m("ref", "source", "source_id", source, "selections",
                        List.of(m("concept_id", target, "relation", relation)), "synonyms",
                        member == null ? List.of() : List.of(m("concept_id", member)))));
    }

    private void assertBindingConflict(String code, Map<String, Object> request) {
        var reply = service.handle("bind_source_concepts", request, "owner");
        assertEquals(code, reply.get("code"), Json.string(reply));
    }
}
