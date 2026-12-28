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

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.nio.file.*;
import java.util.*;

class SynonymContractTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
        graph = new TypedIdentityTest.NativeFixture();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    @TempDir Path directory;
    TypedIdentityTest.NativeFixture graph;

    BulkService open(String name, int work) {
        var p = new Properties();
        p.setProperty("namespace.primary-prefix", "sol_n2_");
        p.setProperty("bulk.work-visits", String.valueOf(work));
        p.setProperty("mcp.max-response-bytes", "9472");
        return new BulkService(graph, p, directory.resolve(name), ignored -> {}, false, null, SourceIdentityFixture.CLOCK);
    }

    Map<String, Object> def(String ref, String type, String body) {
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

    Map<String, Object> pick(String ref) {
        return m("new_ref", ref, "relation", "synonym");
    }

    Map<String, Object> syn(String ref) {
        return m("new_ref", ref);
    }

    Map<String, Object> assignment(
            String ref, String id, String concept, List<Map<String, Object>> synonyms) {
        return m(
                "ref",
                ref,
                "source_id",
                id,
                "selections",
                List.of(pick(concept)),
                "synonyms",
                synonyms);
    }

    Map<String, Object> complete(BulkService s, String tool, Map<String, Object> request) {
        var v = s.handleData(tool, request, "owner");
        for (int i = 0; i < 1000 && "partial".equals(v.get("status")); i++)
            v =
                    s.handleData(
                            tool,
                            m("operation_id", request.get("operation_id"), "resume", true),
                            "owner");
        assertEquals("complete", v.get("status"), Json.string(v));
        return v;
    }

    List<Map<String, Object>> pages(BulkService s, Map<String, Object> first) {
        var rows = new ArrayList<>(objects(first.get("records")));
        var v = first;
        for (int i = 0; i < 1000 && v.get("next_cursor") != null; i++) {
            v =
                    s.handleData(
                            "get_source_concept_paths", m("cursor", v.get("next_cursor")), "owner");
            assertNotEquals("error", v.get("status"), Json.string(v));
            rows.addAll(objects(v.get("records")));
        }
        assertNull(v.get("next_cursor"));
        assertTrue(Boolean.TRUE.equals(v.get("results_complete")), Json.string(v));
        return rows;
    }

    Map<String, String> insert(BulkService s, String op, String ref, boolean nested) {
        var ops =
                nested
                        ? List.of(
                                m(
                                        "op",
                                        "push",
                                        "node_ref",
                                        "branch",
                                        "content",
                                        "a clause",
                                        "vocabulary",
                                        List.of(
                                                m(
                                                        "term",
                                                        "clause alias",
                                                        "relation",
                                                        "synonym",
                                                        "language",
                                                        "en"))),
                                m(
                                        "op",
                                        "push",
                                        "node_ref",
                                        "one",
                                        "content",
                                        "hotdogs",
                                        "vocabulary",
                                        List.of(
                                                m(
                                                        "term",
                                                        "frankfurters",
                                                        "relation",
                                                        "synonym",
                                                        "language",
                                                        "en"))),
                                m(
                                        "op",
                                        "sibling",
                                        "node_ref",
                                        "two",
                                        "content",
                                        "hotdogs",
                                        "vocabulary",
                                        List.of(
                                                m(
                                                        "term",
                                                        "frankfurters",
                                                        "relation",
                                                        "synonym",
                                                        "language",
                                                        "en"))),
                                m("op", "pop"),
                                m("op", "pop"))
                        : List.of(
                                m("op", "push", "node_ref", "one", "content", "atom"),
                                m("op", "pop"));
        var result =
                complete(
                        s,
                        "insert_source_trees",
                        m(
                                "language", "und",
                                "operation_id",
                                op,
                                "trees",
                                List.of(
                                        m(
                                                "language", "und",
                                                "tree_ref",
                                                ref,
                                                "content",
                                                "Root " + ref,
                                                "vocabulary",
                                                List.of(
                                                        m(
                                                                "term",
                                                                "root alias",
                                                                "relation",
                                                                "synonym",
                                                                "language",
                                                                "en")),
                                                "operations",
                                                ops))));
        var ids = new LinkedHashMap<String, String>();
        for (var row : objects(result.get("records")))
            if ("mapping".equals(row.get("record_type")))
                ids.put(text(row, "node_ref"), text(row, "id"));
        assertEquals(
                ids.size(),
                objects(result.get("records")).stream()
                        .filter(x -> "candidate_group".equals(x.get("record_type")))
                        .count());
        return ids;
    }

    @Test
    void allLevelsBindOneConceptAndIndexedSynonymExpressionsFindBothTypes() {
        try (var s = open("all", 1000)) {
            var ids = insert(s, "insert", "nested", true);
            assertEquals(4, ids.size());
            var definitions =
                    List.of(
                            def("root", "concept_branch", "root expression"),
                            def("root-alt", "concept_branch", "root alias"),
                            def("clause", "concept_branch", "clause expression"),
                            def("clause-alt", "concept_branch", "clause alias"),
                            def("word", "concept_leaf", "hotdogs"),
                            def("word-alt", "concept_leaf", "frankfurters"),
                            def("word-alt-alias", "concept_leaf", "frankfurters"));
            var request =
                    m(
                            "language", "und",
                            "operation_id",
                            "all-bind",
                            "new_concepts",
                            definitions,
                            "assignments",
                            List.of(
                                    assignment(
                                            "r", ids.get("root"), "root", List.of(syn("root-alt"))),
                                    assignment(
                                            "b",
                                            ids.get("branch"),
                                            "clause",
                                            List.of(syn("clause-alt"))),
                                    assignment(
                                            "l1",
                                            ids.get("one"),
                                            "word",
                                            List.of(
                                                    syn("word"),
                                                    syn("word-alt"),
                                                    syn("word-alt-alias"))),
                                    assignment(
                                            "l2",
                                            ids.get("two"),
                                            "word",
                                            List.of(syn("word-alt")))));
            var result = complete(s, "bind_source_concepts", request);
            assertEquals(
                    4,
                    objects(result.get("records")).stream()
                            .filter(x -> "binding".equals(x.get("record_type")))
                            .count());
            assertEquals(
                    7,
                    objects(result.get("records")).stream()
                            .filter(x -> "concept_mapping".equals(x.get("record_type")))
                            .count());
            assertEquals(
                    3,
                    graph.edges.values().stream()
                            .filter(
                                    e ->
                                            "concept_synonym"
                                                    .equals(
                                                            obj(e.get("properties"))
                                                                    .get("n2_relation_kind")))
                            .count());
            assertTrue(
                    graph.edges.values().stream().noneMatch(e -> e.get("out").equals(e.get("in"))));
            for (String id : ids.values())
                graph.read(
                        r -> {
                            assertNotNull(Bindings.primary(r, id).get("concept_id"));
                            return null;
                        });
            int count = graph.nodes.size();
            complete(s, "bind_source_concepts", request);
            assertEquals(count, graph.nodes.size());
            var inserted =
                    complete(
                            s,
                            "insert_source_trees",
                            m(
                                    "language", "und",
                                    "operation_id",
                                    "again",
                                    "trees",
                                    List.of(
                                            m(
                                                    "language", "und",
                                                    "tree_ref",
                                                    "nested",
                                                    "content",
                                                    "Root nested",
                                                    "vocabulary",
                                                    List.of(
                                                            m(
                                                                    "term",
                                                                    "root alias",
                                                                    "relation",
                                                                    "synonym",
                                                                    "language",
                                                                    "en")),
                                                    "operations",
                                                    List.of(
                                                            m(
                                                                    "op",
                                                                    "push",
                                                                    "node_ref",
                                                                    "branch",
                                                                    "content",
                                                                    "a clause",
                                                                    "vocabulary",
                                                                    List.of(
                                                                            m(
                                                                                    "term",
                                                                                    "clause alias",
                                                                                    "relation",
                                                                                    "synonym",
                                                                                    "language",
                                                                                    "en"))),
                                                            m(
                                                                    "op",
                                                                    "push",
                                                                    "node_ref",
                                                                    "one",
                                                                    "content",
                                                                    "hotdogs"),
                                                            m(
                                                                    "op",
                                                                    "sibling",
                                                                    "node_ref",
                                                                    "two",
                                                                    "content",
                                                                    "hotdogs"),
                                                            m("op", "pop"),
                                                            m("op", "pop"))))));
            var groups =
                    objects(inserted.get("records")).stream()
                            .filter(x -> "candidate_group".equals(x.get("record_type")))
                            .toList();
            assertEquals(4, groups.size());
            for (String ref : List.of("root", "branch")) {
                var group =
                        groups.stream()
                                .filter(g -> ref.equals(g.get("node_ref")))
                                .findFirst()
                                .orElseThrow();
                assertFalse(objects(group.get("candidates")).isEmpty());
                assertEquals(
                        "concept_branch",
                        obj(objects(group.get("candidates")).getFirst().get("concept"))
                                .get("type"));
            }
            assertTrue(Boolean.TRUE.equals(inserted.get("ingestion_complete")));
            var query =
                    s.handleData(
                            "get_source_concept_paths",
                            m(
                                    "concept_nodes",
                                    List.of(
                                            m(
                                                    "ref",
                                                    "alternate",
                                                    "id",
                                                    TypedIds.concept(
                                                            "concept_branch", "en", "clause alias")))),
                            "owner");
            var rows = pages(s, query);
            assertTrue(
                    rows.stream()
                            .filter(x -> "relationship".equals(x.get("record_type")))
                            .filter(x -> "synonym".equals(x.get("kind")))
                            .anyMatch(
                                    x ->
                                            !objects(x.get("assertions")).isEmpty()
                                                    && x.get("creation_operation_id") != null));
            assertTrue(
                    rows.stream()
                            .filter(x -> "source_path".equals(x.get("record_type")))
                            .anyMatch(
                                    x ->
                                            "root".equals(x.get("completion"))
                                                    && objects(x.get("nodes"))
                                                            .getLast()
                                                            .get("id")
                                                            .equals(ids.get("root"))));
        }
    }

    @Test
    void conflictingPrimaryOrMultipleSelectionsNeverReplaceFirstBinding() {
        try (var s = open("primary", 1000)) {
            var ids = insert(s, "src", "primary", false);
            var request =
                    m(
                            "language", "und",
                            "operation_id",
                            "first",
                            "new_concepts",
                            List.of(
                                    def("a", "concept_leaf", "alpha"),
                                    def("b", "concept_leaf", "beta")),
                            "assignments",
                            List.of(
                                    assignment("one", ids.get("one"), "a", List.of(syn("b"))),
                                    assignment("root", ids.get("root"), "b", List.of(syn("a")))));
            complete(s, "bind_source_concepts", request);
            assertEquals(
                    1,
                    graph.edges.values().stream()
                            .filter(
                                    e ->
                                            "concept_synonym"
                                                    .equals(
                                                            obj(e.get("properties"))
                                                                    .get("n2_relation_kind")))
                            .count());
            int nodes = graph.nodes.size(), edges = graph.edges.size();
            var bad =
                    m(
                            "language", "en",
                            "operation_id",
                            "bad",
                            "assignments",
                            List.of(
                                    m(
                                            "ref",
                                            "bad",
                                            "source_id",
                                            ids.get("one"),
                                            "selections",
                                            List.of(
                                                    m(
                                                            "concept_id",
                                                            TypedIds.concept("concept_leaf", "en", "beta"),
                                                            "relation",
                                                            "synonym")))));
            assertEquals(
                    "PRIMARY_BINDING_CONFLICT",
                    s.handleData("bind_source_concepts", bad, "owner").get("code"));
            assertEquals(nodes, graph.nodes.size());
            assertEquals(edges, graph.edges.size());
            var two = new LinkedHashMap<>(bad);
            two.put("operation_id", "two");
            objects(two.get("assignments"))
                    .getFirst()
                    .put(
                            "selections",
                            List.of(
                                    m(
                                            "concept_id",
                                            TypedIds.concept("concept_leaf", "en", "alpha"),
                                            "relation",
                                            "synonym"),
                                    m(
                                            "concept_id",
                                            TypedIds.concept("concept_leaf", "en", "alpha"),
                                            "relation",
                                            "synonym")));
            assertEquals(
                    "INVALID_REQUEST",
                    s.handleData("bind_source_concepts", two, "owner").get("code"));
            assertEquals(edges, graph.edges.size());
        }
    }

    Map<String, String> cyclicFixture(BulkService s) {
        Map<String, String> one = insert(s, "s1", "one", false),
                two = insert(s, "s2", "two", false),
                three = insert(s, "s3", "three", false);
        var defs =
                List.of(
                        def("a", "concept_leaf", "alpha"),
                        def("b", "concept_leaf", "beta"),
                        def("c", "concept_leaf", "gamma"),
                        def("d", "concept_leaf", "delta"),
                        def("r1", "concept_branch", "root one"),
                        def("r2", "concept_branch", "root two"),
                        def("r3", "concept_branch", "root three"));
        complete(
                s,
                "bind_source_concepts",
                m(
                        "language", "und",
                        "operation_id",
                        "cycle",
                        "new_concepts",
                        defs,
                        "assignments",
                        List.of(
                                assignment("r1", one.get("root"), "r1", List.of()),
                                assignment("r2", two.get("root"), "r2", List.of()),
                                assignment("r3", three.get("root"), "r3", List.of()),
                                assignment("a", one.get("one"), "a", List.of(syn("b"), syn("c"))),
                                assignment("d", two.get("one"), "d", List.of(syn("b"), syn("c"))),
                                assignment("b", three.get("one"), "b", List.of(syn("c"))))));
        return mStrings("r1", one.get("root"), "r2", two.get("root"), "r3", three.get("root"));
    }

    Map<String, String> mStrings(String... pairs) {
        var m = new HashMap<String, String>();
        for (int i = 0; i < pairs.length; i += 2) m.put(pairs[i], pairs[i + 1]);
        return m;
    }

    @Test
    void cyclesDiamondsAliasesAndRestartExpandEveryLogicalNodeOnce() {
        Map<String, String> roots;
        Map<String, Object> first;
        try (var s = open("query", 1000)) {
            roots = cyclicFixture(s);
        }
        try (var s = open("query", 1)) {
            first =
                    s.handleData(
                            "get_source_concept_paths",
                            m(
                                    "concept_nodes",
                                    List.of(
                                            m(
                                                    "ref",
                                                    "a",
                                                    "id",
                                                    TypedIds.concept("concept_leaf", "en", "alpha")),
                                            m(
                                                    "ref",
                                                    "alias-a",
                                                    "id",
                                                    TypedIds.concept("concept_leaf", "en", "alpha")),
                                            m(
                                                    "ref",
                                                    "c",
                                                    "id",
                                                    TypedIds.concept("concept_leaf", "en", "gamma"))),
                                    "source_nodes",
                                    List.of(m("ref", "root-seed", "id", roots.get("r2")))),
                            "owner");
            assertNotNull(first.get("next_cursor"));
        }
        try (var s = open("query", 1)) {
            var rows = pages(s, first);
            var expanded = rows.stream().filter(x -> "node".equals(x.get("record_type"))).toList();
            assertEquals(
                    expanded.size(), expanded.stream().map(x -> x.get("id")).distinct().count());
            assertEquals(13, expanded.size());
            for (var path : rows)
                if (path.containsKey("nodes")) {
                    var ids = objects(path.get("nodes")).stream().map(x -> x.get("id")).toList();
                    assertEquals(ids.size(), new HashSet<>(ids).size(), Json.string(path));
                }
            for (String root : roots.values())
                for (String seed : List.of("alpha", "gamma")) {
                    String seedId = TypedIds.concept("concept_leaf", "en", seed);
                    assertTrue(
                            rows.stream()
                                    .filter(x -> "source_path".equals(x.get("record_type")))
                                    .anyMatch(
                                            x ->
                                                    root.equals(x.get("source_node_id"))
                                                            && seedId.equals(
                                                                    obj(x.get("origin")).get("id"))
                                                            && "root".equals(x.get("completion"))),
                            seed + " -> " + root);
                }
            assertTrue(
                    rows.stream()
                            .filter(x -> "recall_path".equals(x.get("record_type")))
                            .anyMatch(
                                    x ->
                                            list(obj(x.get("origin")).get("refs"))
                                                    .equals(List.of("a", "alias-a"))));
            assertTrue(rows.stream().anyMatch(x -> "arrival".equals(x.get("record_type"))));
            assertTrue(rows.stream().noneMatch(x -> "cycle".equals(x.get("reason"))));
        }
    }

    @Test
    void legacyDepthSettingDoesNotTruncatePathsAndWritesLeaveTheCursorUsable() {
        try (var s = open("bounds", 1000)) {
            cyclicFixture(s);
        }
        var props = new Properties();
        props.setProperty("namespace.primary-prefix", "sol_n2_");
        props.setProperty("bulk.max-depth", "2");
        props.setProperty("bulk.work-visits", "1000");
        try (var s = new BulkService(graph, props, directory.resolve("bounds"), ignored -> {}, false, null, SourceIdentityFixture.CLOCK)) {
            var result =
                    s.handleData(
                            "get_source_concept_paths",
                            m(
                                    "concept_nodes",
                                    List.of(
                                            m(
                                                    "ref",
                                                    "a",
                                                    "id",
                                                    TypedIds.concept("concept_leaf", "en", "alpha")))),
                            "owner");
            var rows = pages(s, result);
            assertTrue(rows.stream().noneMatch(row -> "depth".equals(row.get("reason"))));
            assertTrue(rows.stream().anyMatch(row -> "source_path".equals(row.get("record_type"))
                    && "root".equals(row.get("completion"))));
        }
        try (var s = open("changed", 1)) {
            var query =
                    s.handleData(
                            "get_source_concept_paths",
                            m(
                                    "concept_nodes",
                                    List.of(
                                            m(
                                                    "ref",
                                                    "a",
                                                    "id",
                                                    TypedIds.concept("concept_leaf", "en", "alpha")))),
                            "owner");
            String cursor = text(query, "next_cursor");
            assertEquals(
                    "INVALID_CURSOR",
                    s.handleData("get_source_concept_paths", m("cursor", cursor), "other")
                            .get("code"));
            graph.revision = uuid();
            assertNotEquals("error", s.handleData("get_source_concept_paths",
                    m("cursor", cursor), "owner").get("status"));
        }
    }
}
