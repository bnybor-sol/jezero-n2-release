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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

class SourceContractTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    @TempDir Path directory;

    static Map<String, Object> forest(String operation, String text) {
        return m(
                "language", "und",
                "operation_id",
                operation,
                "source_contract",
                SourceIds.SCHEME,
                "trees",
                List.of(
                        m(
                                "language", "und",
                                "tree_ref",
                                "tree",
                                "root_ref",
                                "root",
                                "content",
                                text,
                                "operations",
                                List.of(
                                        m("op", "push", "node_ref", "a", "content", "alpha"),
                                        m("op", "sibling", "node_ref", "b", "content", "beta"),
                                        m("op", "pop")))));
    }

    static class NativeFixture implements BulkGraph {
        Map<String, Map<String, Object>> nodes = new LinkedHashMap<>(),
                edges = new LinkedHashMap<>();
        String revision = uuid();
        int commits;

        @Override
        public synchronized void scanRecallRoots(java.util.function.Consumer<List<String>> sink) {
            sink.accept(
                    nodes.values().stream()
                            .filter(n -> "source_root".equals(type(n)))
                            .map(Bulk::nodeId)
                            .filter(Namespaces.current()::readable)
                            .sorted()
                            .toList());
        }

        public String target() {
            return "fixture";
        }

        public void ready() {}

        public boolean absentReceiptProvesAbort() {
            return true;
        }

        public boolean sourceIdentitiesSupported() {
            return true;
        }

        public synchronized <T> T read(Function<Reader, T> w) {
            return w.apply(
                    new Reader() {
                        public String revision() {
                            return revision;
                        }

                        public Map<String, Object> node(String id) {
                            return nodes.get(id);
                        }

                        public Map<String, Object> edge(String id) {
                            return edges.get(id);
                        }

                        public List<Map<String, Object>> find(String p, String v) {
                            return nodes.values().stream()
                                    .filter(
                                            n ->
                                                    (n.get(p)
                                                                    instanceof
                                                                    java.util.Collection<?> values
                                                            ? values.contains(v)
                                                            : v.equals(n.get(p))))
                                    .toList();
                        }

                        public List<Map<String, Object>> edges(String id, boolean out) {
                            return edges.values().stream()
                                    .filter(e -> id.equals(e.get(out ? "out" : "in")))
                                    .toList();
                        }
                    });
        }

        public void commit(Map<String, Object> u, String rev) {
            throw new UnsupportedOperationException();
        }

        public synchronized void commitSource(Map<String, Object> d, String rev) {
            if (!revision.equals(rev)) throw new BulkService.KnownAbort("SOURCE_CONFLICT", "CAS");
            read(
                    reader -> {
                        SourceDelta.checkPreimages(reader, d);
                        return null;
                    });
            for (var n : objects(d.get("nodes"))) nodes.put(nodeId(n), new LinkedHashMap<>(n));
            for (var e : objects(d.get("edges"))) edges.put(text(e, "id"), new LinkedHashMap<>(e));
            for (var u : objects(d.get("updates")))
                nodes.put(text(u, "id"), new LinkedHashMap<>(obj(u.get("after"))));
            for (var u : objects(d.get("edge_updates")))
                edges.put(text(u, "id"), new LinkedHashMap<>(obj(u.get("after"))));
            for (var e : objects(d.get("edge_deletes"))) edges.remove(text(e, "id"));
            for (var n : objects(d.get("node_deletes"))) nodes.remove(nodeId(n));
            nodes.put(text(d, "receipt"), SourceDelta.receipt(d));
            revision = uuid();
            commits++;
        }
    }

    BulkService service(
            NativeFixture g, Path dir, int work, java.util.function.Consumer<String> fault) {
        var p = new Properties();
        p.setProperty("namespace.primary-prefix", "sol_n2_");
        p.setProperty("bulk.work-visits", Integer.toString(work));
        return new BulkService(g, p, dir, fault, false, null, SourceIdentityFixture.CLOCK);
    }

    Map<String, Object> finish(BulkService s, Map<String, Object> request) {
        var v = s.handleData("insert_source_trees", request, "owner");
        for (int i = 0; i < 200 && Set.of("partial", "in_progress").contains(v.get("status")); i++)
            v =
                    s.handleData(
                            "insert_source_trees",
                            m("operation_id", request.get("operation_id"), "resume", true),
                            "owner");
        assertEquals("complete", v.get("status"), Json.string(v));
        return v;
    }

    @Test
    void aliasesDeduplicateAndIncompatibleDefinitionsPreflight() {
        var g = new NativeFixture();
        try (var s = service(g, directory, 1000, x -> {})) {
            var f = forest("one", "alpha beta");
            var tree = obj(list(f.get("trees")).getFirst());
            var alias = new LinkedHashMap<>(tree);
            alias.put("tree_ref", "alias");
            var v =
                    finish(
                            s,
                            m(
                                    "language", "und",
                                    "operation_id",
                                    "one",
                                    "source_contract",
                                    SourceIds.SCHEME,
                                    "trees",
                                    List.of(tree, alias)));
            assertEquals(
                    6,
                    objects(v.get("records")).stream()
                            .filter(n -> "mapping".equals(n.get("record_type")))
                            .count());
            assertEquals(
                    5,
                    g.nodes.values().stream().filter(n -> type(n).startsWith("source_")).count());
            assertEquals(4, g.edges.size());
            int commits = g.commits;
            finish(s, forest("two", "alpha beta"));
            assertEquals(commits, g.commits);
            var bad = forest("bad", "alpha beta");
            obj(list(obj(list(bad.get("trees")).getFirst()).get("operations")).getFirst())
                    .put("content", "different");
            var result = s.handleData("insert_source_trees", bad, "owner");
            assertEquals("SOURCE_CONFLICT", result.get("code"));
            assertEquals(commits, g.commits);
            assertEquals(
                    "OPERATION_CONFLICT",
                    s.handleData("insert_source_trees", forest("one", "other"), "owner")
                            .get("code"));
        }
    }

    @Test
    void restartEveryNativeWriteAndProgressBoundary() {
        for (String point :
                List.of(
                        "plan_persisted",
                        "before_submission",
                        "after_native_commit",
                        "after_unit_recorded",
                        "after_publication",
                        "before_reply"))
            for (int stop = 1;
                    stop
                            <= (Set.of("plan_persisted", "after_publication", "before_reply")
                                            .contains(point)
                                    ? 1
                                    : 12);
                    stop++) {
                var g = new NativeFixture();
                var counter = new AtomicInteger();
                int at = stop;
                Path dir = directory.resolve(point + stop);
                try (var s =
                        service(
                                g,
                                dir,
                                1000,
                                p -> {
                                    if (point.equals(p) && counter.incrementAndGet() == at)
                                        throw new IllegalStateException("crash");
                                })) {
                    try {
                        s.handleData("insert_source_trees", forest("op", "alpha beta"), "owner");
                    } catch (IllegalStateException expected) {
                    }
                }
                try (var s = service(g, dir, 2, p -> {})) {
                    finish(s, m("operation_id", "op", "resume", true));
                    assertEquals(
                            5,
                            g.nodes.values().stream()
                                    .filter(n -> type(n).startsWith("source_"))
                                    .count());
                    assertEquals(4, g.edges.size());
                }
            }
    }

    @Test
    void incompleteVisibilityNativeReservationAndAppendOnlyResume() {
        var graph = new NativeFixture();
        try (var a = service(graph, directory.resolve("a"), 1, p -> {});
                var b = service(graph, directory.resolve("b"), 1000, p -> {})) {
            a.handleData("insert_source_trees", forest("a", "alpha beta"), "owner");
            String root = SourceIdentityFixture.root("alpha beta", "owner");
            var ids = new HashSet<>(graph.nodes.keySet());
            graph.read(
                    r -> {
                        assertThrows(
                                Failure.class, () -> SourceLifecycle.published(r, r.node(root)));
                        return null;
                    });
            assertEquals(
                    "in_progress",
                    b.handleData("insert_source_trees", forest("b", "alpha beta"), "owner")
                            .get("status"));
            assertEquals(
                    "UNSUPPORTED_OPERATION",
                    a.handleData(
                                    "insert_source_trees",
                                    m("operation_id", "a", "cleanup", true),
                                    "owner")
                            .get("code"));
            finish(a, m("operation_id", "a", "resume", true));
            finish(b, m("operation_id", "b", "resume", true));
            assertTrue(graph.nodes.keySet().containsAll(ids));
            assertEquals(
                    5,
                    graph.nodes.values().stream()
                            .filter(n -> type(n).startsWith("source_"))
                            .count());
            assertEquals(4, graph.edges.size());
        }
    }

    @Test
    void nestedPositionsForestOrderingAndCorruptTopologyConflict() {
        var g = new NativeFixture();
        try (var s = service(g, directory, 1000, x -> {})) {
            var nested =
                    m(
                            "language", "und",
                            "tree_ref",
                            "nested",
                            "content",
                            "nested root",
                            "operations",
                            List.of(
                                    m("op", "push", "node_ref", "branch", "content", "branch"),
                                    m("op", "push", "node_ref", "a", "content", "repeat"),
                                    m("op", "sibling", "node_ref", "b", "content", "repeat"),
                                    m("op", "pop"),
                                    m("op", "pop")));
            var simple = obj(list(forest("x", "other root").get("trees")).getFirst());
            finish(
                    s,
                    m(
                            "language", "und",
                            "operation_id",
                            "ordered",
                            "source_contract",
                            SourceIds.SCHEME,
                            "trees",
                            List.of(nested, simple)));
            int commits = g.commits;
            finish(
                    s,
                    m(
                            "language", "und",
                            "operation_id",
                            "reversed",
                            "source_contract",
                            SourceIds.SCHEME,
                            "trees",
                            List.of(simple, nested)));
            assertEquals(commits, g.commits);
            String root = SourceIdentityFixture.root("nested root", "owner"),
                    branch =
                            TypedIds.child(
                                    "source_branch", TypedIds.child("source_edge", root, 0), 0);
            String a = TypedIds.child("source_leaf", TypedIds.child("source_edge", branch, 0), 0),
                    b = TypedIds.child("source_leaf", TypedIds.child("source_edge", branch, 1), 0);
            assertNotEquals(a, b);
            assertEquals("repeat", g.nodes.get(a).get("node_content"));
            assertEquals("repeat", g.nodes.get(b).get("node_content"));
            var edge =
                    g.edges.values().stream()
                            .filter(e -> a.equals(e.get("in")))
                            .findFirst()
                            .orElseThrow();
            edge.put("in", b);
            var bad =
                    s.handleData(
                            "insert_source_trees",
                            m(
                                    "language", "und",
                                    "operation_id",
                                    "corrupt",
                                    "source_contract",
                                    SourceIds.SCHEME,
                                    "trees",
                                    List.of(nested)),
                            "owner");
            assertEquals("SOURCE_CONFLICT", bad.get("code"));
            assertEquals(commits, g.commits);
        }
    }
}
