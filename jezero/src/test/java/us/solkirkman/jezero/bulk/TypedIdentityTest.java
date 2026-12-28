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
import java.util.concurrent.atomic.AtomicBoolean;

class TypedIdentityTest {
    private static Properties testProperties() {
        var p = new Properties();
        p.setProperty("namespace.primary-prefix", "sol_n2_");
        return p;
    }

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

    static class NativeFixture extends SourceContractTest.NativeFixture {
        @Override
        public synchronized void commit(Map<String, Object> unit, String rev) {
            if (!revision.equals(rev)) throw new BulkService.KnownAbort("CONFLICT", "native CAS");
            read(
                    r -> {
                        for (var check : objects(unit.get("checks"))) {
                            var n = r.node(text(check, "id"));
                            if (n == null || !hash(n).equals(check.get("hash")))
                                throw new BulkService.KnownAbort("CONFLICT", "frozen assertion");
                        }
                        TypedConcepts.validatePreimages(r, unit);
                        for (var n : objects(unit.get("nodes")))
                            if (r.node(nodeId(n)) != null)
                                throw new BulkService.KnownAbort(
                                        "CONFLICT", "native unique node identity");
                        return null;
                    });
            for (var n : objects(unit.get("nodes"))) nodes.put(nodeId(n), new LinkedHashMap<>(n));
            for (var u : objects(unit.getOrDefault("updates", List.of())))
                nodes.put(text(u, "id"), new LinkedHashMap<>(obj(u.get("after"))));
            for (var e : objects(unit.get("edges")))
                if (!Boolean.TRUE.equals(e.get("_existing")))
                    edges.put(text(e, "id"), edgeImage(e));
            for (var u : objects(unit.getOrDefault("edge_updates", List.of())))
                edges.put(text(u, "id"), new LinkedHashMap<>(obj(u.get("after"))));
            nodes.put(
                    text(unit, "receipt"),
                    m(
                            "node_id",
                            unit.get("receipt"),
                            "node_type",
                            "_n2_receipt",
                            "unit_hash",
                            unit.get("hash")));
            revision = uuid();
            commits++;
        }
    }

    BulkService open(NativeFixture g, String path, java.util.function.Consumer<String> fault) {
        return new BulkService(g, testProperties(), directory.resolve(path), fault);
    }

    Map<String, Object> source(String operation, String body) {
        var f = SourceContractTest.forest(operation, body);
        f.remove("source_contract");
        return f;
    }

    List<String> leaves(BulkService s, String op, String body) {
        var result = s.handleData("insert_source_trees", source(op, body), "owner");
        assertEquals("complete", result.get("status"), Json.string(result));
        assertEquals(TypedIds.SOURCE, result.get("source_contract"));
        return objects(result.get("records")).stream()
                .filter(x -> "source_leaf".equals(x.get("node_type")))
                .map(x -> text(x, "id"))
                .toList();
    }

    Map<String, Object> term(String text, String polarity) {
        return m("term", text, "relation", polarity, "language", "en");
    }

    Map<String, Object> bind(
            String op, String source, String body, List<Map<String, Object>> terms) {
        return m(
                "language", "und",
                "operation_id",
                op,
                "new_concepts",
                List.of(m("ref", "concept", "content", body, "vocabulary", terms)),
                "assignments",
                List.of(
                        m(
                                "ref",
                                "source",
                                "source_id",
                                source,
                                "selections",
                                List.of(m("new_ref", "concept", "relation", "synonym")))));
    }

    Map<String, Object> complete(BulkService s, Map<String, Object> request) {
        var result = s.handleData("bind_source_concepts", request, "owner");
        for (int i = 0; i < 10 && "partial".equals(result.get("status")); i++)
            result =
                    s.handleData(
                            "bind_source_concepts",
                            m("operation_id", request.get("operation_id"), "resume", true),
                            "owner");
        assertEquals("complete", result.get("status"), Json.string(result));
        assertEquals(TypedIds.CONCEPT, result.get("concept_contract"));
        return result;
    }

    @Test
    void independentPythonFramingAndCompleteSourceVectors() throws Exception {
        var vectors =
                objects(
                        Json.parse(
                                new String(
                                        getClass()
                                                .getResourceAsStream("/typed-id-vectors.json")
                                                .readAllBytes(),
                                        java.nio.charset.StandardCharsets.UTF_8)));
        for (var v : vectors) {
            try (var scope = new Namespaces(text(v, "prefix"), List.of()).enter()) {
                String body = text(v, "body"),
                        root = TypedIds.root(body),
                        link = TypedIds.child("source_edge", root, 0);
                assertEquals(v.get("concept_leaf"), TypedIds.concept("concept_leaf", body));
                assertEquals(v.get("concept_branch"), TypedIds.concept("concept_branch", body));
                assertEquals(v.get("root"), root);
                assertEquals(v.get("link"), link);
                assertEquals(v.get("leaf"), TypedIds.child("source_leaf", link, 0));
                assertEquals(v.get("branch"), TypedIds.child("source_branch", link, 0));
                assertEquals(v.get("link12"), TypedIds.child("source_edge", root, 12));
                assertNotEquals(root, TypedIds.concept("concept_leaf", body));
                assertEquals(v.get("edge_out"), SourceIds.edge("out", root, link));
                assertEquals(
                        v.get("edge_in"),
                        SourceIds.edge("in", link, TypedIds.child("source_leaf", link, 0)));
                assertEquals(v.get("marker"), SourceIds.marker(root));
                assertEquals(
                        v.get("pair_foreign"),
                        Bindings.pair(text(v, "concept_leaf"), text(v, "foreign_concept")));
                String owner = text(v, "prefix"), foreign = text(v, "foreign_concept");
                String concept = text(v, "concept_leaf"), pair = text(v, "pair_foreign");
                String binding = Bindings.primaryEdge(root, foreign, "synonym");
                assertEquals(pair, Bindings.pair(foreign, concept));
                assertEquals(v.get("pair_marker"), Bindings.pairMarker(pair));
                assertEquals(v.get("primary_binding"), binding);
                assertEquals(v.get("primary_marker"), Bindings.primaryMarker(root));
                assertEquals(v.get("control"), Namespaces.control(owner));
                assertEquals(v.get("source_claim"), SourceIds.claim(text(v, "edge_out")));
                String operation = Bindings.operationScope("target", "principal", "bind_source_concepts", body);
                assertEquals(v.get("operation_scope"), operation);
                assertEquals(v.get("source_receipt"), SourceIds.receipt(operation, body, root));
                assertEquals(v.get("binding_receipt"), Bindings.unitReceipt(operation, List.of(text(v, "leaf"), root)));
                assertEquals(v.get("foreign_vocabulary"), SourceIds.internal("n2-vocabulary-assertion-v1", foreign));
                assertEquals(v.get("raw_vertex"), TypedIds.rawVertex(owner, "concept_edge", body));
                assertEquals(v.get("raw_edge"), TypedIds.rawEdge(owner, "concept_edge", concept, foreign, body));
                assertNotEquals(v.get("raw_edge"), TypedIds.rawEdge(owner, "concept_edge", foreign, concept, body));
                String origin = PathTraversal.originId("source", root);
                String hop = PathTraversal.hopId("binding", root, foreign, binding);
                assertEquals(v.get("recall_origin"), origin);
                assertEquals(v.get("recall_hop"), hop);
                assertEquals(v.get("recall_frontier"), PathTraversal.frontierId(root, foreign, binding, "role_filter"));
                for (String kind : List.of("recall", "concept", "source"))
                    assertEquals(v.get(kind + "_path"), PathTraversal.pathId(
                            "n2-" + kind + "-path-v1", origin, foreign, List.of(m("id", hop))));
                assertEquals(v.get("journal_hash"), hash(body));
            }
        }
        assertNotEquals(TypedIds.hashFields("ab", "c"), TypedIds.hashFields("a", "bc"));
        assertThrows(Failure.class, () -> TypedIds.root("\ud800"));
        assertThrows(Failure.class, () -> TypedIds.storedConceptBody(" \n\t"));
        assertEquals("É  A\nB", TypedIds.storedConceptBody(" \tÉ  A\nB\n "));
        var plan = SourcePlan.prepare(source("typed", "alpha beta"), Long.MAX_VALUE);
        var nodes = objects(objects(plan.get("roots")).getFirst().get("nodes"));
        assertTrue(
                nodes.stream()
                        .anyMatch(
                                n ->
                                        v(
                                                nodeId(n),
                                                "sol_n2_088500115d2684016e281938e92b3c3e07066343ea69966c32730bb02ea6f47b")));
        assertTrue(
                nodes.stream()
                        .anyMatch(
                                n ->
                                        v(
                                                nodeId(n),
                                                "sol_n2_65990e7c4ead1ed197a3fe104cc31d66c7823e9eb0d8d937b79b2429529bc969")));
    }

    boolean v(Object a, Object b) {
        return Objects.equals(a, b);
    }

    @Test
    void previousIdentityContractIsRejectedBeforeEffects() {
        var g = new NativeFixture();
        try (var service = open(g, "reset", x -> {})) {
            var old = source("old", "old root");
            old.put("source_contract", "n2-source-sha256-v1");
            var result = service.handleData("insert_source_trees", old, "owner");
            assertEquals("UNSUPPORTED_CONTRACT", result.get("code"));
            assertTrue(g.nodes.isEmpty());
            leaves(service, "correct", "old root");
            assertEquals(TypedIds.root("old root"), SourceIds.root("old root"));
        }
    }

    @Test
    void aliasesAndVocabularyUnionKeepOneContentIdentityAndOriginalProvenance() {
        var g = new NativeFixture();
        try (var s = open(g, "shared", x -> {})) {
            String source = leaves(s, "sources", "source root").getFirst();
            var request =
                    bind("first", source, " shared concept ", List.of(term("Name", "synonym")));
            var definitions = new ArrayList<>(objects(request.get("new_concepts")));
            definitions.add(
                    m(
                            "ref",
                            "other-alias",
                            "content",
                            "shared concept",
                            "vocabulary",
                            List.of(term("NAME", "antonym"))));
            request.put("new_concepts", definitions);
            var first = complete(s, request);
            assertEquals(
                    2,
                    objects(first.get("records")).stream()
                            .filter(x -> "concept_mapping".equals(x.get("record_type")))
                            .count());
            String id = TypedIds.concept("concept_leaf", "shared concept");
            var original = new LinkedHashMap<>(g.nodes.get(id));
            assertEquals(3, terms(original).size());
            int edges = g.edges.size();
            complete(
                    s,
                    bind("second", source, "shared concept", List.of(term("another", "synonym"))));
            assertEquals(edges, g.edges.size());
            var actual = g.nodes.get(id);
            assertEquals("first", actual.get("n2_operation_id"));
            assertEquals(4, terms(actual).size());
            assertEquals(4, TypedConcepts.assertions(actual).size());
            assertNotEquals(hash(original), hash(actual));
            assertEquals(id, nodeId(actual));
            assertEquals(
                    1,
                    g.nodes.values().stream()
                            .filter(n -> "concept_leaf".equals(n.get("node_type")))
                            .count());
            g.read(
                    r -> {
                        assertSame(actual, TypedIds.lookup(r, "concept_leaf", " shared concept "));
                        assertNull(TypedIds.lookup(r, "concept_leaf", "absent"));
                        return null;
                    });
            assertEquals(first.get("records"), complete(s, request).get("records"));
            var assertions = TypedConcepts.assertions(actual);
            complete(
                    s,
                    bind(
                            "repeated-term",
                            source,
                            "shared concept",
                            List.of(term("another", "synonym"))));
            assertEquals(assertions, TypedConcepts.assertions(g.nodes.get(id)));
            assertFalse(
                    TypedConcepts.assertions(g.nodes.get(id)).stream()
                            .anyMatch(a -> "repeated-term".equals(a.get("operation_id"))));
            var sense = bind("sense-error", source, "new", List.of());
            objects(sense.get("new_concepts")).getFirst().put("sense_key", "forbidden");
            assertEquals(
                    "INVALID_REQUEST",
                    s.handleData("bind_source_concepts", sense, "owner").get("code"));
        }
    }

    @Test
    void lostAcknowledgementSurvivesLaterAdditiveAssertionsWithoutResubmission() {
        var g = new NativeFixture();
        String source;
        try (var s = open(g, "source", x -> {})) {
            source = leaves(s, "sources", "ack root").getFirst();
        }
        var first = bind("first", source, "shared", List.of(term("first", "synonym")));
        var fired = new AtomicBoolean();
        try (var s =
                open(
                        g,
                        "one",
                        p -> {
                            if (p.equals("after_native_commit") && fired.compareAndSet(false, true))
                                throw new IllegalStateException("lost ack");
                        })) {
            assertThrows(
                    IllegalStateException.class,
                    () -> s.handleData("bind_source_concepts", first, "owner"));
        }
        try (var other = open(g, "two", x -> {})) {
            complete(other, bind("second", source, "shared", List.of(term("second", "antonym"))));
        }
        int commits = g.commits;
        try (var s = open(g, "one", x -> {})) {
            complete(s, m("operation_id", "first", "resume", true));
            assertEquals(commits, g.commits);
        }
        assertEquals(3, terms(g.nodes.get(TypedIds.concept("concept_leaf", "shared"))).size());
    }

    @Test
    void provedNativeConflictReplansAdditiveIntentButPreservesFrozenSource() {
        var g = new NativeFixture();
        String source;
        try (var s = open(g, "sources", x -> {})) {
            source = leaves(s, "sources", "race root").getFirst();
        }
        var fired = new AtomicBoolean();
        try (var other = open(g, "other", x -> {});
                var first =
                        open(
                                g,
                                "first",
                                p -> {
                                    if (p.equals("before_submission")
                                            && fired.compareAndSet(false, true))
                                        complete(
                                                other,
                                                bind(
                                                        "other",
                                                        source,
                                                        "same",
                                                        List.of(term("other", "synonym"))));
                                })) {
            var request = bind("first", source, "same", List.of(term("first", "antonym")));
            var result = first.handleData("bind_source_concepts", request, "owner");
            assertEquals("partial", result.get("status"), Json.string(result));
            complete(first, m("operation_id", "first", "resume", true));
            assertEquals(3, terms(g.nodes.get(TypedIds.concept("concept_leaf", "same"))).size());
            assertEquals(
                    1,
                    g.nodes.values().stream()
                            .filter(n -> "concept_leaf".equals(n.get("node_type")))
                            .count());
        }
        var frozen = bind("frozen", source, "same", List.of(term("frozen", "synonym")));
        var once = new AtomicBoolean();
        try (var s =
                open(
                        g,
                        "frozen",
                        p -> {
                            if (p.equals("before_submission") && once.compareAndSet(false, true)) {
                                g.nodes.get(source).put("node_content", "changed");
                                g.revision = uuid();
                            }
                        })) {
            s.handleData("bind_source_concepts", frozen, "owner");
            assertEquals(
                    "CONFLICT",
                    s.handleData(
                                    "bind_source_concepts",
                                    m("operation_id", "frozen", "resume", true),
                                    "owner")
                            .get("code"));
        }
    }

    @Test
    void incompatibleDigestOccupantsAndManagedBodyChangesAreDetected() {
        var g = new NativeFixture();
        try (var s = open(g, "conflicts", x -> {})) {
            String source = leaves(s, "source", "integrity root").getFirst();
            String id = TypedIds.concept("concept_leaf", "intended");
            g.nodes.put(id, node(id, "concept_leaf", "wrong body", "foreign"));
            var result =
                    s.handleData(
                            "bind_source_concepts",
                            bind("wrong", source, "intended", List.of()),
                            "owner");
            assertEquals("CONCEPT_CONFLICT", result.get("code"));
            assertEquals("wrong body", g.nodes.get(id).get("node_content"));
            g.nodes.remove(id);
            complete(s, bind("valid", source, "intended", List.of()));
            g.nodes.get(id).put("node_content", "mutated");
            g.read(
                    r -> {
                        assertThrows(Failure.class, () -> require(r, id, "concept_leaf"));
                        return null;
                    });
            assertEquals(
                    "CONCEPT_CONFLICT",
                    s.handleData(
                                    "get_source_concept_paths",
                                    m("concept_nodes", List.of(m("ref", "c", "id", id))),
                                    "owner")
                            .get("code"));
        }
    }
}
