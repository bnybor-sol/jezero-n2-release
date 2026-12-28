/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import java.nio.file.Path;
import java.util.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

class CompactWriteTest {
    @TempDir Path directory;

    @Test
    void omittedAndBlankLanguageRejectBeforeEffects() {
        try (var namespace = new Namespaces("sol_n2_", List.of()).enter()) {
            var graph = new TypedIdentityTest.NativeFixture();
            try (var service = open(graph)) {
                var tree = m("tree_ref", "sample", "content", "Missing language",
                        "operations", List.of(m("op", "push", "node_ref", "leaf", "content", "N2"), m("op", "pop")));
                String root = SourceIdentityFixture.root(text(tree, "content"), "owner");
                int nodes = graph.nodes.size();
                for (var language : Arrays.asList(null, "", " ")) {
                    var insert = m("operation_id", "missing-language", "trees", List.of(tree));
                    var bind = m("operation_id", "missing-binding-language", "source_id", root,
                            "bindings", Arrays.asList(true, null));
                    var lookup = m("ref", "one", "term", "N2");
                    if (language != null) for (var request : List.of(insert, bind, lookup))
                        request.put("language", language);
                    assertRejected(service, RootBatches.INSERT, insert);
                    assertRejected(service, RootBatches.BIND, bind);
                    assertRejected(service, LOOKUP_TERMS, m("terms", List.of(lookup)));
                    assertEquals(nodes, graph.nodes.size());
                }
                var invalidBatch = call(service, RootBatches.INSERT, m("batch_id", "missing-batch-language",
                        "batch", List.of(tree)));
                assertEquals("INVALID_REQUEST",
                        obj(objects(invalidBatch.get("results")).getFirst().get("result")).get("code"));
                assertEquals(nodes, graph.nodes.size());

                String unspecified = TypedIds.concept("concept_leaf", "unknown language");
                var original = node(unspecified, "concept_leaf", "unknown language", "und-fixture");
                original.put("n2_concept_contract", TypedIds.CONCEPT);
                original.put("n2_namespace", TypedIds.CONCEPT);
                original.put("concept_language", "und");
                graph.nodes.put(unspecified, TypedConcepts.withAssertions(original,
                        vocabulary(List.of(m("term", "unknown language", "language", "und", "relation", "synonym"))),
                        "und-fixture"));
                for (String language : List.of("en", "und")) {
                    var lookedUp = call(service, LOOKUP_TERMS, m("terms", List.of(
                            m("ref", "und", "term", "unknown language", "language", language))));
                    var group = objects(lookedUp.get("records")).getFirst();
                    assertEquals("und".equals(language), !objects(group.get("candidates")).isEmpty());
                }
            }
        }
    }

    @Test
    void tagsNodeBodiesAndBinds48NodesWithoutSendingPerNodeIds() {
        try (var namespace = new Namespaces("sol_n2_", List.of()).enter()) {
            var graph = new TypedIdentityTest.NativeFixture();
            try (var service = open(graph)) {
                String seedBody = "N2";
                String seed = TypedIds.concept("concept_leaf", "en", seedBody);
                var seedTree = m("tree_ref", "seed", "content", seedBody, "operations",
                        List.of(m("op", "push", "content", "Seed atom"), m("op", "pop")));
                var seedInsert = call(service, RootBatches.INSERT, m("compact", true, "language", "en",
                        "operation_id", "seed-tree", "trees", List.of(seedTree)));
                assertEquals("complete", seedInsert.get("status"), Json.string(seedInsert));
                var seedRoot = text(objects(seedInsert.get("records")).getFirst(), "source_id");
                var seedBind = call(service, RootBatches.BIND, m("language", "en", "operation_id", "seed-bind",
                        "source_id", seedRoot, "bindings", Arrays.asList(true, null)));
                assertEquals("complete", seedBind.get("status"), Json.string(seedBind));

                var operations = new ArrayList<Map<String, Object>>();
                operations.add(m("op", "push", "content", "First clause"));
                operations.add(m("op", "push", "content", "N2"));
                for (int i = 3; i < 48; i++)
                    operations.add(m("op", "sibling", "content", "Distinct source expression " + i));
                operations.add(m("op", "pop"));
                operations.add(m("op", "pop"));
                String exact = "Operator:\nIs N2 accepting requests?\n\nAssistant:\n" + "One diagnostic observation. ".repeat(27);
                var insert = m("operation_id", "compact-turn", "language", "en", "compact", true,
                        "trees", List.of(m("tree_ref", "turn", "content", exact, "operations", operations)));
                var inserted = call(service, RootBatches.INSERT, insert);
                assertEquals("complete", inserted.get("status"), Json.string(inserted));
                assertEquals(true, inserted.get("results_complete"));
                var rows = objects(inserted.get("records"));
                assertEquals(2, rows.size(), Json.string(rows));
                var source = rows.getFirst();
                assertEquals(48, source.get("source_nodes"));
                assertEquals(2, rows.getLast().get("ordinal"));
                assertEquals(List.of(m("id", seed)), rows.getLast().get("candidates"));
                assertFalse(Json.string(inserted).contains("fingerprint"));

                var choices = new ArrayList<>(Collections.<Object>nCopies(48, true));
                choices.set(1, m("source_body", true, "node_type", "concept_branch",
                        "synonyms", List.of("Opening clause")));
                choices.set(2, seed);
                String root = text(source, "source_id");
                var wrong = call(service, RootBatches.BIND, m("operation_id", "wrong-length",
                        "language", "en", "source_id", root, "bindings", List.of(true)));
                assertEquals("INVALID_REQUEST", wrong.get("code"), Json.string(wrong));
                var bind = m("operation_id", "compact-bind", "language", "en", "source_id", root, "bindings", choices);
                var bound = call(service, RootBatches.BIND, bind);
                assertEquals("complete", bound.get("status"), Json.string(bound));
                assertEquals(48L, bound.get("completed_assignments"));
                assertEquals(List.of(), bound.get("records"));
                assertNull(bound.get("next_cursor"));
                assertEquals(bound, call(service, RootBatches.BIND, bind));
                int traffic = Json.bytes(insert) + Json.bytes(inserted) + Json.bytes(bind) + Json.bytes(bound);
                assertTrue(traffic < 9000, () -> "Total insert and bind JSON: " + traffic);
                var found = call(service, SOURCE_RESULTS, m("search_tree", m("concept_id", seed)));
                assertEquals(Set.of(exact, seedBody),
                        new HashSet<>(objects(found.get("records")).stream().map(row -> text(row, "text")).toList()));
            }
        }
    }

    @Test
    void languageQualifiedBindingKeepsHomographsSeparateWithinOneStore() {
        try (var namespace = new Namespaces("sol_n2_", List.of()).enter()) {
            var graph = new TypedIdentityTest.NativeFixture();
            try (var service = open(graph)) {
                var roots = new LinkedHashMap<String, String>();
                for (String lang : List.of("en", "fr", "de")) {
                    String body = "Language fixture " + lang;
                    var inserted = call(service, RootBatches.INSERT, m("operation_id", "lang-source-" + lang,
                            "language", lang, "compact", true, "trees", List.of(
                                    m("tree_ref", "tree", "content", body, "operations",
                                            List.of(m("op", "push", "content", "pain"), m("op", "pop"))))));
                    assertEquals("complete", inserted.get("status"), Json.string(inserted));
                    String root = text(objects(inserted.get("records")).getFirst(), "source_id");
                    roots.put(lang, root);
                    if (lang.equals("de")) continue;
                    var bound = call(service, RootBatches.BIND, m("operation_id", "lang-bind-" + lang,
                            "concept_contract", TypedIds.CONCEPT, "language", lang, "source_id", root,
                            "bindings", Arrays.asList(null, true)));
                    assertEquals("complete", bound.get("status"), Json.string(bound));
                }
                String english = TypedIds.concept("concept_leaf", "en", "pain");
                String french = TypedIds.concept("concept_leaf", "fr", "pain");
                assertEquals(english, TypedIds.concept("concept_leaf", "EN", "pain"));
                assertNotEquals(english, french);
                assertNotEquals(english, TypedIds.concept("concept_leaf", "pain"));
                for (var expected : Map.of("en", english, "fr", french).entrySet()) {
                    var lookup = call(service, LOOKUP_TERMS, m("terms", List.of(m("ref", "pain",
                            "term", "pain", "language", expected.getKey()))));
                    var rows = objects(objects(lookup.get("records")).getFirst().get("candidates"));
                    assertEquals(List.of(m("concept", m("id", expected.getValue(), "type", "concept_leaf",
                            "content", "pain", "language", expected.getKey()))), rows);
                    var recall = call(service, SOURCE_RESULTS, m("search_tree", m("concept_id", expected.getValue())));
                    assertEquals(roots.get(expected.getKey()),
                            objects(recall.get("records")).getFirst().get("source_id"));
                }
                var mismatched = call(service, RootBatches.BIND, m("operation_id", "wrong-language",
                        "concept_contract", TypedIds.CONCEPT, "language", "de",
                        "source_id", roots.get("de"), "bindings", Arrays.asList(null, english)));
                assertEquals("CONCEPT_LANGUAGE_MISMATCH", mismatched.get("code"), Json.string(mismatched));
            }
        }
    }

    private BulkService open(BulkGraph graph) {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty("bulk.atomic-max-bytes", "4000000");
        return new BulkService(graph, config, directory, ignored -> {}, false, null, SourceIdentityFixture.CLOCK);
    }

    private static void assertRejected(BulkService service, String tool, Map<String, Object> input) {
        var result = call(service, tool, input);
        assertEquals("INVALID_REQUEST", result.get("code"), Json.string(result));
        assertTrue(text(result, "message").contains("language"), Json.string(result));
    }

    private static Map<String, Object> call(BulkService service, String tool, Map<String, Object> input) {
        return service.handleData(tool, input, "owner");
    }
}
