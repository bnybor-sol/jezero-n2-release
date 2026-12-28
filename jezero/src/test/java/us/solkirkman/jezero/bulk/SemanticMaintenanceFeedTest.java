// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Robyn Kirkman
package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

class SemanticMaintenanceFeedTest {
    private static final String PREFIX = "puppis_", CALLER = "maintainer";
    @TempDir Path directory;

    @Test
    void sourceInventoryContinuesPastIncompleteRootsAndIgnoresReviewState() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter()) {
            var graph = fixture();
            String partial = graph.roots.getFirst();
            String reviewed = graph.roots.getLast();
            graph.nodes.remove(SourceIds.marker(partial));
            graph.nodes.remove(Bindings.primaryMarker(graph.roots.get(1)));
            graph.nodes.put(SemanticMaintenance.reviewId(reviewed, "observed"),
                    m("node_type", "_n2_semantic_review"));

            var config = new Properties();
            config.setProperty("namespace.primary-prefix", PREFIX);
            config.setProperty("bulk.work-visits", "1");
            try (var service = new BulkService(graph, config, directory)) {
                var first = service.handleData(SourceMetadata.LIST_ROOTS, m(), CALLER);
                assertEquals("complete", first.get("status"), Json.string(first));
                assertEquals(List.of(), ids(first));
                var next = m("cursor", text(first, "cursor"));
                assertEquals("INVALID_CURSOR",
                        service.handleData(SourceMetadata.LIST_ROOTS, next, "another-caller").get("code"));

                var second = service.handleData(SourceMetadata.LIST_ROOTS, next, CALLER);
                assertEquals(List.of(graph.roots.get(1)), ids(second));
                graph.revision = uuid();
                var last = service.handleData(SourceMetadata.LIST_ROOTS, m("cursor", text(second, "cursor")), CALLER);
                assertEquals(List.of(m("source_id", reviewed, "source_revision", "content:" + reviewed)),
                        last.get("records"));
                assertNull(last.get("cursor"));
                assertEquals(0, graph.commits);
            }
        }
    }

    @Test
    void hydrationLimitReturnsCursorEvenWhenCompletedWorkProducedNoRows() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter()) {
            var graph = fixture();
            graph.rootsPerRead = 1;
            try (var service = service(graph)) {
                var first = feed(service, m());
                assertEquals(List.of(), first.get("records"));
                var second = feed(service, m("cursor", text(first, "cursor")));
                assertEquals(List.of(graph.roots.get(1)), ids(second));
                var last = feed(service, m("cursor", text(second, "cursor")));
                assertEquals(List.of(graph.roots.get(2)), ids(last));
                assertNull(last.get("cursor"));
            }
        }
    }

    @Test
    void reportsAnOversizedSourceAndContinuesToOtherSources() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter()) {
            var graph = fixture();
            graph.blockedRoot = graph.roots.getFirst();
            try (var service = service(graph)) {
                var first = feed(service, m());
                assertEquals(List.of(), first.get("records"));
                var blocked = objects(first.get("blocked_sources"));
                assertEquals(graph.blockedRoot, blocked.getFirst().get("source_id"));
                assertEquals("WORK_LIMIT", blocked.getFirst().get("code"));
                var last = feed(service, m("cursor", text(first, "cursor")));
                assertEquals(graph.roots.subList(1, 3), ids(last));
                assertNull(last.get("cursor"));
            }
        }
    }

    @Test
    void reviewsReplayAndAnIncompatibleSelectionLeavesTheSourceUnchanged() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter()) {
            var graph = fixture();
            String root = graph.roots.get(1);
            String concept = text(graph.nodes.get(Bindings.primaryMarker(root)), "concept_id");
            try (var service = service(graph)) {
                String initial = revision(service, root);
                var prior = m("operation_id", "prior-review", "source_id", root,
                        "expected_review_revision", initial, "outcome", "reviewed_no_assertions",
                        "assertions", List.of());
                var accepted = service.handleData(SemanticMaintenance.REVIEW, prior, CALLER);
                assertEquals("complete", accepted.get("status"), Json.string(accepted));
                assertFalse(ids(feed(service, m())).contains(root));

                var mismatch = assertThrows(Failure.class,
                        () -> rebind(graph, root, concept, "invalid-selection", "en"));
                assertEquals("CONCEPT_LANGUAGE_MISMATCH", mismatch.code);
                assertFalse(ids(feed(service, m())).contains(root));
                graph.nodes.put(SourceIds.marker(root), SourceIds.markerImage(root, "manifest", "new-writer", "complete"));
                assertNotEquals(initial, revision(service, root));
                assertEquals(accepted, service.handleData(SemanticMaintenance.REVIEW, prior, CALLER));
            }
        }
    }

    private static String revision(BulkService service, String root) {
        return objects(feed(service, m()).get("records")).stream()
                .filter(record -> root.equals(record.get("source_id")))
                .map(record -> text(record, "review_revision"))
                .findFirst().orElseThrow();
    }

    private static void rebind(Fixture graph, String root, String concept, String operation, String language) {
        var request = m("operation_id", operation, "concept_contract", TypedIds.CONCEPT,
                "assignments", List.of(m("ref", "root", "source_id", root,
                        "selections", List.of(m("concept_id", concept, "relation", "synonym", "language", language)))));
        var plan = graph.read(reader -> TypedBindingPlan.prepare(reader, request, operation, Long.MAX_VALUE));
        for (var unit : objects(plan.get("units"))) {
            for (var update : objects(unit.get("updates"))) graph.nodes.put(text(update, "id"), obj(update.get("after")));
            for (var update : objects(unit.get("edge_updates"))) graph.edges.put(text(update, "id"), obj(update.get("after")));
        }
    }

    private BulkService service(Fixture graph) {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", PREFIX);
        return new BulkService(graph, config, directory);
    }

    private static Map<String, Object> feed(BulkService service, Map<String, Object> request) {
        var response = service.handleData(SemanticMaintenance.LIST, request, CALLER);
        assertEquals("complete", response.get("status"), Json.string(response));
        return response;
    }

    private static List<String> ids(Map<String, Object> page) {
        return objects(page.get("records")).stream().map(r -> text(r, "source_id")).toList();
    }

    private static Fixture fixture() {
        var graph = new Fixture();
        String concept = TypedIds.concept("concept_leaf", "topic");
        graph.nodes.put(concept, m("node_id", concept, "node_type", "concept_leaf", "node_content", "topic",
                "n2_concept_contract", TypedIds.CONCEPT, "concept_language", "und"));
        for (String body : List.of("first", "second", "third")) {
            String id = TypedIds.root(body);
            graph.nodes.put(id, m("node_id", id, "node_type", "source_root", "n2_source_root", id,
                    "n2_namespace", SourceIds.SCHEME, "node_content", body));
            graph.nodes.put(SourceIds.marker(id), SourceIds.markerImage(id, "manifest", "writer", "complete"));
            if (id.equals(graph.roots.getFirst())) continue;
            String edge = Bindings.primaryEdge(id, concept, "synonym");
            graph.edges.put(edge, m("id", edge, "label", "synonym", "out", id, "in", concept,
                    "properties", m("edge_type", "synonym", "n2_relation_kind", "primary_binding")));
            String binding = Bindings.primaryMarker(id);
            graph.nodes.put(binding, m("node_id", binding, "node_type", "_n2_primary_binding",
                    "source_id", id, "concept_id", concept, "relation", "synonym"));
        }
        return graph;
    }

    private static final class Fixture extends TypedIdentityTest.NativeFixture {
        private final List<String> roots = List.of("first", "second", "third").stream()
                .map(TypedIds::root).sorted().toList();
        private int rootsPerRead = Integer.MAX_VALUE;
        private String blockedRoot;

        @Override
        public <T> T read(Function<Reader, T> work) {
            return super.read(reader -> work.apply(new Reader() {
                private final HashSet<String> seen = new HashSet<>();

                @Override public String revision() { return reader.revision(); }

                @Override
                public List<String> rootIdsAfter(String after, int limit) {
                    return roots.stream().filter(id -> id.compareTo(after) > 0).limit(limit).toList();
                }

                @Override
                public Map<String, Object> node(String id) {
                    if (id.equals(blockedRoot) || (roots.contains(id) && seen.add(id) && seen.size() > rootsPerRead)) {
                        fail("WORK_LIMIT", "Bulk hydration byte budget exceeded");
                    }
                    return reader.node(id);
                }

                @Override public List<Map<String, Object>> find(String key, String value) {
                    return reader.find(key, value);
                }

                @Override public List<Map<String, Object>> edges(String id, boolean out) {
                    return reader.edges(id, out);
                }

                @Override public Map<String, Object> edge(String id) { return reader.edge(id); }
            }));
        }
    }
}
