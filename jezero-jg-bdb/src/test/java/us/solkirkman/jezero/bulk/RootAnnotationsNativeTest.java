/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;

import static us.solkirkman.jezero.bulk.Bulk.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.api.JanusGraphBackend;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.nio.file.*;
import java.util.*;

/** An independent Puppis installation needs only its own published sources for annotations. */
class RootAnnotationsNativeTest {
    private static final String NS = "puppis_", WRITER = "puppis-fixture";
    @TempDir Path temp;

    @Test
    void sourceOccurrencesSurviveReplayAndRestartWithoutChangingTheRoot() {
        var config = new Properties();
        config.setProperty(Configuration.DIRECTORY, temp.toString());
        config.setProperty("namespace.primary-prefix", NS);
        config.setProperty("janusgraph.storage.directory", temp.resolve("bdb").toString());
        config.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        config.setProperty("bulk.enabled", "true");
        config.setProperty("bulk.bootstrap-schema", "true");
        config.setProperty("bulk.state-directory", temp.resolve("bulk").toString());
        config.setProperty("management.state-directory", temp.resolve("mgmt").toString());
        String body = "Exact body.  🩷\n";
        try (var ns = new Namespaces(NS, List.of()).enter()) {
            String root;
            var insert = m("operation_id", "source-metadata-insert", "language", "en", "compact", true,
                    "trees", List.of(m("tree_ref", "root", "content", body, "operations",
                            List.of(m("op", "push", "node_ref", "atom", "content", "Exact body."), m("op", "pop")),
                            "source_metadata", m("ingestion_origin", m("connector", "fixture"),
                                    "content_origin", m("actor", "speaker", "locator", "fixture:7")))));
            Map<String, Object> backfill;
            List<Map<String, Object>> recorded;
            try (var backend = new JanusGraphBackend()) {
                assertTrue(backend.configure(config));
                root = compactRoot(complete(backend, RootBatches.INSERT, insert));
                assertEquals(root, compactRoot(complete(backend, RootBatches.INSERT, insert)));
                backfill = m("operation_id", "source-metadata-history", "source_id", root,
                    "expected_source_revision", "content:" + root, "occurrence_key", "archive:5",
                    "source_metadata", m("content_timestamp", m("value", "2026-11-28",
                                    "basis", "dated upstream archive", "precision", "day", "estimated", true)));

                var inventory = listRoots(backend);
                assertEquals(NS, inventory.get("namespace"));
                assertEquals(List.of(m("source_id", root, "source_revision", backfill.get("expected_source_revision"))),
                        inventory.get("records"));
                assertNull(inventory.get("cursor"));
                var original = occurrences(backend, root);
                assertEquals(1, original.size());
                var ingestion = obj(original.getFirst().get("ingestion_timestamp"));
                assertEquals("server_publication", ingestion.get("basis"));
                java.time.Instant.parse(text(ingestion, "value"));
                assertEquals("speaker", obj(original.getFirst().get("content_origin")).get("actor"));
                assertEquals("fixture", obj(original.getFirst().get("ingestion_origin")).get("connector"));
                String writer = text(obj(original.getFirst().get("ingestion_origin")), "writer_principal");
                assertEquals(TypedIds.securityPrincipal(NS, WRITER), writer);
                assertNull(original.getFirst().get("content_timestamp"));

                complete(backend, SourceMetadata.BACKFILL, backfill);
                complete(backend, SourceMetadata.BACKFILL, backfill);
                recorded = occurrences(backend, root);
                assertEquals(2, recorded.size());
                assertTrue(recorded.contains(original.getFirst()));
                var history = recorded.stream().filter(row -> "backfill".equals(row.get("kind")))
                        .findFirst().orElseThrow();
                assertNull(history.get("ingestion_timestamp"));
                assertEquals(true, obj(history.get("content_timestamp")).get("estimated"));
                var searchRow = read(backend, Bulk.SOURCE_RESULTS,
                        m("source_nodes", List.of(m("ref", "source", "id", root)))).getFirst();
                assertEquals("fixture:7", searchRow.get("source_locator"));
                assertEquals("speaker", searchRow.get("original_author"));
                assertTrue(searchRow.containsKey("original_timestamp"));
                assertNull(searchRow.get("original_timestamp"));
                var different = new LinkedHashMap<>(backfill);
                different.put("operation_id", "source-metadata-history-conflict");
                different.put("source_metadata", m("content_origin", m("locator", "different")));
                var conflict = backend.semanticMaintenanceOperation(SourceMetadata.BACKFILL, different, WRITER, NS);
                assertEquals("CONFLICT", conflict.get("code"), Json.string(conflict));
                assertEquals(recorded, occurrences(backend, root));
            }
            try (var backend = new JanusGraphBackend()) {
                assertTrue(backend.configure(config));
                assertEquals(recorded, occurrences(backend, root));
                assertEquals(List.of(m("source_id", root, "source_revision", backfill.get("expected_source_revision"))),
                        listRoots(backend).get("records"));
                complete(backend, SourceMetadata.BACKFILL, backfill);
                assertEquals(recorded, occurrences(backend, root));
            }
        }
    }

    private static Map<String, Object> listRoots(JanusGraphBackend backend) {
        return org.junit.jupiter.api.Assertions.assertTimeoutPreemptively(java.time.Duration.ofSeconds(10), () -> {
            Map<String, Object> page;
            do {
                page = backend.semanticMaintenanceOperation(SourceMetadata.LIST_ROOTS, m(), WRITER, NS);
                if ("GRAPH_BUSY".equals(page.get("code"))) Thread.sleep(25);
                else break;
            } while (true);
            assertEquals("complete", page.get("status"), Json.string(page));
            return page;
        });
    }

    private static List<Map<String, Object>> occurrences(JanusGraphBackend backend, String root) {
        var result = backend.dataOperation(SourceMetadata.READ, m("source_id", root), WRITER);
        assertEquals("complete", result.get("status"), Json.string(result));
        assertEquals(root, result.get("source_id"));
        assertEquals("content:" + root, result.get("source_revision"));
        return objects(result.get("occurrences"));
    }

    @Test
    void localSubjectAndGenreSurviveRestartAndDoNotChangePrimaryOrReviewState() {
        var config = new Properties();
        config.setProperty(Configuration.DIRECTORY, temp.toString());
        config.setProperty("namespace.primary-prefix", NS);
        config.setProperty("janusgraph.storage.directory", temp.resolve("bdb").toString());
        config.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        config.setProperty("bulk.enabled", "true");
        config.setProperty("bulk.concept-contract", TypedIds.CONCEPT);
        config.setProperty("bulk.bootstrap-schema", "true");
        config.setProperty("bulk.state-directory", temp.resolve("bulk").toString());
        config.setProperty("management.state-directory", temp.resolve("mgmt").toString());
        String request = "Tell a fable about rainfall.",
                work = "By midnight the clouds had emptied their pockets.",
                other = "The clock rang at midnight.";
        try (var ns = new Namespaces(NS, List.of()).enter()) {
            String root, asked, otherRoot;
            try (var backend = new JanusGraphBackend()) {
                assertTrue(backend.configure(config));
                asked = publish(backend, "request", request);
                root = publish(backend, "work", work);
                otherRoot = publish(backend, "other", other);
            }
            var intent =
                    m(
                            "operation_id",
                            "classify",
                            "source_id",
                            root,
                            "expected_review_revision",
                            "content:" + root,
                            "outcome",
                            "asserted",
                            "concepts",
                            List.of(
                                    m("ref", "genre", "language", "en", "body", "fables"),
                                    m("ref", "subject", "language", "en", "body", "rainfall")),
                            "assertions",
                            List.of(
                                    m(
                                            "kind",
                                            "source_annotation",
                                            "role",
                                            "genre",
                                            "concept",
                                            "genre",
                                            "evidence",
                                            List.of(root, asked)),
                                    m(
                                            "kind",
                                            "source_annotation",
                                            "role",
                                            "subject",
                                            "concept",
                                            "subject",
                                            "evidence",
                                            List.of(root, asked))));
            String genre = TypedIds.concept("concept_leaf", "en", "fables"),
                    subject = TypedIds.concept("concept_leaf", "en", "rainfall");
            var selection = m("search_tree", m("node_type", "source_root", "branches", List.of(
                    m("via", "source_annotation", "role", "genre", "tree", m("concept_id", genre)),
                    m("via", "source_annotation", "role", "subject", "tree", m("concept_id", subject)))));
            for (boolean restart : List.of(false, true)) {
                try (var backend = new JanusGraphBackend()) {
                    assertTrue(backend.configure(config));
                    if (!restart) {
                        var sender =
                                TypedIds.concept(
                                        "concept_leaf", "en", "fixture sender attribution");
                        var direct =
                                m("search_tree", m("concept_id", sender));
                        assertEquals(
                                3,
                                read(backend, SOURCE_RESULTS, direct)
                                        .size()); // Build the index before the annotation.
                        complete(
                                backend,
                                SemanticMaintenance.REVIEW,
                                m(
                                        "operation_id",
                                        "declare-sender",
                                        "source_id",
                                        root,
                                        "expected_review_revision",
                                        "content:" + root,
                                        "outcome",
                                        "asserted",
                                        "assertions",
                                        List.of(
                                                m(
                                                        "kind",
                                                        "source_annotation",
                                                        "role",
                                                        "provenance_concept",
                                                        "concept",
                                                        sender,
                                                        "evidence",
                                                        List.of(root)))));
                        assertEquals(3, read(backend, SOURCE_RESULTS, direct).size());
                        var bad = new LinkedHashMap<>(intent);
                        bad.put("operation_id", "wrong-evidence");
                        bad.put(
                                "assertions",
                                List.of(
                                        m(
                                                "kind",
                                                "source_annotation",
                                                "role",
                                                "genre",
                                                "concept",
                                                "genre",
                                                "evidence",
                                                List.of(asked))));
                        assertFalse(
                                "complete"
                                        .equals(
                                                backend.semanticMaintenanceOperation(
                                                                SemanticMaintenance.REVIEW,
                                                                bad,
                                                                WRITER,
                                                                NS)
                                                        .get("status")));
                    }
                    complete(backend, SemanticMaintenance.REVIEW, intent);
                    var matches = read(backend, SOURCE_RESULTS, selection);
                    long annotationDeadline = System.nanoTime()
                            + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
                    while (matches.isEmpty() && System.nanoTime() < annotationDeadline) {
                        java.util.concurrent.locks.LockSupport.parkNanos(
                                java.util.concurrent.TimeUnit.MILLISECONDS.toNanos(50));
                        matches = read(backend, SOURCE_RESULTS, selection);
                    }
                    assertEquals(
                            List.of(root),
                            matches.stream().map(row -> row.get("source_id")).toList());
                    assertEquals(List.of(root), matches.getFirst().get("matched_root_ids"));
                    var proof =
                            read(
                                    backend,
                                    "get_source_concept_paths",
                                    m("explain_root", root, "concept_nodes", List.of(
                                            m("ref", "genre", "id", genre), m("ref", "subject", "id", subject))));
                    for (String role : List.of("genre", "subject"))
                        assertTrue(
                                proof.stream()
                                        .filter(row -> row.containsKey("annotations"))
                                        .flatMap(row -> objects(row.get("annotations")).stream())
                                        .anyMatch(
                                                a ->
                                                        role.equals(a.get("role"))
                                                                && list(a.get("evidence"))
                                                                        .containsAll(
                                                                                List.of(
                                                                                        asked,
                                                                                        root))
                                                                && list(a.get("external_refs"))
                                                                        .isEmpty()));
                    var exported = new ArrayList<String>();
                    String after = "";
                    long until =
                            System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(15);
                    while (true) {
                        Map<String, Object> page;
                        try {
                            page =
                                    backend.overlayRead(
                                            m("operation", "roots", "after", after, "limit", 2),
                                            null);
                        } catch (Failure pending) {
                            if (!"GRAPH_BUSY".equals(pending.code) || System.nanoTime() > until)
                                throw pending;
                            java.util.concurrent.locks.LockSupport.parkNanos(20_000_000L);
                            continue;
                        }
                        var ids =
                                objects(page.get("records")).stream()
                                        .map(row -> text(row, "id"))
                                        .toList();
                        exported.addAll(ids);
                        if (ids.size() < 2) break;
                        after = ids.getLast();
                    }
                    assertEquals(
                            java.util.stream.Stream.of(asked, root, otherRoot)
                                    .sorted()
                                    .toList(),
                            exported);
                    var annotated =
                            backend.semanticMaintenanceOperation(
                                    SemanticMaintenance.INSPECT,
                                    m(
                                            "source_id",
                                            root,
                                            "expected_review_revision",
                                            "content:" + root),
                                    WRITER,
                                    NS);
                    assertEquals(
                            3,
                            objects(annotated.get("records")).stream()
                                    .filter(
                                            row ->
                                                    "source_annotation"
                                                            .equals(row.get("record_type")))
                                    .count());
                }
            }
        }
    }

    private static List<Map<String, Object>> read(
            JanusGraphBackend b, String tool, Map<String, Object> request) {
        var rows = new ArrayList<Map<String, Object>>();
        do {
            var result = b.dataOperation(tool, request, WRITER);
            assertFalse("error".equals(result.get("status")), Json.string(result));
            rows.addAll(objects(result.get("records")));
            request = result.get("next_cursor") instanceof String next ? m("cursor", next) : null;
        } while (request != null);
        return rows;
    }

    private static String publish(JanusGraphBackend backend, String ref, String body) {
        var insert = m("operation_id", "insert-" + ref, "language", "en", "compact", true,
                "trees", List.of(m("tree_ref", "turn", "content", body, "operations",
                        List.of(m("op", "push", "content", body), m("op", "pop")))));
        String root = compactRoot(complete(backend, RootBatches.INSERT, insert));
        complete(backend, RootBatches.BIND, m("operation_id", "bind-" + ref, "language", "en",
                "source_id", root, "bindings", List.of(m("content", "fixture sender attribution"), true)));
        return root;
    }

    private static String compactRoot(Map<String, Object> outcome) {
        return text(objects(outcome.get("records")).getFirst(), "source_id");
    }

    private static Map<String, Object> complete(JanusGraphBackend b, String tool, Map<String, Object> request) {
        String op = text(request, "operation_id");
        for (int attempt = 0; attempt < 100; attempt++) {
            var r =
                    SemanticMaintenance.isTool(tool)
                            ? b.semanticMaintenanceOperation(tool, request, WRITER, NS)
                            : b.dataOperation(tool, request, WRITER);
            if ("complete".equals(r.get("status"))) return r;
            assertTrue(Set.of("partial", "in_progress").contains(r.get("status")), Json.string(r));
            request = m("operation_id", op, "resume", true);
        }
        return org.junit.jupiter.api.Assertions.fail("Unfinished fixture operation " + op);
    }
}
