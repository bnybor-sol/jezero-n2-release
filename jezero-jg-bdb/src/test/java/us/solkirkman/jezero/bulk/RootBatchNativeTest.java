/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.api.JanusGraphBackend;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.jg.api.BerkeleyDBBackend;
import us.solkirkman.jezero.jg.bulk.JanusBulkGraph;
import us.solkirkman.jezero.jg.management.JanusManagement;
import us.solkirkman.jezero.json.Json;

class RootBatchNativeTest {
    private static final String OWNER = "owner";
    @TempDir Path directory;

    @Test
    @Timeout(60)
    void rawReadAndNestedIngestionFinishWhileAnotherNativeReadIsOpen() throws Exception {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty(Configuration.DIRECTORY, directory.toString());
        config.setProperty("janusgraph.storage.directory", "db");
        config.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        config.setProperty("bulk.bootstrap-schema", "true");
        var reading = new CountDownLatch(1);
        var finishRead = new CountDownLatch(1);
        try (var scope = new Namespaces("sol_n2_", List.of()).enter();
                var storage = new BerkeleyDBBackend()) {
            assertTrue(storage.configure(config));
            try (var management = new JanusManagement(storage.graph(), config)) {
                var graph = new JanusBulkGraph(storage.graph(), management, config,
                        "jg:" + Configuration.path(config, "janusgraph.storage.directory"), storage.supportsAtomicWrites());
                var atoms = IntStream.range(0, 40).mapToObj(i -> "atom-%02d".formatted(i)).toList();
                var root = m("ref", "root", "text", String.join(" ", atoms), "is", "concurrent read fixture",
                        "parts", atoms.stream().map(atom -> m("quote", atom)).toList());
                var request = m("batch_id", "nested-planning-read", "language", "en", "roots", List.of(root));
                var rawConfig = new Properties();
                rawConfig.putAll(config);
                rawConfig.setProperty("management.state-directory", directory.resolve("raw-management").toString());
                try (var runtime = BulkService.managed(graph, config, directory.resolve("bulk"));
                        var raw = new JanusGraphBackend(storage.graph());
                        var workers = Executors.newVirtualThreadPerTaskExecutor()) {
                    assertTrue(raw.configure(rawConfig));
                    var inspection = workers.submit(() -> graph.inspect(reader -> {
                        assertNotNull(reader.revision());
                        reading.countDown();
                        try {
                            assertTrue(finishRead.await(35, TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                        return null;
                    }));
                    try {
                        assertTrue(reading.await(10, TimeUnit.SECONDS));
                        var rawRead = workers.submit(() -> raw.executeGremlin("g.V().limit(1).count()"));
                        var ingestion = workers.submit(() -> {
                            var response = runtime.handleData(INGEST, request, OWNER);
                            assertEquals("accepted", response.get("status"), Json.string(response));
                            do {
                                Thread.sleep(20);
                                response = runtime.handleData(
                                        INGEST, m("batch_id", "nested-planning-read", "status", true), OWNER);
                            } while ("in_progress".equals(response.get("status")));
                            return batchFromFirst(runtime, INGEST, response);
                        });
                        assertEquals(1, rawRead.get(10, TimeUnit.SECONDS).size());
                        var rows = ingestion.get(25, TimeUnit.SECONDS);
                        assertEquals(1, rows.size());
                        assertTrue(complete(rows.getFirst()), Json.string(rows));
                        assertEquals(41, result(rows.getFirst()).get("completed_assignments"));
                    } finally {
                        finishRead.countDown();
                    }
                    inspection.get(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    @Test
    @Timeout(240)
    void processesOneHundredRootsWithMixedOutcomesAndPagedResults() throws InterruptedException {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty(Configuration.DIRECTORY, directory.toString());
        config.setProperty("janusgraph.storage.directory", "db");
        config.setProperty("janusgraph.storage.berkeleyje.ext.je.freeDisk", "0");
        config.setProperty("bulk.bootstrap-schema", "true");
        config.setProperty("mcp.max-response-bytes", "13280");
        config.setProperty("mcp.max-request-bytes", "1048576");

        try (var scope = new Namespaces("sol_n2_", List.of()).enter();
                var storage = new BerkeleyDBBackend()) {
            assertTrue(storage.configure(config));

            try (var management = new JanusManagement(storage.graph(), config)) {
                String storageTarget = "jg:" + Configuration.path(config, "janusgraph.storage.directory");
                var graph = new JanusBulkGraph(storage.graph(), management, config,
                        storageTarget, storage.supportsAtomicWrites());
                var journal = directory.resolve("bulk");
                var trees = new ArrayList<Map<String, Object>>();
                for (int i = 0; i < 100; i++) {
                    var operations = i == 40 ? List.of(m("op", "pop")) : List.of(
                            m("op", "push", "node_ref", "phrase", "content", "source batch phrase"),
                            m("op", "push", "node_ref", "leaf", "content", "batch"), m("op", "pop"), m("op", "pop"));
                    trees.add(m("language", "und", "tree_ref", "tree-" + i, "content", body(i), "operations", operations));
                }
                var insert = m("batch_id", "insert-100", "batch", trees);
                List<Map<String, Object>> inserted;
                try (var runtime = BulkService.managed(graph, config, journal)) {
                    inserted = batch(runtime, RootBatches.INSERT, insert);
                    assertEquals(99, inserted.stream().filter(RootBatchNativeTest::complete).count());
                    assertEquals("INVALID_TREE", result(inserted.get(40)).get("code"));
                }
                String sharedRoot = text(inserted.getFirst(), "source_id");
                Map<String, Object> sharedInspection;
                try (var runtime = BulkService.managed(graph, config, journal)) {
                    // Terminal batch selections and their full detail are deliberately retired
                    // after the final page. Graph lifecycle records, not the journal, retain the
                    // compact long-term idempotency boundary.
                    assertEquals("NOT_FOUND", runtime.handleData(RootBatches.INSERT,
                            m("batch_id", "insert-100", "status", true), OWNER).get("code"));
                    assertEquals("NOT_FOUND", runtime.handleData(RootBatches.INSERT,
                            m("batch_id", "insert-100", "status", true), "other").get("code"));

                    var binds = new ArrayList<Map<String, Object>>();
                    for (var row : inserted) {
                        if (!complete(row)) continue;
                        var assignments = new ArrayList<Map<String, Object>>();
                        for (var mapping : objects(result(row).get("records"))) {
                            if (!"mapping".equals(mapping.get("record_type"))) continue;
                            assignments.add(m("ref", mapping.get("node_ref"), "source_id", mapping.get("id"),
                                    "expected_hash", mapping.get("fingerprint"),
                                    "selections", List.of(m("new_ref", "local", "relation", "synonym"))));
                        }
                        int index = ((Number) row.get("index")).intValue();
                        binds.add(m("language", "und", "source_id", index == 3 ? TypedIds.root("different source") : row.get("source_id"),
                                "assignments", assignments, "new_concepts", List.of(m("ref", "local",
                                        "content", index % 2 == 0 ? "shared batch concept" : "concept " + index))));
                    }
                    var bound = batch(runtime, RootBatches.BIND, m("batch_id", "bind-99", "batch", binds));
                    assertEquals("SOURCE_ROOT_MISMATCH", result(bound.get(3)).get("code"));
                    var retryItems = bound.stream()
                            .filter(row -> !complete(row))
                            .filter(row -> "CONFLICT".equals(result(row).get("code")))
                            .peek(row -> assertEquals("none", result(row).get("effects")))
                            .map(row -> binds.get(((Number) row.get("index")).intValue()))
                            .toList();
                    var retried = retryItems.isEmpty() ? List.<Map<String, Object>>of()
                            : batch(runtime, RootBatches.BIND,
                                    m("batch_id", "bind-conflict-retry", "batch", retryItems));
                    assertTrue(retried.stream().allMatch(RootBatchNativeTest::complete), Json.string(retried));
                    assertEquals(98, bound.stream().filter(RootBatchNativeTest::complete).count()
                            + retried.size(), () -> Json.string(bound.stream().filter(row -> !complete(row)).toList()));

                    var listed = new ArrayList<Map<String, Object>>();
                    var cursor = m();
                    do {
                        var page = runtime.handleData(SemanticMaintenance.LIST, cursor, OWNER);
                        assertEquals("complete", page.get("status"), Json.string(page));
                        listed.addAll(objects(page.get("records")));
                        cursor = page.get("cursor") == null ? null : m("cursor", page.get("cursor"));
                    } while (cursor != null);
                    assertEquals(98, listed.size());
                    var inspection = listed.stream().map(item -> m("source_id", item.get("source_id"),
                            "expected_review_revision", item.get("review_revision"))).toList();
                    sharedInspection = inspection.stream()
                            .filter(item -> sharedRoot.equals(item.get("source_id")))
                            .findFirst().orElseThrow();
                    var stale = new LinkedHashMap<>(inspection.get(1));
                    stale.put("expected_review_revision", "stale");
                    var mixed = new ArrayList<>(inspection);
                    mixed.set(1, stale);
                    var inspectionRequest = m("batch", mixed);
                    var firstInspection = runtime.handleData(SemanticMaintenance.INSPECT, inspectionRequest, OWNER);
                    assertNotNull(firstInspection.get("next_cursor"), Json.string(firstInspection));
                    var unrelated = m("batch_id", "inspection-intervening-write", "batch", List.of(
                            m("language", "und", "tree_ref", "intervening", "content", "intervening source",
                                    "operations", List.of(
                                            m("op", "push", "node_ref", "leaf", "content", "intervening atom"),
                                            m("op", "pop")))));
                    assertTrue(batch(runtime, RootBatches.INSERT, unrelated).stream()
                            .allMatch(RootBatchNativeTest::complete));
                    var inspected = batchFromFirst(runtime, SemanticMaintenance.INSPECT, firstInspection);
                    assertEquals(97, inspected.stream().filter(RootBatchNativeTest::complete)
                            .filter(row -> Boolean.TRUE.equals(row.get("root_complete"))).count());
                    assertEquals("REVIEW_CONFLICT", inspected.stream().filter(row -> row.get("index").equals(1))
                            .map(RootBatchNativeTest::result).findFirst().orElseThrow().get("code"));
                    String longRoot = text(inserted.get(50), "source_id");
                    var reconstructed = new StringBuilder();
                    for (var row : inspected) {
                        if (!longRoot.equals(row.get("source_id"))) continue;
                        for (var part : objects(result(row).get("records"))) {
                            if (!longRoot.equals(part.get("id"))) continue;
                            assertEquals(reconstructed.codePointCount(0, reconstructed.length()), part.get("text_offset"));
                            reconstructed.append(part.get("text"));
                        }
                    }
                    assertEquals(body(50), reconstructed.toString());

                    var reviews = new ArrayList<Map<String, Object>>();
                    for (var review : mixed) {
                        var input = new LinkedHashMap<>(review);
                        input.putAll(m("outcome", "reviewed_no_assertions", "assertions", List.of()));
                        reviews.add(input);
                    }
                    String firstRoot = text(inspection.getFirst(), "source_id");
                    String firstConcept = objects(result(inspected.getFirst()).get("records")).stream()
                            .filter(row -> firstRoot.equals(row.get("id")))
                            .map(row -> text(row, "concept_id")).findFirst().orElseThrow();
                    reviews.getFirst().putAll(m("outcome", "asserted",
                            "concepts", List.of(m("ref", "broader", "body", "root batch broader test concept")),
                            "assertions", List.of(m("kind", "category", "narrower", firstConcept,
                                    "broader", "broader", "evidence", List.of(firstRoot)))));
                    var review = m("batch_id", "review-98", "batch", reviews);
                    var outcomes = batch(runtime, SemanticMaintenance.REVIEW, review);
                    assertEquals(97, outcomes.stream().filter(RootBatchNativeTest::complete).count());
                    assertEquals("REVIEW_CONFLICT", result(outcomes.get(1)).get("code"));
                    assertEquals(1, list(result(outcomes.getFirst()).get("witness_ids")).size());
                    var compactedReview = batch(runtime, SemanticMaintenance.REVIEW, review);
                    assertEquals(97, compactedReview.stream().filter(RootBatchNativeTest::complete).count());
                    assertTrue(
                            compactedReview.stream()
                                    .allMatch(
                                            row ->
                                                    Boolean.TRUE.equals(
                                                            result(row)
                                                                    .get("replay_compacted"))));
                    var reviewedDetail = batch(runtime, SemanticMaintenance.INSPECT,
                            m("batch", List.of(inspection.getFirst()))).stream()
                            .flatMap(row -> objects(result(row).get("records")).stream())
                            .toList();
                    var evidenceIds = reviewedDetail.stream()
                            .filter(row -> "source".equals(row.get("record_type")))
                            .map(row -> text(row, "id"))
                            .collect(java.util.stream.Collectors.toSet());
                    var visibleAssertions = reviewedDetail.stream()
                            .filter(row -> "assertion".equals(row.get("record_type")))
                            .toList();
                    assertFalse(visibleAssertions.isEmpty());
                    assertTrue(visibleAssertions.stream().allMatch(row ->
                            list(row.get("evidence")).stream().anyMatch(evidenceIds::contains)));

                    var pending = runtime.handleData(SemanticMaintenance.LIST, m(), OWNER);
                    assertEquals(List.of(listed.get(1)), pending.get("records"));

                    var scanned = new HashSet<String>();
                    graph.scanRoots(scanned::addAll);
                    assertTrue(scanned.contains(firstRoot));

                    // Publication advances the index's data revision while tree observations survive.
                    String before = graph.read(BulkGraph.Reader::revision);
                    String sourceBefore = graph.read(BulkGraph.Reader::sourceObservationRevision);
                    var atom = List.of(m("op", "push", "node_ref", "leaf", "content", "atom"), m("op", "pop"));
                    var append = m("batch_id", "disjoint", "batch", List.of(
                            m("language", "und", "tree_ref", "left", "content", "left append", "operations", atom),
                            m("language", "und", "tree_ref", "right", "content", "right append", "operations", atom)));
                    var appended = batch(runtime, RootBatches.INSERT, append);
                    assertTrue(appended.stream().allMatch(RootBatchNativeTest::complete), Json.string(appended));
                    assertNotEquals(before, graph.read(BulkGraph.Reader::revision));
                    assertEquals(sourceBefore, graph.read(BulkGraph.Reader::sourceObservationRevision));

                    String root = text(appended.getFirst(), "source_id");
                    var binding = m("language", "und", "source_id", root, "assignments", List.of(m(
                            "ref", "assignment", "source_id", root, "selections", List.of(
                                    m("new_ref", "concept", "relation", "synonym")))),
                            "new_concepts", List.of(m("ref", "concept", "content", "left concept")));
                    var changed = batch(runtime, RootBatches.BIND, m("batch_id", "bind-left", "batch", List.of(binding)));
                    assertTrue(complete(changed.getFirst()));
                    assertEquals(sourceBefore, graph.read(BulkGraph.Reader::sourceObservationRevision));
                }
                // A shared concept has far more incoming source bindings than a review
                // can hydrate. The review only needs its own tree and typed assertions.
                var narrowConfig = new Properties();
                narrowConfig.putAll(config);
                narrowConfig.setProperty("bulk.bootstrap-schema", "false");
                narrowConfig.setProperty("bulk.max-adjacency", "32");
                var narrowGraph = new JanusBulkGraph(storage.graph(), management, narrowConfig, storageTarget,
                        storage.supportsAtomicWrites());
                try (var narrow = BulkService.managed(narrowGraph, narrowConfig,
                        journal)) {
                    var shared = batch(narrow, SemanticMaintenance.INSPECT,
                            m("batch", List.of(sharedInspection)));
                    assertTrue(shared.stream().allMatch(RootBatchNativeTest::complete),
                            Json.string(shared));
                    assertTrue(shared.stream().flatMap(row -> objects(result(row).get("records")).stream())
                            .anyMatch(row -> sharedRoot.equals(row.get("id")) && body(0).equals(row.get("text"))));
                }
            }
        }
    }

    private static String body(int index) {
        return "Root batch fixture " + index + (index == 50 ? " 🐌".repeat(8_000) : "");
    }

    private static Map<String, Object> result(Map<String, Object> row) {
        return obj(row.get("result"));
    }

    private static boolean complete(Map<String, Object> row) {
        return "complete".equals(result(row).get("status"));
    }

    private static List<Map<String, Object>> batch(BulkService runtime, String tool, Map<String, Object> request)
            throws InterruptedException {
        var page = runtime.handleData(tool, request, OWNER);
        while ("in_progress".equals(page.get("status"))) {
            assertEquals(false, page.get("resume_required"), Json.string(page));
            Thread.sleep(200);
            page = runtime.handleData(tool, m("batch_id", request.get("batch_id"), "status", true), OWNER);
        }
        return batchFromFirst(runtime, tool, page);
    }

    private static List<Map<String, Object>> batchFromFirst(
            BulkService runtime, String tool, Map<String, Object> first) {
        var page = first;
        var rows = new ArrayList<Map<String, Object>>();
        for (;;) {
            assertTrue(Set.of("complete", "partial").contains(page.get("status")), Json.string(page));
            assertTrue(Json.bytes(page) <= 12000);
            rows.addAll(objects(page.get("results")));
            if (page.get("next_cursor") == null) break;
            page = runtime.handleData(tool, m("cursor", page.get("next_cursor")), OWNER);
        }
        assertEquals(true, page.get("results_complete"));
        return rows;
    }
}
