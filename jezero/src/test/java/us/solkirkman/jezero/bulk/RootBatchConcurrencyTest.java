/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.config.Namespaces;

class RootBatchConcurrencyTest {
    @TempDir Path directory;

    @Test
    @Timeout(20)
    void admitsMoreThanTheDefaultQueueSizeWithUnconstrainedLocalResources() {
        var ns = new Namespaces("sol_n2_", List.of());
        try (var scope = ns.enter()) {
            var graph = new SourceContractTest.NativeFixture() {
                @Override public boolean unconstrainedLocalResources() { return true; }
                @Override public boolean independentManagedWrites() { return true; }
            };
            WriteCoordinator.Engine pending = (tool, request, principal) -> m("status", "in_progress");
            try (var journal = new BulkJournal(directory, graph.target());
                 var service = new RootBatches(graph, journal, ns, pending,
                         (tool, operations, principal) -> {}, 1048576, 1048576, 30000)) {
                for (int i = 0; i < 129; i++) {
                    var result = service.call(RootBatches.INSERT,
                            m("batch_id", "queued-" + i, "async", true, "language", "en", "batch",
                                    List.of(m("tree_ref", "root", "content", "text " + i, "operations", List.of()))),
                            "owner");
                    assertEquals("accepted", result.get("status"), () -> String.valueOf(result));
                }
            }
        }
    }

    @Test
    @Timeout(15)
    void finalizesAReadyReceiptWhileAnEarlierRootAndTheAdmissionLaneWait() throws Exception {
        var ns = new Namespaces("sol_n2_", List.of());
        var store = ns.run(SourceContractTest.NativeFixture::new);
        var olderSubmitted = new CountDownLatch(1);
        var laterSubmitted = new CountDownLatch(1);
        var releaseAdmission = new CountDownLatch(1);
        var laterOperation = new AtomicReference<String>();
        WriteCoordinator.Engine status = (tool, request, principal) -> m("status", "complete");
        WriteCoordinator.Engine admission = (tool, request, principal) -> {
            var tree = objects(request.get("trees")).getFirst();
            if ("older root".equals(tree.get("content"))) {
                olderSubmitted.countDown();
            } else {
                laterOperation.set(text(request, "operation_id"));
                laterSubmitted.countDown();
                try {
                    releaseAdmission.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
            return m("status", "in_progress");
        };
        try (var scope = ns.enter(); var journal = new BulkJournal(directory, store.target());
             var service = new RootBatches(store, journal, ns, status, admission,
                     (tool, operations, principal) -> {}, 1048576, 1048576, 30000)) {
            try {
                for (String which : List.of("older", "later")) {
                    var selection = m("batch_id", which, "async", true, "language", "en",
                            "batch", List.of(m("tree_ref", which, "content", which + " root",
                                    "operations", List.of())));
                    assertEquals("accepted", service.call(RootBatches.INSERT, selection, "owner").get("status"));
                    if (which.equals("older")) assertTrue(olderSubmitted.await(3, TimeUnit.SECONDS));
                }
                assertTrue(laterSubmitted.await(4, TimeUnit.SECONDS));
                service.childCompleted(new WriteCoordinator.BatchCompletion(
                        laterOperation.get(), m("status", "complete")));
                var query = m("batch_id", "later", "status", true);
                while (!"complete".equals(service.call(RootBatches.INSERT, query, "owner").get("status")))
                    Thread.sleep(10);
                assertEquals("in_progress", service.call(RootBatches.INSERT,
                        m("batch_id", "older", "status", true), "owner").get("status"));
            } finally {
                releaseAdmission.countDown();
            }
        }
    }

    @Test
    @Timeout(20)
    void singleRootPolicyPreservesAnAlreadyAcceptedFlatBatch() {
        var ns = new Namespaces("sol_n2_", List.of());
        try (var scope = ns.enter(); var journal = new BulkJournal(directory, "fixture")) {
            var store = new SourceContractTest.NativeFixture();
            WriteCoordinator.Engine pending = (tool, request, principal) -> m("status", "in_progress");
            var trees = List.of(m("tree_ref", "a", "content", "root A", "operations", List.of()),
                    m("tree_ref", "b", "content", "root B", "operations", List.of()));
            var legacy = m("batch_id", "legacy", "async", true, "language", "en", "batch", trees);
            try (var previous = new RootBatches(store, journal, ns, pending, pending,
                    (tool, operations, principal) -> {}, 1048576, 1048576, 30000, false, SourceIdentityFixture.CLOCK)) {
                assertEquals("accepted", previous.call(RootBatches.INSERT, legacy, "owner").get("status"));
            }
            try (var current = new RootBatches(store, journal, ns, pending, pending,
                    (tool, operations, principal) -> {}, 1048576, 1048576, 30000, true, SourceIdentityFixture.CLOCK)) {
                current.recoverAsync();
                assertEquals(2, current.call(RootBatches.INSERT,
                        m("batch_id", "legacy", "status", true), "owner").get("selected_roots"));
                assertEquals("accepted", current.call(RootBatches.INSERT, legacy, "owner").get("status"));
                assertEquals("MULTI_ROOT_WRITE", current.call(RootBatches.INSERT,
                        m("batch_id", "new", "async", true, "language", "en", "batch", trees), "owner").get("code"));
                assertEquals("NOT_FOUND", current.call(RootBatches.INSERT,
                        m("batch_id", "new", "status", true), "owner").get("code"));
                assertEquals("accepted", current.call(RootBatches.INSERT,
                        m("batch_id", "single", "async", true, "language", "en", "batch", List.of(trees.getFirst())),
                        "owner").get("status"));
            }
        }
    }

    @Test
    @Timeout(12)
    void independentInsertPassesSlowBindWhileItsOwnBindWaits() throws Exception {
        var ns = new Namespaces("sol_n2_", List.of());
        var store = ns.run(SourceContractTest.NativeFixture::new);
        var entered = new CountDownLatch(1);
        var finish = new CountDownLatch(1);
        var inserted = new CountDownLatch(1);
        var laterBound = new CountDownLatch(1);
        try (var scope = ns.enter(); var journal = new BulkJournal(directory, store.target())) {
            String slow = TypedIds.root("existing root");
            String fresh = SourceIdentityFixture.root("independent new root", "owner");
            WriteCoordinator.Engine engine = (tool, req, principal) -> {
                if (req.containsKey("status")) return m("status", "complete");
                if (RootBatches.INSERT.equals(tool)) inserted.countDown();
                else if (slow.equals(req.get("source_root_id"))) {
                    entered.countDown();
                    try {
                        finish.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return m("status", "in_progress");
                    }
                } else laterBound.countDown();
                return m("status", "complete");
            };
            try (var service = new RootBatches(store, journal, ns, engine, engine,
                    (tool, operations, principal) -> {}, 1048576, 1048576, 30000, false, SourceIdentityFixture.CLOCK)) {
                assertEquals("accepted", service.call(RootBatches.BIND,
                        m("batch_id", "slow", "async", true, "language", "en", "batch",
                                List.of(m("source_id", slow, "bindings", List.of(true)))), "owner").get("status"));
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                assertEquals("accepted", service.call(RootBatches.INSERT,
                        m("batch_id", "insert", "async", true, "language", "en", "batch",
                                List.of(m("tree_ref", "new", "content", "independent new root", "operations", List.of()))),
                        "owner").get("status"));
                assertEquals("accepted", service.call(RootBatches.BIND,
                        m("batch_id", "dependent", "async", true, "language", "en", "after_insert_batch", "insert",
                                "batch", List.of(m("source_id", fresh, "bindings", List.of(true)))), "owner").get("status"));
                try {
                    assertTrue(inserted.await(2, TimeUnit.SECONDS));
                    assertEquals(1, laterBound.getCount());
                } finally {
                    finish.countDown();
                }
                assertTrue(laterBound.await(3, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    @Timeout(16)
    void bindsReadySiblingWhileOtherInsertIsPendingAndReportsOnlyItsOwnFailure() throws Exception {
        var ns = new Namespaces("sol_n2_", List.of());
        try (var scope = ns.enter();
                var journal = new BulkJournal(directory, "fixture")) {
            String slow = SourceIdentityFixture.root("slow sibling", "owner");
            String fast = SourceIdentityFixture.root("fast sibling", "owner");
            String failed = SourceIdentityFixture.root("failed sibling", "owner");
            var finishSlow = new AtomicBoolean();
            var fastBound = new CountDownLatch(1);
            var attempted = new ConcurrentLinkedQueue<String>();
            WriteCoordinator.Engine enqueue = (tool, request, principal) -> {
                if (RootBatches.INSERT.equals(tool)) {
                    String body = text(objects(request.get("trees")).getFirst(), "content");
                    if (body.equals("slow sibling") && !finishSlow.get()) return m("status", "in_progress");
                    if (body.equals("failed sibling"))
                        return m("status", "error", "code", "SOURCE_CONFLICT", "message", "failed insert");
                } else {
                    String id = text(request, "source_root_id");
                    attempted.add(id);
                    if (fast.equals(id)) fastBound.countDown();
                }
                return m("status", "complete");
            };
            WriteCoordinator.Engine status = (tool, request, principal) -> m("status", "complete");
            try (var service = new RootBatches(new SourceContractTest.NativeFixture(), journal, ns,
                    status, enqueue, (tool, operations, principal) -> {}, 1048576, 1048576, 30000, false, SourceIdentityFixture.CLOCK)) {
                var trees = List.of(
                        m("tree_ref", "slow", "content", "slow sibling", "operations", List.of()),
                        m("tree_ref", "fast", "content", "fast sibling", "operations", List.of()),
                        m("tree_ref", "failed", "content", "failed sibling", "operations", List.of()));
                assertEquals("accepted", service.call(RootBatches.INSERT,
                        m("batch_id", "mixed-insert", "async", true, "language", "en", "batch", trees),
                        "owner").get("status"));
                assertEquals("accepted", service.call(RootBatches.BIND,
                        m("batch_id", "mixed-bind", "async", true, "after_insert_batch", "mixed-insert",
                                "language", "en", "batch", List.of(
                                        m("source_id", slow, "bindings", List.of(true)),
                                        m("source_id", fast, "bindings", List.of(true)),
                                        m("source_id", failed, "bindings", List.of(true)))),
                        "owner").get("status"));
                assertTrue(fastBound.await(6, TimeUnit.SECONDS));
                assertEquals(List.of(fast), List.copyOf(attempted));
                assertEquals("in_progress", service.call(RootBatches.INSERT,
                        m("batch_id", "mixed-insert", "status", true), "owner").get("status"));
                finishSlow.set(true);
                Map<String, Object> result;
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(7);
                do {
                    result = service.call(RootBatches.BIND, m("batch_id", "mixed-bind", "status", true), "owner");
                    if ("complete".equals(result.get("status"))) break;
                    Thread.sleep(25);
                } while (System.nanoTime() < deadline);
                assertEquals("complete", result.get("status"));
                var rows = objects(result.get("results"));
                assertEquals(List.of(slow, fast, failed), rows.stream().map(row -> row.get("source_id")).toList());
                assertEquals("DEPENDENCY_FAILED", obj(rows.get(2).get("result")).get("code"));
                assertEquals(List.of(fast, slow), List.copyOf(attempted));
            }
        }
    }

    @Test
    void terminalRowsRetireChildrenAndBatchSelection() {
        var ns = new Namespaces("sol_n2_", List.of());
        var store = ns.run(() -> new SourceContractTest.NativeFixture());
        var retired = new ArrayList<String>();
        WriteCoordinator.Engine engine =
                (tool, request, principal) -> m("status", "complete", "records", List.of());
        var input = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 3; i++)
            input.add(
                    m(
                            "language", "und",
                            "tree_ref", "retire-" + i,
                            "content", "retire root " + i,
                            "operations", List.of()));
        try (var scope = ns.enter();
                var journal = new BulkJournal(directory, store.target());
                var service =
                        new RootBatches(
                                store,
                                journal,
                                ns,
                                engine,
                                (tool, operations, principal) -> retired.addAll(operations),
                                1048576,
                                1048576,
                                30000)) {
            var result =
                    service.call(
                            RootBatches.INSERT,
                            m("batch_id", "retire", "batch", input),
                            "owner");
            assertEquals("complete", result.get("status"));
            assertEquals(3, retired.size());
            assertEquals(
                    "NOT_FOUND",
                    service.call(
                                    RootBatches.INSERT,
                                    m("batch_id", "retire", "status", true),
                                    "owner")
                            .get("code"));
        }
    }

    @Test
    @Timeout(40)
    void independentInspectionsProgressWhileTheWriteBatchIsFull() throws Exception {
        int cores = Runtime.getRuntime().availableProcessors();
        var ns = new Namespaces("sol_n2_", List.of());
        try (var scope = ns.enter(); var callers = Executors.newVirtualThreadPerTaskExecutor();
                var journal = new BulkJournal(directory, "fixture")) {
            var full = new CountDownLatch(cores);
            var release = new CountDownLatch(1);
            var running = new AtomicInteger();
            var peak = new AtomicInteger();
            var inspections = new CountDownLatch(cores);
            var inspectRelease = new CountDownLatch(1);
            var engine = (WriteCoordinator.Engine) (tool, request, principal) -> {
                if (request.containsKey("status")) return m("status", "complete");
                assertEquals("sol_n2_", Namespaces.current().primary);
                assertEquals("owner", principal);
                boolean inspect = SemanticMaintenance.INSPECT.equals(tool);
                peak.accumulateAndGet(running.incrementAndGet(), Math::max);
                try {
                    (inspect ? inspections : full).countDown();
                    assertTrue((inspect ? inspectRelease : release).await(15, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                } finally {
                    running.decrementAndGet();
                }
                return m("status", "complete");
            };
            try (var writes = new RootBatches(new SourceContractTest.NativeFixture(), journal, ns,
                         engine, (tool, operations, principal) -> {}, 1048576, 1048576, 30000);
                    var reads = new RootBatches(new SourceContractTest.NativeFixture(), journal, ns,
                         engine, (tool, operations, principal) -> {}, 1048576, 1048576, 30000)) {
                var selection = new ArrayList<Map<String,Object>>();
                var trees = new ArrayList<Map<String,Object>>();
                for (int i = 0; i < cores; i++) {
                    String body = "root " + i;
                    trees.add(m("language", "und", "tree_ref", "t" + i, "content", body, "operations", List.of()));
                    selection.add(m("source_id", TypedIds.root(body), "expected_review_revision", "revision"));
                }
                var insert = m("batch_id", "write", "batch", trees);
                try {
                    var writing = callers.submit(() -> ns.run(() -> writes.call(RootBatches.INSERT, insert, "owner")));
                    assertTrue(full.await(8, TimeUnit.SECONDS));
                    var reading = callers.submit(() -> ns.run(() -> reads.call(SemanticMaintenance.INSPECT,
                            m("batch", selection), "owner")));
                    assertTrue(inspections.await(8, TimeUnit.SECONDS));
                    assertEquals(cores * 2, peak.get());
                    // The write remains accepted after the synchronous response budget expires.
                    assertEquals("in_progress", writing.get().get("status"));
                    release.countDown();
                    inspectRelease.countDown();
                    var rows = objects(reading.get().get("results"));
                    for (int i = 0; i < cores; i++) {
                        assertEquals(selection.get(i).get("source_id"), rows.get(i).get("source_id"));
                        assertEquals(i, rows.get(i).get("index"));
                    }
                    assertEquals("complete", writes.call(RootBatches.INSERT, insert, "owner").get("status"));
                } finally {
                    release.countDown();
                    inspectRelease.countDown();
                }
            }
        }
    }

    @Test
    @Timeout(15)
    void providerBindingLimitDoesNotSerializeInspections() throws Exception {
        int cores = Runtime.getRuntime().availableProcessors();
        var ns = new Namespaces("sol_n2_", List.of());
        var running = new AtomicInteger();
        var peak = new AtomicInteger();
        WriteCoordinator.Engine engine = (tool, request, principal) -> {
            peak.accumulateAndGet(running.incrementAndGet(), Math::max);
            try {
                Thread.sleep(15);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            } finally {
                running.decrementAndGet();
            }
            return m("status", "complete");
        };
        var bindings = new ArrayList<Map<String, Object>>();
        var selection = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < Math.max(2, cores); i++) {
            String body = "provider-limit-" + i;
            String source = TypedIds.hashFieldsFor("sol_n2_", "source_root", body);
            bindings.add(m("language", "und", "source_id", source, "assignments", List.of(),
                    "new_concepts", List.of()));
            selection.add(m("source_id", source,
                    "expected_review_revision", "r"));
        }
        try (var scope = ns.enter()) {
            var store = new SourceContractTest.NativeFixture() {
                @Override public int rootWriteConcurrency() { return 1; }
            };
            try (var journal = new BulkJournal(
                            directory.resolve("provider-limit"), store.target());
                    var service = new RootBatches(
                            new ManagedGraph(store, ns, journal, new Object(), null),
                            journal, ns, engine,
                            (tool, operations, principal) -> {}, 1048576, 1048576, 30000)) {
                assertEquals("complete", service.call(RootBatches.BIND,
                        m("batch_id", "writes", "batch", bindings), "owner").get("status"));
                assertEquals(1, peak.get());
                peak.set(0);
                assertEquals("complete", service.call(SemanticMaintenance.INSPECT,
                        m("batch", selection), "owner").get("status"));
                assertTrue(peak.get() > 1 || cores == 1);
            }
        }
    }

    @Test
    @Timeout(15)
    void resumesOnlyUnsettledChildrenAfterRestart() {
        var ns = new Namespaces("sol_n2_", List.of());
        var store = ns.run(() -> new SourceContractTest.NativeFixture());
        var attempts = new ConcurrentHashMap<String, Integer>();
        var retry = new AtomicBoolean();
        WriteCoordinator.Engine engine = (tool, request, principal) -> {
            if (request.containsKey("status")) return m("status", "complete");
            String tree = text(objects(request.get("trees")).getFirst(), "tree_ref");
            attempts.merge(tree, 1, Integer::sum);
            if (tree.equals("t0") && !retry.get()) return m("status", "in_progress");
            if (tree.equals("t1")) return m("status", "conflict");
            return m("status", "complete");
        };
        var input = new ArrayList<Map<String,Object>>();
        for (int i = 0; i < 8; i++)
            input.add(m("language", "und", "tree_ref", "t" + i, "content", "resume " + i, "operations", List.of()));
        try (var scope = ns.enter()) {
            try (var journal = new BulkJournal(directory, store.target());
                    var service = new RootBatches(store, journal, ns, engine, engine,
                            (tool, operations, principal) -> {}, 1048576, 1048576, 30000, false, SourceIdentityFixture.CLOCK)) {
                var result = service.call(RootBatches.INSERT, m("batch_id", "restart", "batch", input), "owner");
                assertEquals("in_progress", result.get("status"));
                assertEquals(true, result.get("resume_required"));
                int expected = Runtime.getRuntime().availableProcessors() > 1 ? 7 : 0;
                assertEquals(expected, result.get("processed_roots"));
            }
            retry.set(true);
            try (var journal = new BulkJournal(directory, store.target());
                    var service = new RootBatches(store, journal, ns, engine, engine,
                            (tool, operations, principal) -> {}, 1048576, 1048576, 30000, false, SourceIdentityFixture.CLOCK)) {
                var result = service.call(RootBatches.INSERT, m("batch_id", "restart", "resume", true), "owner");
                assertEquals("complete", result.get("status"));
                var rows = objects(result.get("results"));
                assertEquals(input.size(), rows.size());
                assertEquals("conflict", obj(rows.get(1).get("result")).get("status"));
                for (int i = 0; i < input.size(); i++)
                    assertEquals(i == 0 ? 2 : 1, attempts.get("t" + i));
            }
        }
    }

    @Test
    @Timeout(15)
    void acceptsWithoutWaitingAndRecoversAnUnstartedDependentBind() throws Exception {
        var ns = new Namespaces("sol_n2_", List.of());
        var store = ns.run(SourceContractTest.NativeFixture::new);
        var entered = new CountDownLatch(1);
        var originalChild = new AtomicReference<String>();
        var calls = new CopyOnWriteArrayList<String>();
        try (var scope = ns.enter(); var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            String root = SourceIdentityFixture.root("queued source", "owner");
            String failedRoot = SourceIdentityFixture.root("queued source that conflicts", "owner");
            var insert = m("batch_id", "insert", "async", true, "language", "en", "batch", List.of(
                    m("tree_ref", "success", "content", "queued source", "operations", List.of()),
                    m("tree_ref", "failure", "content", "queued source that conflicts", "operations", List.of())));
            var bind = m("batch_id", "bind", "async", true, "language", "en", "after_insert_batch", "insert",
                    "batch", List.of(m("source_id", root, "bindings", List.of(true)),
                            m("source_id", failedRoot, "bindings", List.of(true))));
            WriteCoordinator.Engine blocked = (tool, req, principal) -> {
                assertEquals(RootBatches.INSERT, tool);
                originalChild.set(text(req, "operation_id"));
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException expected) {
                    Thread.currentThread().interrupt();
                }
                return m("status", "in_progress");
            };
            try (var journal = new BulkJournal(directory, store.target());
                    var service = new RootBatches(store, journal, ns, blocked, blocked,
                            (tool, operations, principal) -> {}, 1048576, 1048576, 30000, false, SourceIdentityFixture.CLOCK)) {
                service.recoverAsync();
                var accepted = callers.submit(() -> ns.run(() -> service.call(RootBatches.INSERT, insert, "owner")));
                assertEquals("accepted", accepted.get(1, TimeUnit.SECONDS).get("status"));
                assertTrue(entered.await(2, TimeUnit.SECONDS));
                assertEquals(List.of(root, failedRoot), accepted.get().get("source_ids"));
                assertEquals("NOT_FOUND", service.call(RootBatches.BIND, bind, "other").get("code"));
                assertEquals("accepted", service.call(RootBatches.BIND, bind, "owner").get("status"));
                assertEquals("in_progress", service.call(RootBatches.BIND,
                        m("batch_id", "bind", "status", true), "owner").get("status"));
            }

            WriteCoordinator.Engine recovered = (tool, req, principal) -> {
                if (req.containsKey("status")) return m("status", "complete", "records", List.of());
                if (RootBatches.INSERT.equals(tool)) {
                    String tree = text(objects(req.get("trees")).getFirst(), "tree_ref");
                    calls.add(tree);
                    if (tree.equals("failure")) return RootBatches.error("CONFLICT", "test conflict");
                    assertEquals(originalChild.get(), req.get("operation_id"));
                } else {
                    assertEquals(root, req.get("source_root_id"));
                    calls.add("bind");
                }
                return m("status", "complete", "records", List.of());
            };
            try (var journal = new BulkJournal(directory, store.target());
                    var service = new RootBatches(store, journal, ns, recovered,
                            (tool, operations, principal) -> {}, 1048576, 1048576, 30000)) {
                service.recoverAsync();
                var status = m("batch_id", "bind", "status", true);
                Map<String, Object> result;
                do {
                    Thread.sleep(20);
                    result = service.call(RootBatches.BIND, status, "owner");
                } while ("in_progress".equals(result.get("status")));
                assertEquals("complete", result.get("status"));
                var rows = objects(result.get("results"));
                assertEquals("complete", obj(rows.getFirst().get("result")).get("status"));
                assertEquals("DEPENDENCY_FAILED", obj(rows.get(1).get("result")).get("code"));
                assertEquals(List.of("success", "failure", "bind"), calls);
                assertEquals("accepted", service.call(RootBatches.BIND, bind, "owner").get("status"));
                assertEquals("complete", service.call(RootBatches.BIND, status, "owner").get("status"));
                var changed = new LinkedHashMap<>(bind);
                changed.put("compact", true);
                assertEquals("OPERATION_CONFLICT", service.call(RootBatches.BIND, changed, "owner").get("code"));
            }
        }
    }

    @Test
    @Timeout(15)
    void parallelAsyncInsertResumesOnlyUnsettledRootAndKeepsDependentBatchOrdered() throws Exception {
        org.junit.jupiter.api.Assumptions.assumeTrue(Runtime.getRuntime().availableProcessors() >= 2);
        var ns = new Namespaces("sol_n2_", List.of());
        var store = ns.run(() -> new SourceContractTest.NativeFixture() {
            @Override public int asyncRootInsertConcurrency() { return 2; }
        });
        var firstStarted = new CountDownLatch(1);
        var firstOperation = new AtomicReference<String>();
        var siblingAttempts = new AtomicInteger();
        var firstRetried = new AtomicBoolean();
        var bindings = new AtomicInteger();
        try (var scope = ns.enter()) {
            var select = m("batch_id", "parallel-insert", "async", true, "language", "en", "batch", List.of(
                    m("tree_ref", "first", "content", "first queued root", "operations", List.of()),
                    m("tree_ref", "sibling", "content", "second queued root", "operations", List.of())));
            var bind = m("batch_id", "after-parallel", "async", true, "language", "en",
                    "after_insert_batch", "parallel-insert", "batch", List.of(
                    m("source_id", SourceIdentityFixture.root("first queued root", "owner"), "bindings", List.of(true)),
                    m("source_id", SourceIdentityFixture.root("second queued root", "owner"), "bindings", List.of(true))));
            WriteCoordinator.Engine pending = (tool, request, principal) -> {
                assertEquals(RootBatches.INSERT, tool);
                String name = text(objects(request.get("trees")).getFirst(), "tree_ref");
                if (name.equals("first")) {
                    firstOperation.set(text(request, "operation_id"));
                    firstStarted.countDown();
                    try {
                        new CountDownLatch(1).await();
                    } catch (InterruptedException expected) {
                        Thread.currentThread().interrupt();
                    }
                    return m("status", "in_progress");
                }
                siblingAttempts.incrementAndGet();
                return m("status", "complete", "records", List.of());
            };
            try (var journal = new BulkJournal(directory, store.target());
                 var service = new RootBatches(store, journal, ns, pending, pending,
                         (tool, operations, principal) -> {}, 1048576, 1048576, 30000, false, SourceIdentityFixture.CLOCK)) {
                assertEquals("accepted", service.call(RootBatches.INSERT, select, "owner").get("status"));
                assertTrue(firstStarted.await(2, TimeUnit.SECONDS));
                assertEquals("accepted", service.call(RootBatches.BIND, bind, "owner").get("status"));
                var status = m("batch_id", "parallel-insert", "status", true);
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
                while (!Integer.valueOf(1).equals(service.call(RootBatches.INSERT, status, "owner")
                        .get("processed_roots")) && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertEquals(1, service.call(RootBatches.INSERT, status, "owner").get("processed_roots"));
                assertEquals(1, siblingAttempts.get());
                assertEquals("in_progress", service.call(RootBatches.BIND,
                        m("batch_id", "after-parallel", "status", true), "owner").get("status"));
            }
            WriteCoordinator.Engine recovered = (tool, request, principal) -> {
                if (request.containsKey("status")) return m("status", "complete", "records", List.of());
                if (RootBatches.INSERT.equals(tool)) {
                    assertEquals("first", text(objects(request.get("trees")).getFirst(), "tree_ref"));
                    assertEquals(firstOperation.get(), request.get("operation_id"));
                    firstRetried.set(true);
                } else {
                    assertTrue(firstRetried.get());
                    bindings.incrementAndGet();
                }
                return m("status", "complete", "records", List.of());
            };
            try (var journal = new BulkJournal(directory, store.target());
                 var service = new RootBatches(store, journal, ns, recovered,
                         (tool, operations, principal) -> {}, 1048576, 1048576, 30000)) {
                service.recoverAsync();
                var status = m("batch_id", "after-parallel", "status", true);
                Map<String, Object> result;
                do {
                    Thread.sleep(10);
                    result = service.call(RootBatches.BIND, status, "owner");
                } while ("in_progress".equals(result.get("status")));
                assertEquals("complete", result.get("status"));
                assertEquals(1, siblingAttempts.get());
                assertEquals(2, bindings.get());
            }
        }
    }

}
