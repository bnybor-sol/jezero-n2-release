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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

class ManagedWriteContractTest {
    @TempDir Path directory;

    @Test
    void queuedWritesYieldTheirProviderSlotBetweenUnits() throws Exception {
        for (String tool : List.of(RootBatches.INSERT, RootBatches.BIND)) {
            var ns = new Namespaces("sol_n2_", List.of());
            var gate = new Object();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            var nextLarge = new CountDownLatch(1);
            var order = new ConcurrentLinkedQueue<String>();
            var largeSteps = new java.util.concurrent.atomic.AtomicInteger();
            var provider = new Store() {
                @Override public int rootInsertConcurrency() { return 1; }
                @Override public int rootWriteConcurrency() { return 1; }
            };
            try (var scope = ns.enter();
                    var journal = new BulkJournal(directory.resolve(tool), provider.target())) {
                var graph = new ManagedGraph(provider, ns, journal, gate, null);
                WriteCoordinator.Engine engine = (call, request, principal) -> {
                    String id = text(request, "operation_id");
                    if (id.equals("large")) {
                        int step = largeSteps.incrementAndGet();
                        order.add("large-" + step);
                        if (step == 1) {
                            entered.countDown();
                            try {
                                assertTrue(release.await(6, TimeUnit.SECONDS));
                            } catch (InterruptedException e) {
                                throw new AssertionError(e);
                            }
                            return m("status", "partial");
                        }
                        nextLarge.countDown();
                    } else order.add("small");
                    // The stub stops after recording scheduling order and has no
                    // native effects to publish or to retract.
                    return m("status", "error", "code", "INVALID_REQUEST", "message", "end of test");
                };
                try (var coordinator = new WriteCoordinator(graph, journal, ns, gate, engine, event -> {},
                        null, TypedIds.CONCEPT, 60000, new Properties())) {
                    coordinator.recover();
                    var large = writeRequest(tool, "large");
                    var small = writeRequest(tool, "small");
                    assertEquals("in_progress", coordinator.enqueue(tool, large, "owner").get("status"));
                    try {
                        assertTrue(entered.await(5, TimeUnit.SECONDS));
                        assertEquals("in_progress", coordinator.enqueue(tool, small, "owner").get("status"));
                        assertEquals(List.of("large-1"), List.copyOf(order));
                    } finally {
                        release.countDown();
                    }
                    assertTrue(nextLarge.await(5, TimeUnit.SECONDS));
                    assertEquals(List.of("large-1", "small", "large-2"), List.copyOf(order));
                }
            }
        }
    }

    @Test
    void independentProviderUsesIoWorkersBeyondItsNativeWriteLimit() throws Exception {
        int requests = Math.min(6, Runtime.getRuntime().availableProcessors() * 4);
        assertIoWorkers(new Properties(), requests, requests);
    }

    @Test
    void configuredWorkerCountBoundsConcurrentWriteUnits() throws Exception {
        var config = new Properties();
        config.setProperty("bulk.write-workers", "2");
        assertIoWorkers(config, 6, 2);
    }

    private void assertIoWorkers(Properties config, int requests, int expected) throws Exception {
        var ns = new Namespaces("sol_n2_", List.of());
        var gate = new Object();
        var entered = new CountDownLatch(expected);
        var all = new CountDownLatch(requests);
        var overflow = new CountDownLatch(1);
        var activeWorkers = new java.util.concurrent.atomic.AtomicInteger();
        var release = new CountDownLatch(1);
        var provider = new Store() {
            @Override public boolean independentManagedWrites() { return true; }
            @Override public int rootInsertConcurrency() { return 1; }
            @Override public int rootWriteConcurrency() { return 1; }

            @Override public synchronized ManagedRevisions writeManagedObserved(
                    String ignored, List<Map<String, Object>> changes, boolean append) {
                String before = Long.toString(revision);
                super.writeManaged(before, changes);
                return new ManagedRevisions(before, Long.toString(revision));
            }
        };
        try (var scope = ns.enter();
                var journal = new BulkJournal(directory.resolve("io-workers"), provider.target())) {
            var graph = new ManagedGraph(provider, ns, journal, gate, null);
            WriteCoordinator.Engine engine = (tool, request, principal) -> {
                if (activeWorkers.incrementAndGet() > expected) overflow.countDown();
                entered.countDown();
                all.countDown();
                try {
                    assertTrue(release.await(10, TimeUnit.SECONDS));
                } catch (InterruptedException e) {
                    throw new AssertionError(e);
                } finally {
                    activeWorkers.decrementAndGet();
                }
                return m("status", "error", "code", "INVALID_REQUEST", "message", "end of test");
            };
            try (var coordinator = new WriteCoordinator(graph, journal, ns, gate, engine, event -> {},
                    null, TypedIds.CONCEPT, 60000, config)) {
                coordinator.recover();
                try {
                    for (int i = 0; i < requests; i++)
                        assertEquals("in_progress", coordinator.enqueue(
                                RootBatches.BIND, writeRequest(RootBatches.BIND, "io-" + i), "owner").get("status"));
                    assertTrue(entered.await(8, TimeUnit.SECONDS));
                    if (expected < requests) assertFalse(overflow.await(150, TimeUnit.MILLISECONDS));
                } finally {
                    release.countDown();
                }
                assertTrue(all.await(8, TimeUnit.SECONDS));
                assertEquals(1, overflow.getCount());
            }
        }
    }

    private static Map<String, Object> writeRequest(String tool, String operation) {
        if (RootBatches.INSERT.equals(tool))
            return m("operation_id", operation, "language", "en", "trees", List.of(
                    m("tree_ref", operation, "content", operation, "operations", List.of())));
        return m("operation_id", operation, "source_id", TypedIds.root(operation),
                "language", "en", "bindings", List.of(true));
    }

    private record SiblingProbe(String nodeType, CountDownLatch entered, Set<String> threads,
                                AtomicBoolean mixed) {
        SiblingProbe(String nodeType) {
            this(nodeType, new CountDownLatch(2), ConcurrentHashMap.newKeySet(), new AtomicBoolean());
        }

        void observe(List<Map<String, Object>> changes) {
            if (changes.stream().noneMatch(c -> "node".equals(c.get("kind"))
                    && nodeType.equals(obj(c.get("image")).get("node_type")))) return;
            if (changes.stream().anyMatch(c -> "edge".equals(c.get("kind")))) mixed.set(true);
            threads.add(Thread.currentThread().getName());
            entered.countDown();
            try {
                assertTrue(entered.await(6, TimeUnit.SECONDS), "two sibling chunks must overlap");
            } catch (InterruptedException e) {
                throw new AssertionError(e);
            }
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(40)
    void oneRootUsesMultipleNativeWorkersForPostorderInsertAndBind() {
        org.junit.jupiter.api.Assumptions.assumeTrue(Runtime.getRuntime().availableProcessors() > 1);
        var probe = new java.util.concurrent.atomic.AtomicReference<>(new SiblingProbe("source_leaf"));
        var loseBindingAcknowledgement = new AtomicBoolean();
        var store = new Store() {
            @Override public boolean independentManagedWrites() { return true; }
            @Override public int rootInsertConcurrency() { return 2; }
            @Override public int rootWriteConcurrency() { return 2; }
            @Override public int sourceWindow() { return 128; }

            @Override public ManagedRevisions writeManagedObserved(
                    String ignored, List<Map<String, Object>> changes, boolean append) {
                probe.get().observe(changes);
                synchronized (this) {
                    var available = new HashSet<>(nodes.keySet());
                    var reserved = new HashSet<String>();
                    for (var node : nodes.values())
                        if ("_n2_source_tree".equals(node.get("node_type")))
                            reserved.add(text(node, "root_id"));
                    for (var change : changes) {
                        var image = obj(change.get("image"));
                        if ("node".equals(change.get("kind"))) {
                            available.add(nodeId(image));
                            if ("_n2_source_tree".equals(image.get("node_type"))) reserved.add(text(image, "root_id"));
                        }
                    }
                    for (var change : changes) {
                        var image = obj(change.get("image"));
                        if ("edge".equals(change.get("kind")))
                            assertTrue(available.contains(text(image, "out")) && available.contains(text(image, "in")),
                                    "every edge waits for both endpoints");
                        else if ("node".equals(change.get("kind")) && image.get("n2_source_root") instanceof String root)
                            assertTrue(reserved.contains(root), "source effects wait for reservation");
                    }
                    String before = Long.toString(revision);
                    super.writeManaged(before, changes);
                    if (changes.stream().anyMatch(c -> "concept_leaf".equals(
                            obj(c.get("image")).get("node_type")))
                            && loseBindingAcknowledgement.compareAndSet(true, false))
                        throw new IllegalStateException("lost acknowledgement after a sibling committed");
                    return new ManagedRevisions(before, Long.toString(revision));
                }
            }
        };
        try (var service = service(store, "sibling-native", event -> {})) {
            int children = 40;
            var operations = new ArrayList<Map<String, Object>>();
            for (int i = 0; i < children; i++) {
                operations.add(m("op", "push", "node_ref", "child-" + i, "content", "child term " + i));
                operations.add(m("op", "pop"));
            }
            String body = "subtree concurrency root";
            var inserted = service.handleData(RootBatches.INSERT,
                    m("operation_id", "one-root-insert", "language", "en", "compact", true,
                            "trees", List.of(m("tree_ref", "r", "content", body, "operations", operations))), "user");
            assertEquals("complete", inserted.get("status"), () -> inserted.toString());
            var tree = objects(inserted.get("records")).stream()
                    .filter(record -> "source_tree".equals(record.get("record_type"))).findFirst().orElseThrow();
            assertEquals(children + 1L, ((Number) tree.get("source_nodes")).longValue());
            assertTrue(probe.get().threads().size() >= 2);
            assertTrue(probe.get().mixed().get(), "a postorder source chunk contains vertices and internal edges");

            probe.set(new SiblingProbe("concept_leaf"));
            loseBindingAcknowledgement.set(true);
            var bound = service.handleData(RootBatches.BIND,
                    m("operation_id", "one-root-bind", "language", "en", "compact", true, "on_failure", "retry",
                            "source_id", text(tree, "source_id"), "bindings", Collections.nCopies(children + 1, true)), "user");
            assertEquals("complete", bound.get("status"), () -> bound.toString());
            assertFalse(loseBindingAcknowledgement.get());
            assertEquals(children + 1, ((Number) bound.get("completed_assignments")).intValue());
            assertTrue(probe.get().threads().size() >= 2);
            assertTrue(probe.get().mixed().get(), "a binding chunk can include the concept and its association");
        }
    }

    @Test
    void streamedJournalPreservesExactUtf8AcrossAReplacement() throws Exception {
        String body = "λ🙂\n".repeat(1000);
        var exact = m("body", body);
        int bytes = us.solkirkman.jezero.json.Json.string(exact)
                .getBytes(java.nio.charset.StandardCharsets.UTF_8).length;
        assertEquals(bytes, us.solkirkman.jezero.json.Json.bytes(exact));
        try (var namespace = new Namespaces("p_", List.of()).enter();
             var journal = new BulkJournal(directory, "bounded-journal")) {
            journal.write("record", exact);
            assertEquals(exact, journal.read("record"));
            var replacement = m("body", body.repeat(50));
            journal.write("record", replacement);
            assertEquals(replacement, journal.read("record"));
            try (var files = Files.list(directory)) {
                assertFalse(files.anyMatch(file -> file.getFileName().toString().endsWith(".tmp")));
            }
        }
    }

    @Test
    void directTerminalResponseCompactsToGraphBackedReceipt() throws Exception {
        var store = new Store();
        var path = directory.resolve("terminal-compaction");
        try (var service = service(store, "terminal-compaction", point -> {})) {
            var original = write(service, "compact", "durable root");
            assertEquals("complete", original.get("status"));
            long compacted = bytes(path);

            var replay = write(service, "compact", "durable root");
            assertEquals("complete", replay.get("status"));
            assertEquals(true, replay.get("replay_compacted"));
            assertEquals(false, replay.get("results_complete"));
            var root = objects(replay.get("records")).getFirst();
            var originalRoot = objects(original.get("records")).stream()
                    .filter(row -> "source_root".equals(row.get("node_type"))).findFirst().orElseThrow();
            assertEquals(originalRoot.get("id"), root.get("source_id"));
            assertEquals(true, replay.get("construction_complete"));
            assertEquals(compacted, bytes(path));
            assertEquals("OPERATION_CONFLICT", write(service, "compact", "changed root").get("code"));
            assertEquals(1, store.nodes.values().stream()
                    .filter(n -> "source_root".equals(type(n))).count());
        }
        try (var service = service(store, "terminal-compaction", point -> {})) {
            var status = service.handleData("insert_source_trees",
                    m("operation_id", "compact", "status", true), "user");
            assertEquals(1, objects(status.get("records")).size());
            var replay = write(service, "compact", "durable root");
            assertEquals("complete", replay.get("status"));
            assertEquals(true, replay.get("replay_compacted"));
        }
    }

    private static long bytes(Path path) throws Exception {
        try (var files = Files.walk(path)) {
            return files.filter(Files::isRegularFile).mapToLong(file -> {
                try {
                    return Files.size(file);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
            }).sum();
        }
    }

    @Test
    void joinWaitsForBothParentsWhileSiblingReturnsAfterItsOwnParent() throws Exception {
        var store = new Store();
        var aReady = new CountDownLatch(1);
        var eReady = new CountDownLatch(1);
        var unblockA = new CountDownLatch(1);
        var unblockE = new CountDownLatch(1);
        var staged = new CountDownLatch(2);
        var release = new CopyOnWriteArrayList<String>();
        try (var s = service(store, "join", point -> {
            if (point.equals("managed_before_commit:A")) { aReady.countDown(); await(unblockA); }
            if (point.equals("managed_before_commit:E")) { eReady.countDown(); await(unblockE); }
            if (point.equals("managed_before_commit:J") || point.equals("managed_before_commit:S"))
                staged.countDown();
            if (point.startsWith("managed_release:")) release.add(point.substring(16));
        }); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                var a = pool.submit(() -> write(s, "A", "from a", "sibling"));
                await(aReady);
                var e = pool.submit(() -> write(s, "E", "from e"));
                await(eReady);
                var j = pool.submit(() -> bind(s, "J", "retry", "join concept", "from a", "from e"));
                var sibling = pool.submit(() -> bind(s, "S", "rollback", "sibling concept", "sibling"));
                await(staged);
                unblockA.countDown();
                assertEquals("complete", await(a).get("status"));
                assertEquals("complete", await(sibling).get("status"));
                assertFalse(j.isDone());
                assertFalse(e.isDone());
                unblockE.countDown();
                assertEquals("complete", await(e).get("status"));
                assertEquals("complete", await(j).get("status"));
                assertEquals(List.of("A", "S", "E", "J"), release);
            } finally {
                unblockA.countDown();
                unblockE.countDown();
            }
        }
    }

    @Test
    void aDisjointResultCanPassAnAncestorAndItsRetryingDependent() throws Exception {
        var store = new Store();
        var parentStaged = new CountDownLatch(1);
        var childStaged = new CountDownLatch(1);
        var failParent = new CountDownLatch(1);
        var releases = new CopyOnWriteArrayList<String>();
        try (var service = service(store, "disjoint-rollback", point -> {
            if (point.equals("managed_before_commit:A")) {
                parentStaged.countDown();
                await(failParent);
                throw new IllegalStateException("producer failure");
            }
            if (point.equals("managed_before_commit:B")) childStaged.countDown();
            if (point.startsWith("managed_release:")) releases.add(point.substring(16));
        }); var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var parent = clients.submit(() -> write(service, "A", "provisional"));
            try {
                await(parentStaged);
                var child = clients.submit(() -> bind(service, "B", "retry", "pending concept", "provisional"));
                await(childStaged);
                assertEquals("complete", write(service, "C", "independent").get("status"));
                assertFalse(parent.isDone());
                assertFalse(child.isDone());
                failParent.countDown();
                assertEquals("rolled_back", await(parent).get("status"));
                var dependent = await(child);
                assertEquals("rolled_back", dependent.get("status"));
                assertEquals("ANCESTOR_ROLLBACK", dependent.get("code"));
                assertEquals(List.of("C", "A", "B"), releases);
                assertEquals(1, store.nodes.values().stream().filter(n -> "source_root".equals(type(n))).count());
                assertTrue(store.edges.values().stream().noneMatch(e -> "synonym".equals(e.get("label"))));
            } finally {
                failParent.countDown();
            }
        }
    }

    @Test
    void recordsTheConflictWhenADependentOccupiesItsAncestorsAddress() throws Exception {
        var ns = new Namespaces("p_", List.of());
        var store = ns.run(Store::new);
        var gate = new Object();
        try (var scope = ns.enter(); var journal = new BulkJournal(directory, store.target())) {
            var graph = new ManagedGraph(store, ns, journal, gate, null);
            try (var coordinator = new WriteCoordinator(graph, journal, ns, gate,
                    (tool, request, principal) -> m("status", "in_progress"), ignored -> {},
                    null, TypedIds.CONCEPT, 60000, new Properties())) {
                var parent = new ManagedGraph.Write("parent", m("operation", "parent", "principal", "user",
                        "sequence", 1L, "phase", "in_progress", "parents", List.of(), "units", List.of()));
                var child = new ManagedGraph.Write("child", m("operation", "child", "principal", "user",
                        "sequence", 2L, "phase", "in_progress", "tool", INGEST,
                        "parents", List.of(parent.id), "units", List.of()));
                var writes = WriteCoordinator.class.getDeclaredField("writes");
                writes.setAccessible(true);
                @SuppressWarnings("unchecked")
                var registered = (Map<String, ManagedGraph.Write>) writes.get(coordinator);
                registered.put(parent.id, parent);
                registered.put(child.id, child);
                var conflict = WriteCoordinator.class.getDeclaredMethod(
                        "resolveAddressConflict", ManagedGraph.Write.class, String.class);
                conflict.setAccessible(true);
                conflict.invoke(coordinator, parent, child.id);
                assertEquals("in_progress", parent.phase());
                assertEquals("rolling_back", child.phase());
                var receipt = journal.read("managed:" + child.id);
                assertEquals("ADDRESS_CONFLICT", obj(receipt.get("cause")).get("code"));
                assertEquals("A dependent write occupied an address its ancestor still needs",
                        obj(receipt.get("cause")).get("message"));
                var releaseReady = WriteCoordinator.class.getDeclaredMethod("releaseReady");
                releaseReady.setAccessible(true);
                releaseReady.invoke(coordinator);
                assertNull(child.state.get("released"));
                child.state.put("outcome", m("status", "rolled_back", "effects", "none"));
                child.state.put("phase", "rolled_back");
                releaseReady.invoke(coordinator);
                assertEquals(true, child.state.get("released"));
                assertEquals("in_progress", parent.phase());
            }
        }
    }

    @Test
    void concurrentSynonymAssertionsPublishIndependentlyAndKeepEachAuthor() throws Exception {
        var store = new Store();
        var firstStaged = new CountDownLatch(1);
        var releaseFirst = new CountDownLatch(1);
        try (var s = service(store, "synonym-authors", point -> {
            if (point.equals("managed_before_commit:first")) {
                firstStaged.countDown();
                await(releaseFirst);
                throw new IllegalStateException("first assertion fails before publication");
            }
        }); var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            var seed = m("ref", "evidence", "text", "anchor member", "is", "pair evidence",
                    "parts", List.of(m("quote", "anchor"), m("quote", "member")));
            assertEquals("accepted", s.handleData(INGEST, m("batch_id", "seed", "language", "en",
                    "roots", List.of(seed)), "user").get("status"));
            var root = nestedResults(s, "seed").getFirst();
            assertEquals("complete", obj(root.get("result")).get("status"));
            var endpoints = store.nodes.values().stream().filter(Bindings::concept)
                    .filter(n -> Set.of("anchor", "member").contains(n.get("node_content")))
                    .map(Bulk::nodeId).sorted().toList();
            assertEquals(2, endpoints.size());
            var evidence = List.of(text(root, "source_id"));
            var authorOne = m("operation_id", "first", "endpoints", endpoints, "evidence", evidence);
            var authorTwo = m("operation_id", "second", "endpoints", endpoints.reversed(), "evidence", evidence);
            var authorThree = m("operation_id", "third", "endpoints", endpoints, "evidence", evidence);
            var first = clients.submit(() -> s.handleData("assert_concept_synonym", authorOne, "author-one"));
            try {
                await(firstStaged);
                var ns = new Namespaces("p_", List.of());
                String id = ns.run(() -> Bindings.pair(endpoints.getFirst(), endpoints.getLast()));
                var lookup = m("elements", List.of(m("id", id, "kind", "edge")));
                var hidden = s.handleData(WriteProvenance.TOOL, lookup, "user");
                assertEquals("missing_or_forbidden", objects(hidden.get("records")).getFirst().get("status"));
                var second = clients.submit(() -> s.handleData("assert_concept_synonym", authorTwo, "author-two"));
                assertEquals("complete", await(second).get("status"));
                assertFalse(first.isDone());
                releaseFirst.countDown();
                assertEquals("rolled_back", await(first).get("status"));
                var remaining = s.handleData(WriteProvenance.TOOL, lookup, "user");
                var originalAuthors = list(objects(remaining.get("records")).getFirst().get("writer_principals"));
                assertEquals(1, originalAuthors.size());

                assertEquals("complete", s.handleData("assert_concept_synonym", authorThree, "author-three").get("status"));
                assertEquals("complete", s.handleData("assert_concept_synonym", authorTwo, "author-two").get("status"));
                var attribution = s.handleData(WriteProvenance.TOOL, lookup, "user");
                var authors = list(objects(attribution.get("records")).getFirst().get("writer_principals"));
                assertEquals(2, authors.size());
                assertTrue(authors.containsAll(originalAuthors));
                assertEquals(1L, store.edges.values().stream().filter(e -> id.equals(e.get("id"))).count());
                assertEquals(1L, store.nodes.values().stream()
                        .filter(n -> "_n2_synonym_identity".equals(type(n))).count());
            } finally {
                releaseFirst.countDown();
            }
        }
    }

    @Test
    void addsOnlyTheNewAssertionWhenAnExistingSynonymScaffoldDisappears() throws Exception {
        var ns = new Namespaces("p_", List.of());
        var store = ns.run(Store::new);
        try (var scope = ns.enter(); var journal = new BulkJournal(directory, store.target())) {
            var graph = new ManagedGraph(store, ns, journal, new Object(), null);
            String a = TypedIds.concept("concept_leaf", "en", "anchor");
            String b = TypedIds.concept("concept_leaf", "en", "member");
            var endpoints = new TreeSet<>(List.of(a, b));
            String low = endpoints.first(), high = endpoints.last();
            String id = Bindings.pair(low, high);
            var edge = m("id", id, "out", low, "in", high, "label", "synonym",
                    "properties", m("edge_type", "synonym", "n2_relation_kind", "concept_synonym"));
            var before = Bindings.asserted(edge, "older", "older-scope", low, high, "concept_synonym");
            before.put("_existing", true);
            var after = Bindings.asserted(before, "successor", "successor-scope", low, high, "concept_synonym");
            var unit = unit(TypedIds.hashFields("synonym-fixture", "receipt"), List.of(), List.of(before), List.of());
            unit.put("edge_updates", List.of(m("id", id, "after", after,
                    "set", m("n2_assertions", obj(after.get("properties")).get("n2_assertions")))));
            unit.remove("hash");
            unit.put("hash", hash(unit));
            String owner = TypedIds.hashFields("synonym-fixture", "owner");
            var write = new ManagedGraph.Write(owner, m("operation", "successor",
                    "principal", "user", "sequence", 1L, "phase", "in_progress",
                    "tool", INGEST, "parents", List.of(), "units", List.of()));
            graph.inWrite(write, () -> {
                graph.commit(unit, Long.toString(store.revision));
                return null;
            });

            assertTrue(Bindings.assertions(store.edges.get(id)).isEmpty());
            assertEquals(Bindings.pairWitness(id, low, high), store.nodes.get(Bindings.pairMarker(id)));
            var effects = store.nodes.values().stream().filter(n -> id.equals(n.get("write_target"))).toList();
            assertEquals(1, effects.size());
            var payload = Json.object(text(effects.getFirst(), "write_payload"));
            var added = objects(obj(payload.get("add")).get("n2_assertions"));
            assertEquals(List.of("successor"), added.stream().map(a1 -> text(a1, "operation_id")).toList());
        }
    }

    @Test
    void retriesAnUncertainFrozenWriteWithTheOriginalIntent() {
        var lostReply = new AtomicBoolean();
        var store = new Store() {
            @Override
            public synchronized void writeManaged(String revision, List<Map<String, Object>> changes) {
                super.writeManaged(revision, changes);
                if (changes.stream().anyMatch(change ->
                        "source_root".equals(obj(change.get("image")).get("node_type")))
                        && lostReply.compareAndSet(false, true)) {
                    throw new IllegalStateException("The backing transaction returned no acknowledgement");
                }
            }
        };
        try (var service = service(store, "retry-uncertain-native-write", ignored -> {})) {
            assertEquals("complete", write(service, "lost-reply", "retained root").get("status"));
            assertTrue(lostReply.get());
            assertEquals(1, store.nodes.values().stream()
                    .filter(node -> "source_root".equals(node.get("node_type"))).count());
        }
    }

    @Test
    void successfulPublicationReadsOnlyItsPreimage() {
        var publishing = new AtomicBoolean();
        var publicationReads = new java.util.concurrent.atomic.AtomicInteger();
        var store = new Store() {
            @Override
            public synchronized <T> T read(Function<Reader, T> work) {
                if (publishing.get()) publicationReads.incrementAndGet();
                return super.read(work);
            }
        };
        try (var service = service(store, "native-acknowledgement", point -> {
            if (point.equals("managed_before_commit:once")) publishing.set(true);
            if (point.equals("managed_release:once")) publishing.set(false);
        })) {
            assertEquals("complete", write(service, "once", "acknowledged source").get("status"));
            // The one read selects the guarded lifecycle transition before submission.
            assertEquals(1, publicationReads.get());
        }
    }

    @Test
    void restartsResumeAbortAndReleaseBoundariesAndPermitLogicalIdReuse() {
        for (String boundary : List.of("managed_abort_recorded", "managed_retracted", "managed_release:A")) {
            var store = new Store();
            var once = new AtomicBoolean();
            try (var s = service(store, boundary, point -> {
                if (point.equals("managed_before_commit:A") && !boundary.startsWith("managed_release"))
                    throw new IllegalStateException("original failure");
                if (point.equals(boundary) && once.compareAndSet(false, true))
                    throw new AssertionError("simulate process stop");
            })) {
                assertThrows(IllegalStateException.class, () -> write(s, "A", "reused source"));
            }
            assertTrue(once.get());
            try (var s = service(store, boundary, point -> {})) {
                String status = boundary.startsWith("managed_release") ? "complete" : "rolled_back";
                var original = write(s, "A", "reused source");
                assertEquals(status, original.get("status"));
                var replay = write(s, "A", "reused source");
                assertEquals(status, replay.get("status"));
                assertEquals(true, replay.get("replay_compacted"));
                assertEquals("complete", write(s, "replacement", "reused source").get("status"));
                assertEquals(1, store.nodes.values().stream().filter(n -> "source_root".equals(type(n))).count());
            }
        }
    }

    @Test
    void recoveryHonorsAncestryRecordedBeforeTheChildNativeSubmission() throws Exception {
        var store = new Store();
        var staged = new CountDownLatch(1);
        var stopA = new CountDownLatch(1);
        var ns = new Namespaces("p_", List.of());
        store.crashOwner = ns.run(() -> Bindings.operationScope("memory-test", "user",
                "bind_source_concepts", "B"));
        try (var service = service(store, "registration-crash", point -> {
            if (point.equals("managed_before_commit:A")) {
                staged.countDown();
                await(stopA);
                throw new AssertionError("simulate service stop");
            }
        }); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                var a = pool.submit(() -> write(service, "A", "registered parent"));
                await(staged);
                assertThrows(IllegalStateException.class,
                        () -> bind(service, "B", "retry", "pending child", "registered parent"));
                assertNull(store.crashOwner);
                stopA.countDown();
                assertThrows(ExecutionException.class, () -> await(a));
            } finally {
                stopA.countDown();
            }
        }
        try (var service = service(store, "registration-crash", point -> {
            if (point.equals("managed_before_commit:A"))
                throw new IllegalStateException("producer failed after restart");
        })) {
            assertEquals("rolled_back", write(service, "A", "registered parent").get("status"));
            var child = bind(service, "B", "retry", "pending child", "registered parent");
            assertEquals("rolled_back", child.get("status"));
            assertEquals("ANCESTOR_ROLLBACK", child.get("code"));
            assertTrue(store.edges.isEmpty());
        }
    }

    @Test
    void bothBindingHalfOrdersConvergeAfterAnUncertainReply() {
        for (String half : List.of("marker", "edge"))
            for (String policy : List.of("rollback", "retry")) {
                var store = new Store();
                try (var s = service(store, half + policy, point -> {})) {
                    assertEquals("complete", write(s, "I", "base").get("status"));
                    store.partial = half;
                    var result = bind(s, "B", policy, "concept", "base");
                    assertNull(store.partial);
                    assertEquals("complete", result.get("status"),
                            result.toString());
                    var replay = bind(s, "B", policy, "concept", "base");
                    assertEquals(result.get("status"), replay.get("status"));
                    assertEquals(true, replay.get("replay_compacted"));
                    assertEquals(1L,
                            store.nodes.values().stream().filter(n -> "_n2_primary_binding".equals(type(n))).count());
                    assertEquals(1L,
                            store.edges.values().stream().filter(e -> "synonym".equals(e.get("label"))).count());
                }
            }
    }

    @Test
    void terminalWritePagesSurvivePublicationButStillRequireMatchingView() {
        var store = new Store();
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "p_");
        config.setProperty("mcp.max-response-bytes", "5376");
        String cursor;
        String[] roots = java.util.stream.IntStream.range(0, 25).mapToObj(i -> "root-" + i).toArray(String[]::new);
        try (var s = new BulkService(store, config, directory.resolve("pages"), ignored -> {}, true, null, SourceIdentityFixture.CLOCK)) {
            var inserted = write(s, "paged-forest", roots);
            assertEquals("complete", inserted.get("status"));
            cursor = text(inserted, "next_cursor");
            var next = s.handleData("insert_source_trees", m("cursor", cursor), "user");
            assertEquals("complete", next.get("status"), next.toString());
            var bound = bind(s, "paged-bind", "retry", "one shared target", roots);
            assertEquals("complete", bound.get("status"), bound.toString());
            var bindingPage = s.handleData("bind_source_concepts",
                    m("cursor", text(bound, "next_cursor")), "user");
            assertEquals("complete", bindingPage.get("status"), bindingPage.toString());
        }
        config.setProperty("namespace.read-prefixes", "foreign_");
        try (var s = new BulkService(store, config, directory.resolve("pages"), ignored -> {}, true, null, SourceIdentityFixture.CLOCK)) {
            assertEquals("INVALID_CURSOR", s.handleData("insert_source_trees",
                    m("cursor", cursor), "user").get("code"));
        }
    }

    @Test
    void lateRetiredRowIsInvisibleAndItsLogicalAddressCanBeReclaimed() {
        var store = new Store();
        try (var service = service(store, "late-row", point -> {})) {
            store.partial = "late-source";
            assertEquals("rolled_back", write(service, "old", "late row").get("status"));
            assertNotNull(store.delayed);
            store.deliverDelayed();
            String id = new Namespaces("p_", List.of()).run(() -> SourceIdentityFixture.root("late row", "user"));
            assertEquals("CONFLICT", service.handleData("get_source_concept_paths",
                    m("source_nodes", List.of(m("ref", "hidden", "id", id))), "user").get("code"));
            assertEquals("complete", write(service, "new", "late row").get("status"));
            assertEquals(1L, store.nodes.values().stream()
                    .filter(n -> id.equals(n.get("node_id"))).count());
        }
    }

    @Test
    void fillsAnOccupiedPartialConceptAndLeavesItsBindingOwned() {
        var store = new Store();
        var ns = new Namespaces("p_", List.of());
        String id = ns.run(() -> TypedIds.concept("concept_leaf", "und", "shared concept"));
        String root = ns.run(() -> SourceIdentityFixture.root("source for the shared concept", "user"));
        try (var service = service(store, "partial-ownerless-concept", point -> {})) {
            assertEquals("complete", write(service, "source", "source for the shared concept").get("status"));
            store.nodes.put(id, m("node_id", id, "node_type", "concept_leaf",
                    "write_owner", ns.run(() -> TypedIds.hashFields("staged-producer"))));
            var result = bind(service, "fill-existing", "retry", "shared concept", "source for the shared concept");
            assertEquals("complete", result.get("status"), () -> result.toString());
            assertEquals("shared concept", store.nodes.get(id).get("node_content"));
            assertEquals("und", store.nodes.get(id).get("concept_language"));
            assertFalse(store.nodes.get(id).containsKey("write_owner"));
            assertTrue(store.nodes.get(root).get("write_owner") instanceof String);
            assertTrue(store.edges.values().stream().anyMatch(edge ->
                    root.equals(edge.get("out")) && id.equals(edge.get("in"))
                    && obj(edge.get("properties")).get("write_owner") instanceof String));
        }
    }

    @Test
    void foreignConceptsAreOwnerlessWhileProvisionalVocabularyStaysHidden() throws Exception {
        var store = new Store();
        String committed = new Namespaces("p_", List.of()).run(
                () -> TypedIds.concept("concept_leaf", "committed foreign concept"));
        String provisional = new Namespaces("p_", List.of()).run(
                () -> TypedIds.concept("concept_leaf", "provisional foreign concept"));
        var ready = new CountDownLatch(1);
        var unblock = new CountDownLatch(1);
        try (var owner = service(store, "foreign-owner", "p_", "", point -> {
            if (point.equals("managed_before_commit:P")) {
                ready.countDown();
                await(unblock);
                throw new IllegalStateException("foreign owner failed");
            }
        }); var reader = service(store, "foreign-reader", "q_", "p_", point -> {});
             var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            try {
                assertEquals("complete", write(owner, "roots", "foreign one", "foreign two").get("status"));
                assertEquals("complete", bind(owner, "initial", "rollback",
                        "committed foreign concept", "foreign one").get("status"));
                assertEquals("complete", write(reader, "roots", "local one", "local two").get("status"));
                var p = new Namespaces("p_", List.of());
                var active = pool.submit(() -> owner.handleData("bind_source_concepts",
                        m("language", "und", "operation_id", "P", "new_concepts", List.of(
                                m("ref", "committed", "content", "committed foreign concept",
                                        "vocabulary", List.of(m("term", "provisional term",
                                                "relation", "synonym", "language", "und"))),
                                m("ref", "pending", "content", "provisional foreign concept")),
                                "assignments", List.of(
                                        select("committed", p.run(() -> SourceIdentityFixture.root("foreign one", "user"))),
                                        select("pending", p.run(() -> SourceIdentityFixture.root("foreign two", "user"))))),
                        "user"));
                await(ready);
                var local = new Namespaces("q_", List.of("p_"));
                assertEquals("complete", reader.handleData("bind_source_concepts",
                        m("language", "und", "operation_id", "visible", "assignments", List.of(m("ref", "visible",
                                "source_id", local.run(() -> SourceIdentityFixture.root("local one", "user")),
                                "selections", List.of(m("concept_id", committed, "relation", "synonym"))))),
                        "user").get("status"));
                var candidates = reader.handleData("insert_source_trees", m(
                        "language", "und",
                        "operation_id", "foreign-pending-index", "trees", List.of(m("language", "und", "tree_ref", "lookup",
                                "content", "lookup source", "vocabulary", List.of(
                                        m("term", "provisional term", "relation", "synonym", "language", "und")),
                                "operations", List.of(m("op", "push", "node_ref", "leaf", "content", "leaf"),
                                                m("op", "pop"))))), "user");
                assertEquals("complete", candidates.get("status"));
                assertTrue(objects(candidates.get("records")).stream()
                        .filter(r -> "candidate_group".equals(r.get("record_type")))
                        .allMatch(r -> objects(r.get("candidates")).isEmpty()));
                assertEquals("complete", reader.handleData("bind_source_concepts",
                        m("language", "und", "operation_id", "shared", "assignments", List.of(m("ref", "shared",
                                "source_id", local.run(() -> SourceIdentityFixture.root("local two", "user")),
                                "selections", List.of(m("concept_id", provisional, "relation", "synonym"))))),
                        "user").get("status"));
                unblock.countDown();
                assertEquals("rolled_back", await(active).get("status"));
                assertTrue(store.nodes.containsKey(committed));
                assertTrue(store.nodes.containsKey(provisional));
                assertFalse(store.nodes.get(committed).containsKey("write_owner"));
                assertFalse(store.nodes.get(provisional).containsKey("write_owner"));
            } finally {
                unblock.countDown();
            }
        }
    }

    @Test
    void committedProjectionCacheExtendsAndExcludesRolledBackEffects() throws Exception {
        var store = new Store();
        try (var service = service(store, "projection-cache", point -> {
            if (point.equals("managed_before_commit:C"))
                throw new Failure("CONFLICT", "Confirmed binding conflict before publication");
        })) {
            assertEquals("complete", write(service, "roots", "one", "two", "three", "four").get("status"));
            assertEquals("complete", bindWithTerm(service, "A", "rollback", "shared", "one").get("status"));
            assertEquals("complete", bindWithTerm(service, "B", "rollback", "shared", "two").get("status"));

            assertEquals("rolled_back", bindWithTerm(service, "C", "rollback", "shared", "three").get("status"));
            assertEquals("complete", bindWithTerm(service, "D", "rollback", "shared", "four").get("status"));

            var field = BulkService.class.getDeclaredField("graph");
            field.setAccessible(true);
            var graph = (BulkGraph) field.get(service);
            String concept = new Namespaces("p_", List.of()).run(
                    () -> TypedIds.concept("concept_leaf", "shared"));
            var projected = new Namespaces("p_", List.of()).run(
                    () -> graph.read(reader -> reader.node(concept)));
            var assertions = TypedConcepts.assertions(projected).stream()
                    .map(row -> text(row, "operation_id"))
                    .collect(java.util.stream.Collectors.toSet());
            assertTrue(assertions.containsAll(List.of("A", "B", "D")), assertions.toString());
            assertFalse(assertions.contains("C"), assertions.toString());
        }
    }

    private static void await(CountDownLatch latch) {
        try { assertTrue(latch.await(10, TimeUnit.SECONDS)); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new AssertionError(e); }
    }

    private static <T> T await(Future<T> future) throws Exception {
        return future.get(10, TimeUnit.SECONDS);
    }

    @Test
    void compactReceiptsKeepRootAndCountAfterDetailsAreRetired() {
        var store = new Store();
        try (var service = service(store, "compact-receipt", point -> {})) {
            var inserted = service.handleData("insert_source_trees",
                    m("operation_id", "compact-insert", "language", "en", "compact", true,
                            "trees", List.of(m("tree_ref", "turn", "content", "Compact receipt",
                                    "operations", List.of(m("op", "push", "content", "atom"), m("op", "pop"))))), "user");
            assertEquals("complete", inserted.get("status"), inserted.toString());
            var root = objects(inserted.get("records")).getFirst();
            var replay = service.handleData("insert_source_trees",
                    m("operation_id", "compact-insert", "status", true), "user");
            assertEquals(List.of(root), replay.get("records"));
            assertEquals(true, replay.get("candidate_discovery_incomplete"));
            var bound = service.handleData("bind_source_concepts",
                    m("operation_id", "compact-bind", "language", "en", "source_id", root.get("source_id"),
                            "bindings", List.of(true, true)), "user");
            assertEquals("complete", bound.get("status"), bound.toString());
            var verified = service.handleData("bind_source_concepts",
                    m("operation_id", "compact-bind", "status", true), "user");
            assertEquals(2, ((Number) verified.get("completed_assignments")).intValue());
            assertEquals(true, verified.get("results_complete"));
            assertEquals(List.of(), verified.get("records"));
        }
    }

    @Test
    void rejectsUnqualifiedConceptIdentityContract() {
        var graph = new Store();
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty("bulk.atomic-max-bytes", "4000000");
        Path state = directory.resolve("concept-migration");
        String body = "concept migration fixture";
        var insert = m("operation_id", "historic-source", "language", "en", "compact", true,
                "trees", List.of(m("tree_ref", "t", "content", body,
                        "operations", List.of(m("op", "push", "content", "atom"), m("op", "pop")))));
        var bind = m("operation_id", "historic-bind", "language", "en", "source_id",
                new Namespaces("sol_n2_", List.of()).run(() -> SourceIdentityFixture.root(body, "user")),
                "bindings", List.of(true, true));
        try (var service = new BulkService(graph, config, state, ignored -> {}, true, null, SourceIdentityFixture.CLOCK)) {
            assertEquals("complete", service.handleData("insert_source_trees", insert, "user").get("status"));
            assertEquals("complete", service.handleData("bind_source_concepts", bind, "user").get("status"));
        }
        config.setProperty("bulk.concept-contract", TypedIds.CONCEPT);
        try (var service = new BulkService(graph, config, state, ignored -> {}, true, null, SourceIdentityFixture.CLOCK)) {
            assertEquals("complete", service.handleData("bind_source_concepts", bind, "user").get("status"));
            var forbidden = new LinkedHashMap<>(bind);
            forbidden.put("concept_contract", "n2-concept-sha256-v2");
            forbidden.put("operation_id", "new-legacy-write");
            assertEquals("UNSUPPORTED_CONTRACT",
                    service.handleData("bind_source_concepts", forbidden, "user").get("code"));
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(30)
    void nestedIngestionPublishesAnExpandedBindingGroupAboveTheFormerCeiling() throws Exception {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "p_");
        // Existing installations can retain obsolete limit settings during rollout.
        config.setProperty("bulk.atomic-max-bytes", "1024");
        config.setProperty("bulk.state-max-bytes", "4096");
        var store = new Store();
        try (var service = BulkService.managed(store, config, directory.resolve("large-dependency"))) {
            String category = "shared fixture category";
            var atoms = java.util.stream.IntStream.range(0, 192)
                    .mapToObj(i -> "fixture-atom-" + String.format("%04d", i)).toList();
            String body = String.join(" ", atoms);
            var parts = atoms.stream().map(atom -> m("quote", atom, "is", category)).toList();
            var batch = m("batch_id", "shared-binding", "language", "en", "roots", List.of(
                    m("ref", "root", "text", body, "is", category, "parts", parts)));
            assertEquals("accepted", service.handleData(INGEST, batch, "user").get("status"));
            var row = nestedResults(service, "shared-binding").getFirst();
            var result = obj(row.get("result"));
            assertEquals("complete", result.get("status"), result.toString());
            assertEquals(atoms.size() + 1, ((Number) result.get("completed_assignments")).intValue());
            String root = text(row, "source_id");
            assertEquals(body, store.nodes.get(root).get("node_content"));
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(30)
    void nestedIngestionRequiresOneRootAndReusesOnlyCompleteIntent() throws Exception {
        var store = new Store();
        var ns = new Namespaces("p_", List.of());
        String body = "  Glucose 🧪 CRLF\r\nAgain Glucose. aaab.  ";
        var metadata = m("content_origin", m("actor", "fixture", "locator", "test:sensor"));
        var valid = m("ref", "good", "text", body, "is", "a synthetic observation",
                "source_metadata", metadata, "parts", List.of(
                        m("quote", "Again Glucose.", "is", "Repeated observation", "parts", List.of(m("quote", "Glucose"))),
                        m("quote", "Glucose", "occurrence", 1, "is", "glucose", "also", List.of("blood sugar")),
                        m("quote", "aa", "occurrence", 2),
                        m("quote", "Again Glucose.", "is", "distinct sibling meaning")));
        String duplicateText = text(valid, "text");
        var invalid = m("ref", "bad", "text", "word word double  space", "is", "invalid fixture",
                "parts", List.of(m("quote", "word"), m("quote", "word", "occurrence", 3),
                        m("quote", "double space"), m("quote", "absent branch", "parts", List.of(m("quote", "bad")))));
        try (var s = service(store, "nested-validation", ignored -> {})) {
            var mixed = m("batch_id", "mixed", "language", "en", "roots", List.of(invalid, valid));
            assertEquals("MULTI_ROOT_WRITE", s.handleData(INGEST, mixed, "user").get("code"));
            assertEquals("NOT_FOUND", s.handleData(INGEST, m("batch_id", "mixed", "status", true), "user").get("code"));

            assertEquals("accepted", s.handleData(INGEST, m("batch_id", "invalid", "language", "en",
                    "roots", List.of(invalid)), "user").get("status"));
            var badRow = nestedResults(s, "invalid").getFirst();
            var bad = obj(badRow.get("result"));
            assertEquals("bad", badRow.get("ref"));
            assertEquals(List.of("AMBIGUOUS_QUOTE", "OCCURRENCE_OUT_OF_RANGE", "QUOTE_NOT_FOUND", "QUOTE_NOT_FOUND"),
                    objects(bad.get("diagnostics")).stream().map(x -> x.get("code")).toList(), bad.toString());
            assertEquals(true, objects(bad.get("diagnostics")).getLast().get("descendants_skipped"));
            var batch = m("batch_id", "nested", "language", "en", "roots", List.of(valid));
            var ack = s.handleData(INGEST, batch, "user");
            assertEquals("accepted", ack.get("status"), ack.toString());
            var goodRow = nestedResults(s, "nested").getFirst();
            var good = obj(goodRow.get("result"));
            assertEquals("complete", good.get("status"), good.toString());
            assertEquals(6, ((Number) good.get("completed_assignments")).intValue());
            assertEquals(false, good.get("reused"));
            String id = text(goodRow, "source_id");
            assertEquals(List.of(id), ack.get("source_ids"));
            assertEquals("error", s.handleData(SourceMetadata.READ,
                    m("source_id", ns.run(() -> TypedIds.root(text(invalid, "text")))), "user").get("status"));
            var observed = s.handleData(SourceMetadata.READ, m("source_id", id), "user");
            assertEquals(metadata.get("content_origin"), objects(observed.get("occurrences")).getFirst().get("content_origin"));
            assertEquals("server_publication", obj(objects(observed.get("occurrences")).getFirst().get("ingestion_timestamp")).get("basis"));
            assertEquals(body, store.nodes.get(id).get("node_content"));
            String firstPart = ns.run(() -> SourceIds.child(SourceIds.SCHEME, "source_branch",
                    SourceIds.child(SourceIds.SCHEME, "source_edge", id, 0), 0));
            String itsChild = ns.run(() -> SourceIds.child(SourceIds.SCHEME, "source_leaf",
                    SourceIds.child(SourceIds.SCHEME, "source_edge", firstPart, 0), 0));
            assertEquals("Glucose", store.nodes.get(itsChild).get("node_content"));
            var primary = store.nodes.get(ns.run(() -> Bindings.primaryMarker(itsChild)));
            assertEquals("Glucose", store.nodes.get(primary.get("concept_id")).get("node_content"));

            assertEquals("accepted", s.handleData(INGEST, batch, "user").get("status"));
            assertEquals(false, obj(nestedResults(s, "nested").getLast().get("result")).get("reused"));
            assertEquals("accepted", s.handleData(INGEST, m("batch_id", "reuse", "language", "en",
                    "roots", List.of(valid)), "user").get("status"));
            var reused = obj(nestedResults(s, "reuse").getFirst().get("result"));
            assertEquals(true, reused.get("reused"), reused.toString());
            assertEquals("OPERATION_CONFLICT", s.handleData(INGEST, m("batch_id", "nested", "language", "en",
                    "roots", List.of(invalid)), "user").get("code"));
            var incompat = new LinkedHashMap<>(valid);
            incompat.put("parts", List.of(m("quote", "aaab")));
            assertEquals("accepted", s.handleData(INGEST, m("batch_id", "incompatible", "language", "en",
                    "roots", List.of(incompat)), "user").get("status"));
            assertEquals("SOURCE_CONFLICT", obj(nestedResults(s, "incompatible").getFirst().get("result")).get("code"));
            assertEquals(body, store.nodes.get(id).get("node_content"));
            assertEquals("MULTI_ROOT_WRITE", s.handleData(INGEST, m("batch_id", "duplicate", "language", "en",
                    "roots", List.of(incompat, m("ref", "other", "text", duplicateText))), "user").get("code"));
        }
    }

    @Test
    void republishesExactTextAndFreezesTheOriginalIdentityAcrossRestart() throws Exception {
        var store = new Store();
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "p_");
        var path = directory.resolve("republish");
        String body = "A republication keeps its text.";
        var sourceMetadata = m("content_origin", m("actor", "Original author", "locator", "g0:S100"),
                "content_timestamp", m("value", "2025-04-09", "precision", "day",
                        "basis", "Source date", "estimated", false));
        var root = m("ref", "source", "text", body, "is", "Source republication",
                "parts", List.of(m("quote", "its text")), "source_metadata", sourceMetadata);
        var original = m("batch_id", "publish", "language", "en", "roots", List.of(root));
        var flat = m("batch_id", "flat-publish", "language", "en", "compact", true,
                "batch", List.of(m("tree_ref", "flat-source", "content", body,
                        "operations", List.of(m("op", "push", "content", "A republication"), m("op", "pop")))));
        String oldId, flatId;
        try (var service = new BulkService(store, config, path, ignored -> {}, true, null,
                SourceIdentityFixture.CLOCK)) {
            var accepted = service.handleData(INGEST, original, "user");
            assertEquals("accepted", accepted.get("status"), accepted.toString());
            oldId = text(nestedResults(service, "publish").getFirst(), "source_id");
            assertEquals(List.of(oldId), accepted.get("source_ids"));
            var flatResult = service.handleData(RootBatches.INSERT, flat, "user");
            assertEquals("complete", flatResult.get("status"), flatResult.toString());
            flatId = text(objects(flatResult.get("results")).getFirst(), "source_id");
        }

        var later = java.time.Clock.offset(SourceIdentityFixture.CLOCK, java.time.Duration.ofMinutes(1));
        try (var service = new BulkService(store, config, path, ignored -> {}, true, null, later)) {
            var replay = service.handleData(INGEST, original, "user");
            assertEquals(List.of(oldId), replay.get("source_ids"));
            var flatReplay = service.handleData(RootBatches.INSERT, flat, "user");
            assertEquals("complete", flatReplay.get("status"), flatReplay.toString());
            var flatRow = objects(flatReplay.get("results")).getFirst();
            assertEquals("complete", obj(flatRow.get("result")).get("status"), flatRow.toString());
            assertEquals(flatId, flatRow.get("source_id"));
            var republish = m("batch_id", "republish", "language", "en", "roots", List.of(root));
            assertEquals("accepted", service.handleData(INGEST, republish, "user").get("status"));
            var fresh = nestedResults(service, "republish").getFirst();
            assertEquals("complete", obj(fresh.get("result")).get("status"), fresh.toString());
            String newId = text(fresh, "source_id");
            assertNotEquals(oldId, newId);
            assertEquals(body, store.nodes.get(oldId).get("node_content"));
            assertEquals(body, store.nodes.get(newId).get("node_content"));
            assertEquals(store.nodes.get(oldId).get("lookup_key"), store.nodes.get(newId).get("lookup_key"));
            var observed = service.handleData(SourceMetadata.READ, m("source_id", newId), "user");
            var identity = obj(observed.get("source_identity"));
            assertEquals("Original author", identity.get("original_author"));
            assertEquals("2025-04-09", identity.get("original_timestamp"));
            assertEquals(new Namespaces("p_", List.of()).run(() -> TypedIds.securityPrincipal("p_", "user")),
                    identity.get("insertion_author"));
            assertEquals(later.instant().toString(), identity.get("insertion_timestamp"));
            assertEquals(sourceMetadata, identity.get("source_metadata"));
        }
    }

    @Test
    void searchContinuationsAndReplayIncludeOnlyTheStoredSourceIdentityFields() throws Exception {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "p_");
        config.setProperty("bulk.work-visits", "1");
        var identities = List.of(
                m("content_origin", m("actor", "Original author", "locator", "g0:S100"),
                        "content_timestamp", m("value", "2025-04-09", "precision", "day",
                                "basis", "Source date", "estimated", false)),
                m("content_origin", m("locator", "g0:S101")),
                m());
        try (var service = new BulkService(new Store(), config, directory.resolve("provenance-pages"),
                ignored -> {}, true, null, SourceIdentityFixture.CLOCK)) {
            var expected = new LinkedHashMap<String, Map<String, Object>>();
            for (int i = 0; i < identities.size(); i++) {
                var metadata = identities.get(i);
                String batch = "provenance-" + i;
                var source = m("ref", "source", "text", "Fixture " + i + " sample", "is", "Shared lookup subject",
                        "parts", List.of(m("quote", "sample")), "source_metadata", metadata);
                assertEquals("accepted", service.handleData(INGEST,
                        m("batch_id", batch, "language", "en", "roots", List.of(source)), "user").get("status"));
                String id = text(nestedResults(service, batch).getFirst(), "source_id");
                var readback = service.handleData(SourceMetadata.READ, m("source_id", id), "user");
                var identity = obj(readback.get("source_identity"));
                var origin = obj(metadata.getOrDefault("content_origin", m()));
                expected.put(id, m("source_locator", origin.get("locator"), "original_author",
                        identity.get("original_author"), "original_timestamp", identity.get("original_timestamp")));
            }

            String concept = TypedIds.hashFieldsFor("p_", TypedIds.CONCEPT, "concept_leaf", "en", "Shared lookup subject");
            var request = m("search_tree", m("concept_id", concept), "antonym_search", false);
            var actual = new LinkedHashMap<String, Map<String, Object>>();
            int resultPages = 0;
            boolean replayed = false;
            for (int i = 0; i < 100; i++) {
                var page = service.handleData(SOURCE_RESULTS, request, "user");
                assertTrue(Set.of("partial", "complete").contains(page.get("status")), page.toString());
                var rows = objects(page.get("records"));
                if (!rows.isEmpty()) {
                    resultPages++;
                    if (!replayed && request.containsKey("cursor")) {
                        assertEquals(page, service.handleData(SOURCE_RESULTS, request, "user"));
                        replayed = true;
                    }
                }
                for (var row : rows) {
                    var provenance = new LinkedHashMap<>(row);
                    provenance.keySet().retainAll(Set.of("source_locator", "original_author", "original_timestamp"));
                    assertNull(actual.put(text(row, "source_id"), provenance));
                }
                if (page.get("next_cursor") == null) {
                    assertEquals(true, page.get("results_complete"));
                    break;
                }
                request = m("cursor", page.get("next_cursor"));
            }
            assertTrue(resultPages > 1 && replayed);
            assertEquals(expected, actual);
        }
    }

    @Test
    void replacementPublishesOneSuccessorAndSearchUsesItsCurrentContentAndTime() throws Exception {
        var store = new Store();
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "p_");
        var path = directory.resolve("source-versions");
        config.setProperty("bulk.work-visits", "1");
        try (var service = new BulkService(store, config, path, ignored -> {}, true, null,
                SourceIdentityFixture.CLOCK)) {
            var original = m("ref", "root", "text", "Before the correction.", "is", "Stable subject",
                    "also", List.of("Outdated synonym"), "parts", List.of(m("quote", "Before")),
                    "source_metadata", m("content_timestamp", m("value", "2025-05-02", "precision", "day",
                            "basis", "Test fixture", "estimated", false)));
            var insert = m("batch_id", "original", "language", "en", "roots", List.of(original));
            assertEquals("accepted", service.handleData(INGEST, insert, "user").get("status"));
            String old = text(nestedResults(service, "original").getFirst(), "source_id");
            String stable = TypedIds.hashFieldsFor("p_", TypedIds.CONCEPT, "concept_leaf", "en", "Stable subject");
            String outdated = TypedIds.hashFieldsFor("p_", TypedIds.CONCEPT, "concept_leaf", "en", "Outdated synonym");
            assertEquals(List.of(old), treeRootIds(service, outdated, Map.of()));
            var firstPage = service.handleData(SOURCE_RESULTS, m("search_tree", m("concept_id", stable)), "user");
            String cursor = text(firstPage, "next_cursor");

            var replacement = m("ref", "root", "text", "After the correction.", "is", "Stable subject",
                    "parts", List.of(m("quote", "After")), "replaces", old);
            var batch = m("batch_id", "replacement", "language", "en", "roots", List.of(replacement));
            assertEquals("accepted", service.handleData(INGEST, batch, "user").get("status"));
            var row = nestedResults(service, "replacement").getFirst();
            assertEquals("complete", obj(row.get("result")).get("status"), row.toString());
            String next = text(row, "source_id");
            assertEquals(old, obj(row.get("result")).get("replaces"));
            assertEquals(next, service.handleData(SourceMetadata.READ, m("source_id", old), "user").get("replaced_by"));
            assertEquals(old, service.handleData(SourceMetadata.READ, m("source_id", next), "user").get("replaces"));
            assertEquals("GRAPH_CHANGED", service.handleData(SOURCE_RESULTS, m("cursor", cursor), "user").get("code"));
            assertEquals("Before the correction.", store.nodes.get(old).get("node_content"));
            assertEquals(List.of(next), treeRootIds(service, stable, Map.of()));
            assertEquals(List.of(), treeRootIds(service, outdated, Map.of()));
            assertEquals(List.of(next), treeRootIds(service, stable,
                    m("time_range", m("from", "2025-05-02", "before", "2025-05-03"))));
            assertEquals(List.of(), treeRootIds(service, stable,
                    m("time_range", m("from", "2025-05-03"))));

            var metadata = service.handleData(SourceMetadata.READ, m("source_id", next), "user");
            var publication = java.time.Instant.parse(text(obj(
                    objects(metadata.get("occurrences")).getFirst().get("ingestion_timestamp")), "value"));
            assertEquals(List.of(next), treeRootIds(service, stable,
                    m("time_range", m("clock", "publication", "from", publication.toString()))));
            assertEquals(List.of(), treeRootIds(service, stable,
                    m("time_range", m("clock", "publication", "before", publication.toString()))));
            assertEquals(List.of(next), service.handleData(INGEST, batch, "user").get("source_ids"));

            var another = m("ref", "root", "text", "Another correction.", "is", "Stable subject",
                    "parts", List.of(m("quote", "Another")), "replaces", old);
            var stale = m("batch_id", "stale", "language", "en", "roots", List.of(another));
            var accepted = service.handleData(INGEST, stale, "user");
            var failed = obj(nestedResults(service, "stale").getFirst().get("result"));
            assertEquals("STALE_SOURCE_VERSION", failed.get("code"), failed.toString());
            assertEquals("none", failed.get("effects"));
            assertFalse(store.nodes.containsKey(list(accepted.get("source_ids")).getFirst()));
            assertEquals(1, store.edges.values().stream().filter(e -> "source_mutation".equals(e.get("label"))).count());
        }
    }

    private static List<String> treeRootIds(BulkService service, String concept, Map<String, Object> filter) {
        var request = m("search_tree", m("concept_id", concept), "source_filter", filter);
        var ids = new ArrayList<String>();
        for (int i = 0; i < 100; i++) {
            var reply = service.handleData(SOURCE_RESULTS, request, "user");
            assertTrue(Set.of("partial", "complete").contains(reply.get("status")), reply.toString());
            for (var row : objects(reply.get("records"))) ids.add(text(row, "source_id"));
            if (reply.get("next_cursor") == null) return ids;
            request = m("cursor", reply.get("next_cursor"));
        }
        return fail("Search did not settle");
    }

    @Test
    void unconstrainedNestedBindingPreparationCanExceedAWorkInterval() throws Exception {
        assertSlowNestedBindingCompletes(true, "250");
    }

    @Test
    void disabledBindingWorkTimeoutAllowsSlowPlanning() throws Exception {
        assertSlowNestedBindingCompletes(false, "0");
    }

    private void assertSlowNestedBindingCompletes(boolean unconstrained, String timeout) throws Exception {
        var delayedBindingRead = new AtomicBoolean();
        var preparationReads = new java.util.concurrent.atomic.AtomicInteger();
        var store = new Store() {
            @Override public boolean unconstrainedLocalResources() { return unconstrained; }

            @Override
            public synchronized <T> T read(Function<Reader, T> work) {
                boolean preparingBindings = StackWalker.getInstance().walk(frames -> frames
                        .filter(frame -> frame.getClassName().equals(BulkService.class.getName()))
                        .findFirst().map(frame -> frame.getMethodName().equals("handleOrdinary")).orElse(false));
                if (preparingBindings) {
                    preparationReads.incrementAndGet();
                    if (delayedBindingRead.compareAndSet(false, true)) {
                        try {
                            Thread.sleep(350);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(e);
                        }
                    }
                }
                return super.read(work);
            }
        };
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "p_");
        config.setProperty("bulk.work-timeout-ms", timeout);
        try (var service = BulkService.managed(store, config, directory.resolve("slow-binding"))) {
            var batch = m("batch_id", "slow", "language", "en", "roots",
                    List.of(m("ref", "root", "text", "slow binding", "is", "slow binding",
                            "parts", List.of(m("quote", "binding", "is", "binding")))));
            assertEquals("accepted", service.handleData(INGEST, batch, "user").get("status"));
            var result = obj(nestedResults(service, "slow").getFirst().get("result"));
            assertEquals("complete", result.get("status"), result.toString());
            assertTrue(delayedBindingRead.get());
            assertEquals(1, preparationReads.get());
        }
    }

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void nestedIngestionRestartsDuringBindingAndPublishesOneCompleteRoot() throws Exception {
        var store = new Store();
        var parts = new ArrayList<Map<String, Object>>();
        var exact = new StringJoiner(" | ");
        for (int i = 0; i < 103; i++) {
            String token = "fixture-" + String.format("%03d", i) + "-end";
            exact.add(token);
            parts.add(m("quote", token, "is", "concept for " + token,
                    "also", List.of("alternate " + token)));
        }
        String body = exact.toString();
        var ns = new Namespaces("p_", List.of());
        String root = ns.run(() -> SourceIdentityFixture.root(body, "user"));
        var nested = m("batch_id", "restart", "language", "en", "roots",
                List.of(m("ref", "root", "text", body, "is", "restart fixture", "parts", parts)));
        var interrupted = new CountDownLatch(1);
        try (var s = service(store, "nested-restart", point -> {
            if (point.equals("nested_binding_progress")) {
                interrupted.countDown();
                throw new AssertionError("stop after verified binding progress");
            }
        })) {
            assertEquals("accepted", s.handleData(INGEST, nested, "user").get("status"));
            assertTrue(interrupted.await(15, TimeUnit.SECONDS));
            assertEquals("error", s.handleData(SourceMetadata.READ, m("source_id", root), "user").get("status"));
            assertEquals("in_progress", s.handleData(INGEST, m("batch_id", "restart", "status", true), "user").get("status"));
            assertTrue(store.edges.values().stream().anyMatch(e ->
                    "primary_binding".equals(obj(e.get("properties")).get("n2_relation_kind"))));
        }
        try (var s = service(store, "nested-restart", ignored -> {})) {
            assertNotEquals("error", s.handleData(INGEST, m("batch_id", "restart", "resume", true), "user").get("status"));
            var result = obj(nestedResults(s, "restart").getFirst().get("result"));
            assertEquals("complete", result.get("status"), result.toString());
            assertEquals(104, ((Number) result.get("completed_assignments")).intValue());
            assertEquals("complete", s.handleData(SourceMetadata.READ, m("source_id", root), "user").get("status"));
            assertEquals(104, store.edges.values().stream().filter(e ->
                    "primary_binding".equals(obj(e.get("properties")).get("n2_relation_kind"))).count());
            assertEquals(103, store.edges.values().stream().filter(e ->
                    "concept_synonym".equals(obj(e.get("properties")).get("n2_relation_kind"))).count());
        }
    }

    private static List<Map<String, Object>> nestedResults(BulkService s, String id) throws Exception {
        for (int i = 0; i < 2500; i++) {
            var result = s.handleData(INGEST, m("batch_id", id, "status", true), "user");
            if (!"in_progress".equals(result.get("status"))) {
                assertEquals("complete", result.get("status"), result.toString());
                var rows = new ArrayList<>(objects(result.get("results")));
                while (result.get("next_cursor") instanceof String cursor) {
                    result = s.handleData(INGEST, m("cursor", cursor), "user");
                    assertEquals("complete", result.get("status"), result.toString());
                    rows.addAll(objects(result.get("results")));
                }
                return rows;
            }
            Thread.sleep(10);
        }
        return fail("Nested batch did not settle: " + id);
    }

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void cancelsExactRecoveredNestedRootThroughManagedRollback() throws Exception {
        var store = new Store();
        var ns = new Namespaces("p_", List.of());
        String body = "Keep the exact source in its frozen intent";
        var request = m("batch_id", "operator-cancel", "language", "en", "roots", List.of(
                m("ref", "root", "text", body, "is", "cancellation fixture", "parts", List.of(
                        m("quote", "exact source", "is", "verbatim source")))));
        var heldBeforePublication = new CountDownLatch(1);
        try (var service = service(store, "nested-cancel", point -> {
            if (point.startsWith("managed_before_commit:" + RootBatches.CHILD)) {
                heldBeforePublication.countDown();
                throw new AssertionError("simulate stopping with accepted write units");
            }
        })) {
            assertEquals("accepted", service.handleData(INGEST, request, "user").get("status"));
            assertTrue(heldBeforePublication.await(15, TimeUnit.SECONDS));
        }

        String key = "maintenance:cancel-source-root-operations-v1";
        try (var scope = ns.enter(); var journal = new BulkJournal(directory.resolve("nested-cancel"), store.target())) {
            String id = (String) list(journal.read("managed-admission").get("writes")).getFirst();
            var pending = journal.read("managed:" + id);
            assertEquals("in_progress", pending.get("phase"));
            journal.write(key, m("namespace", "p_", "target", store.target(), "operations", List.of(
                    m("id", id, "operation", pending.get("operation")))));
        }

        try (var service = service(store, "nested-cancel", point -> {})) {
            var result = obj(nestedResults(service, "operator-cancel").getFirst().get("result"));
            assertEquals("rolled_back", result.get("status"), result.toString());
            assertEquals("OPERATOR_CANCELLED", result.get("code"));
            assertEquals("none", result.get("effects"));
            assertEquals(0, store.nodes.values().stream().filter(n -> "source_root".equals(type(n))).count());
            var replay = service.handleData(INGEST, request, "user");
            assertNotEquals("error", replay.get("status"), replay.toString());
            assertEquals("OPERATOR_CANCELLED",
                    obj(nestedResults(service, "operator-cancel").getFirst().get("result")).get("code"));
        }
        try (var scope = ns.enter(); var journal = new BulkJournal(directory.resolve("nested-cancel"), store.target())) {
            assertNull(journal.read(key));
            assertEquals(1, ((Number) journal.read(key + ":accepted").get("rollback_requested")).intValue());
        }
    }

    private BulkService service(Store store, String dir, Consumer<String> probe) {
        return service(store, dir, "p_", "", probe);
    }

    @Test
    void rawMutationRejectsNewTypedAdmissionWithoutBlockingReadsOrStatus() throws Exception {
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var runtime = service(new Store(), "raw-write-admission", ignored -> {});
                var callers = Executors.newVirtualThreadPerTaskExecutor()) {
            var insert = m("operation_id", "after-raw", "trees", List.of(m(
                    "language", "en", "tree_ref", "root", "content", "A source after administration",
                    "operations", List.of(m("op", "push", "node_ref", "leaf", "content", "source"),
                            m("op", "pop")))));
            var administrative = callers.submit(() -> runtime.withManagementMutation(() -> {
                entered.countDown();
                try {
                    assertTrue(release.await(15, TimeUnit.SECONDS));
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(interrupted);
                }
                return null;
            }));
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                var observations = callers.submit(() -> {
                    var status = runtime.handleData(RootBatches.INSERT,
                            m("operation_id", "after-raw", "status", true), "user");
                    assertEquals("NOT_FOUND", status.get("code"));
                    var lookup = runtime.handleData(LOOKUP_TERMS,
                            m("terms", List.of(m("ref", "source", "term", "source", "language", "en"))), "user");
                    assertEquals("complete", lookup.get("status"), lookup.toString());
                    return runtime.handleData(RootBatches.INSERT, insert, "user");
                });
                assertEquals("GRAPH_BUSY", observations.get(5, TimeUnit.SECONDS).get("code"));
            } finally {
                release.countDown();
            }
            administrative.get(5, TimeUnit.SECONDS);
            var accepted = runtime.handleData(RootBatches.INSERT, insert, "user");
            assertEquals("complete", accepted.get("status"), accepted.toString());
        }
    }

    @Test
    void exactLocatorChecksReusePublishedHitsAndRefreshMisses() throws Exception {
        var reads = new java.util.concurrent.atomic.AtomicInteger();
        var store = new Store() {
            @Override public synchronized <T> T read(Function<Reader,T> work) {
                reads.incrementAndGet();
                return super.read(work);
            }
        };
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", "p_");
        config.setProperty("bulk.cache-published-locators", "true");
        assertFalse(store.unconstrainedLocalResources());
        try (var s = new BulkService(store, config, directory.resolve("publication-locator-cache"),
                ignored -> {}, true, null, SourceIdentityFixture.CLOCK)) {
            var request = m("batch_id", "locator-fixture", "language", "en", "roots", List.of(
                    m("ref", "root", "text", "Source with exact provenance", "is", "source provenance",
                            "parts", List.of(m("quote", "exact provenance", "is", "verbatim provenance")),
                            "source_metadata", m("content_origin", m("locator", "g0:S10001")))));
            assertEquals("accepted", s.handleData(INGEST, request, "user").get("status"));
            String root = text(nestedResults(s, "locator-fixture").getFirst(), "source_id");
            var initial = m("source_id", root, "content_origin_locators", List.of("S10001", "g0:S10001"));
            assertEquals(true, s.handleData(SourceMetadata.READ, initial, "user").get("matches_locator"));
            int before = reads.get();
            assertEquals(true, s.handleData(SourceMetadata.READ, initial, "user").get("matches_locator"));
            assertEquals(before, reads.get(), "A published exact locator match should skip the graph");

            var later = m("source_id", root, "content_origin_locators", List.of("g0:S10002"));
            assertEquals(false, s.handleData(SourceMetadata.READ, later, "user").get("matches_locator"));
            var recorded = s.handleData(SourceMetadata.BACKFILL, m(
                    "operation_id", "new-occurrence", "source_id", root,
                    "expected_source_revision", "content:" + root, "occurrence_key", "g0:S10002",
                    "source_metadata", m("content_origin", m("locator", "g0:S10002"))), "user");
            assertEquals("complete", recorded.get("status"), recorded.toString());
            assertEquals(true, s.handleData(SourceMetadata.READ, later, "user").get("matches_locator"));

            s.withManagementMutation(() -> null);
            before = reads.get();
            assertEquals(true, s.handleData(SourceMetadata.READ, initial, "user").get("matches_locator"));
            assertTrue(reads.get() > before, "An administrative mutation retires prior observations");
        }
    }

    @Test
    void committedOwnerFactsAreSharedOnlyByLiveReaders() throws Exception {
        var ns = new Namespaces("p_", List.of());
        try (var scope = ns.enter()) {
            String owner = hash("owner-operation"), id = TypedIds.root("local source");
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            var current = new AtomicBoolean(true);
            var store = new Store() {
                @Override public boolean unconstrainedLocalResources() { return true; }
                @Override boolean readsLiveImages() { return current.get(); }
                @Override void observedNode(String observed) {
                    if (owner.equals(observed)) reads.incrementAndGet();
                }
            };
            store.nodes.put(owner, m("node_id", owner, "node_type", ManagedGraph.OPERATION,
                    ManagedGraph.PHASE, "committed", "write_sequence", 7L));
            store.nodes.put(id, m("node_id", id, "node_type", "source_root", ManagedGraph.OWNER, owner));
            try (var journal = new BulkJournal(directory.resolve("shared-owner-cache"), store.target())) {
                var graph = new ManagedGraph(store, ns, journal, new Object(), null);
                assertNotNull(graph.read(r -> r.node(id)));
                int before = reads.get();
                assertNotNull(graph.read(r -> r.node(id)));
                assertEquals(before, reads.get(), "Separate live reads should reuse terminal owner facts");

                current.set(false);
                store.nodes.get(owner).put(ManagedGraph.PHASE, "in_progress");
                assertNull(graph.read(r -> r.node(id)));
                assertTrue(reads.get() > before, "A snapshot reader should consult its own operation image");
            }
        }
    }

    private BulkService service(Store store, String dir, String prefix, String reads, Consumer<String> probe) {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", prefix);
        config.setProperty("namespace.read-prefixes", reads);
        return new BulkService(store, config, directory.resolve(dir), probe, true, null, SourceIdentityFixture.CLOCK);
    }

    private static Map<String, Object> select(String ref, String source) {
        return m("ref", ref, "source_id", source,
                "selections", List.of(m("new_ref", ref, "relation", "synonym")));
    }

    private static Map<String, Object> write(BulkService s, String operation, String... roots) {
        var trees = Arrays.stream(roots).map(body -> m("language", "und", "tree_ref", body, "content", body,
                "operations", List.of(m("op", "push", "node_ref", "leaf", "content", "leaf text"), m("op", "pop")))).toList();
        return s.handleData("insert_source_trees", m("language", "und", "operation_id", operation, "trees", trees), "user");
    }

    private static Map<String, Object> bind(BulkService s, String operation, String policy,
                                             String concept, String... sources) {
        var ns = new Namespaces("p_", List.of());
        var assignments = Arrays.stream(sources).map(body -> m("ref", body,
                "source_id", ns.run(() -> SourceIdentityFixture.root(body, "user")), "selections",
                List.of(m("new_ref", "c", "relation", "synonym")))).toList();
        return s.handleData("bind_source_concepts", m("language", "und", "operation_id", operation, "on_failure", policy,
                "new_concepts", List.of(m("ref", "c", "content", concept)), "assignments", assignments), "user");
    }

    private static Map<String, Object> bindWithTerm(
            BulkService s, String operation, String policy, String concept, String... sources) {
        var ns = new Namespaces("p_", List.of());
        var assignments =
                Arrays.stream(sources)
                        .map(
                                body ->
                                        m(
                                                "ref",
                                                body,
                                                "source_id",
                                                ns.run(() -> SourceIdentityFixture.root(body, "user")),
                                                "selections",
                                                List.of(
                                                        m(
                                                                "new_ref",
                                                                "c",
                                                                "relation",
                                                                "synonym"))))
                        .toList();
        return s.handleData(
                "bind_source_concepts",
                m(
                        "language", "und",
                        "operation_id",
                        operation,
                        "on_failure",
                        policy,
                        "new_concepts",
                        List.of(
                                m(
                                        "ref",
                                        "c",
                                        "content",
                                        concept,
                                        "vocabulary",
                                        List.of(
                                                m(
                                                        "term",
                                                        operation,
                                                        "relation",
                                                        "synonym",
                                                        "language",
                                                        "und")))),
                        "assignments",
                        assignments),
                "user");
    }

    private static class Store implements BulkGraph {
        final Map<String, Map<String, Object>> nodes = new LinkedHashMap<>(), edges = new LinkedHashMap<>();
        long revision;
        String partial;
        String crashOwner;
        Map<String, Object> delayed;

        synchronized void deliverDelayed() {
            change(delayed);
            revision++;
        }

        public String target() { return "memory-test"; }
        public void ready() {}
        public boolean sourceIdentitiesSupported() { return true; }
        public boolean absentReceiptProvesAbort() { return false; }
        public void commit(Map<String, Object> unit, String expected) { throw new AssertionError(); }

        boolean readsLiveImages() { return false; }
        void observedNode(String id) {}

        public synchronized <T> T read(Function<Reader,T> code) {
            var ns = Namespaces.current();
            return code.apply(new Reader() {
                public String revision() { return Long.toString(revision); }
                @Override public boolean readsCurrentImages() { return readsLiveImages(); }
                public Map<String, Object> node(String id) {
                    observedNode(id);
                    return ns.readable(id) ? nodes.get(id) : null;
                }
                public Map<String, Object> edge(String id) {
                    var edge = edges.get(id);
                    return edge != null && ns.readable(id) && ns.readable(text(edge, "out"))
                            && ns.readable(text(edge, "in")) ? edge : null;
                }
                public List<Map<String, Object>> edges(String id, boolean outgoing) {
                    return edges.values().stream().filter(e -> id.equals(e.get(outgoing ? "out" : "in")))
                            .filter(e -> edge(text(e, "id")) != null).toList();
                }
                public List<Map<String, Object>> find(String key, String value) {
                    return nodes.values().stream().filter(n -> ns.readable(nodeId(n)))
                            .filter(n -> value.equals(n.get(key)) || n.get(key) instanceof List<?> v && v.contains(value))
                            .toList();
                }
            });
        }

        public synchronized void writeManaged(String expected, List<Map<String, Object>> changes) {
            if (!Long.toString(revision).equals(expected))
                throw new BulkService.KnownAbort("GRAPH_CHANGED", "Fixture revision changed");
            if (crashOwner != null && changes.stream().anyMatch(c -> crashOwner.equals(
                    obj(c.get("image")).get("write_owner")))) {
                crashOwner = null;
                throw new AssertionError("stop after freeze and ancestry, before native submission");
            }
            if ("late-source".equals(partial)) {
                var root = changes.stream().filter(c -> "source_root".equals(
                        obj(c.get("image")).get("node_type"))).findFirst();
                if (root.isPresent()) {
                    delayed = root.get();
                    partial = null;
                    throw new Failure("CONFLICT", "Confirmed conflict with an earlier delayed native effect");
                }
            }
            if (partial != null && changes.stream().anyMatch(c -> "edge".equals(c.get("kind"))
                    && "synonym".equals(obj(c.get("image")).get("label")))) {
                var half = changes.stream().filter(c -> partial.equals("edge") ? "edge".equals(c.get("kind"))
                        : "_n2_primary_binding".equals(obj(c.get("image")).get("node_type"))).findFirst().orElseThrow();
                partial = null;
                change(half);
                revision++;
                throw new IllegalStateException("deliberately lost a partially applied write");
            }
            changes.forEach(this::change);
            revision++;
        }

        private void change(Map<String, Object> change) {
            var n = obj(change.get("image"));
            switch (text(change, "kind")) {
                case "node", "phase" -> nodes.put(nodeId(n), n);
                case "complete_concept" -> {
                    var before = nodes.get(nodeId(n));
                    if (before == null || obj(change.get("expected")).entrySet().stream()
                            .anyMatch(e -> !Objects.equals(before.get(e.getKey()), e.getValue())))
                        throw new BulkService.KnownAbort("GRAPH_CHANGED", "Concept completion preimage changed");
                    var after = new LinkedHashMap<>(before);
                    after.putAll(obj(change.get("set")));
                    after.remove("write_owner");
                    nodes.put(nodeId(n), after);
                }
                case "edge" -> edges.put(text(n, "id"), n);
                case "drop_node" -> nodes.remove(nodeId(n));
                case "drop_edge" -> edges.remove(text(n, "id"));
                default -> throw new AssertionError(change);
            }
        }
    }
}
