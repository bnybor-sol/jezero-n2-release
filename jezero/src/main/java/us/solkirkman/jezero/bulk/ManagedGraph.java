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

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.function.Function;

/** Graph-backed publication overlay. A write never overwrites a shared record's committed image. */
final class ManagedGraph implements BulkGraph {
    static final String OPERATION = "_n2_write_operation", EFFECT = "_n2_write_effect";
    static final String OWNER = "write_owner", PHASE = "write_phase";
    private final BulkGraph physical;
    private final Namespaces ns;
    private final EndpointGraph endpointGraph;
    private final int nativeParallelism;
    private final ExecutorService siblingWorkers;
    private final Semaphore nativeSlots;
    private ReviewFeed recallInventory;

    void attachRecallInventory(ReviewFeed feed) {
        recallInventory = feed;
    }

    private final ThreadLocal<Write> active = new ThreadLocal<>();
    private final ThreadLocal<Boolean> discoveringCandidates = new ThreadLocal<>();
    private final ThreadLocal<SourcePlanner> sourcePlanner = new ThreadLocal<>();

    private static final class SourcePlanner {
        final View view;
        Runnable afterRead;

        SourcePlanner(View view) { this.view = view; }
    }

    private record PlannedSource<T>(T result, Runnable afterRead) {}
    private final Object gate;
    private final BulkJournal journal;
    private boolean administrativeWrite;
    private static final int PROJECTION_CACHE_BYTES = 16 * 1024 * 1024;
    private final Map<String, CommittedProjection> committedProjections =
            new LinkedHashMap<>(16, 0.75f, true);
    private int projectionCacheBytes;
    private volatile ConcurrentMap<String, Long> committedOwnerSequences;

    private record CommittedProjection(
            String baseHash, List<String> effectIds, Map<String, Object> image, int weight) {}

    private CommittedProjection cachedProjection(String id) {
        synchronized (committedProjections) {
            return committedProjections.get(id);
        }
    }

    private void cacheProjection(String id, String baseHash, List<String> effects, Map<String, Object> image) {
        // Include a conservative allowance for the map, IDs and their references.
        long weight = unconstrainedLocalResources() ? 0
                : 128L + 2L * Json.bytes(image) + 64L * image.size()
                        + (long) (96 + id.length() * 2) * effects.size();
        if (weight > PROJECTION_CACHE_BYTES) return;
        var entry = new CommittedProjection(baseHash, List.copyOf(effects), Map.copyOf(image), (int) weight);
        synchronized (committedProjections) {
            var previous = committedProjections.put(id, entry);
            projectionCacheBytes += entry.weight() - (previous == null ? 0 : previous.weight());
            var entries = committedProjections.values().iterator();
            while (projectionCacheBytes > PROJECTION_CACHE_BYTES) {
                projectionCacheBytes -= entries.next().weight();
                entries.remove();
            }
        }
    }

    ManagedGraph(BulkGraph physical, Namespaces ns, BulkJournal journal, Object gate, EndpointGraph endpointGraph) {
        this.physical = physical;
        this.ns = ns;
        this.journal = journal;
        cacheCommittedOwners(true);
        this.gate = gate;
        this.endpointGraph = endpointGraph;
        nativeParallelism = physical.independentManagedWrites()
                ? Math.min(Runtime.getRuntime().availableProcessors(),
                        Math.max(1, Math.max(physical.rootInsertConcurrency(), physical.rootWriteConcurrency())))
                : 1;
        if (unconstrainedLocalResources() && physical.independentManagedWrites()) {
            siblingWorkers = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("n2-sibling-chunk-", 0).factory());
            nativeSlots = null;
        } else {
            siblingWorkers = nativeParallelism > 1
                    ? Executors.newFixedThreadPool(nativeParallelism,
                            Thread.ofPlatform().daemon().name("n2-sibling-chunk-", 0).factory()) : null;
            nativeSlots = siblingWorkers == null ? null : new Semaphore(nativeParallelism, true);
        }
    }

    void closeSiblingWrites() {
        if (siblingWorkers != null) siblingWorkers.close();
    }

    // Both calls run under the write admission monitor. The administrative work
    // itself runs outside it, so reads and operation status stay independent.
    void administrativeWrite(boolean active) {
        administrativeWrite = active;
    }

    boolean administrativeWriteActive() {
        return administrativeWrite;
    }

    private record RevisionStep(String next, Set<String> roots) {}

    private static final String RECALL_HISTORY = "recall-revision-history-v1";
    private final LinkedHashMap<String, RevisionStep> recallHistory = new LinkedHashMap<>();
    private int unsavedRecallSteps;

    void restoreRecallHistory() {
        try {
            var snapshot = journal.read(RECALL_HISTORY);
            var restored = new LinkedHashMap<String, RevisionStep>();
            if (snapshot != null) {
                for (var row : objects(snapshot.get("steps"))) {
                    var roots = new HashSet<String>();
                    for (Object root : list(row.get("roots"))) roots.add((String) root);
                    restored.put(text(row, "before"), new RevisionStep(text(row, "after"), Set.copyOf(roots)));
                }
                if (physical.independentManagedWrites()) {
                    String publication = Boolean.FALSE.equals(snapshot.get("clean_shutdown"))
                            ? uuid() : (String) snapshot.get("managed_publication");
                    physical.restoreManagedPublication(publication);
                }
            }
            synchronized (recallHistory) { recallHistory.putAll(restored); }
        } catch (RuntimeException failure) {
            if (physical.independentManagedWrites()) physical.restoreManagedPublication(uuid());
            System.getLogger(ManagedGraph.class.getName()).log(System.Logger.Level.WARNING,
                    "Recall revision history unavailable; use the normal inventory fallback");
        }
        if (physical.independentManagedWrites()) writeRecallHistory(false);
    }

    void saveRecallHistory(boolean closing) {
        synchronized (recallHistory) {
            if (!closing && unsavedRecallSteps < 64) return;
            if (unsavedRecallSteps == 0 && !physical.independentManagedWrites()) return;
            writeRecallHistory(closing);
        }
    }

    private void writeRecallHistory(boolean closing) {
        var steps = new ArrayList<Map<String, Object>>();
        int bytes = 0;
        for (var entry : recallHistory.sequencedEntrySet().reversed()) {
            var row = m("before", entry.getKey(), "after", entry.getValue().next(),
                    "roots", entry.getValue().roots().stream().sorted().toList());
            bytes += Json.bytes(row);
            if (bytes > 524288) break;
            steps.add(row);
        }
        try {
            var snapshot = m("steps", steps.reversed());
            if (physical.independentManagedWrites()) {
                snapshot.put("clean_shutdown", closing);
                snapshot.put("managed_publication", physical.managedPublication());
            }
            journal.write(RECALL_HISTORY, snapshot);
            unsavedRecallSteps = 0;
        } catch (RuntimeException failure) {
            System.getLogger(ManagedGraph.class.getName()).log(System.Logger.Level.WARNING,
                    "Could not checkpoint derived recall revision history");
        }
    }

    /** A missing transition (external writer, restart or eviction) forces a complete rebuild. */
    Set<String> recallChanges(String before, String after) {
        var roots = new TreeSet<String>();
        synchronized (recallHistory) {
            String at = before;
            for (int i = 0; i <= recallHistory.size(); i++) {
                if (at.equals(after)) return roots;
                var step = recallHistory.get(at);
                if (step == null) break;
                roots.addAll(step.roots);
                at = step.next;
            }
        }
        return null;
    }

    private void nativeWrite(
            String before, List<Map<String, Object>> changes, boolean append, Set<String> roots) {
        BulkGraph.ManagedRevisions revisions;
        if (nativeSlots == null) {
            revisions = physical.writeManagedObserved(before, changes, append);
        } else {
            try {
                nativeSlots.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted before native write admission", e);
            }
            try {
                revisions = physical.writeManagedObserved(before, changes, append);
            } finally {
                nativeSlots.release();
            }
        }
        if (revisions.after() != null && roots != null)
            synchronized (recallHistory) {
                recallHistory.put(revisions.before(), new RevisionStep(revisions.after(), Set.copyOf(roots)));
                unsavedRecallSteps++;
                if (recallHistory.size() > 8192)
                    recallHistory.remove(recallHistory.keySet().iterator().next());
            }
    }

    static final class Write {
        String verifiedActivePhase;
        boolean providerReady;
        final String id;
        Set<String> recallRoots;
        final Map<String, Object> state;
        final Set<String> observed = new LinkedHashSet<>();

        Write(String id, Map<String, Object> state) {
            this.id = id;
            this.state = Collections.synchronizedMap(state);
            for (String field : List.of("parents", "units"))
                this.state.put(field, new java.util.concurrent.CopyOnWriteArrayList<>(list(state.get(field))));
        }

        boolean insertsSources() { return "insert_source_trees".equals(state.get("tool")); }

        long sequence() {
            return ((Number) state.get("sequence")).longValue();
        }

        String phase() {
            return text(state, "phase");
        }
    }

    <T> T inWrite(Write write, java.util.function.Supplier<T> work) {
        write.observed.clear();
        active.set(write);
        try {
            return work.get();
        } finally {
            active.remove();
        }
    }

    Write currentWrite() { return active.get(); }

    boolean awaitingSourceReservation(String root) {
        var current = active.get();
        return physical.inspect(reader -> {
            var marker = reader.node(SourceIds.marker(root));
            if (marker == null || !(marker.get(OWNER) instanceof String owner) || owner.equals(current.id))
                return false;
            var producer = reader.node(owner);
            return producer != null && "in_progress".equals(producer.get(PHASE));
        });
    }

    <T> T readCommitted(Function<Reader, T> work) {
        var current = active.get();
        active.remove();
        try {
            return read(work);
        } finally {
            if (current != null) active.set(current);
        }
    }

    String engineKey() {
        return "write:" + operationId();
    }

    String operationId() {
        return active.get().id;
    }

    private Map<String,Object> releasedOperation(Map<String,Object> state) {
        Object id = state.get("managed_operation");
        if (!(id instanceof String) || !"committed".equals(publishedPhase((String) id)))
            fail("INVALID_CURSOR", "Write publication is unavailable");
        var operation = journal.read("managed:" + id);
        if (operation == null) fail("INVALID_CURSOR", "Write operation unavailable");
        return operation;
    }

    void verifyReleasedPage(Map<String, Object> state) {
        verifyEndpoint(releasedOperation(state).get("endpoint_policy"));
    }

    Map<String,Object> sourceResultForCurrentView(Map<String,Object> result, Map<String,Object> operation) {
        if (!result.containsKey("records") || objects(result.get("records")).stream()
                .noneMatch(row -> "candidate_group".equals(row.get("record_type")))) return result;
        Object policy = operation.get("candidate_policy");
        Object endpointPolicy = operation.get("endpoint_policy");
        if (policy == null && endpointPolicy == null && endpointGraph == null) return result;
        try {
            var endpoint = openEndpoint();
            if (Objects.equals(policy, endpoint == null ? "local" : endpoint.policyVersion())
                    && (endpointPolicy == null || matchesEndpoint(endpointPolicy, endpoint)))
                return result;
        } catch (Failure unavailable) {
            // Withhold lookup data when its visibility cannot be established.
        }
        var filtered = new LinkedHashMap<>(result);
        filtered.put("records", objects(result.get("records")).stream()
                .filter(row -> !"candidate_group".equals(row.get("record_type"))).toList());
        filtered.put("candidate_discovery_incomplete", true);
        filtered.put("ingestion_complete", false);
        return filtered;
    }

    Map<String,Object> releasedSourcePage(Map<String,Object> state, Map<String,Object> page) {
        return sourceResultForCurrentView(page, releasedOperation(state));
    }

    static String effectKey(String target) {
        return "n2-write-effect:" + target;
    }

    @Override public String target() { return physical.target(); }
    @Override public int sourceWindow() { return physical.sourceWindow(); }
    @Override public int sourceConstructionWindow() { return physical.sourceConstructionWindow(); }
    @Override public int asyncRootInsertConcurrency() { return physical.asyncRootInsertConcurrency(); }
    @Override public int rootWriteConcurrency() { return physical.rootWriteConcurrency(); }
    @Override public int rootInsertConcurrency() { return physical.rootInsertConcurrency(); }
    @Override public void ready() {
        var w = active.get();
        if (w == null || !independentManagedWrites()) {
            physical.ready();
        } else if (!w.providerReady) {
            physical.ready();
            w.providerReady = true;
        }
    }
    @Override public boolean sourceIdentitiesSupported() { return physical.sourceIdentitiesSupported(); }
    @Override public boolean independentManagedWrites() { return physical.independentManagedWrites(); }

    @Override public boolean unconstrainedLocalResources() { return physical.unconstrainedLocalResources(); }

    // A missing final receipt can be retried because each frozen physical effect has its
    // own address and stable ownership. This does not assert native transaction abort.
    @Override public boolean absentReceiptProvesAbort() { return true; }

    @Override
    public <T> T read(Function<Reader, T> work) {
        // Source construction submits from inside its planner callback. Release
        // native read resources before those submissions. Other reads keep the
        // provider's consistent and bounded read scope.
        if (active.get() == null || !"insert_source_trees".equals(active.get().state.get("tool")))
            return readView(false, work);
        if (sourceWindow() > 1)
            return physical.read(raw -> readView(raw, null, false, work));
        var revisions = physical.read(r -> List.of(r.revision(), r.sourceObservationRevision()));
        Reader raw = new Reader() {
            public String revision() { return revisions.get(0); }
            public String sourceObservationRevision() { return revisions.get(1); }
            public Map<String, Object> node(String id) {
                return physical.read(r -> r.node(id));
            }
            public Map<String, Object> edge(String id) {
                return physical.read(r -> r.edge(id));
            }
            public List<Map<String, Object>> edges(String id, boolean outgoing) {
                return physical.read(r -> r.edges(id, outgoing));
            }
            public List<Map<String, Object>> candidateEdges(String id, boolean outgoing) {
                return physical.read(r -> r.candidateEdges(id, outgoing));
            }
            public List<Map<String, Object>> find(String key, String value) {
                return physical.read(r -> r.find(key, value));
            }
        };
        // A source manifest and all of its physical edges belong to this primary.
        // Foreign vocabulary is consulted separately during candidate discovery.
        return readView(raw, null, false, work);
    }

    // Keep the capture and submit together for providers with a shared native CAS.
    @Override public <T> T planSourceChange(Function<Reader, T> work) {
        return withProviderGate(() -> {
            if (sourceWindow() <= 1 && siblingWorkers == null) return read(work);
            Function<View, PlannedSource<T>> prepare = view -> {
                var planner = new SourcePlanner(view);
                sourcePlanner.set(planner);
                try {
                    return new PlannedSource<>(work.apply(planner.view), planner.afterRead);
                } finally {
                    sourcePlanner.remove();
                }
            };
            // Release the planning read before joining sibling workers. A queued
            // exclusive operation can otherwise block their shared graph admission.
            var planned = sourceWindow() <= 1 ? read(view -> prepare.apply((View) view))
                    : physical.planSourceChange(raw -> prepare.apply(new View(raw, null, false)));
            if (planned.afterRead() != null) planned.afterRead().run();
            return planned.result();
        });
    }

    private <T> T withProviderGate(java.util.function.Supplier<T> work) {
        if (independentManagedWrites()) return work.get();
        synchronized (gate) { return work.get(); }
    }

    @Override
    public <T> T readSourceManifest(Function<Reader, T> work) {
        if (sourceConstructionWindow() == 1) return read(work);
        // Verification never submits changes from the callback. A bounded consistent
        // provider read can stay open for the whole slice.
        return physical.read(raw -> readView(raw, null, false, work));
    }

    @Override
    public <T> T inspect(Function<Reader, T> work) {
        var remote = openEndpoint();
        return physical.inspect(raw -> readView(raw, remote, false, work));
    }

    <T> T candidateRead(Function<Reader, T> work) {
        var endpoint = openEndpoint();
        String policy = endpoint == null ? "local" : endpoint.policyVersion();
        var w = active.get();
        if (w.state.containsKey("endpoint_policy"))
            verifyEndpoint(w.state.get("endpoint_policy"));
        synchronized (w) {
            Object first = w.state.putIfAbsent("candidate_policy", policy);
            if (first == null) persist(w); // Bind visibility before saving any candidate rows.
            else if (!first.equals(policy))
                fail("VIEW_CHANGED", "Candidate visibility changed during discovery");
        }
        discoveringCandidates.set(true);
        try {
            return physical.inspect(raw -> readView(raw, endpoint, false, work));
        } finally {
            discoveringCandidates.remove();
        }
    }

    @Override
    public <T> T readSourceTopology(Function<Reader, T> work) {
        return readView(true, work);
    }

    @Override public <T> T readBooleanTopology(Function<Reader, T> work) {
        var remote = openEndpoint();
        return physical.readBooleanTopology(raw -> readView(raw, remote, true, true, work));
    }

    <T> T readLocalBoolean(Function<Reader, T> work) {
        return physical.readBooleanTopology(raw -> work.apply(new View(raw, null, true, true)));
    }

    <T> T readExport(boolean topology, boolean booleanRecall, Map<String, String> generations,
                     Function<Reader, T> work) {
        Function<Reader, T> local = raw -> work.apply(new View(raw, null, topology, booleanRecall, generations));
        if (booleanRecall) return physical.readBooleanTopology(local);
        return topology ? physical.readSourceTopology(local) : physical.inspect(local);
    }

    <T> T readLocal(boolean topology, Function<Reader, T> work) {
        Function<Reader, T> local = raw -> work.apply(new View(raw, null, topology));
        return topology ? physical.readSourceTopology(local) : physical.inspect(local);
    }

    @Override public <T> T readReviewProjection(Function<Reader,T> work) {
        return physical.readReviewProjection(raw -> work.apply(new View(raw,null,true)));
    }

    boolean composesEndpoint() { return endpointGraph != null; }

    void scanLocalRoots(java.util.function.Consumer<List<String>> sink) { physical.scanRoots(sink); }

    record ColdFacts(String revision, Map<String, Map<String, String>> roots, List<String> candidates,
                     Map<String, List<Map<String, Object>>> annotations, Set<String> peerIndependent) {
        Object data(String root) {
            return m("bindings", roots.get(root), "annotations", annotations.getOrDefault(root, List.of()),
                    "peer_independent", peerIndependent.contains(root));
        }
    }

    ColdFacts coldFacts(java.util.function.IntConsumer progress) {
        return coldFacts(null, progress);
    }

    ColdFacts coldFacts(List<String> roots, java.util.function.IntConsumer progress) {
        if (ns.reads.size() != 1) return null;
        var facts = new HashMap<String, Map<String, String>>();
        var annotations = new HashMap<String, List<Map<String, Object>>>();
        var peerIndependent = new HashSet<String>();
        var candidates = new LinkedHashSet<String>();
        var revision = new java.util.concurrent.atomic.AtomicReference<String>();
        java.util.function.Consumer<RecallSnapshot> collect = snapshot -> {
            if (revision.get() == null) revision.set(snapshot.revision());
            if (!snapshot.revision().equals(revision.get())
                    && recallChanges(revision.get(), snapshot.revision()) == null)
                fail("GRAPH_CHANGED", "Unaccounted local changes during recall projection");
            var skip = snapshot.slowRoots();
            for (String root : snapshot.roots()) {
                if (Thread.currentThread().isInterrupted())
                    throw new java.util.concurrent.CancellationException();
                if (!candidates.add(root)) fail("INTEGRITY", "Duplicate root in cold recall projection");
                if (skip.contains(root)) continue;
                var view = new View(snapshot, null, true, true);
                var walk = new RecallCatalog.Walk(root);
                try {
                    walk.advance(view, Long.MAX_VALUE);
                    if (walk.published) {
                        var annotationEdges = snapshot.annotationEdges(root);
                        // The Neptune projection defers foreign primary reservations and
                        // externally backed edges. Annotation proofs can still use the peer.
                        if (sourceWindow() > 1 && annotationEdges.isEmpty()) peerIndependent.add(root);
                        if (!annotationEdges.isEmpty()) {
                            var proofs = readBooleanTopology(r -> {
                                if (!snapshot.revision().equals(r.recallLocalRevision()))
                                    fail("GRAPH_CHANGED", "Source annotations changed during recall projection");
                                var projected = new ArrayList<Map<String, Object>>();
                                for (String id : annotationEdges) {
                                    var edge = r.edge(id);
                                    if (edge != null && SourceAnnotations.edge(edge)) {
                                        var proof = SourceAnnotations.proof(r, root, edge);
                                        if (proof != null) projected.add(proof);
                                    }
                                }
                                return List.copyOf(projected);
                            });
                            if (!proofs.isEmpty()) annotations.put(root, proofs);
                        }
                        facts.put(root, walk.bindings);
                    }
                } catch (Bulk.Failure unusual) {
                    // The projected graph reader resolves the unusual shape under its usual guards.
                }
            }
            progress.accept(facts.size());
        };
        boolean supported = roots == null ? physical.scanRecallSnapshots(collect)
                : physical.scanRecallSnapshots(roots, collect, this::recallChanges);
        if (!supported) return null;
        System.getLogger(ManagedGraph.class.getName()).log(System.Logger.Level.INFO,
                "Scored recall cold inventory: {0} of {1} local candidates indexed",facts.size(),candidates.size());
        return new ColdFacts(Objects.requireNonNull(revision.get()), facts, List.copyOf(candidates),
                annotations, peerIndependent);
    }

    /**
     * Reuse a finished review inventory, or obtain candidate IDs and their bindings in one native
     * scan.
     */
    ColdFacts initialRecallRoots(java.util.function.Consumer<List<String>> sink,
                                 java.util.function.IntConsumer progress, boolean allowEmbeddedSnapshot) {
        ColdFacts nativeFacts = null;
        if (ns.reads.size() != 1
                || recallInventory == null
                || !recallInventory.scanSeededRoots(sink)) {
            if (sourceWindow() == 1 && allowEmbeddedSnapshot) {
                try {
                    nativeFacts = coldFacts(progress);
                } catch (java.util.concurrent.CancellationException interrupted) {
                    throw interrupted;
                } catch (RuntimeException unavailable) {
                    System.getLogger(ManagedGraph.class.getName())
                            .log(
                                    System.Logger.Level.WARNING,
                                    "Native recall inventory unavailable; using the projected root reader",
                                    unavailable);
                }
            }
            if (nativeFacts == null) physical.scanRecallRoots(sink);
            else sink.accept(nativeFacts.candidates());
        }
        scanPeerRoots(sink);
        return nativeFacts;
    }

    @Override
    public void scanRecallRoots(java.util.function.Consumer<List<String>> sink) {
        physical.scanRecallRoots(sink);
        scanPeerRoots(sink);
    }

    boolean canRefreshPeerInventory() { return endpointGraph != null && ns.reads.size() == 1; }

    void scanPeerRoots(java.util.function.Consumer<List<String>> sink) {
        var peer = openEndpoint();
        if (peer == null || peer.origins().isEmpty()) return;
        // Read only the authenticated peer's indexed candidates. A busy export may keep the
        // background inventory pending; never restart the expensive local scan just to poll it.
        String after = "";
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.MINUTES.toNanos(10);
        while (true) {
            if (Thread.currentThread().isInterrupted())
                throw new java.util.concurrent.CancellationException();
            List<String> page;
            try {
                page = peer.rootIdsAfter(after, 32);
            } catch (Failure e) {
                if (!Set.of("GRAPH_BUSY", "GRAPH_UNAVAILABLE").contains(e.code)
                        || System.nanoTime() >= deadline) throw e;
                java.util.concurrent.locks.LockSupport.parkNanos(500_000_000L);
                continue;
            }
            for (String id : page) {
                if (!peer.origins().containsKey(Namespaces.owner(id)) || id.compareTo(after) <= 0)
                    fail("INTEGRITY", "Exported root page is unordered or outside its namespace");
                after = id;
            }
            sink.accept(page);
            if (page.size() < 32) break;
        }
        peer.verify();
    }

    EndpointGraph.View openEndpoint() {
        var current = endpointGraph;
        return current == null ? null : current.open();
    }

    private <T> T readView(boolean topology, Function<Reader, T> work) {
        var remote = openEndpoint();
        Function<Reader, T> read = raw -> readView(raw, remote, topology, work);
        return topology ? physical.readSourceTopology(read) : physical.read(read);
    }

    private <T> T readView(Reader raw, EndpointGraph.View remote, boolean topology, Function<Reader, T> work) {
        return readView(raw, remote, topology, false, work);
    }

    private <T> T readView(Reader raw, EndpointGraph.View remote, boolean topology, boolean booleanRecall,
                           Function<Reader, T> work) {
        if (remote != null) remote = remote.live();
        var view = new View(raw, remote, topology, booleanRecall);
        T result = view.namespaces.run(() -> work.apply(view));
        if (remote != null) remote.verify();
        return result;
    }

    @Override
    public void commit(Map<String, Object> unit, String revision) {
        stage(unit, revision, false);
    }

    @Override
    public void commitSource(Map<String, Object> unit, String revision) {
        stage(unit, revision, true);
    }

    void persist(Write write) {
        synchronized (write) {
            Map<String, Object> state;
            synchronized (write.state) {
                state = new LinkedHashMap<>(write.state);
            }
            journal.write("managed:" + write.id, state);
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Object> mutable(Map<String, Object> m, String key) {
        return (List<Object>) m.get(key);
    }

    void claimWriter() {
        String id = TypedIds.writeAdmission(ns.primary);
        var desired = m("node_id", id, "node_type", OPERATION, PHASE, "writer",
                "write_intent", journal.writerFingerprint(), "write_sequence", 0L);
        while (true) {
            var observed = physical.read(r -> m("revision", r.revision(), "node", r.node(id)));
            if (observed.get("node") != null) {
                if (!SourceIds.compatibleNode(obj(observed.get("node")), desired))
                    fail("TARGET_CONFLICT", "A different journal owns managed writes to this namespace");
                return;
            }
            try {
                nativeWrite(
                        text(observed, "revision"), List.of(m("kind", "node", "image", desired)),
                        false,
                        Set.of());
            } catch (BulkService.KnownAbort conflict) {
                if (!"GRAPH_CHANGED".equals(conflict.code)) throw conflict;
            }
        }
    }

    private Map<String, Object> phaseImage(Write w, String phase, String publicationTime) {
        var image = m("node_id", w.id, "node_type", OPERATION, PHASE, phase,
                "write_sequence", w.sequence(), "write_intent", w.state.get("intent"));
        if ("committed".equals(phase) && w.state.get("outcome") instanceof Map<?, ?> outcome) {
            if (w.insertsSources()) {
                var receipt = sourceReceipt(obj(w.state.get("request")));
                if (publicationTime != null) receipt.put(SourceMetadata.PUBLICATION_TIME, publicationTime);
                image.put("write_payload", Json.string(receipt));
            } else if (INGEST.equals(w.state.get("tool"))) {
                var receipt = m("source_id", outcome.get("source_id"), "source_nodes", outcome.get("source_nodes"),
                        "completed_assignments", outcome.get("completed_assignments"), "reused", outcome.get("reused"),
                        "ingestion_complete", true);
                if (outcome.containsKey(SourceVersions.REPLACES))
                    receipt.put(SourceVersions.REPLACES, outcome.get(SourceVersions.REPLACES));
                if (publicationTime != null) receipt.put(SourceMetadata.PUBLICATION_TIME, publicationTime);
                image.put("write_payload", Json.string(receipt));
            } else if (outcome.containsKey("source_metadata_record_id")) {
                image.put("write_payload", Json.string(m("source_id", outcome.get("source_id"),
                        "source_metadata_record_id", outcome.get("source_metadata_record_id"))));
            } else if (Boolean.TRUE.equals(outcome.get("compact"))) {
                image.put("write_payload", Json.string(m("compact", true,
                        "completed_assignments", outcome.get("completed_assignments"),
                        "completion_scope", "submitted_assignments")));
            }
        }
        return image;
    }

    static Map<String, Object> sourceReceipt(Map<String, Object> request) {
        var trees = new ArrayList<Map<String, Object>>();
        for (var tree : objects(request.get("trees")))
            trees.add(m("record_type", "source_tree", "tree_ref", tree.get("tree_ref"),
                    "source_id", SourceIdentity.root(tree),
                    "source_nodes", 1L + objects(tree.get("operations")).stream()
                            .filter(op -> !"pop".equals(op.get("op"))).count()));
        return m("compact", true, "records", trees, "construction_complete", true);
    }

    void publish(Write w, String phase) {
        withProviderGate(() -> {
            publishPhase(w, phase);
            var committed = committedOwnerSequences;
            if (committed != null && "committed".equals(phase)) committed.putIfAbsent(w.id, w.sequence());
            return null;
        });
    }

    void cacheCommittedOwners(boolean enabled) {
        committedOwnerSequences = enabled && physical.unconstrainedLocalResources() ? new ConcurrentHashMap<>() : null;
    }

    private void publishPhase(Write w, String phase) {
        String predecessor = "committed".equals(phase)
                ? (String) obj(w.state.get("request")).get(SourceVersions.REPLACES) : null;
        String versionControl = SourceVersions.controlId(ns.primary);
        for (int attempt = 0; attempt < 16; attempt++) {
            try {
                var result = physical.read(r -> {
                    var read = m("revision", r.revision(), "record", r.node(w.id));
                    if (predecessor != null) {
                        read.put("replacement", SourceVersions.successor(r, predecessor));
                        read.put("source_versions", r.node(versionControl));
                    }
                    return read;
                });
                var existing = result.get("record");
                var old = existing == null ? null : obj(existing);
                String previousPublication = publicationTime(old);
                String sampledPublication = "committed".equals(phase) && Boolean.TRUE.equals(
                        w.state.get("track_source_metadata")) && previousPublication == null
                        ? java.time.Instant.now().toString() : previousPublication;
                var image = phaseImage(w, phase, sampledPublication);
                if (existing != null && SourceIds.compatibleNode(obj(existing), image)) return;
                if (existing != null) {
                    if (!OPERATION.equals(type(old)) || !Objects.equals(old.get("write_intent"), w.state.get("intent"))
                            || !SourceIds.compatibleNode(old, phaseImage(w, text(old, PHASE), previousPublication)))
                        fail("INTEGRITY", "Write operation address is occupied");
                    String from = text(old, PHASE);
                    if (Set.of("committed", "rolled_back").contains(from)
                            || (from.equals("rolling_back") && !phase.equals("rolled_back")))
                        fail("INTEGRITY", "Illegal write lifecycle transition");
                }
                var changes = new ArrayList<Map<String, Object>>();
                changes.add(m("kind", existing == null ? "node" : "phase", "image", image,
                        "prior_phase", old == null ? null : old.get(PHASE)));
                Set<String> changedRoots = w.recallRoots;
                if (predecessor != null) {
                    if (result.get("replacement") != null)
                        fail("STALE_SOURCE_VERSION", "The supplied predecessor already has a successor");
                    String successor = text(obj(w.state.get("outcome")), "source_id");
                    changes.add(m("kind", "edge", "image", SourceVersions.edge(predecessor, successor, w.id)));
                    var control = m("node_id", versionControl, "node_type", OPERATION, PHASE, SourceVersions.PHASE,
                            "write_sequence", 0L, "write_intent", versionControl, "write_payload", w.id);
                    var before = result.get("source_versions");
                    changes.add(before == null ? m("kind", "node", "image", control)
                            : m("kind", "phase", "image", control, "prior_phase", SourceVersions.PHASE,
                                    "prior_payload", text(obj(before), "write_payload")));
                    changedRoots = Set.of(predecessor, successor);
                }
                nativeWrite(
                        text(result, "revision"), changes,
                        w.insertsSources() && ("in_progress".equals(phase) || "committed".equals(phase)),
                        "committed".equals(phase) ? changedRoots : Set.of());
                return;
            } catch (BulkService.KnownAbort conflict) {
                if (!"GRAPH_CHANGED".equals(conflict.code)) throw conflict;
            } catch (IllegalStateException unavailable) {
                java.util.concurrent.locks.LockSupport.parkNanos(10_000_000L);
                if (Thread.currentThread().isInterrupted()) throw unavailable;
            }
        }
        throw new IllegalStateException("Graph lifecycle is temporarily unavailable");
    }

    private static String publicationTime(Map<String, Object> record) {
        if (record == null || !OPERATION.equals(type(record)) || !"committed".equals(record.get(PHASE))
                || !(record.get("write_payload") instanceof String payload)) return null;
        return (String) Json.object(payload).get(SourceMetadata.PUBLICATION_TIME);
    }

    String publishedPhase(String id) {
        return physical.read(r -> {
            var record = r.node(id);
            return record == null ? null : text(record, PHASE);
        });
    }

    /** A terminal graph lifecycle record is the durable compact replay receipt. */
    Map<String, Object> terminalOperation(String id) {
        return physical.read(r -> {
            var record = r.node(id);
            if (record == null
                    || !OPERATION.equals(type(record))
                    || !Set.of("committed", "rolled_back").contains(record.get(PHASE))) return null;
            return m(
                    "phase", record.get(PHASE),
                    "intent", record.get("write_intent"),
                    "sequence", record.get("write_sequence"),
                    "compact_receipt", record.get("write_payload"));
        });
    }

    private void stage(Map<String, Object> unit, String revision, boolean source) {
        stage(unit, revision, source, Runnable::run);
    }

    void commitSource(Map<String, Object> unit, String revision, Consumer<Runnable> lifecycle) {
        stage(unit, revision, true, lifecycle);
    }

    private void stage(Map<String, Object> unit, String revision, boolean source, Consumer<Runnable> lifecycle) {
        var w = active.get();
        if (w == null) throw new IllegalStateException("Missing managed write admission");
        var planner = source ? sourcePlanner.get() : null;
        if (planner != null && planner.afterRead != null)
            throw new IllegalStateException("Source planning scope already has a pending native unit");
        withProviderGate(() -> {
            if (!w.phase().equals("in_progress"))
                throw new BulkService.KnownAbort("ANCESTOR_ROLLBACK", "Write is rolling back");
            String receiptId = text(unit, "receipt");
            String planKey = "managed-unit:" + w.id + ":" + receiptId;
            var frozen = journal.read(planKey);
            if (frozen == null) {
                // Revalidate the intended addresses before registering producers and
                // making the dependent effects recoverable.
                Function<Reader, Map<String,Object>> freeze = view -> {
                    if (!independentManagedWrites() && !revision.equals(view.revision()))
                        throw changed("Observation changed before freezing");
                    if (!source && sourceWindow() > 1) BulkService.prefetchBindingUnit(view, unit);
                    validate(unit, view, source);
                    var roots = new LinkedHashSet<String>();
                    for (var check : objects(unit.getOrDefault("primary_checks", List.of()))) {
                        var node = view.node(text(check, "source_id"));
                        roots.add(SourceLifecycle.root(view, node));
                    }
                    var composed = (View) view;
                    long ordinal = list(w.state.get("units")).size();
                    var effects = new ArrayList<Map<String, Object>>();
                    for (var update : objects(unit.getOrDefault("updates", List.of())))
                        effects.add(effect(w, receiptId, ordinal, update, false, view.node(text(update, "id"))));
                    var sharedPairs = new HashMap<String, Map<String, Object>>();
                    for (var edge : objects(unit.get("edges")))
                        if (synonymEdge(edge)) sharedPairs.put(text(edge, "id"), edge);
                    for (var update : objects(unit.getOrDefault("edge_updates", List.of()))) {
                        String id = text(update, "id");
                        // The planned pair contains the assertion set from which this
                        // contribution was derived, even when that set is hidden now.
                        var before = sharedPairs.get(id);
                        if (before == null) before = view.edge(id);
                        effects.add(effect(w, receiptId, ordinal, update, true, obj(before.get("properties"))));
                    }
                    return m("revision", composed.endpointPolicy(), "origins", composed.origins(),
                            "review_roots", List.copyOf(roots), "effects", effects);
                };
                // Insert units are prepared against the owner-local revision, including
                // their occurrence metadata. Peer revisions do not guard local source records.
                var endpoint = planner != null ? freeze.apply(planner.view)
                        : w.insertsSources() ? readLocal(false, freeze) : readView(false, freeze);
                register(w);
                var changes = new ArrayList<Map<String, Object>>();
                var nodeIds = new HashSet<String>();
                for (var n : objects(unit.get("nodes"))) {
                    nodeIds.add(nodeId(n));
                    changes.add(m("kind", "node", "image", Bindings.concept(n)
                            ? TypedConcepts.completeOwnerless(Map.of(), n) : tagged(n, w.id)));
                }
                for (var e : objects(unit.get("edges")))
                    if (!Boolean.TRUE.equals(e.get("_existing")) || synonymEdge(e)) {
                        if (synonymEdge(e)) {
                            var witness = Bindings.pairWitness(text(e, "id"), text(e, "out"), text(e, "in"));
                            if (nodeIds.add(nodeId(witness))) changes.add(m("kind", "node", "image", witness));
                        }
                        var image = Boolean.TRUE.equals(e.get("_existing")) ? synonymBase(e) : edgeImage(e);
                        var generations = endpointGenerations(e, obj(endpoint.get("origins")));
                        if (!generations.isEmpty())
                            image.put("foreign_generation", generations.size() == 1
                                    ? generations.firstEntry().getValue() : Json.string(generations));
                        image.put("properties", tagged(obj(image.get("properties")), w.id));
                        changes.add(m("kind", "edge", "image", image));
                    }
                changes.addAll(objects(endpoint.get("effects")));
                var receipt = source ? SourceDelta.receipt(unit)
                        : m("node_id", receiptId, "node_type", "_n2_receipt", "unit_hash", unit.get("hash"));
                changes.add(m("kind", "node", "image", tagged(receipt, w.id)));
                frozen = m("hash", unit.get("hash"), "changes",
                        sharedSynonymEffects(w, receiptId, list(w.state.get("units")).size(), changes),
                        "revision", revision, "additive_synonyms", true,
                        "endpoint_policy", endpoint.get("revision"), "review_roots", endpoint.get("review_roots"));
                if (endpoint.get("revision") != null) w.state.put("endpoint_policy", endpoint.get("revision"));
                journal.write(planKey, frozen);
            } else if (!Objects.equals(frozen.get("hash"), unit.get("hash")))
                fail("CONFLICT", "Frozen unit effects changed");
            if (!list(w.state.get("units")).contains(planKey)) {
                mutable(w.state, "units").add(planKey);
                persist(w);
            }
            w.state.put("pending_unit", planKey);
            persist(w);
            var frozenEffects = frozen;
            Runnable apply = () -> lifecycle.accept(() -> applyPending(w, planKey, frozenEffects));
            if (planner != null && siblingWorkers != null) planner.afterRead = apply;
            else apply.run();
            return null;
        });
    }

    private static BulkService.KnownAbort changed(String message) {
        return new BulkService.KnownAbort("GRAPH_CHANGED", message);
    }

    private void validate(Map<String, Object> unit, Reader r, boolean source) {
        if (source) {
            try {
                SourceDelta.checkPreimages(r, unit);
            } catch (BulkService.KnownAbort e) {
                throw changed(e.getMessage());
            }
            return;
        }
        var sharedWitnesses = new HashSet<String>();
        for (var edge : objects(unit.get("edges")))
            if (synonymEdge(edge)) sharedWitnesses.add(Bindings.pairMarker(text(edge, "id")));
        for (var check : objects(unit.get("checks"))) {
            if (sharedWitnesses.contains(text(check, "id"))) continue;
            var current = r.node(text(check, "id"));
            if (current == null || !hash(current).equals(check.get("hash")))
                throw changed("Binding observation changed");
        }
        for (var node : objects(unit.get("nodes"))) {
            if (Bindings.concept(node)) continue;
            var actual = r.node(nodeId(node));
            if (actual == null) continue;
            if (synonymMarker(node) && SourceIds.compatibleNode(actual, node)) continue;
            throw changed("Binding vertex became occupied");
        }
        for (var edge : objects(unit.get("edges"))) {
            // Native admission validates the exact pair scaffold. Its currently
            // visible assertion set is independent of this operation's contribution.
            if (synonymEdge(edge)) continue;
            var current = r.edge(text(edge, "id"));
            if (Boolean.TRUE.equals(edge.get("_existing"))) {
                if (current == null || !hash(current).equals(hash(edgeImage(edge))))
                    throw changed("Binding relationship changed");
            } else if (current != null) throw changed("Binding relationship became occupied");
        }
        try {
            var checks = new LinkedHashMap<>(unit);
            checks.put("edge_updates", objects(unit.getOrDefault("edge_updates", List.of())).stream()
                    .filter(update -> !synonymEdge(obj(update.get("after")))).toList());
            TypedConcepts.validatePreimages(r, checks);
        } catch (BulkService.KnownAbort e) {
            throw changed(e.getMessage());
        }
    }

    private Map<String, Object> effect(Write w, String unit, long ordinal,
                                       Map<String, Object> update, boolean edge, Map<String, Object> before) {
        String target = text(update, "id");
        ns.requireOwned(target);
        var set = new LinkedHashMap<>(obj(update.get("set")));
        var additions = m();
        for (String field : List.of("vocabulary", "vocabulary_assertions", "n2_assertions")) {
            if (set.remove(field) instanceof String value) {
                List<Object> previous = before.get(field) instanceof String p
                        ? list(Json.parse(p)) : List.of();
                var appended = list(Json.parse(value)).stream().filter(v -> !previous.contains(v)).toList();
                additions.put(field, appended);
            }
        }
        if (set.containsKey("lookup_key") && additions.containsKey("vocabulary")) {
            set.remove("lookup_key");
            set.remove("definition_hash");
        }
        var terms = new TreeSet<String>();
        terms.add(effectKey(target));
        if (obj(update.get("set")).get("lookup_key") instanceof List<?> values)
            for (var value : values) terms.add((String) value);
        String id = TypedIds.hashFields("n2-write-effect-v1", w.id, unit, target,
                edge ? "edge" : "vertex");
        return m("kind", "node", "image", m("node_id", id, "node_type", EFFECT, OWNER, w.id,
                "write_target", target, "write_payload", Json.string(m("set", set, "add", additions)),
                "write_sequence", ordinal, "write_edge", edge, "lookup_key", new ArrayList<>(terms)));
    }

    private static boolean synonymMarker(Map<String, Object> node) {
        return "_n2_synonym_identity".equals(type(node));
    }

    static boolean synonymEdge(Map<String, Object> edge) {
        return "synonym".equals(edge.get("label"))
                && "concept_synonym".equals(obj(edge.get("properties")).get("n2_relation_kind"));
    }

    private static Map<String, Object> synonymBase(Map<String, Object> image) {
        var base = edgeImage(image);
        var properties = new LinkedHashMap<>(obj(base.get("properties")));
        properties.remove(OWNER);
        properties.remove("n2_operation_id");
        properties.remove(WriteProvenance.PRINCIPAL);
        properties.put("n2_assertions", "[]");
        base.put("properties", properties);
        return base;
    }

    private static TreeMap<String, Object> endpointGenerations(
            Map<String, Object> edge, Map<String, ?> origins) {
        var pins = new TreeMap<String, Object>();
        for (String endpoint : List.of("out", "in")) {
            String owner = Namespaces.owner(text(edge, endpoint));
            if (origins.containsKey(owner)) pins.put(owner, origins.get(owner));
        }
        return pins;
    }

    private static boolean generationsMatch(Map<String, Object> edge, Map<String, ?> origins) {
        if (!(edge.get("foreign_generation") instanceof String expected)) return true;
        var current = endpointGenerations(edge, origins);
        return current.size() == 1 ? expected.equals(current.firstEntry().getValue())
                : current.size() > 1 && expected.equals(Json.string(current));
    }

    private static boolean sameSynonym(Map<String, Object> actual, Map<String, Object> expected) {
        for (String field : List.of("id", "out", "in", "label", "foreign_generation"))
            if (!Objects.equals(actual.get(field), expected.get(field))) return false;
        var properties = obj(actual.get("properties"));
        return "synonym".equals(properties.get("edge_type"))
                && !Boolean.TRUE.equals(properties.get("historical"))
                && "concept_synonym".equals(properties.getOrDefault("n2_relation_kind", "concept_synonym"));
    }

    // The pair and its marker are reusable. Only the asserting operation owns its effect.
    private List<Map<String, Object>> sharedSynonymEffects(Write w, String unit, long ordinal,
                                                          List<Map<String, Object>> original) {
        var changes = new ArrayList<Map<String, Object>>();
        for (var change : original) {
            var image = obj(change.get("image"));
            if ("node".equals(change.get("kind")) && synonymMarker(image)) {
                var marker = new LinkedHashMap<>(image);
                marker.remove(OWNER);
                changes.add(m("kind", "node", "image", marker));
            } else if ("edge".equals(change.get("kind")) && synonymEdge(image)) {
                var assertions = Bindings.assertions(image);
                changes.add(m("kind", "edge", "image", synonymBase(image)));
                if (!assertions.isEmpty()) {
                    String target = text(image, "id");
                    String id = TypedIds.hashFields("n2-write-effect-v1", w.id, unit, target, "edge");
                    var additions = m("n2_assertions", assertions);
                    // A legacy first assertion kept its writer on the edge image.
                    if (obj(image.get("properties")).get(WriteProvenance.PRINCIPAL) instanceof String writer
                            && assertions.stream().noneMatch(assertion -> writer.equals(assertion.get(WriteProvenance.PRINCIPAL))))
                        additions.put(WriteProvenance.ASSERTION_WRITERS, List.of(writer));
                    changes.add(m("kind", "node", "image", m("node_id", id, "node_type", EFFECT, OWNER, w.id,
                            "write_target", target, "write_payload",
                            Json.string(m("set", m(), "add", additions)),
                            "write_sequence", ordinal, "write_edge", true, "lookup_key", List.of(effectKey(target)))));
                }
            } else changes.add(change);
        }
        return changes;
    }

    private List<Map<String, Object>> materializedChanges(Write w, String planKey, Map<String, Object> frozen) {
        var changes = objects(frozen.get("changes"));
        if (Boolean.TRUE.equals(frozen.get("additive_synonyms"))) return changes;
        // Resume legacy frozen units with the same receipt and assertion identities.
        String receipt = nodeId(obj(changes.getLast().get("image")));
        return sharedSynonymEffects(w, receipt, list(w.state.get("units")).indexOf(planKey), changes);
    }

    private static Map<String, Object> tagged(Map<String, Object> image, String owner) {
        var result = new LinkedHashMap<>(image);
        result.put(OWNER, owner);
        return result;
    }

    private void register(Write w) {
        var completed = new HashSet<String>();
        for (String parent : w.observed) {
            boolean missing;
            synchronized (gate) { missing = dependencyPhase.apply(parent) == null; }
            if (missing && "committed".equals(publishedPhase(parent))) completed.add(parent);
        }
        synchronized (gate) {
            if (!"in_progress".equals(w.phase()))
                throw new BulkService.KnownAbort("ANCESTOR_ROLLBACK", "Write stopped");
            for (String parent : w.observed) {
                String phase = dependencyPhase.apply(parent);
                if ("committed".equals(phase) || completed.contains(parent)) continue;
                if (phase == null) throw changed("A producer was retired during dependency registration");
                if (!"in_progress".equals(phase))
                    throw new BulkService.KnownAbort("ANCESTOR_ROLLBACK", "Observed producer stopped");
                if (!list(w.state.get("parents")).contains(parent))
                    mutable(w.state, "parents").add(parent);
            }
            if (!w.observed.isEmpty()) persist(w);
        }
    }

    private Function<String, String> dependencyPhase = id -> null;
    private java.util.function.BiConsumer<Write, String> addressConflict = (write, owner) -> {};

    void coordinateDependencies(Function<String, String> resolver,
                                java.util.function.BiConsumer<Write, String> conflictHandler) {
        dependencyPhase = resolver;
        addressConflict = conflictHandler;
    }

    void validateDependencies(Write w) {
        verifyEndpoint(w.state.get("endpoint_policy"));
        register(w);
    }

    private void prefetchChanges(Reader reader, List<Map<String, Object>> changes) {
        if (sourceWindow() <= 1) return;
        var nodes = new ArrayList<String>();
        var edges = new ArrayList<String>();
        for (var change : changes) {
            var image = obj(change.get("image"));
            if (text(change, "kind").endsWith("edge")) {
                edges.add(text(image, "id"));
                nodes.add(text(image, "out"));
                nodes.add(text(image, "in"));
            } else nodes.add(nodeId(image));
        }
        reader.prefetch(nodes, edges, List.of());
    }

    private void applyFrozen(Write w, Map<String, Object> frozen, List<Map<String, Object>> changes) {
        verifyEndpoint(frozen.get("endpoint_policy"));
        var observation = observeEffects(w, changes);
        var deletes = objects(observation.get("deletes"));
        if (!deletes.isEmpty()) {
            writeBatches(text(observation, "revision"), deletes);
            observation = observeEffects(w, changes);
            if (!objects(observation.get("deletes")).isEmpty())
                fail("GRAPH_CHANGED", "Managed effect addresses changed after reclamation");
        }
        var missing = objects(observation.get("missing"));
        if (missing.isEmpty()) return;
        // The first submission uses the semantic observation's fence. Recovery relies
        // on the same frozen address/image plus a new observation of missing effects.
        String current = text(observation, "revision");
        // A native change after the first read is checked again by the provider
        // revision guard; only the original frozen images can ever be submitted.
        if (!writeSiblingChunks(w, changes.getLast(), current, missing))
            writeBatches(current, missing, w.insertsSources());
        verifyEndpoint(frozen.get("endpoint_policy"));
    }

    private boolean writeSiblingChunks(Write w, Map<String, Object> receipt, String revision,
                                       List<Map<String, Object>> missing) {
        // A small native unit already fits one transaction. Larger units can share
        // workers while the original frozen plan remains the recovery authority.
        if (siblingWorkers == null || missing.size() <= 2 * nativeParallelism || !missing.contains(receipt)
                || !Set.of(RootBatches.INSERT, RootBatches.BIND, INGEST).contains(w.state.get("tool")))
            return false;
        var nodes = new ArrayList<Map<String, Object>>();
        var edges = new ArrayList<Map<String, Object>>();
        var addresses = new HashSet<String>();
        for (var change : missing) {
            if (change == receipt || change.equals(receipt)) continue;
            var image = obj(change.get("image"));
            switch (text(change, "kind")) {
                case "node" -> {
                    if (!addresses.add(nodeId(image))) return false;
                    // An isolated reservation can be committed first. A small
                    // source that claims its ID with its data stays atomic.
                    if ("_n2_source_tree".equals(type(image))) return false;
                    nodes.add(change);
                }
                case "edge" -> {
                    if (!addresses.add(text(image, "id"))) return false;
                    edges.add(change);
                }
                default -> { return false; }
            }
        }
        boolean append = w.insertsSources();
        var producer = new HashMap<String, Integer>();
        var chunks = new ArrayList<List<Map<String, Object>>>();
        var vertices = append ? nodes : nodes.stream().filter(change -> {
            String kind = type(obj(change.get("image")));
            return "concept_leaf".equals(kind) || "concept_branch".equals(kind);
        }).toList();
        for (var chunk : effectChunks(vertices)) addVertexChunk(chunks, producer, chunk);
        if (!append) {
            var remaining = new ArrayList<Map<String, Object>>();
            for (var node : nodes) {
                var image = obj(node.get("image"));
                String id = nodeId(image);
                if (producer.containsKey(id)) continue;
                Integer anchor = "_n2_primary_binding".equals(type(image))
                        ? producer.get(image.get("concept_id")) : null;
                if (anchor == null) remaining.add(node);
                else {
                    producer.put(id, anchor);
                    chunks.get(anchor).add(node);
                }
            }
            for (var chunk : effectChunks(remaining)) addVertexChunk(chunks, producer, chunk);
        }

        var joins = new LinkedHashMap<Set<Integer>, List<Map<String, Object>>>();
        for (var edge : edges) {
            var image = obj(edge.get("image"));
            var parents = new LinkedHashSet<Integer>();
            for (String endpoint : List.of(text(image, "out"), text(image, "in"))) {
                Integer chunk = producer.get(endpoint);
                if (chunk != null) parents.add(chunk);
            }
            // Keep subtree vertices and their internal edges in one native chunk.
            // Edges crossing chunk boundaries join the actual endpoint producers.
            if (parents.size() == 1) chunks.get(parents.iterator().next()).add(edge);
            else joins.computeIfAbsent(Set.copyOf(parents), ignored -> new ArrayList<>()).add(edge);
        }
        var submitted = new ArrayList<CompletableFuture<Void>>();
        for (var chunk : chunks) submitted.add(submitSiblingChunk(revision, chunk, append, Set.of()));
        for (var join : joins.entrySet()) {
            var parents = new HashSet<CompletableFuture<Void>>();
            for (int index : join.getKey()) parents.add(submitted.get(index));
            for (var chunk : effectChunks(join.getValue()))
                submitted.add(submitSiblingChunk(revision, chunk, append, parents));
        }
        try {
            // allOf settles every admitted sibling, including when one failed.
            // Rollback then sees a frozen plan containing every possible effect.
            CompletableFuture.allOf(submitted.toArray(CompletableFuture[]::new)).join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException cause) throw cause;
            throw failure;
        }
        writeBatches(revision, List.of(receipt), append);
        return true;
    }

    private static void addVertexChunk(List<List<Map<String, Object>>> chunks,
                                       Map<String, Integer> producer, List<Map<String, Object>> chunk) {
        for (var vertex : chunk) producer.put(nodeId(obj(vertex.get("image"))), chunks.size());
        chunks.add(new ArrayList<>(chunk));
    }

    private List<List<Map<String, Object>>> effectChunks(List<Map<String, Object>> effects) {
        var chunks = new ArrayList<List<Map<String, Object>>>();
        int width = Math.max(1, (effects.size() + nativeParallelism - 1) / nativeParallelism);
        for (int i = 0; i < effects.size(); i += width)
            chunks.add(effects.subList(i, Math.min(i + width, effects.size())));
        return chunks;
    }

    private CompletableFuture<Void> submitSiblingChunk(String revision, List<Map<String, Object>> chunk,
                                                       boolean append, Set<CompletableFuture<Void>> parents) {
        return CompletableFuture.allOf(parents.toArray(CompletableFuture[]::new)).thenRunAsync(
                () -> ns.run(() -> writeBatches(revision, chunk, append)), siblingWorkers);
    }

    private void applyPending(Write w, String planKey, Map<String, Object> frozen) {
        var changes = materializedChanges(w, planKey, frozen);
        try {
            applyFrozen(w, frozen, changes);
        } catch (BulkService.KnownAbort conflict) {
            if ("GRAPH_CHANGED".equals(conflict.code)
                    && !ownsAnyEffect(w, changes)) {
                // A native rejection can race a competing creator at this address.
                // Discard an unapplied unit and let the original intent plan again.
                mutable(w.state, "units").remove(planKey);
                w.state.remove("pending_unit");
                persist(w);
                journal.delete(planKey);
            }
            throw conflict;
        }
        w.state.remove("pending_unit");
        w.state.put("last_applied_unit", planKey);
        persist(w);
    }

    /** The native receipt may exist only after a frozen journal unit was recorded. */
    String observeBindingReceipt(Map<String, Object> unit) {
        var w = active.get();
        String receipt = text(unit, "receipt");
        if (w != null && independentManagedWrites()) {
            String planKey = "managed-unit:" + w.id + ":" + receipt;
            var frozen = journal.read(planKey);
            // Independent providers check exact preconditions when the unit is staged.
            if (frozen == null) return "managed";
            if (planKey.equals(w.state.get("last_applied_unit"))) {
                if (!unit.get("hash").equals(frozen.get("hash")))
                    fail("CONFLICT", "Native receipt binds another unit");
                return null;
            }
        }
        return read(r -> BulkService.bindingReceipt(r, unit));
    }

    private boolean ownsAnyEffect(Write w, List<Map<String, Object>> changes) {
        return physical.read(reader -> {
            prefetchChanges(reader, changes);
            for (var change : changes) {
                var image = obj(change.get("image"));
                boolean edge = "edge".equals(change.get("kind"));
                var actual = edge ? reader.edge(text(image, "id")) : reader.node(nodeId(image));
                if (!edge && Bindings.concept(image)) continue;
                if (actual != null && w.id.equals(edge ? obj(actual.get("properties")).get(OWNER)
                        : actual.get(OWNER))) return true;
            }
            return false;
        });
    }

    void verifyEndpoint(Object expected) {
        if (expected == null) return;
        if (!matchesEndpoint(expected, openEndpoint()))
            fail("VIEW_CHANGED", "The graph view changed during the write");
    }

    private boolean matchesEndpoint(Object expected, EndpointGraph.View view) {
        if (view == null) return false;
        return expected.equals(view.policyVersion());
    }

    private Map<String,Object> observeEffects(Write w, List<Map<String,Object>> changes) {
        return physical.read(r -> {
            prefetchChanges(r, changes);
            var deadEdges = new LinkedHashMap<String, Map<String, Object>>();
            var deadNodes = new LinkedHashMap<String, Map<String, Object>>();
            var missing = new ArrayList<Map<String,Object>>();
            boolean conflict = false;
            boolean competingWrite = false;
            boolean ownEffects = false;
            for (var change : changes) {
                var image = obj(change.get("image"));
                boolean edge = "edge".equals(change.get("kind"));
                String id = edge ? text(image, "id") : nodeId(image);
                var actual = edge ? r.edge(id) : r.node(id);
                if (!edge && Bindings.concept(image)) {
                    var completed = TypedConcepts.completeOwnerless(actual == null ? Map.of() : actual, image);
                    if (actual == null) missing.add(m("kind", "node", "image", completed));
                    else if (!completed.equals(actual)) missing.add(completeConceptChange(actual, completed));
                    continue;
                }
                if (actual == null) {
                    missing.add(change);
                    continue;
                }
                if ((!edge && synonymMarker(image)) || (edge && synonymEdge(image))) {
                    if (edge ? !sameSynonym(actual, image) : !SourceIds.compatibleNode(actual, image))
                        fail("CONFLICT", "Shared synonym address has incompatible structure");
                    continue;
                }
                Object owner = edge ? obj(actual.get("properties")).get(OWNER) : actual.get(OWNER);
                ownEffects |= w.id.equals(owner);
                if (!retired(r, owner)) {
                    if (!SourceIds.compatibleNode(actual, image)) {
                        if (owner instanceof String operation && !w.id.equals(operation) && ns.owned(operation)) {
                            var producer = r.node(operation);
                            if (producer != null && OPERATION.equals(type(producer))) {
                                if ("in_progress".equals(producer.get(PHASE)))
                                    addressConflict.accept(w, operation);
                                competingWrite = true;
                                continue;
                            }
                        }
                        conflict = true;
                    }
                    continue;
                }
                if (edge) {
                    deadEdges.put(id, actual);
                    continue;
                }
                var incident = new ArrayList<>(r.edges(id, false));
                incident.addAll(r.edges(id, true));
                for (var link : incident) {
                    if (!retired(r, obj(link.get("properties")).get(OWNER)) || !ns.owned(text(link, "id")))
                        fail("CONFLICT", "Retired vertex still has a nonreclaimable edge");
                    deadEdges.put(text(link, "id"), link);
                }
                deadNodes.put(id, actual);
            }
            var deletes = new ArrayList<Map<String,Object>>();
            deadEdges.values().forEach(e -> deletes.add(m("kind", "drop_edge", "image", e)));
            deadNodes.values().forEach(n -> deletes.add(m("kind", "drop_node", "image", n)));
            if (deletes.isEmpty() && conflict)
                fail("CONFLICT", "Managed effect address is occupied by incompatible data");
            if (deletes.isEmpty() && competingWrite && ownEffects)
                fail("CONFLICT", "A competing write occupied an address in a partially applied unit");
            if (deletes.isEmpty() && competingWrite)
                throw changed("Another write reached a planned address first");
            return m("revision", r.revision(), "deletes", deletes, "missing", missing);
        });
    }

    private static Map<String, Object> completeConceptChange(Map<String, Object> observed,
                                                              Map<String, Object> completed) {
        var update = m();
        completed.forEach((field, value) -> {
            if (!Objects.equals(value, observed.get(field))) update.put(field, value);
        });
        if (observed.containsKey("lookup_key") && !completed.containsKey("lookup_key"))
            update.put("lookup_key", List.of());
        var expected = m();
        for (String field : TypedConcepts.IDENTITY) expected.put(field, observed.get(field));
        for (String field : update.keySet()) expected.put(field, observed.get(field));
        expected.put(OWNER, observed.get(OWNER));
        return m("kind", "complete_concept", "image", completed, "expected", expected, "set", update);
    }

    private boolean retired(Reader reader, Object owner) {
        if (!(owner instanceof String id) || !ns.owned(id)) return false;
        var operation = reader.node(id);
        return operation != null && OPERATION.equals(type(operation))
                && "rolled_back".equals(operation.get(PHASE));
    }

    private void writeBatches(String revision, List<Map<String, Object>> changes) {
        writeBatches(revision, changes, false);
    }

    private void writeBatches(String revision, List<Map<String, Object>> changes, boolean sourceAppend) {
        try {
            nativeWrite(revision, changes, sourceAppend, Set.of());
        } catch (Failure e) {
            if (!"ATOMIC_UNIT_TOO_LARGE".equals(e.code) || changes.size() < 2) throw e;
            int mid = changes.size() / 2;
            writeBatches(revision, changes.subList(0, mid), sourceAppend);
            writeBatches(physical.read(Reader::revision), changes.subList(mid, changes.size()), sourceAppend);
        }
    }

    void resumePending(Write w) {
        withProviderGate(() -> {
            if (!w.phase().equals("in_progress")) return null;
            if (w.state.get("pending_unit") instanceof String plan) {
                applyPending(w, plan, journal.read(plan));
            }
            return null;
        });
    }

    Set<String> affectedRootsForPublication(Write w) {
        if (w.state.containsKey("pending_unit"))
            fail("RECOVERY_NEEDED", "A frozen write unit still has an uncertain outcome");
        if (!RootBatches.BIND.equals(w.state.get("tool"))) return Set.of();
        var affectedRoots = new LinkedHashSet<String>();
        for (Object unit : list(w.state.get("units"))) {
            var frozen = journal.read((String) unit);
            if (frozen == null) fail("INTEGRITY", "Missing frozen binding effects");
            for (Object root : list(frozen.getOrDefault("review_roots", List.of())))
                affectedRoots.add((String) root);
        }
        return affectedRoots;
    }

    boolean retractNext(Write w) {
        return withProviderGate(() -> {
            var units = list(w.state.get("units")).reversed();
            int index = ((Number) w.state.getOrDefault("retracted_unit_count", 0)).intValue();
            if (index == units.size()) return true;
            var frozen = journal.read((String) units.get(index));
            if (frozen == null) fail("INTEGRITY", "Missing inverse intent");
            var changes = materializedChanges(w, (String) units.get(index), frozen).reversed();
            // Edges of each unit precede its vertices, including after an uncertain submission.
            retract(w, changes, true);
            retract(w, changes, false);
            w.state.put("retracted_unit_count", ++index);
            persist(w);
            return index == units.size();
        });
    }

    private void retract(Write w, List<Map<String, Object>> changes, boolean edge) {
        var targets = changes.stream()
                .filter(change -> edge == "edge".equals(change.get("kind")))
                .filter(change -> {
                    var image = obj(change.get("image"));
                    return edge ? !synonymEdge(image) : !Bindings.concept(image) && !synonymMarker(image);
                })
                .toList();
        if (targets.isEmpty()) return;
        var observation = physical.read(r -> {
            prefetchChanges(r, targets);
            var deletes = new ArrayList<Map<String, Object>>();
            for (var change : targets) {
                var image = obj(change.get("image"));
                String id = text(image, edge ? "id" : "node_id");
                var actual = edge ? r.edge(id) : r.node(id);
                if (actual != null && w.id.equals(edge ? obj(actual.get("properties")).get(OWNER)
                        : actual.get(OWNER)))
                    deletes.add(m("kind", edge ? "drop_edge" : "drop_node", "image", image));
            }
            return m("revision", r.revision(), "deletes", deletes);
        });
        var deletes = objects(observation.get("deletes"));
        if (deletes.isEmpty()) return;
        writeBatches(text(observation, "revision"), deletes);
        physical.read(r -> {
            prefetchChanges(r, deletes);
            for (var change : deletes) {
                String id = text(obj(change.get("image")), edge ? "id" : "node_id");
                var actual = edge ? r.edge(id) : r.node(id);
                if (actual != null && w.id.equals(edge ? obj(actual.get("properties")).get(OWNER)
                        : actual.get(OWNER)))
                    fail("RECOVERY_NEEDED", "Managed retraction readback failed");
            }
            return null;
        });
    }

    private static void overlays(
            String id,
            Map<String, Object> image,
            List<Map<String, Object>> payloads) {
        var merged = new HashMap<String, TreeMap<String, Object>>();
        boolean vocabularyChanged = false;
        for (var payload : payloads) {
            var set = obj(payload.get("set"));
            // A replacement supersedes any additive values accumulated earlier in
            // this projection. Current managed effects never replace these fields,
            // but retaining the ordering rule keeps historical payloads correct.
            for (String field : List.of("vocabulary", "vocabulary_assertions", "n2_assertions"))
                if (set.containsKey(field)) merged.remove(field);
            image.putAll(set);
            var additions = obj(payload.get("add"));
            additions.forEach(
                    (field, value) -> {
                        var values =
                                merged.computeIfAbsent(
                                        field,
                                        ignored -> {
                                            var current = new TreeMap<String, Object>();
                                            if (image.get(field) instanceof String old)
                                                for (Object entry : list(Json.parse(old)))
                                                    current.put(hash(entry), entry);
                                            return current;
                                        });
                        for (Object entry : list(value)) values.put(hash(entry), entry);
                    });
            vocabularyChanged |= additions.containsKey("vocabulary");
        }
        merged.forEach(
                (field, values) ->
                        image.put(field, Json.string(new ArrayList<>(values.values()))));
        boolean updateVocabulary = vocabularyChanged;
        var owner = new Namespaces(Namespaces.owner(id), List.of());
        owner.run(() -> {
            if (updateVocabulary) {
                var terms = objects(Json.parse(text(image, "vocabulary")));
                var keys = terms.stream().map(t -> text(t, "key")).distinct().sorted().toList();
                if (!keys.isEmpty()) image.put("lookup_key", keys);
                image.put("definition_hash", hash(m("content", text(image, "node_content"),
                        "vocabulary", terms)));
            }
        });
    }

    private final class View implements Reader {
        private final Reader raw;
        private final EndpointGraph.View remote;
        private final Namespaces namespaces;
        private final boolean topology;
        private final boolean booleanRecall;
        private final Map<String, String> exportGenerations;
        private final Map<String, Map<String, Object>> owners = new HashMap<>();
        private final Map<String, Map<String, Object>> publications = new HashMap<>();
        private final Map<String, Map<String, Object>> nodes = new HashMap<>();
        private final Map<String, Set<String>> dependencies = new HashMap<>();
        private final Map<String, Boolean> currentSources = new HashMap<>();
        private String sourceVersions;

        View(Reader raw, EndpointGraph.View remote, boolean topology) {
            this(raw, remote, topology, false);
        }

        View(Reader raw, EndpointGraph.View remote, boolean topology, boolean booleanRecall) {
            this(raw, remote, topology, booleanRecall, Map.of());
        }

        View(Reader raw, EndpointGraph.View remote, boolean topology, boolean booleanRecall,
             Map<String, String> exportGenerations) {
            this.raw = raw;
            this.remote = remote;
            this.topology = topology;
            this.booleanRecall = booleanRecall;
            this.exportGenerations = exportGenerations;
            if (!Collections.disjoint(ns.reads, origins().keySet()))
                fail("INTEGRITY", "A namespace has both a local and an overlay origin");
            this.namespaces = !hasRemote() ? ns : new Namespaces(ns.primary,
                    java.util.stream.Stream.concat(ns.reads.stream(), origins().keySet().stream()).toList());
        }

        @Override public void prefetch(List<String> ids, List<String> edges, List<String> lookups) {
            if (sourceWindow() <= 1) return;
            var keys = new ArrayList<>(lookups);
            ids.forEach(id -> keys.add(effectKey(id)));
            edges.forEach(id -> keys.add(effectKey(id)));
            raw.prefetch(ids, edges, keys);
            var operationIds = new LinkedHashSet<String>();
            for (String id : ids) {
                if (foreign(id) || !ns.readable(id)) continue;
                var node = raw.node(id);
                if (node != null && node.get(OWNER) instanceof String owner) operationIds.add(owner);
            }
            raw.prefetch(List.copyOf(operationIds), List.of(), List.of());
        }

        @Override
        public Incidence prefetchIncidence(List<String> ids) {
            if (sourceWindow() <= 1) return Incidence.EMPTY;
            var incidence = raw.prefetchIncidence(ids);
            var lookupKeys = incidence.edges().stream().map(ManagedGraph::effectKey).toList();
            prefetch(incidence.nodes(), List.of(), lookupKeys);
            return incidence;
        }

        private String endpointPolicy() {
            if (!hasRemote()) return null;
            return remote.policyVersion();
        }

        @Override public String sourcePublicationTime(String operation) {
            if (!ns.owned(operation)) return null;
            return publicationTime(publicationRecord(operation));
        }

        @Override public Map<String, Object> publicationRecord(String id) {
            if (!publications.containsKey(id)) publications.put(id, raw.publicationRecord(id));
            return publications.get(id);
        }

        @Override public String sourceVersionRevision() {
            if (sourceVersions == null) {
                var control = publicationRecord(SourceVersions.controlId(ns.primary));
                sourceVersions = control == null ? "" : text(control, "write_payload");
            }
            return sourceVersions;
        }

        @Override public String publicationSource(String operation) {
            if (!ns.owned(operation)) return null;
            var record = publicationRecord(operation);
            if (record == null || !OPERATION.equals(type(record)) || !"committed".equals(record.get(PHASE))
                    || !(record.get("write_payload") instanceof String payload)) return null;
            var receipt = Json.object(payload);
            return Boolean.TRUE.equals(receipt.get("ingestion_complete")) ? (String) receipt.get("source_id") : null;
        }

        @Override public boolean remoteSource(String id) { return foreign(id); }

        @Override
        public <T> T reviewDetailWindow(Function<Reader, T> work) {
            return raw.reviewDetailWindow(slice ->
                    work.apply(new View(slice, remote, topology, booleanRecall, exportGenerations)));
        }

        @Override public List<Map<String,Object>> localTypedEdges(String id,boolean out) {
            return raw.localTypedEdges(id,out).stream()
                    .map(this::projectEdge).filter(Objects::nonNull).toList();
        }
        @Override public Map<String,Object> foreignReviewTree(String root, boolean exact) {
            return foreign(root) ? remote.reviewTree(root,exact) : null;
        }

        private Map<String, String> origins() { return remote == null ? Map.of() : remote.origins(); }

        @Override public String revision() {
            String localRevision = raw.revision();
            return remote == null ? localRevision : hash(List.of(localRevision, remote.revision()));
        }

        @Override public String readVersion() {
            String local = raw.readVersion();
            return remote == null ? local : hash(List.of(local, remote.policyVersion()));
        }

        @Override public String recallLocalRevision() {
            return raw.revision();
        }

        @Override
        public String recallScope() {
            if (remote == null) return "local";
            // Preserve the single-origin cache key across the compatible rollout.
            if (origins().size() <= 1)
                return hash(Arrays.asList(remote.namespace(), remote.generation(),
                        remote.policyVersion(), remote.revision()));
            return hash(List.of(origins(), remote.policyVersion(), remote.revision()));
        }

        @Override public String sourceObservationRevision() {
            String localRevision = raw.sourceObservationRevision();
            return remote == null ? localRevision : hash(List.of(localRevision, remote.revision()));
        }

        @Override public List<String> rootIdsAfter(String after, int limit) {
            var local = raw.rootIdsAfter(after, limit);
            if (!hasRemote()) return local;
            var roots = new TreeSet<>(local);
            String previous = after;
            for (int remaining = limit; remaining > 0;) {
                int count = Math.min(remaining, 512);
                var page = remote.rootIdsAfter(previous, count);
                roots.addAll(page);
                if (page.size() < count) break;
                previous = page.getLast();
                remaining -= page.size();
            }
            return roots.stream().limit(limit).toList();
        }

        private boolean hasRemote() { return !origins().isEmpty(); }

        private boolean foreign(String id) { return origins().containsKey(Namespaces.owner(id)); }

        private boolean peerEdges(String id) {
            return hasRemote() && (remote.crossEdges() || foreign(id));
        }

        private boolean exportedEndpoint(String id) {
            String owner = Namespaces.owner(id);
            return !ns.readable(id) && exportGenerations.containsKey(owner);
        }

        private boolean visibleEndpoint(String id) {
            return exportedEndpoint(id) || projectedNode(id) != null;
        }

        private record Availability(boolean visible, String dependency, long sequence) {}

        private Availability available(Object owner) {
            if (owner == null) return new Availability(true, null, 0);
            if (!(owner instanceof String id) || !ns.readable(id))
                return new Availability(false, null, 0);
            var committed = raw.readsCurrentImages() && ns.owned(id) ? committedOwnerSequences : null;
            Long known = committed == null ? null : committed.get(id);
            if (known != null) return new Availability(true, null, known);
            var operation = owners.computeIfAbsent(id, raw::node);
            if (operation == null || !OPERATION.equals(type(operation)))
                return new Availability(false, null, 0);
            long seq = ((Number) operation.get("write_sequence")).longValue();
            if ("committed".equals(operation.get(PHASE))) {
                if (committed != null) committed.putIfAbsent(id, seq);
                return new Availability(true, null, seq);
            }
            var current = active.get();
            if (current == null || !ns.owned(id) || !"in_progress".equals(operation.get(PHASE)))
                return new Availability(false, null, seq);
            if (id.equals(current.id)) return new Availability(true, null, seq);
            if (!Boolean.TRUE.equals(discoveringCandidates.get()) && seq < current.sequence())
                return new Availability(true, id, seq);
            return new Availability(false, null, seq);
        }

        private void observe(String id, Availability a) {
            if (a.dependency() != null)
                dependencies.computeIfAbsent(id, ignored -> new LinkedHashSet<>()).add(a.dependency());
        }

        private boolean committed(Map<String, Object> element) {
            Object owner = element.get(OWNER);
            if (!(owner instanceof String id)) return true;
            var committed = raw.readsCurrentImages() && ns.owned(id) ? committedOwnerSequences : null;
            if (committed != null && committed.containsKey(id)) return true;
            var operation = owners.computeIfAbsent(id, raw::node);
            if (operation == null || !"committed".equals(operation.get(PHASE))) return false;
            if (committed != null && OPERATION.equals(type(operation))
                    && operation.get("write_sequence") instanceof Number sequence)
                committed.putIfAbsent(id, sequence.longValue());
            return true;
        }

        @Override public void use(String id) {
            if (active.get() != null)
                active.get().observed.addAll(dependencies.getOrDefault(id, Set.of()));
        }

        private Map<String, Object> project(String id, Map<String, Object> fields, boolean edge) {
            boolean concept = !edge && Bindings.concept(fields);
            boolean sharedPair = edge && "concept_synonym".equals(fields.get("n2_relation_kind"));
            if (concept && !TypedConcepts.completeIdentity(fields)) return null;
            var owner = available(concept || sharedPair || !edge && synonymMarker(fields) ? null : fields.get(OWNER));
            if (!owner.visible()) return null;
            observe(id, owner);
            var versions = new ArrayList<Map<String, Object>>();
            for (var effect : raw.find("lookup_key", effectKey(id)))
                if (EFFECT.equals(type(effect)) && id.equals(effect.get("write_target"))
                        && Boolean.valueOf(edge).equals(effect.get("write_edge")))
                    versions.add(effect);
            if (sourceWindow() > 1 && active.get() == null && versions.size() > 1) {
                var uncached = versions.stream().map(effect -> effect.get(OWNER))
                        .filter(String.class::isInstance).map(String.class::cast)
                        .filter(ns::readable).filter(operation -> !owners.containsKey(operation))
                        .distinct().toList();
                raw.prefetch(uncached, List.of(), List.of());
            }
            var current = active.get();
            // Other pending synonym assertions become readable at publication.
            if (sharedPair)
                versions.removeIf(effect -> !committed(effect)
                        && (current == null || !current.id.equals(effect.get(OWNER))));
            else versions.removeIf(effect -> !available(effect.get(OWNER)).visible());
            if (raw instanceof RecallSnapshot && versions.isEmpty() && !sharedPair) return fields;
            versions.sort(Comparator
                    .comparingLong((Map<String, Object> effect) -> available(effect.get(OWNER)).sequence())
                    .thenComparingLong(effect -> ((Number) effect.get("write_sequence")).longValue()));

            var base = new LinkedHashMap<>(fields);
            base.remove(OWNER);
            if (sharedPair && fields.get(OWNER) instanceof String producer && !committed(fields)
                    && (current == null || !current.id.equals(producer))) {
                base.put("n2_assertions", "[]");
                base.remove("n2_operation_id");
                base.remove(WriteProvenance.PRINCIPAL);
            }
            var committed = versions.stream()
                    .filter(this::committed)
                    .toList();
            var committedIds = committed.stream().map(Bulk::nodeId).toList();
            boolean cacheable = !(raw instanceof RecallSnapshot) && !committedIds.isEmpty();
            String baseHash = cacheable ? hash(base) : null;
            var cached = cacheable ? cachedProjection(id) : null;
            int reused = 0;
            Map<String, Object> image;
            if (cached != null && cached.baseHash().equals(baseHash)
                    && committedIds.size() >= cached.effectIds().size()
                    && committedIds.subList(0, cached.effectIds().size()).equals(cached.effectIds())) {
                image = new LinkedHashMap<>(cached.image());
                reused = cached.effectIds().size();
            } else {
                image = base;
            }
            overlays(
                    id,
                    image,
                    committed.subList(reused, committed.size()).stream()
                            .map(effect -> obj(Json.parse(text(effect, "write_payload"))))
                            .toList());
            if (cacheable && (reused != committed.size() || cached == null))
                cacheProjection(id, baseHash, committedIds, image);

            var provisional = new ArrayList<Map<String, Object>>();
            for (var effect : versions) {
                if (committed(effect)) continue;
                observe(id, available(effect.get(OWNER)));
                provisional.add(obj(Json.parse(text(effect, "write_payload"))));
            }
            overlays(id, image, provisional);
            return image;
        }

        @Override public Map<String, Object> node(String id) {
            var result = projectedNode(id);
            if (result != null) use(id);
            return result;
        }

        private Map<String, Object> projectedNode(String id) {
            if (nodes.containsKey(id)) return nodes.get(id);
            if (foreign(id)) {
                var actual = booleanRecall ? remote.recallNode(id) : remote.node(id, !topology);
                nodes.put(id, actual);
                return actual;
            }
            var actual = raw.node(id);
            var visible = actual == null || Set.of(OPERATION, EFFECT).contains(type(actual))
                    ? null : project(id, actual, false);
            nodes.put(id, visible);
            return visible;
        }

        private Map<String, Object> projectEdge(Map<String, Object> record) {
            if (record == null || !visibleEndpoint(text(record, "out"))
                    || !visibleEndpoint(text(record, "in"))) return null;
            String id = text(record, "id");
            // The origin has already fenced the generations on exported edges.
            if (foreign(id)) return record;
            var visibleGenerations = exportGenerations.isEmpty() ? origins() : exportGenerations;
            if (!generationsMatch(record, visibleGenerations)) return null;
            var properties = project(id, obj(record.get("properties")), true);
            if (properties == null) return null;
            if (synonymEdge(record) && "[]".equals(properties.get("n2_assertions"))) return null;
            var needs = dependencies.computeIfAbsent(id, ignored -> new LinkedHashSet<>());
            needs.addAll(dependencies.getOrDefault(text(record, "out"), Set.of()));
            needs.addAll(dependencies.getOrDefault(text(record, "in"), Set.of()));
            var image = new LinkedHashMap<>(record);
            image.put("properties", properties);
            image.remove("foreign_generation");
            if (active.get() == null && PhraseParents.edge(image)) {
                var witnesses = PhraseParents.visibleWitnesses(this, image);
                if (witnesses.isEmpty()) return null;
                var visible = new LinkedHashMap<>(properties);
                visible.put("n2_assertions", Json.string(witnesses));
                image.put("properties", visible);
            }
            return image;
        }

        private boolean currentSource(String root) {
            return currentSources.computeIfAbsent(root,
                    id -> node(id) != null && SourceVersions.current(this, id));
        }

        /** Publication ownership of assertions written before bindings stored their source root. */
        private Map<String, String> legacyAssertions(Map<String, Object> edge) {
            String id = text(edge, "id");
            var roots = new HashMap<String, String>();
            var physical = raw.edge(id);
            if (physical != null && obj(physical.get("properties")).get(OWNER) instanceof String operation) {
                String root = publicationSource(operation);
                if (root != null)
                    for (var assertion : Bindings.assertions(physical)) roots.put(hash(assertion), root);
            }
            for (var effect : raw.find("lookup_key", effectKey(id))) {
                if (!EFFECT.equals(type(effect)) || !id.equals(effect.get("write_target"))
                        || !Boolean.TRUE.equals(effect.get("write_edge")) || !committed(effect)
                        || !(effect.get(OWNER) instanceof String operation)) continue;
                String root = publicationSource(operation);
                if (root == null) continue;
                var payload = Json.object(text(effect, "write_payload"));
                var appended = obj(payload.get("add")).get("n2_assertions");
                if (appended != null)
                    for (var assertion : objects(appended)) roots.put(hash(assertion), root);
            }
            return roots;
        }

        private boolean searchSynonym(Map<String, Object> edge) {
            if (!synonymEdge(edge) || active.get() != null || foreign(text(edge, "id"))
                    || sourceVersionRevision().isEmpty()) return true;
            Map<String, String> legacy = null;
            for (var assertion : Bindings.assertions(edge)) {
                if (assertion.get("source_root") instanceof String source) {
                    if (currentSource(source)) return true;
                } else if (assertion.containsKey("evidence")) {
                    // Standalone assertions remain independent of source publication.
                    return true;
                } else {
                    if (legacy == null) legacy = legacyAssertions(edge);
                    String source = legacy.get(hash(assertion));
                    if (source == null || currentSource(source)) return true;
                }
            }
            return false;
        }

        @Override public Map<String, Object> edge(String id) {
            var image = projectEdge(foreign(id) ? remote.edge(id) : raw.edge(id));
            if (image != null) use(id);
            return image;
        }

        @Override public List<Map<String, Object>> edges(String id, boolean outgoing) {
            return adjacency(id, outgoing, false);
        }

        @Override public List<Map<String, Object>> localSynonymPair(String a, String b) {
            return raw.localSynonymPair(a, b).stream().map(this::projectEdge)
                    .filter(Objects::nonNull).toList();
        }

        @Override public List<Map<String, Object>> edgesByFamily(String id, boolean outgoing, String family) {
            if (!exportedEndpoint(id) && node(id) == null) return List.of();
            var matched = new ArrayList<>(raw.edgesByFamily(id, outgoing, family));
            if (peerEdges(id))
                remote.edges(id, outgoing).stream().filter(e -> Reader.matchesFamily(e, family)).forEach(matched::add);
            return matched.stream().map(this::projectEdge).filter(Objects::nonNull).toList();
        }

        @Override public RecallPage recallPage(String id, boolean outgoing, String after, int limit) {
            return recallPage(id, outgoing, after, limit, false);
        }

        @Override
        public RecallPage recallPage(
                String id, boolean outgoing, String after, int limit, boolean conceptsOnly) {
            return recallPage(id, outgoing, after, limit, conceptsOnly, false);
        }

        @Override public RecallPage recallStructurePage(String id, String after, int limit) {
            return recallPage(id, false, after, limit, false, true);
        }

        @Override public List<Map<String, Object>> recallConceptSynonyms(String id, boolean out) {
            if (!exportedEndpoint(id) && node(id) == null) return List.of();
            var edges = new ArrayList<>(raw.recallConceptSynonyms(id, out));
            if (peerEdges(id)) {
                String after = "";
                do {
                    var page = remote.recallPage(id, out, after, 128, true);
                    for (var edge : page.edges())
                        if ("synonym".equals(edge.get("label"))) edges.add(edge);
                    after = page.after();
                } while (after != null);
            }
            return edges.stream().map(this::projectEdge).filter(Objects::nonNull)
                    .filter(this::searchSynonym).toList();
        }

        private RecallPage recallPage(String id, boolean outgoing, String after, int limit,
                                      boolean conceptsOnly, boolean structureOnly) {
            if (!exportedEndpoint(id) && node(id) == null) return new RecallPage(List.of(), null);
            var local = structureOnly ? raw.recallStructurePage(id, after, limit)
                    : raw.recallPage(id, outgoing, after, limit, conceptsOnly);
            var external = peerEdges(id) ? remote.recallPage(id, outgoing, after, limit, conceptsOnly)
                            : new RecallPage(List.of(), null);
            var pages = List.of(local, external);
            String frontier = pages.stream().map(RecallPage::after).filter(Objects::nonNull)
                    .min(String::compareTo).orElse(null);
            var candidates = new TreeMap<String, Map<String, Object>>();
            for (var page : pages) {
                for (var edge : page.edges()) {
                    if (structureOnly && BulkGraph.lateralSynonym(edge)) continue;
                    String key = text(edge, "id");
                    if (frontier == null || key.compareTo(frontier) <= 0)
                        candidates.putIfAbsent(key, edge);
                }
            }
            if (candidates.size() > limit) {
                while (candidates.size() > limit) candidates.pollLastEntry();
                frontier = candidates.lastKey();
            }
            var endpoints = new LinkedHashSet<String>();
            for (var edge : candidates.values()) {
                endpoints.add(text(edge, "out"));
                endpoints.add(text(edge, "in"));
            }
            prefetch(List.copyOf(endpoints), List.of(),
                    candidates.keySet().stream().map(ManagedGraph::effectKey).toList());
            var visible = new ArrayList<Map<String, Object>>();
            for (var edge : candidates.values()) {
                var projected = projectEdge(edge);
                if (projected != null && searchSynonym(projected)) visible.add(projected);
            }
            return new RecallPage(visible, frontier);
        }

        @Override public boolean recallSliceFull() { return raw.recallSliceFull(); }

        @Override public Map<String, Object> recallMetrics() { return raw.recallMetrics(); }

        @Override public List<Map<String, Object>> candidateEdges(String id, boolean outgoing) {
            return adjacency(id, outgoing, true);
        }

        private List<Map<String, Object>> adjacency(String id, boolean outgoing, boolean candidates) {
            if (!exportedEndpoint(id) && node(id) == null) return List.of();
            var result = new ArrayList<>(candidates ? raw.candidateEdges(id, outgoing) : raw.edges(id, outgoing));
            if (peerEdges(id)) result.addAll(booleanRecall ? remote.recallEdges(id, outgoing)
                    : remote.edges(id, outgoing));
            var visible = result.stream().map(this::projectEdge).filter(Objects::nonNull)
                    .filter(edge -> !candidates || searchSynonym(edge))
                    .collect(java.util.stream.Collectors.toMap(edge -> text(edge, "id"), edge -> edge,
                            (a, b) -> a, TreeMap::new));
            return new ArrayList<>(visible.values());
        }

        @Override public List<Map<String, Object>> find(String property, String value) {
            var found = new LinkedHashMap<String, Map<String, Object>>();
            for (var candidate : raw.find(property, value)) {
                String id = nodeId(candidate);
                if (EFFECT.equals(type(candidate))) {
                    if (Boolean.TRUE.equals(candidate.get("write_edge"))
                            || !available(candidate.get(OWNER)).visible()) continue;
                    id = text(candidate, "write_target");
                }
                var result = projectedNode(id);
                if (result == null) continue;
                var field = result.get(property);
                if (value.equals(field) || field instanceof List<?> values && values.contains(value))
                    found.put(id, result);
            }
            if (hasRemote())
                for (var row : remote.find(property, value)) found.putIfAbsent(nodeId(row), row);
            return new ArrayList<>(found.values());
        }
    }
}
