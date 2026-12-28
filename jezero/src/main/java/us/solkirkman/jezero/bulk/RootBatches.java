/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

/** Admits a selection once and uses the existing operation engine independently for each root. */
final class RootBatches implements AutoCloseable {
    static final String INSERT = "insert_source_trees", BIND = "bind_source_concepts";
    static final String CHILD = "n2-root-batch-child-v1:";
    private static final String SELECTION = "n2-root-batch-v1";
    private static final String ASYNC_QUEUE = "async-root-batches-v1";
    private static final long CURSOR_LIFETIME = 3_600_000L;

    private final BulkGraph graph;
    private final BulkJournal journal;
    private final Namespaces namespace;
    private final WriteCoordinator.Engine single, enqueue;
    @FunctionalInterface
    interface Retirer {
        void retire(String tool, Collection<String> operations, String principal);
    }
    private final Retirer retirer;
    private final int inputBytes, responseBytes, timeMs;
    private final boolean singleRootSourceWrites;
    private static final int PARALLEL_ROOTS = Runtime.getRuntime().availableProcessors();
    private final ExecutorService batches = Executors.newVirtualThreadPerTaskExecutor();
    private final ExecutorService roots = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("n2-root-", 0).factory());
    private final Map<String, Future<?>> active = new HashMap<>();
    // The two write types can make independent progress. Admission order still protects
    // a shared root, and explicit insert dependencies must settle before their bind runs.
    private final ScheduledExecutorService background = Executors.newScheduledThreadPool(3,
            Thread.ofPlatform().daemon().name("n2-async-batch").factory());
    // Journal finalization follows released write receipts on a separate lane from admission.
    private final Clock clock;
    private final ExecutorService finalizer = Executors.newSingleThreadExecutor(
            Thread.ofPlatform().daemon().name("n2-async-finalizer").factory());
    private final List<Map<String, Object>> pending = new ArrayList<>();
    private record PendingChild(String key, int index) {}
    private final Map<String, PendingChild> pendingChildren = new HashMap<>();
    private record ReadyBatch(Map<String, Object> entry, Map<String, Object> state,
                              BitSet ready, Set<String> failedParents) {}
    private final Set<String> scheduled = new HashSet<>();
    private final Map<String, String> lastSlice = new HashMap<>();

    RootBatches(BulkGraph graph, BulkJournal journal, Namespaces namespace,
                WriteCoordinator.Engine single, Retirer retirer,
                int inputBytes, int responseBytes, int timeMs) {
        this(graph, journal, namespace, single, single, retirer, inputBytes, responseBytes, timeMs);
    }

    RootBatches(BulkGraph graph, BulkJournal journal, Namespaces namespace,
                WriteCoordinator.Engine single, WriteCoordinator.Engine enqueue, Retirer retirer,
                int inputBytes, int responseBytes, int timeMs) {
        this(graph, journal, namespace, single, enqueue, retirer, inputBytes, responseBytes, timeMs,
                false, Clock.systemUTC());
    }

    RootBatches(BulkGraph graph, BulkJournal journal, Namespaces namespace,
                WriteCoordinator.Engine single, WriteCoordinator.Engine enqueue, Retirer retirer,
                int inputBytes, int responseBytes, int timeMs, boolean singleRootSourceWrites, Clock clock) {
        this.clock = clock;
        this.graph = graph;
        this.journal = journal;
        this.namespace = namespace;
        this.single = single;
        this.enqueue = enqueue;
        this.retirer = retirer;
        this.inputBytes = inputBytes;
        this.responseBytes = responseBytes;
        this.timeMs = timeMs;
        this.singleRootSourceWrites = singleRootSourceWrites;
    }

    static boolean supports(String tool) {
        return Set.of(INSERT, BIND, INGEST, SemanticMaintenance.INSPECT, SemanticMaintenance.REVIEW).contains(tool);
    }

    static void addWriteSchema(Map<String, Object> fields, Map<String, Object> item) {
        fields.put("batch", m("type", "array", "minItems", 1, "items", item));
        fields.put("batch_id", m("type", "string", "minLength", 1));
    }

    static Map<String, Object> itemSchema(Map<String, Object> properties, String... required) {
        return m("type", "object", "properties", properties, "required", List.of(required),
                "additionalProperties", false);
    }

    boolean isBatch(String tool, Map<String, Object> request, String principal) {
        if (INGEST.equals(tool)) return true;
        if (request.containsKey("batch") || request.containsKey("batch_id")
                || request.containsKey("async") || request.containsKey("after_insert_batch")) return true;
        if (!(request.get("cursor") instanceof String cursor)) return false;
        try {
            return SELECTION.equals(journal.decode(cursor, principal, tool).get("selection"));
        } catch (Failure invalid) {
            return false; // The existing route reports invalid cursors for either form.
        }
    }

    Map<String, Object> call(String tool, Map<String, Object> request, String principal) {
        try {
            if (Json.bytes(request) > inputBytes)
                fail("REQUEST_TOO_LARGE", "Configured request byte budget exceeded");
            if (request.containsKey("cursor")) {
                fields(request, "cursor");
                var proof = journal.decode(text(request, "cursor"), principal, tool);
                var page = journal.read(text(proof, "key"));
                if (page == null || !SELECTION.equals(proof.get("selection")))
                    fail("INVALID_CURSOR", "Batch selection expired");
                var state = journal.read(text(page, "batch_key"));
                if (state == null) fail("INVALID_CURSOR", "Batch selection unavailable");
                var result = page(tool, principal, text(page, "batch_key"), state,
                        number(proof, "offset"), (String) page.get("child_cursor"));
                // Continuations are intentionally one-shot. Late cursor reuse may restart from
                // deterministic graph state instead of retaining filesystem snapshots forever.
                journal.delete(text(proof, "key"));
                return result;
            }
            if (SemanticMaintenance.INSPECT.equals(tool)) {
                fields(request, "batch");
                var state = m("items", prepare(tool, request, principal),
                        "revision", graph.read(BulkGraph.Reader::revision));
                String key = "batch-read:" + uuid();
                journal.write(key, state);
                return page(tool, principal, key, state, 0, null);
            }
            return write(tool, request, principal);
        } catch (Failure e) {
            return error(e.code, e.getMessage());
        }
    }

    private List<Map<String, Object>> prepare(String tool, Map<String, Object> request, String principal) {
        var acceptedAt = clock.instant();
        if (INGEST.equals(tool)) {
            requireSingleRoot(list(request.get("roots")).size());
            return NestedIngestion.prepare(request, principal, acceptedAt);
        }
        var input = list(request.get("batch"));
        if (input.isEmpty()) fail("INVALID_REQUEST", "At least one batch item is required");
        if (singleRootSourceWrites && (INSERT.equals(tool) || BIND.equals(tool)))
            requireSingleRoot(input.size());
        var items = new ArrayList<Map<String, Object>>();
        var roots = new HashSet<String>();
        for (Object value : input) {
            var item = m();
            try {
                var body = new LinkedHashMap<>(obj(value));
                boolean sourceWrite = INSERT.equals(tool) || BIND.equals(tool);
                String language = sourceWrite ? LexicalLanguage.choose(request, null) : null;
                if (sourceWrite && request.containsKey("compact"))
                    item.put("compact", CompactBindings.requested(request));
                if (language != null) body.putIfAbsent("language", language);
                String id;
                if (INSERT.equals(tool)) {
                    text(body, "tree_ref");
                    SourceIdentity.rejectCallerField(body);
                    body.put(SourceIdentity.FIELD, SourceIdentity.freeze(body, principal, acceptedAt));
                    id = SourceIdentity.root(body);
                } else {
                    id = sourceId(body, "source_id");
                }
                item.put("source_id", id);
                if (!roots.add(id)) fail("DUPLICATE_ROOT", "A batch may select each root once");
                if (INSERT.equals(tool)) LexicalLanguage.validateTree(body, null);
                if (BIND.equals(tool)) {
                    fields(body, "source_id", "assignments", "new_concepts", "language", "bindings");
                    LexicalLanguage.validateBinding(body, null);
                }
                if (SemanticMaintenance.INSPECT.equals(tool))
                    fields(body, "source_id", "expected_review_revision");
                if (SemanticMaintenance.REVIEW.equals(tool))
                    fields(body, "source_id", "expected_review_revision", "outcome", "concepts", "assertions");
                item.put("input", body);
            } catch (Failure e) {
                item.put("error", error(e.code, e.getMessage()));
            }
            items.add(item);
        }
        return items;
    }

    static void requireSingleRoot(int count) {
        if (count > 1)
            fail("MULTI_ROOT_WRITE", "A source-write request must contain one root; submit each tree separately");
    }

    private Map<String, Object> write(String tool, Map<String, Object> request, String principal) {
        String id = batchId(request, "batch_id");
        String key = batchKey(tool, principal, id);
        Future<?> task = null;
        Map<String, Object> state;
        synchronized (this) {
            state = journal.read(key);
            if (INGEST.equals(tool) && request.containsKey("roots")) {
                fields(request, "batch_id", "language", "roots");
                return accept(tool, request, principal, id, key, state);
            }
            if (!INGEST.equals(tool) && request.containsKey("batch")) {
                boolean sourceWrite = INSERT.equals(tool) || BIND.equals(tool);
                if (sourceWrite) fields(request, "batch_id", "batch", "language", "compact",
                        "async", "after_insert_batch");
                else fields(request, "batch_id", "batch");
                if (!(request.getOrDefault("async", false) instanceof Boolean))
                    fail("INVALID_REQUEST", "async must be Boolean");
                if (Boolean.TRUE.equals(request.get("async")))
                    return accept(tool, request, principal, id, key, state);
                if (request.containsKey("after_insert_batch"))
                    fail("INVALID_REQUEST", "after_insert_batch requires an asynchronous bind batch");
                String intent = request.containsKey("language") || request.containsKey("compact")
                        ? hash(synchronousIntent(request)) : hash(request.get("batch"));
                if (state == null) {
                    state = m("batch_id", id, "intent", intent, "items", prepare(tool, request, principal));
                    journal.write(key, state);
                } else if (!intent.equals(state.get("intent"))) {
                    fail("OPERATION_CONFLICT", "Batch ID binds a different ordered selection");
                }
            } else {
                fields(request, "batch_id", "status", "resume");
                if (request.size() != 2 || !Boolean.TRUE.equals(
                        request.get(request.containsKey("status") ? "status" : "resume")))
                    fail("INVALID_REQUEST", "Supply a batch, status:true, or resume:true");
                if (state == null) fail("NOT_FOUND", "No batch at this target");
            }
            if (Boolean.TRUE.equals(state.get("async"))) {
                if (!Boolean.TRUE.equals(state.get("terminal"))) {
                    if (!queued(key)) fail("NOT_FOUND", "No accepted asynchronous batch at this target");
                    return m("contract", CONTRACT, "batch_id", id, "status", "in_progress",
                            "processed_roots", processed(key), "selected_roots", list(state.get("items")).size(),
                            "resume_required", false);
                }
            } else if (!Boolean.TRUE.equals(request.get("status"))
                    && next(key) < list(state.get("items")).size()) {
                var accepted = state;
                task = active.computeIfAbsent(key, ignored -> batches.submit(
                        () -> namespace.run(() -> { run(tool, principal, key, accepted); return null; })));
            }
        }
        if (task != null) {
            try {
                task.get(2, TimeUnit.SECONDS);
            } catch (TimeoutException | ExecutionException ignored) {
                // Pending work is discoverable and resumable by the same batch ID.
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Client interrupted; the accepted batch continues", e);
            }
        }
        if (Boolean.TRUE.equals(state.get("async"))) return page(tool, principal, key, state, 0, null);
        synchronized (this) {
            int processed = processed(key);
            int total = list(state.get("items")).size();
            if (processed < total)
                return m("contract", CONTRACT, "batch_id", id, "status", "in_progress",
                        "processed_roots", processed, "selected_roots", total, "resume_required", !active.containsKey(key));
        }
        return page(tool, principal, key, state, 0, null);
    }

    private static Map<String, Object> synchronousIntent(Map<String, Object> request) {
        if (!request.containsKey("async")) return request;
        var intent = new LinkedHashMap<>(request);
        intent.remove("async");
        return intent;
    }

    private String batchKey(String tool, String principal, String id) {
        return "root-batch:" + hash(List.of(graph.target(), namespace.primary, principal, tool, id));
    }

    private static String batchId(Map<String, Object> request, String field) {
        String id = text(request, field);
        SourceIds.unicode(id);
        return id;
    }

    private int processed(String key) {
        var progress = journal.read(key + ":progress");
        return progress == null ? 0
                : ((Number) progress.getOrDefault("processed", progress.get("next"))).intValue();
    }

    private Map<String, Object> accept(String tool, Map<String, Object> request, String principal,
                                       String id, String key, Map<String, Object> state) {
        String intent = hash(request);
        if (state != null && !intent.equals(state.get("intent")))
            fail("OPERATION_CONFLICT", "Batch ID binds a different ordered selection");
        boolean queued = queued(key);
        boolean terminal = state != null && Boolean.TRUE.equals(state.get("terminal"));
        if (state == null) {
            var items = prepare(tool, request, principal);
            String dependency = null;
            if (request.containsKey("after_insert_batch")) {
                if (!BIND.equals(tool)) fail("INVALID_REQUEST", "Only bind batches can depend on an insert");
                String parent = batchKey(INSERT, principal, batchId(request, "after_insert_batch"));
                dependency = parent;
                var predecessor = journal.read(dependency);
                if (predecessor == null || !Boolean.TRUE.equals(predecessor.get("async"))
                        || !(Boolean.TRUE.equals(predecessor.get("terminal")) || queued(parent)))
                    fail("NOT_FOUND", "No accepted asynchronous insert with that batch ID");
                var roots = new HashSet<>(sourceIds(predecessor));
                for (var item : items)
                    if (!item.containsKey("error") && !roots.contains(item.get("source_id")))
                        fail("INVALID_REQUEST", "A bind root is outside the named insert batch");
            }
            state = m("batch_id", id, "intent", intent, "async", true, "items", items);
            if (dependency != null) state.put("dependency", dependency);
            journal.write(key, state);
        }
        if (!queued && !terminal) {
            var queue = new ArrayList<>(pending);
            queue.add(m("key", key, "tool", tool, "principal", principal));
            saveQueue(queue);
            trackChildren(key, state);
        }
        schedule(0);
        var accepted = m("contract", CONTRACT, "batch_id", id, "status", "accepted",
                "selected_roots", list(state.get("items")).size(), "source_ids", sourceIds(state));
        if (Json.bytes(accepted) > responseBytes) {
            accepted.remove("source_ids");
            accepted.put("source_ids_complete", false);
        }
        return accepted;
    }

    private static List<Object> sourceIds(Map<String, Object> state) {
        return objects(state.get("items")).stream().map(item -> item.get("source_id")).toList();
    }

    private boolean queued(String key) {
        return pending.stream().anyMatch(entry -> key.equals(entry.get("key")));
    }

    synchronized void recoverAsync() {
        var state = journal.read(ASYNC_QUEUE);
        if (state != null) {
            pending.addAll(objects(state.get("pending")));
            for (var entry : pending) {
                String key = text(entry, "key");
                var batch = journal.read(key);
                if (batch == null) throw new IllegalStateException("Accepted batch intent missing");
                if (!Boolean.TRUE.equals(batch.get("terminal"))) trackChildren(key, batch);
            }
        }
        schedule(0);
    }

    private void trackChildren(String key, Map<String, Object> batch) {
        var items = objects(batch.get("items"));
        for (int i = 0; i < items.size(); i++)
            if (!items.get(i).containsKey("error")) pendingChildren.put(childId(key, i), new PendingChild(key, i));
    }

    void childCompleted(WriteCoordinator.BatchCompletion completion) {
        try {
            // This callback may be invoked under the write coordinator lock.
            finalizer.execute(() -> namespace.run(() -> applyCompletion(completion)));
        } catch (RejectedExecutionException closed) {
            if (!finalizer.isShutdown()) throw closed;
        }
    }

    private synchronized void applyCompletion(WriteCoordinator.BatchCompletion completion) {
        var child = pendingChildren.get(completion.operation());
        if (child == null) return;
        var state = journal.read(child.key());
        if (state == null || Boolean.TRUE.equals(state.get("terminal"))) return;
        var progress = new BatchProgress(child.key(), list(state.get("items")).size());
        if (!progress.done.get(child.index())) {
            String failureKey = child.key() + ":failure:" + child.index();
            if (!settleResult(failureKey, completion.result())) return;
            progress.complete(child.index());
        }
        if (finalizeAsyncBatch(child.key())) removePending(child.key());
        schedule(0);
    }

    private void removePending(String key) {
        if (!queued(key)) return;
        saveQueue(pending.stream().filter(row -> !key.equals(row.get("key"))).toList());
        var state = journal.read(key);
        if (state != null) {
            int total = list(state.get("items")).size();
            for (int i = 0; i < total; i++) pendingChildren.remove(childId(key, i));
        }
    }

    private synchronized void markAsyncComplete(String key, int index) {
        var state = journal.read(key);
        if (state == null || Boolean.TRUE.equals(state.get("terminal"))) return;
        var progress = new BatchProgress(key, list(state.get("items")).size());
        if (!progress.done.get(index)) progress.complete(index);
    }

    private void saveQueue(List<Map<String, Object>> queue) {
        journal.write(ASYNC_QUEUE, m("pending", queue));
        pending.clear();
        pending.addAll(queue);
    }

    private void schedule(long delay) {
        if (pending.isEmpty() || background.isShutdown()) return;
        for (String tool : List.of(INSERT, BIND, INGEST))
            if (pending.stream().anyMatch(e -> tool.equals(e.get("tool"))) && scheduled.add(tool))
                background.schedule(() -> namespace.run(() -> drainAsync(tool)), delay, TimeUnit.MILLISECONDS);
    }

    private Map<String, Boolean> settledRoots(String key) {
        var state = journal.read(key);
        if (state == null) return Map.of();
        var items = objects(state.get("items"));
        var outcomes = new HashMap<String, Boolean>();
        if (Boolean.TRUE.equals(state.get("terminal"))) {
            for (var item : items)
                if (item.get("source_id") instanceof String id)
                    outcomes.putIfAbsent(id, !item.containsKey("error"));
            return outcomes;
        }
        var progress = new BatchProgress(key, items.size());
        var seen = new HashSet<String>();
        for (int index = 0; index < items.size(); index++) {
            var item = items.get(index);
            if (item.get("source_id") instanceof String id && seen.add(id) && progress.done.get(index))
                outcomes.put(id, !item.containsKey("error")
                        && journal.read(key + ":failure:" + index) == null);
        }
        // The terminal state is published before the per-root failure records are retired.
        var current = journal.read(key);
        if (current != null && Boolean.TRUE.equals(current.get("terminal"))) return settledRoots(key);
        return outcomes;
    }

    private ReadyBatch selectReady(String tool) {
        var earlierRoots = new HashSet<String>();
        String previous = lastSlice.get(tool);
        boolean afterPrevious = previous == null || !queued(previous);
        ReadyBatch firstReady = null;
        for (var entry : pending) {
            String key = text(entry, "key");
            var state = journal.read(key);
            if (state == null) throw new IllegalStateException("Accepted batch intent missing");
            var items = objects(state.get("items"));
            var progress = new BatchProgress(key, items.size());
            boolean terminal = Boolean.TRUE.equals(state.get("terminal"));
            if (tool.equals(entry.get("tool"))) {
                boolean dependent = state.get("dependency") instanceof String;
                var predecessors = dependent ? settledRoots(text(state, "dependency")) : Map.<String, Boolean>of();
                var ready = new BitSet();
                var failures = new HashSet<String>();
                for (int i = progress.done.nextClearBit(0); !terminal && i < items.size();
                        i = progress.done.nextClearBit(i + 1)) {
                    var item = items.get(i);
                    String id = (String) item.get("source_id");
                    if (item.containsKey("error")) ready.set(i);
                    else if (!earlierRoots.contains(id) && (!dependent || predecessors.containsKey(id))) {
                        ready.set(i);
                        if (dependent && !predecessors.get(id)) failures.add(id);
                    }
                }
                if (terminal || !ready.isEmpty() || progress.done.cardinality() == items.size()) {
                    var candidate = new ReadyBatch(entry, state, ready, failures);
                    if (firstReady == null) firstReady = candidate;
                    if (afterPrevious) return candidate;
                }
            }
            for (int i = progress.done.nextClearBit(0); !terminal && i < items.size();
                    i = progress.done.nextClearBit(i + 1)) {
                if (items.get(i).get("source_id") instanceof String id) earlierRoots.add(id);
            }
            if (key.equals(previous)) afterPrevious = true;
        }
        return firstReady;
    }

    private void drainAsync(String tool) {
        long delay = 1000;
        try {
            ReadyBatch batch;
            synchronized (this) { batch = selectReady(tool); }
            if (batch == null) return;
            String key = text(batch.entry(), "key");
            int before = processed(key);
            boolean terminal = Boolean.TRUE.equals(batch.state().get("terminal")) || runAsync(batch);
            synchronized (this) {
                lastSlice.put(tool, key);
                if (terminal) removePending(key);
            }
            if (terminal || processed(key) > before) delay = 0;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (IllegalStateException | Failure unavailable) {
            // Keep the same deterministic child IDs. The managed writer reconciles any
            // uncertain native effects before it resubmits them.
        } finally {
            synchronized (this) {
                scheduled.remove(tool);
                schedule(delay);
            }
        }
    }

    private boolean runAsync(ReadyBatch batch) throws InterruptedException {
        var entry = batch.entry();
        var state = batch.state();
        String key = text(entry, "key"), tool = text(entry, "tool"), principal = text(entry, "principal");
        var items = objects(state.get("items"));
        var progress = new BatchProgress(key, items.size());
        int concurrency = INSERT.equals(tool) ? graph.asyncRootInsertConcurrency() : graph.rootWriteConcurrency();
        runRoots(tool, principal, key, items, progress, concurrency, batch.ready(), batch.failedParents());
        return finalizeAsyncBatch(key);
    }

    private synchronized boolean finalizeAsyncBatch(String key) {
        var state = journal.read(key);
        if (state == null) return false;
        if (Boolean.TRUE.equals(state.get("terminal"))) return true;
        var items = objects(state.get("items"));
        if (processed(key) < items.size()) return false;
        var outcomes = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < items.size(); i++) {
            var item = items.get(i);
            var row = m("source_id", item.get("source_id"));
            if (item.containsKey("ref")) row.put("ref", item.get("ref"));
            Object error = item.getOrDefault("error", journal.read(key + ":failure:" + i));
            if (error != null) row.put("error", error);
            outcomes.add(row);
        }
        var terminal = m("batch_id", state.get("batch_id"), "intent", state.get("intent"),
                "async", true, "terminal", true, "items", outcomes);
        journal.write(key, terminal);
        journal.delete(key + ":progress");
        for (int i = 0; i < items.size(); i++) journal.delete(key + ":failure:" + i);
        return true;
    }

    private int next(String key) {
        var progress = journal.read(key + ":progress");
        return progress == null ? 0 : number(progress, "next");
    }

    private void run(String tool, String principal, String key, Map<String, Object> state) {
        try {
            var items = objects(state.get("items"));
            var progress = new BatchProgress(key, items.size());
            int providerLimit = switch (tool) {
                case BIND -> graph.rootWriteConcurrency();
                case INSERT -> graph.rootInsertConcurrency();
                default -> PARALLEL_ROOTS;
            };
            runRoots(tool, principal, key, items, progress, providerLimit, null, Set.of());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            synchronized (this) {
                active.remove(key);
            }
        }
    }

    private void runRoots(String tool, String principal, String key, List<Map<String, Object>> items,
                             BatchProgress progress, int providerLimit, BitSet ready, Set<String> failedParents)
            throws InterruptedException {
        int selectable = ready == null ? items.size() - progress.done.cardinality() : ready.cardinality();
        int count = graph.unconstrainedLocalResources() && graph.independentManagedWrites()
                ? selectable : Math.min(Math.min(PARALLEL_ROOTS, Math.max(1, providerLimit)), selectable);
        var lanes = new ArrayList<Callable<Void>>();
        for (int lane = 0; lane < count; lane++) {
            lanes.add(() -> {
                for (int i; (i = progress.claim(ready)) >= 0;) {
                    if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                    int index = i;
                    boolean settled = namespace.run(() -> {
                        var item = items.get(index);
                        if (!item.containsKey("error") && failedParents.contains(item.get("source_id"))) {
                            journal.write(key + ":failure:" + index,
                                    error("DEPENDENCY_FAILED",
                                            "The source root did not complete in the named insert batch"));
                        } else if (!settle(tool, principal, key, index, item, ready == null ? single : enqueue)) {
                            return false;
                        }
                        if (ready == null) progress.complete(index);
                        else markAsyncComplete(key, index);
                        return true;
                    });
                    if (!settled && ready == null) break;
                }
                return null;
            });
        }
        // Async admission returns before the child uses the shared unit queue.
        try {
            for (var lane : roots.invokeAll(lanes)) lane.get();
        } catch (ExecutionException failed) {
            throw new IllegalStateException("Root batch needs resume", failed.getCause());
        }
    }

    private final class BatchProgress {
        final String key;
        final int total;
        final BitSet done;
        int cursor;

        BatchProgress(String key, int total) {
            this.key = key;
            this.total = total;
            var saved = journal.read(key + ":progress");
            done = saved != null && saved.get("settled") instanceof String bits
                    ? BitSet.valueOf(Base64.getDecoder().decode(bits)) : new BitSet();
            if (saved != null) done.set(0, number(saved, "next"));
        }

        synchronized int claim(BitSet ready) {
            cursor = done.nextClearBit(cursor);
            while (cursor < total && ready != null && !ready.get(cursor))
                cursor = done.nextClearBit(cursor + 1);
            return cursor < total ? cursor++ : -1;
        }

        synchronized void complete(int index) {
            done.set(index);
            int prefix = done.nextClearBit(0);
            // Older versions resume at "next". Child IDs remain replayable across versions.
            var progress = m("next", prefix, "processed", done.cardinality());
            if (prefix < done.length())
                progress.put("settled", Base64.getEncoder().encodeToString(done.toByteArray()));
            journal.write(key + ":progress", progress);
        }
    }

    private boolean settle(String tool, String principal, String key, int index,
                           Map<String, Object> item, WriteCoordinator.Engine engine) {
        String failureKey = key + ":failure:" + index;
        if (item.containsKey("error") || journal.read(failureKey) != null) return true;
        // A completed child beyond the published prefix replays its original receipt.
        Map<String, Object> result;
        try {
            result = engine.run(tool, childRequest(tool, key, index, item), principal);
        } catch (Failure failure) {
            result = error(failure.code, failure.getMessage());
        }
        return settleResult(failureKey, result);
    }

    private boolean settleResult(String failureKey, Map<String, Object> result) {
        if ("complete".equals(result.get("status"))) return true;
        if ("error".equals(result.get("status")) && "GRAPH_BUSY".equals(result.get("code"))) return false;
        if (!Set.of("error", "rolled_back", "conflict").contains(result.get("status"))) return false;
        journal.write(failureKey, result);
        return true;
    }

    private static String childId(String key, int index) {
        return CHILD + hash(List.of(key, index));
    }

    private Map<String, Object> childRequest(String tool, String key, int index, Map<String, Object> item) {
        var body = obj(item.get("input"));
        String operation = childId(key, index);
        var request = INSERT.equals(tool) ? m("trees", List.of(body)) : new LinkedHashMap<>(body);
        request.put("operation_id", operation);
        if (item.containsKey("compact")) request.put("compact", item.get("compact"));
        if (BIND.equals(tool)) request.put("source_root_id", request.remove("source_id"));
        if (INGEST.equals(tool)) request.put("on_failure", "retry");
        return request;
    }

    private Map<String, Object> page(String tool, String principal, String key, Map<String, Object> state,
                                     int index, String childCursor) {
        boolean inspection = SemanticMaintenance.INSPECT.equals(tool);
        var items = objects(state.get("items"));
        var rows = new ArrayList<Map<String, Object>>();
        var delivered = new ArrayList<String>();
        var reply = m("contract", CONTRACT, "status", "complete", "selected_roots", items.size(),
                "results", rows, "results_complete", false, "next_cursor", null);
        if (!inspection) reply.put("batch_id", state.get("batch_id"));
        long end = workDeadline(timeMs);
        String pageKey = "batch-page:" + uuid();
        long expires = System.currentTimeMillis() + CURSOR_LIFETIME;
        // Measure the longest possible continuation for this selection before adding rows.
        int cursorBytes = Json.bytes(journal.cursor(pageKey, items.size(), 0, principal, tool, SELECTION, expires));
        int bytes = Json.bytes(reply) + cursorBytes;
        var inspected = new ArrayDeque<Map<String, Object>>();
        while (index < items.size() && (rows.isEmpty() || !deadlineReached(end))) {
            if (inspection && inspected.isEmpty()) {
                inspected.addAll(inspectWindow(tool, principal, key, items, index, childCursor));
            }
            var item = items.get(index);
            Map<String, Object> result = inspection ? inspected.removeFirst()
                    : writeResult(tool, principal, key, index, childCursor, item);
            String nextChild = (String) result.get(inspection ? "cursor" : "next_cursor");
            var detail = new LinkedHashMap<>(result);
            detail.keySet().removeAll(Set.of("contract", "api_revision", "operation_id", "cursor", "next_cursor"));
            Object sourceId = item.get("source_id");
            if (INSERT.equals(tool) && result.get("records") instanceof List<?>) {
                for (var record : objects(result.get("records"))) {
                    if ("source_tree".equals(record.get("record_type"))) {
                        sourceId = record.get("source_id");
                        break;
                    }
                    if ("mapping".equals(record.get("record_type")) && "source_root".equals(record.get("node_type"))) {
                        sourceId = record.get("id");
                        break;
                    }
                }
            }
            var row = m("index", index, "source_id", sourceId,
                    "root_complete", nextChild == null, "result", detail);
            if (item.containsKey("ref")) row.put("ref", item.get("ref"));
            int size = Json.bytes(row) + 1;
            if (bytes + size > responseBytes && !rows.isEmpty()) break;
            if (bytes + size > responseBytes)
                fail("RESULT_TOO_LARGE", "One root result fragment exceeds the batch response budget");
            rows.add(row);
            bytes += size;
            childCursor = nextChild;
            if (childCursor == null) {
                if (!inspection) delivered.add(childId(key, index));
                index++;
            }
            else break; // Finish this root before starting the next.
        }
        boolean done = index == items.size();
        reply.put("results_complete", done);
        if (!done) {
            if (inspection) reply.put("status", "partial");
            journal.write(pageKey, m("batch_key", key, "child_cursor", childCursor));
            reply.put("next_cursor", journal.cursor(pageKey, index, 0, principal, tool, SELECTION, expires));
        } else if (!Boolean.TRUE.equals(state.get("async"))) retire(key, items.size());
        if (!delivered.isEmpty()) retirer.retire(tool, delivered, principal);
        return reply;
    }

    private void retire(String key, int count) {
        journal.delete(key);
        journal.delete(key + ":progress");
        for (int i = 0; i < count; i++) {
            journal.delete(key + ":failure:" + i);
            journal.delete(key + ":inspection:" + i);
        }
    }

    private List<Map<String, Object>> inspectWindow(String tool, String principal, String key,
            List<Map<String, Object>> items, int first, String cursor) {
        var tasks = new ArrayList<Callable<Map<String, Object>>>();
        // Finish a fragmented root on its own before reading ahead again.
        int end = Math.min(items.size(), first + (cursor == null ? PARALLEL_ROOTS : 1));
        for (int i = first; i < end; i++) {
            int index = i;
            tasks.add(() -> namespace.run(() -> inspect(tool, principal, key, index, cursor, items.get(index), index > first)));
        }
        var results = new ArrayList<Map<String, Object>>();
        try {
            for (var task : roots.invokeAll(tasks)) results.add(task.get());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Batch inspection interrupted", interrupted);
        } catch (ExecutionException failed) {
            throw new IllegalStateException("Batch inspection failed", failed.getCause());
        }
        return results;
    }

    private Map<String, Object> inspect(String tool, String principal, String key, int index, String cursor,
                                        Map<String, Object> item, boolean lookahead) {
        if (item.containsKey("error")) return obj(item.get("error"));
        try {
            if (cursor != null) return single.run(tool, m("cursor", cursor), principal);
            // Keep speculative first fragments so small response pages do not reread large trees.
            String cacheKey = key + ":inspection:" + index;
            long now = System.currentTimeMillis();
            var cached = journal.read(cacheKey);
            if (cached != null && ((Number) cached.get("expires")).longValue() > now)
                return obj(cached.get("result"));
            var result = single.run(tool, obj(item.get("input")), principal);
            if (lookahead && "complete".equals(result.get("status")))
                journal.write(cacheKey, m("expires", now + CURSOR_LIFETIME, "result", result));
            return result;
        } catch (Failure failure) {
            return error(failure.code, failure.getMessage());
        }
    }

    private Map<String, Object> writeResult(String tool, String principal, String key, int index,
                                             String cursor, Map<String, Object> item) {
        if (item.containsKey("error")) {
            var error = obj(item.get("error"));
            return INGEST.equals(tool) ? NestedIngestion.pageError(error, cursor, responseBytes / 2) : error;
        }
        try {
            if (cursor != null) return single.run(tool, m("cursor", cursor), principal);
            var failed = journal.read(key + ":failure:" + index);
            if (failed != null) return failed;
            return single.run(tool, m("operation_id", childId(key, index), "status", true), principal);
        } catch (Failure failure) {
            return error(failure.code, failure.getMessage());
        }
    }

    private static int number(Map<String, Object> state, String key) {
        return ((Number) state.get(key)).intValue();
    }

    static Map<String, Object> error(String code, String message) {
        return m("contract", CONTRACT, "status", "error", "code", code, "message", message);
    }

    synchronized boolean hasActiveWrites() { return !active.isEmpty() || !pending.isEmpty(); }

    @Override public void close() {
        finalizer.shutdownNow();
        finalizer.close();
        background.shutdownNow();
        background.close();
        batches.shutdownNow();
        batches.close();
        roots.shutdownNow();
        roots.close();
    }
}
