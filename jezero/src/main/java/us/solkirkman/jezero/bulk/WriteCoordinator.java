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

import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

/** Serializes decisions and native submissions, not the lifetime of a request. */
final class WriteCoordinator implements AutoCloseable {
    @FunctionalInterface
    interface Engine {
        Map<String, Object> run(String tool, Map<String, Object> input, String principal);
    }

    record BatchCompletion(String operation, Map<String, Object> result) {}

    private Consumer<BatchCompletion> batchCompletion = ignored -> {};
    private static final String INDEX = "managed-admission";
    private static final String STARTUP_CANCELLATIONS = "maintenance:cancel-source-root-operations-v1";
    private final ManagedGraph graph;
    private final BulkJournal journal;
    private final Namespaces ns;
    private final Object gate;
    private final Engine engine;
    private final Consumer<String> fault;
    private final long terminalRetentionMs;
    private final ReviewFeed reviewFeed;
    private final String conceptContract;
    private static final int RETRY_DELAY_MS = 25;
    private static final int IO_WORKERS_PER_CORE = 4;
    private final ExecutorService workers;
    private final ScheduledExecutorService retryTimer;
    private final int insertLimit, bindLimit, workerLimit;
    private final boolean singleRootSourceWrites;
    private final ArrayDeque<ReadyUnit> ready = new ArrayDeque<>();
    private int runningInserts, runningBinds;

    private record ReadyUnit(ManagedGraph.Write write, CompletableFuture<Map<String, Object>> reply) {}
    private final ScheduledExecutorService compactor =
            Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("n2-journal-compactor").factory());
    private final Map<String, ManagedGraph.Write> writes = new LinkedHashMap<>();
    private final Map<String, CompletableFuture<Map<String, Object>>> replies = new HashMap<>();
    private final Map<String, AdmissionProbe> admissionProbes = new HashMap<>();
    private final Clock clock;
    private long order;
    private volatile boolean closing;
    private boolean compactorStarted;

    private static final class AdmissionProbe {
        int readers;
        long retirement;
    }

    WriteCoordinator(ManagedGraph graph, BulkJournal journal, Namespaces ns, Object gate,
                     Engine engine, Consumer<String> fault, ReviewFeed reviewFeed, String conceptContract,
                     long terminalRetentionMs, Properties config) {
        this(graph, journal, ns, gate, engine, fault, reviewFeed, conceptContract,
                terminalRetentionMs, config, Clock.systemUTC());
    }

    WriteCoordinator(ManagedGraph graph, BulkJournal journal, Namespaces ns, Object gate,
                     Engine engine, Consumer<String> fault, ReviewFeed reviewFeed, String conceptContract,
                     long terminalRetentionMs, Properties config, Clock clock) {
        this.clock = clock;
        this.reviewFeed = reviewFeed;
        this.graph = graph;
        graph.coordinateDependencies(id -> {
            var write = writes.get(id);
            return write == null ? null : write.phase();
        }, this::resolveAddressConflict);
        this.journal = journal;
        this.ns = ns;
        this.gate = gate;
        this.engine = engine;
        this.fault = fault;
        singleRootSourceWrites = Configuration.flag(config, "bulk.single-root-source-writes", false);
        this.terminalRetentionMs = terminalRetentionMs;
        this.conceptContract = conceptContract;
        int cores = Runtime.getRuntime().availableProcessors();
        boolean independent = graph.independentManagedWrites();
        int providerInsertLimit = Math.min(cores, Math.max(1, graph.rootInsertConcurrency()));
        int providerBindLimit = Math.min(cores, Math.max(1, graph.rootWriteConcurrency()));
        int defaultWorkers = independent ? Math.multiplyExact(cores, IO_WORKERS_PER_CORE)
                : Math.min(cores, providerInsertLimit + providerBindLimit);
        // These workers spend much of each turn waiting for remote reads.
        // Native transaction admission is bounded separately by ManagedGraph.
        if (independent && graph.unconstrainedLocalResources()) {
            workerLimit = insertLimit = bindLimit = Integer.MAX_VALUE;
            workers = Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("n2-write-unit-", 0).factory());
            retryTimer = Executors.newSingleThreadScheduledExecutor(
                    Thread.ofPlatform().daemon().name("n2-write-retry").factory());
        } else {
            workerLimit = Configuration.integer(config, "bulk.write-workers", defaultWorkers, 1, Integer.MAX_VALUE);
            insertLimit = independent ? workerLimit : providerInsertLimit;
            bindLimit = independent ? workerLimit : providerBindLimit;
            retryTimer = Executors.newScheduledThreadPool(workerLimit,
                    Thread.ofPlatform().daemon().name("n2-write-unit-", 0).factory());
            workers = retryTimer;
        }
    }

    void recover() {
        ns.run(() -> {
            synchronized (gate) {
                graph.claimWriter();
                var index = journal.read(INDEX);
                if (index == null) {
                    if (journal.read(STARTUP_CANCELLATIONS) != null)
                        fail("CANCELLATION_SCOPE", "No durable source operations to cancel");
                    return;
                }
                order = ((Number) index.get("order")).longValue();
                for (var value : list(index.get("writes"))) {
                    String id = (String) value;
                    var state = journal.read("managed:" + id);
                    if (state == null) fail("INTEGRITY", "Missing durable write admission");
                    writes.put(id, new ManagedGraph.Write(id, state));
                }
                for (var w : writes.values()) {
                    String nativePhase = graph.publishedPhase(w.id);
                    if ("committed".equals(nativePhase) && "in_progress".equals(w.phase())) {
                        if (!w.state.containsKey("outcome"))
                            fail("INTEGRITY", "Committed write lacks a frozen outcome");
                        phase(w, "committed");
                    } else if ("rolled_back".equals(nativePhase) && "rolling_back".equals(w.phase())) {
                        if (!w.state.containsKey("outcome"))
                            fail("INTEGRITY", "Rolled-back write lacks a frozen outcome");
                        phase(w, "rolled_back");
                    } else if ("rolling_back".equals(nativePhase) && "in_progress".equals(w.phase())) {
                        // A graph phase without a matching abort decision cannot be safely adopted.
                        w.state.putIfAbsent("cause", m("code", "RECOVERY_NEEDED",
                                "message", "Recovered the durable native abort"));
                        phase(w, "rolling_back");
                    }
                }
                // Recover a cascade even if the service stopped while persisting
                // descendants' decisions.
                for (var w : writes.values())
                    if ("rolling_back".equals(w.phase()))
                        beginRollback(w, obj(w.state.get("cause")));
                cancelPendingSourceRoots();
                releaseReady();
                compactReleased(System.currentTimeMillis());
                for (var w : writes.values())
                    if (!Boolean.TRUE.equals(w.state.get("released"))) start(w);
            }
        });
        startCompactor();
    }

    /** Consumes an operator's exact journal selection before recovered workers start. */
    private void cancelPendingSourceRoots() {
        var request = journal.read(STARTUP_CANCELLATIONS);
        if (request == null) return;
        fields(request, "target", "namespace", "operations");
        if (!graph.target().equals(text(request, "target")) || !ns.primary.equals(text(request, "namespace")))
            fail("CANCELLATION_SCOPE", "The cancellation selection belongs to another N2 target");

        var selected = new LinkedHashSet<String>();
        for (var entry : objects(request.get("operations"))) {
            fields(entry, "id", "operation");
            String id = text(entry, "id"), operation = text(entry, "operation");
            var write = writes.get(id);
            if (write == null || !INGEST.equals(write.state.get("tool"))
                    || !operation.startsWith(RootBatches.CHILD)
                    || !operation.equals(write.state.get("operation")) || !selected.add(id))
                fail("CANCELLATION_SCOPE", "Select each exact admitted nested source operation once");
        }
        if (selected.isEmpty()) fail("CANCELLATION_SCOPE", "Select at least one source operation");

        var pending = writes.values().stream()
                .filter(w -> selected.contains(w.id) && "in_progress".equals(w.phase())).toList();
        var affected = new HashSet<String>();
        pending.forEach(w -> affected.add(w.id));
        for (var write : writes.values()) {
            boolean dependent = list(write.state.get("parents")).stream().anyMatch(affected::contains);
            if (dependent && Set.of("in_progress", "rolling_back").contains(write.phase())) {
                if ("in_progress".equals(write.phase()) && !selected.contains(write.id))
                    fail("CANCELLATION_SCOPE", "An active root outside the selection depends on a selected root");
                affected.add(write.id);
            }
        }

        for (var write : pending)
            if ("in_progress".equals(write.phase()))
                beginRollback(write, m("code", "OPERATOR_CANCELLED", "message", "Operator cancelled the pending source root"));
        journal.write(STARTUP_CANCELLATIONS + ":accepted", m("request", request,
                "requested", selected.size(), "rollback_requested", pending.size()));
        journal.delete(STARTUP_CANCELLATIONS);
    }

    Map<String, Object> call(String tool, Map<String, Object> request, String principal) {
        return admit(tool, request, principal, false);
    }

    Map<String, Object> enqueue(String tool, Map<String, Object> request, String principal) {
        return admit(tool, request, principal, true);
    }

    private Map<String, Object> admit(String tool, Map<String, Object> request,
                                      String principal, boolean background) {
        String operation;
        try {
            operation = text(request, "operation_id");
        } catch (Failure e) {
            return error(e.code, e.getMessage());
        }
        String id = Bindings.operationScope(graph.target(), principal, tool, operation);
        AdmissionProbe probe;
        synchronized (gate) {
            probe = admissionProbes.computeIfAbsent(id, ignored -> new AdmissionProbe());
            probe.readers++;
        }
        try {
            return call(id, tool, request, principal, operation, probe, background);
        } finally {
            synchronized (gate) {
                if (--probe.readers == 0) admissionProbes.remove(id);
            }
        }
    }

    private Map<String, Object> call(String id, String tool, Map<String, Object> request,
                                    String principal, String operation, AdmissionProbe probe, boolean background) {
        CompletableFuture<Map<String, Object>> future;
        ManagedGraph.Write awaited;
        while (true) {
            boolean needReceipt;
            long retirement;
            synchronized (gate) {
                if (closing) return error("SERVICE_CLOSING", "Write admission is closed");
                needReceipt = !writes.containsKey(id);
                retirement = probe.retirement;
            }
            var terminal = needReceipt ? graph.terminalOperation(id) : null;
            synchronized (gate) {
                if (closing) return error("SERVICE_CLOSING", "Write admission is closed");
                boolean control = request.containsKey("status") || request.containsKey("resume");
                var w = writes.get(id);
                if (w == null && retirement != probe.retirement) continue;
                if (control) {
                    if (request.keySet().stream().anyMatch(k -> !Set.of("operation_id", "status", "resume").contains(k))
                            || !(request.getOrDefault("status", false) instanceof Boolean)
                            || !(request.getOrDefault("resume", false) instanceof Boolean))
                        return error("INVALID_REQUEST", "Use Boolean status or resume");
                    if (w == null)
                        return terminal == null
                                ? error("NOT_FOUND", "No write at this target")
                                : compactReply(operation, terminal);
                    if (Boolean.TRUE.equals(request.get("status")) && !Boolean.TRUE.equals(w.state.get("released")))
                        return status(w);
                } else {
                    var normalized = new LinkedHashMap<>(request);
                    Object policy = normalized.remove("on_failure");
                    if (policy == null && !request.containsKey("on_failure")) policy = "rollback";
                    if (!Set.of("rollback", "retry").contains(String.valueOf(policy)))
                        return error("INVALID_REQUEST", "on_failure must be rollback or retry");
                    if (!SemanticMaintenance.writes(tool) && !ASSERT_SYNONYM.equals(tool) && !INGEST.equals(tool))
                        normalized.putIfAbsent(tool.equals("insert_source_trees")
                                ? "source_contract" : "concept_contract", tool.equals("insert_source_trees")
                                ? TypedIds.SOURCE : conceptContract);
                    var intent = RootBatches.INSERT.equals(tool) && operation.startsWith(RootBatches.CHILD)
                            ? SourceIdentity.callerIntent(normalized) : normalized;
                    String selection = hash(m("request", intent, "policy", policy));
                    Object existingIntent = w == null ? (terminal == null ? null : terminal.get("intent"))
                            : w.state.get("intent");
                    if (w != null && !selection.equals(w.state.get("intent")))
                        return error("OPERATION_CONFLICT", "Operation ID binds different intent or failure policy");
                    if (w == null && terminal != null) {
                        if (!selection.equals(terminal.get("intent")))
                            return error(
                                    "OPERATION_CONFLICT",
                                    "Operation ID binds different intent or failure policy");
                        return compactReply(operation, terminal);
                    }
                    if (w == null) {
                        if (graph.administrativeWriteActive())
                            return error("GRAPH_BUSY", "Administrative write in progress in this namespace. Retry with the same operation ID.");
                        try {
                            if (singleRootSourceWrites && RootBatches.INSERT.equals(tool)
                                    && normalized.containsKey("trees"))
                                RootBatches.requireSingleRoot(list(normalized.get("trees")).size());
                            if (RootBatches.BIND.equals(tool) && !conceptContract.equals(normalized.get("concept_contract")))
                                fail("UNSUPPORTED_CONTRACT", "New bindings require language-qualified concepts");
                            if (!operation.startsWith(RootBatches.CHILD)) {
                                LexicalLanguage.validateWrite(tool, normalized);
                                if (RootBatches.INSERT.equals(tool)) SourceIdentity.freezeTrees(normalized, principal, clock.instant());
                            }
                        } catch (Failure invalid) {
                            return error(invalid.code, invalid.getMessage());
                        }
                        w = new ManagedGraph.Write(id, m("intent", selection, "request", normalized,
                                "policy", policy, "tool", tool, "principal", principal,
                                "operation", operation, "sequence", ++order, "phase", "in_progress",
                                "parents", new ArrayList<>(), "units", new ArrayList<>()));
                        if (w.insertsSources() || INGEST.equals(tool)) w.state.put("track_source_metadata", true);
                        graph.persist(w);
                        writes.put(id, w);
                        journal.write(INDEX, m("order", order, "writes", new ArrayList<>(writes.keySet())));
                    }
                }
                future = Boolean.TRUE.equals(w.state.get("released"))
                        ? CompletableFuture.completedFuture(obj(w.state.get("outcome"))) : start(w);
                awaited = w;
                if (background && !future.isDone()) return status(w);
                break;
            }
        }
        try {
            future.get();
            var result = reply(awaited);
            // A direct caller has received its terminal response. Batch children retain
            // detail until RootBatches has assembled and delivered their ordered row.
            // If the caller disappeared before this point, the bounded fallback remains.
            if (!Boolean.TRUE.equals(request.get("status"))
                    && !operation.startsWith(RootBatches.CHILD) && result.get("next_cursor") == null)
                retireReturned(awaited);
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Client interrupted; the accepted write continues", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Accepted write needs service recovery", e.getCause());
        }
    }

    private void retireReturned(ManagedGraph.Write write) {
        synchronized (gate) {
            if (writes.get(write.id) == write
                    && Boolean.TRUE.equals(write.state.get("released"))
                    && Set.of("committed", "rolled_back").contains(write.phase()))
                compactWrites(List.of(write));
        }
    }

    private Map<String, Object> status(ManagedGraph.Write w) {
        return m("contract", CONTRACT, "operation_id", w.state.get("operation"),
                "status", "in_progress", "stage", w.phase(), "effects", "pending");
    }

    private Map<String, Object> compactReply(
            String operation, Map<String, Object> terminal) {
        String phase = text(terminal, "phase");
        if ("committed".equals(phase)) {
            var reply = m(
                    "contract", CONTRACT,
                    "operation_id", operation,
                    "status", "complete",
                    "stage", "complete",
                    "effects", "complete",
                    "records", List.of(),
                    "results_complete", false,
                    "results_code", "REPLAY_COMPACTED",
                    "replay_compacted", true);
            if (terminal.get("compact_receipt") instanceof String json) {
                var receipt = us.solkirkman.jezero.json.Json.object(json);
                reply.putAll(receipt);
                if (receipt.containsKey("completed_assignments") || receipt.containsKey("source_metadata_record_id")) {
                    reply.put("results_complete", true);
                    reply.remove("results_code");
                } else reply.put("candidate_discovery_incomplete", true);
            }
            return reply;
        }
        return m(
                "contract", CONTRACT,
                "operation_id", operation,
                "status", "rolled_back",
                "stage", "rolled_back",
                "effects", "none",
                "code", "REPLAY_COMPACTED",
                "message", "Terminal write detail was compacted after publication",
                "replay_compacted", true);
    }

    private CompletableFuture<Map<String, Object>> start(ManagedGraph.Write w) {
        var existing = replies.get(w.id);
        if (existing != null) return existing;
        var future = new CompletableFuture<Map<String, Object>>();
        replies.put(w.id, future);
        enqueueUnit(new ReadyUnit(w, future));
        return future;
    }

    private void enqueueUnit(ReadyUnit unit) {
        synchronized (gate) {
            if (closing) return;
            ready.addLast(unit);
            dispatchUnits();
        }
    }

    // Called under the admission gate. Skip a saturated provider lane, leaving
    // its queued units in their original order.
    private void dispatchUnits() {
        if (closing) return;
        for (var next = ready.iterator(); next.hasNext() && runningInserts + runningBinds < workerLimit;) {
            var unit = next.next();
            boolean insert = unit.write().insertsSources();
            if (insert ? runningInserts >= insertLimit : runningBinds >= bindLimit) continue;
            next.remove();
            if (insert) runningInserts++;
            else runningBinds++;
            workers.execute(() -> ns.run(() -> runUnit(unit, insert)));
        }
    }

    private void runUnit(ReadyUnit unit, boolean insert) {
        int delay = -1;
        try {
            if (!closing) delay = advanceUnit(unit.write());
        } catch (IllegalStateException unavailable) {
            delay = RETRY_DELAY_MS;
        } catch (Throwable e) {
            synchronized (gate) {
                replies.remove(unit.write().id, unit.reply());
                unit.reply().completeExceptionally(e);
                gate.notifyAll();
            }
        } finally {
            synchronized (gate) {
                if (insert) runningInserts--;
                else runningBinds--;
                if (!closing && delay == 0) ready.addLast(unit);
                else if (!closing && delay > 0)
                    retryTimer.schedule(() -> enqueueUnit(unit), delay, TimeUnit.MILLISECONDS);
                dispatchUnits();
            }
        }
    }

    private int advanceUnit(ManagedGraph.Write w) {
        String tool = text(w.state, "tool"), principal = text(w.state, "principal");
        String next;
        synchronized (gate) {
            next = w.phase();
            if ("rolling_back".equals(next)) {
                if (writes.values().stream().anyMatch(child -> "rolling_back".equals(child.phase())
                        && list(child.state.get("parents")).contains(w.id))) return RETRY_DELAY_MS;
            } else if (!"in_progress".equals(next)) {
                releaseReady();
                return -1;
            } else if (w.state.get("outcome") instanceof Map<?, ?>) {
                if (!parents(w).stream().allMatch(p -> "committed".equals(p.phase()))) return RETRY_DELAY_MS;
                next = "publish";
            }
        }
        if ("rolling_back".equals(next)) {
            return retract(w) ? -1 : 0;
        }
        if ("publish".equals(next)) return commit(w);
        publishActivePhase(w, "in_progress");
        Map<String, Object> result;
        RuntimeException exception = null;
        try {
            result = graph.inWrite(w, () -> {
                graph.resumePending(w);
                var outcome = engine.run(tool, obj(w.state.get("request")), principal);
                if ("complete".equals(outcome.get("status"))
                        && w.insertsSources() && Boolean.TRUE.equals(w.state.get("track_source_metadata")))
                    SourceMetadata.stageInsert(graph, w);
                return outcome;
            });
            if ("complete".equals(result.get("status"))) {
                graph.validateDependencies(w);
                fault.accept("managed_before_commit:" + w.state.get("operation"));
                synchronized (gate) {
                    if (!"in_progress".equals(w.phase())) return 0;
                    w.state.put("outcome", result);
                    w.state.put("outcome_view", journal.viewGeneration());
                    graph.persist(w);
                }
                return 0;
            }
        } catch (Failure e) {
            exception = e;
            result = error(e.code, e.getMessage());
            result.putAll(e.problem());
        } catch (RuntimeException e) {
            exception = e;
            result = error("EXECUTION_INTERRUPTED", "Native work was interrupted");
        }
        String code = result.get("code") instanceof String c ? c
                : result.get("error") instanceof Map<?, ?> e && e.get("code") instanceof String c ? c : null;
        boolean progressing = code == null && Set.of("partial", "in_progress").contains(result.get("status"));
        boolean uncertain = "outcome_unknown".equals(result.get("status")) || "OUTCOME_UNKNOWN".equals(code)
                || ("EXECUTION_INTERRUPTED".equals(code) && w.state.containsKey("pending_unit"));
        boolean recoverable = code != null && Set.of("GRAPH_UNAVAILABLE", "NATIVE_ABORT",
                "RECOVERY_NEEDED", "EXECUTION_INTERRUPTED").contains(code);
        if (progressing) return 0;
        if (uncertain || "GRAPH_CHANGED".equals(code)
                || (INGEST.equals(tool) && "WORK_LIMIT".equals(code))
                || (recoverable && "retry".equals(w.state.get("policy")))) {
            recordRetry(w, code == null ? "OUTCOME_UNKNOWN" : code, exception);
            return RETRY_DELAY_MS;
        }
        synchronized (gate) {
            if (!"in_progress".equals(w.phase())) return 0;
            Map<String, Object> problem = result.get("error") instanceof Map<?, ?> error
                    ? obj(error) : result;
            Object message = result.get("message");
            if (message == null) message = problem.get("message");
            var cause = m("code", code == null ? "EXECUTION_INTERRUPTED" : code,
                    "message", message == null ? "Managed write did not complete" : message);
            for (String field : List.of("measured_bytes", "limit_bytes", "limit_setting"))
                if (problem.containsKey(field)) cause.put(field, problem.get(field));
            beginRollback(w, cause);
        }
        fault.accept("managed_abort_recorded");
        return 0;
    }

    private void recordRetry(ManagedGraph.Write w, String code, RuntimeException exception) {
        var retry = m("code", code, "frozen_unit_pending", w.state.containsKey("pending_unit"));
        if (exception != null) {
            retry.put("exception", exception.getClass().getName());
            if (exception.getCause() != null) retry.put("cause", exception.getCause().getClass().getName());
            Arrays.stream(exception.getStackTrace())
                    .filter(frame -> frame.getClassName().startsWith("us.solkirkman.jezero."))
                    .findFirst().ifPresent(frame -> retry.put("origin", frame.toString()));
        }
        synchronized (gate) {
            if (!"in_progress".equals(w.phase()) || retry.equals(w.state.get("last_retry"))) return;
            w.state.put("last_retry", retry);
            graph.persist(w);
        }
    }

    private List<ManagedGraph.Write> parents(ManagedGraph.Write w) {
        return list(w.state.get("parents")).stream().map(id -> {
            var parent = writes.get(id);
            if (parent == null) fail("INTEGRITY", "Missing local write ancestor");
            return parent;
        }).toList();
    }

    private void resolveAddressConflict(ManagedGraph.Write requester, String occupyingOperation) {
        synchronized (gate) {
            var occupant = writes.get(occupyingOperation);
            if (occupant == null || occupant.sequence() <= requester.sequence()
                    || !"in_progress".equals(occupant.phase())) return;
            var pending = new ArrayDeque<>(parents(occupant));
            var visited = new HashSet<String>();
            while (!pending.isEmpty()) {
                var parent = pending.removeFirst();
                if (!visited.add(parent.id)) continue;
                if (requester.id.equals(parent.id)) {
                    // A requester may wait for the address or be an ancestor of
                    // its occupant. Combining the two would block both forever.
                    beginRollback(occupant, m("code", "ADDRESS_CONFLICT", "message",
                            "A dependent write occupied an address its ancestor still needs"));
                    return;
                }
                pending.addAll(parents(parent));
            }
        }
    }

    private void phase(ManagedGraph.Write w, String state) {
        w.state.put("phase", state);
        graph.persist(w);
    }

    // Decide the complete affected set before any worker retracts an effect. Each
    // operation's worker finishes its own outstanding I/O before cleanup.
    private void beginRollback(ManagedGraph.Write root, Map<String, Object> cause) {
        var affected = new ArrayList<ManagedGraph.Write>();
        var seen = new HashSet<String>();
        affected.add(root);
        seen.add(root.id);
        // Admission order is topological. Scan once and deduplicate joins.
        for (var w : writes.values())
            if (!seen.contains(w.id) && Set.of("in_progress", "rolling_back").contains(w.phase())
                    && list(w.state.get("parents")).stream().anyMatch(seen::contains)) {
                affected.add(w);
                seen.add(w.id);
            }
        for (var w : affected) {
            if ("rolled_back".equals(w.phase()) || "rolling_back".equals(w.phase())) continue;
            if (w == root) w.state.put("cause", cause);
            else {
                var inherited = m("code", "ANCESTOR_ROLLBACK", "message", "An ancestor rolled back");
                if (root.state.get("principal").equals(w.state.get("principal")))
                    inherited.put("ancestor_operation_id", root.state.get("operation"));
                w.state.put("cause", inherited);
            }
            phase(w, "rolling_back");
        }
        gate.notifyAll();
    }

    private void publishActivePhase(ManagedGraph.Write w, String phase) {
        if (!phase.equals(w.verifiedActivePhase)) {
            graph.publish(w, phase);
            w.verifiedActivePhase = phase;
        }
    }

    private boolean retract(ManagedGraph.Write w) {
        publishActivePhase(w, "rolling_back");
        if (!graph.retractNext(w)) return false;
        fault.accept("managed_retracted");
        var result = m("contract", CONTRACT, "operation_id", w.state.get("operation"),
                "status", "rolled_back", "stage", "rolled_back", "effects", "none");
        result.putAll(obj(w.state.get("cause")));
        w.state.put("outcome", result);
        graph.persist(w);
        graph.publish(w, "rolled_back");
        synchronized (gate) {
            phase(w, "rolled_back");
            releaseReady();
            gate.notifyAll();
        }
        return true;
    }

    private int commit(ManagedGraph.Write w) {
        Set<String> affectedRoots;
        try {
            graph.verifyEndpoint(w.state.get("endpoint_policy"));
            affectedRoots = graph.affectedRootsForPublication(w);
        } catch (Failure e) {
            if ("GRAPH_UNAVAILABLE".equals(e.code) && "retry".equals(w.state.get("policy"))) {
                recordRetry(w, e.code, e);
                return RETRY_DELAY_MS;
            }
            synchronized (gate) {
                beginRollback(w, m("code", e.code, "message", e.getMessage()));
            }
            fault.accept("managed_abort_recorded");
            return 0;
        }
        reviewFeed.beforeCommit(w, affectedRoots);
        try {
            graph.publish(w, "committed");
        } catch (Failure stale) {
            if (!"STALE_SOURCE_VERSION".equals(stale.code)) throw stale;
            synchronized (gate) {
                beginRollback(w, m("code", stale.code, "message", stale.getMessage()));
            }
            return 0;
        }
        reviewFeed.afterCommit(w);
        synchronized (gate) {
            phase(w, "committed");
            releaseReady();
            gate.notifyAll();
        }
        return -1;
    }

    void onBatchCompletion(Consumer<BatchCompletion> listener) {
        synchronized (gate) {
            batchCompletion = listener;
            // Recover batch envelopes that had not finalized before the previous process exited.
            writes.values().stream()
                    .filter(w -> Boolean.TRUE.equals(w.state.get("released")))
                    .sorted(Comparator.comparingLong(w ->
                            ((Number) w.state.getOrDefault("released_at", 0L)).longValue()))
                    .forEach(this::notifyBatchCompletion);
        }
    }

    private void notifyBatchCompletion(ManagedGraph.Write w) {
        String operation = text(w.state, "operation");
        if (operation.startsWith(RootBatches.CHILD))
            batchCompletion.accept(new BatchCompletion(operation, obj(w.state.get("outcome"))));
    }

    private void releaseReady() {
        // Successful publication follows its dependencies. A nested rollback with
        // no effects is final once its own native retraction has finished.
        for (var w : writes.values()) {
            if (!Set.of("committed", "rolled_back").contains(w.phase())
                    || Boolean.TRUE.equals(w.state.get("released")))
                continue;
            boolean settledRollback = "rolled_back".equals(w.phase()) && INGEST.equals(w.state.get("tool"))
                    && "none".equals(obj(w.state.get("outcome")).get("effects"));
            if (!settledRollback && !parents(w).stream().allMatch(p -> Boolean.TRUE.equals(p.state.get("released"))))
                continue;
            w.state.put("released", true);
            w.state.put("released_at", System.currentTimeMillis());
            graph.persist(w);
            var future = replies.get(w.id);
            fault.accept("managed_release:" + w.state.get("operation"));
            if (future != null) future.complete(obj(w.state.get("outcome")));
            notifyBatchCompletion(w);
        }
    }

    private synchronized void startCompactor() {
        if (compactorStarted) return;
        compactorStarted = true;
        long period = Math.max(1_000L, Math.min(60_000L, Math.max(1L, terminalRetentionMs / 4)));
        compactor.scheduleWithFixedDelay(
                () ->
                        ns.run(
                                () -> {
                                    synchronized (gate) {
                                        if (!closing) compactReleased(System.currentTimeMillis());
                                    }
                                }),
                period,
                period,
                TimeUnit.MILLISECONDS);
    }

    void compactReleasedNow() {
        ns.run(
                () -> {
                    synchronized (gate) {
                        compactReleased(Long.MAX_VALUE);
                    }
                });
    }

    void retireDelivered(String tool, Collection<String> operations, String principal) {
        ns.run(
                () -> {
                    synchronized (gate) {
                        var delivered = new ArrayList<ManagedGraph.Write>();
                        for (String operation : operations) {
                            String id =
                                    Bindings.operationScope(
                                            graph.target(), principal, tool, operation);
                            var write = writes.get(id);
                            if (write != null
                                    && Boolean.TRUE.equals(write.state.get("released"))
                                    && Set.of("committed", "rolled_back")
                                            .contains(write.phase())) delivered.add(write);
                        }
                        compactWrites(delivered);
                    }
                });
    }

    private void compactReleased(long now) {
        var retired = new ArrayList<ManagedGraph.Write>();
        for (var w : writes.values()) {
            if (!Boolean.TRUE.equals(w.state.get("released"))
                    || !Set.of("committed", "rolled_back").contains(w.phase())) continue;
            long released =
                    w.state.get("released_at") instanceof Number n ? n.longValue() : 0L;
            if (released != 0L && now - released < terminalRetentionMs) continue;
            retired.add(w);
        }
        compactWrites(retired);
    }

    private void compactWrites(List<ManagedGraph.Write> retired) {
        if (retired.isEmpty()) return;
        Set<String> waitingFor = new HashSet<>();
        for (var write : writes.values())
            if (!Boolean.TRUE.equals(write.state.get("released")))
                for (Object parent : list(write.state.get("parents"))) waitingFor.add((String) parent);
        retired = retired.stream().filter(write -> !waitingFor.contains(write.id)).toList();
        if (retired.isEmpty()) return;

        var details = new LinkedHashSet<String>();
        for (var w : retired) {
            details.add("managed:" + w.id);
            details.add("write:" + w.id);
            for (Object key : list(w.state.getOrDefault("units", List.of())))
                if (key instanceof String s) details.add(s);
            if (w.state.get("pending_unit") instanceof String key) details.add(key);
            var engineKeys = new ArrayList<>(List.of("write:" + w.id));
            if (INGEST.equals(w.state.get("tool"))) engineKeys.add("write:" + w.id + ":nested-bind");
            for (String engineKey : engineKeys) {
                details.add(engineKey);
                var engine = journal.read(engineKey);
                if (engine != null)
                    for (String field : List.of("plan_key", "binding_plan_key", "binding_backing_key", "pending_unit"))
                        if (engine.get(field) instanceof String key) details.add(key);
            }
        }

        for (var w : retired) {
            writes.remove(w.id);
            replies.remove(w.id);
            var probe = admissionProbes.get(w.id);
            if (probe != null) probe.retirement++;
        }
        // The admission index is the recovery root. Publish its smaller live set before
        // removing detail so a crash can leave only harmless orphan files, never dangling refs.
        journal.write(INDEX, m("order", order, "writes", new ArrayList<>(writes.keySet())));
        for (String key : details) journal.delete(key);
    }

    private Map<String, Object> reply(ManagedGraph.Write w) {
        var result = obj(w.state.get("outcome"));
        if (!"complete".equals(result.get("status"))) return result;
        if (w.insertsSources()) result = graph.sourceResultForCurrentView(result, w.state);
        if (!w.insertsSources() && w.state.get("endpoint_policy") != null) {
            try {
                graph.verifyEndpoint(w.state.get("endpoint_policy"));
            } catch (Failure failure) {
                return m("contract", CONTRACT, "operation_id", w.state.get("operation"),
                        "status", "complete", "results_complete", false, "results_code", "VIEW_CHANGED");
            }
        }
        if (journal.viewGeneration().equals(w.state.get("outcome_view"))) return result;
        var current = new LinkedHashMap<>(result);
        var records = objects(result.getOrDefault("records", List.of()));
        current.put("records", records.stream().filter(this::readableResult).toList());
        current.put("next_cursor", null);
        current.put("results_complete", false);
        current.put("results_code", "VIEW_CHANGED");
        return current;
    }

    private boolean readableResult(Object value) {
        if (value instanceof List<?> list) return list.stream().allMatch(this::readableResult);
        if (value instanceof Map<?, ?> map)
            return map.entrySet().stream().allMatch(entry -> {
                String field = String.valueOf(entry.getKey());
                Object fieldValue = entry.getValue();
                if ((Set.of("id", "witness", "index_witness", "from", "to").contains(field)
                        || field.endsWith("_id") && !field.equals("operation_id"))
                        && fieldValue instanceof String id && Namespaces.hashId(id))
                    return ns.readable(id);
                return readableResult(fieldValue);
            });
        return true;
    }

    private static Map<String, Object> error(String code, String message) {
        return m("contract", CONTRACT, "status", "error", "effects", "none",
                "code", code, "message", message);
    }

    boolean hasPendingWrites() {
        synchronized (gate) {
            return writes.values().stream().anyMatch(w -> !Set.of("committed", "rolled_back").contains(w.phase()));
        }
    }

    @Override public void close() {
        synchronized (gate) {
            closing = true;
            ready.clear();
            gate.notifyAll();
        }
        compactor.shutdownNow();
        compactor.close();
        if (retryTimer != workers) retryTimer.close();
        workers.close();
    }
}
