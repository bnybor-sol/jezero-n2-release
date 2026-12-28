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

import java.nio.file.Path;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** The semantic choice stays in the caller; this service owns physical plans and progress. */
public final class BulkService implements AutoCloseable {
    private static final int SOURCE_RESULT_VERSION = 7;
    private static final int PATH_EXPLANATION_RESULT_VERSION = 6;
    private final BulkGraph graph;
    private final Clock clock;
    private final Namespaces ns;
    private final BulkJournal journal;
    private final int responseBytes, work, inputBytes;
    private final Set<String> roles;
    private final Consumer<String> fault;
    private final WriteCoordinator coordinator;
    private final String conceptContract;
    private final ReviewFeed reviewFeed;
    private final RecallCatalog recallCatalog;
    private final RecallScoring.Policy scoring;
    private final OfflineThesaurus thesaurus;
    private final int treeSearchParallelism;
    private final RootBatches rootBatches;
    private final Object managedGate = new Object();
    private final Set<String> activeJournalRecords = ConcurrentHashMap.newKeySet();
    private volatile ConcurrentMap<String, Set<String>> publishedLocators;

    public BulkService(BulkGraph graph, Properties config, Path directory) {
        this(graph, config, directory, point -> {});
    }

    public BulkService(BulkGraph graph, Properties config, Path directory, Consumer<String> fault) {
        this(graph, config, directory, fault, false, null, Clock.systemUTC());
    }

    public static BulkService managed(BulkGraph graph, Properties config, Path directory) {
        return managed(graph, config, directory, point -> {});
    }

    public static BulkService managed(BulkGraph graph, Properties config, Path directory,
                                      Consumer<String> fault) {
        return new BulkService(graph, config, directory, fault, true, null, Clock.systemUTC());
    }

    public static BulkService managed(BulkGraph graph, Properties config, Path directory, EndpointGraph endpointGraph) {
        return new BulkService(graph, config, directory, ignored -> {}, true, endpointGraph, Clock.systemUTC());
    }

    BulkService(BulkGraph graph, Properties config, Path directory, Consumer<String> fault,
                boolean managed, EndpointGraph endpointGraph, Clock clock) {
        this.clock = clock;
        ns = Namespaces.from(config);
        conceptContract = Configuration.text(config, "bulk.concept-contract", TypedIds.CONCEPT);
        if (!TypedIds.supportsConceptContract(conceptContract))
            throw new IllegalArgumentException("Unsupported configured concept contract");
        this.fault = fault;
        // Result packing reserves room for the MCP envelope and namespace metadata.
        responseBytes = Configuration.integer(
                config, "mcp.max-response-bytes", 1048576, 4096, Integer.MAX_VALUE) - 1280;
        work = Configuration.integer(config, "bulk.work-visits", 1000, 1, 1000000);
        inputBytes =
                Configuration.integer(
                        config, "mcp.max-request-bytes", 1048576, 1024, Integer.MAX_VALUE);
        roles =
                Set.copyOf(
                        Arrays.asList(
                                Configuration.text(
                                                config,
                                                "bulk.composition-roles",
                                                "member,cause,effect,subject,object")
                                        .split(",")));
        journal =
                ns.run(
                        () ->
                                new BulkJournal(
                                        directory,
                                        graph.target(),
                                        config.getProperty("namespace.policy-generation", "")));
        this.graph = managed ? new ManagedGraph(graph, ns, journal, managedGate, endpointGraph) : graph;
        if (Configuration.flag(config, "bulk.cache-published-locators", this.graph.unconstrainedLocalResources()))
            publishedLocators = new ConcurrentHashMap<>();
        recallCatalog =
                new RecallCatalog(
                        this.graph, directory, graph.target() + "/" + journal.viewGeneration());
        scoring = RecallScoring.Policy.from(config);
        treeSearchParallelism = Configuration.integer(config, "bulk.tree-search-parallelism",
                Integer.MAX_VALUE, 1, Integer.MAX_VALUE);
        thesaurus = new OfflineThesaurus(Path.of(Configuration.text(config,
                "bulk.thesaurus-file", "current/thesaurus.tsv")));
        reviewFeed = managed ? new ReviewFeed(directory,(ManagedGraph)this.graph,journal,ns,
                maintenance(),work,responseBytes) : null;
        if (managed) ((ManagedGraph) this.graph).attachRecallInventory(reviewFeed);
        coordinator = managed ? new WriteCoordinator((ManagedGraph) this.graph, journal, ns,
                managedGate, this::handleScoped, fault, reviewFeed, conceptContract,
                Configuration.integer(
                        config,
                        "bulk.terminal-retention-ms",
                        3_600_000,
                        0,
                        604_800_000), config, clock) : null;
        rootBatches = new RootBatches(this.graph, journal, ns, this::handleSingle,
                coordinator == null ? this::handleSingle : coordinator::enqueue,
                coordinator == null ? (tool, operations, principal) -> {}
                        : coordinator::retireDelivered,
                inputBytes, responseBytes, 0,
                Configuration.flag(config, "bulk.single-root-source-writes", false), clock);
        try {
            graph.ready();
            if (this.graph instanceof ManagedGraph store) ns.run(store::restoreRecallHistory);
            if (coordinator != null) coordinator.recover();
            ns.run(rootBatches::recoverAsync);
            if (coordinator != null) coordinator.onBatchCompletion(rootBatches::childCompleted);
            boolean longLived = !"stdio".equals(Configuration.text(config, "mcp.transport", "http"));
            if (managed && Configuration.flag(config, "bulk.recall-background", longLived))
                recallCatalog.startMaintenance(ns);
        } catch (RuntimeException | Error e) {
            rootBatches.close();
            if (coordinator != null) coordinator.close();
            if (this.graph instanceof ManagedGraph store) store.closeSiblingWrites();
            recallCatalog.close();
            if (reviewFeed != null) reviewFeed.close();
            journal.close();
            throw e;
        }
    }

    private void hydrate(Map<String, Object> state) {
        if (state == null) return;
        if ("bind_source_concepts".equals(state.get("tool"))
                && (!(state.get("binding_plan_key") instanceof String)
                        || !(state.get("binding_backing_key") instanceof String)))
            fail("RECOVERY_NEEDED", "Current-format binding plan references are missing");
        if (state.get("binding_plan_key") instanceof String key) {
            var plan = journal.read(key);
            if (plan == null) fail("RECOVERY_NEEDED", "Binding plan backing missing");
            state.put("plan", plan);
        }
        if (state.get("binding_backing_key") instanceof String key) {
            var backing = journal.read(key);
            if (backing == null) fail("RECOVERY_NEEDED", "Binding intent backing missing");
            state.putAll(backing);
        }
    }

    private void freezeBindingPlan(Map<String, Object> state) {
        var plan = obj(state.get("plan"));
        // Replanning after another root advances the graph commonly produces the exact
        // same frozen plan. Give equal plans one backing address so retry contention
        // cannot manufacture an unbounded archive of identical multi-megabyte files.
        Object owner = state.getOrDefault("managed_operation", state.get("key"));
        String key = "binding-plan:" + hash(List.of(owner, plan));
        journal.write(key, plan);
        state.put("binding_plan_key", key);
    }

    /** Publish a replacement reference before removing superseded binding-plan backing. */
    void replaceBindingPlan(Map<String, Object> state) {
        String previous = state.get("binding_plan_key") instanceof String key ? key : null;
        freezeBindingPlan(state);
        persist(state);
        String current = text(state, "binding_plan_key");
        if (previous != null && !previous.equals(current)) journal.delete(previous);
    }

    private void persist(Map<String, Object> state) {
        state.putIfAbsent("namespace_view", journal.viewGeneration());
        if ("bind_source_concepts".equals(state.get("tool"))) {
            if (!state.containsKey("binding_plan_key")) freezeBindingPlan(state);
            if (!state.containsKey("binding_backing_key")) {
                String key = "binding-intent:" + uuid();
                var backing = m();
                for (String name :
                        List.of("binding_request", "binding_assertions", "binding_edge_assertions"))
                    backing.put(name, state.get(name));
                journal.write(key, backing);
                state.put("binding_backing_key", key);
            }
        }
        var progress = new LinkedHashMap<>(state);
        if (SearchReads.streamedResults(state)) {
            progress.put("records", List.of());
            progress.remove("page_provenance_updates");
        }
        if (state.containsKey("binding_plan_key"))
            for (String name :
                    List.of(
                            "plan",
                            "binding_request",
                            "binding_assertions",
                            "binding_edge_assertions")) progress.remove(name);
        journal.write(text(state, "key"), progress);
    }

    public Map<String, Object> handleData(
            String tool, Map<String, Object> request, String principal) {
        return handleData(tool, request, principal, true);
    }

    public Map<String, Object> handleData(
            String tool, Map<String, Object> request, String principal, boolean mayWrite) {
        if (Json.bytes(request) > inputBytes)
            return RootBatches.error("REQUEST_TOO_LARGE", "Configured MCP request byte budget exceeded");
        if (PhraseParents.WRITE.equals(tool)) return RootBatches.error("INVALID_REQUEST", "Unknown bulk tool");
        if (SOURCE_RESULTS.equals(tool) && !mayWrite)
            return ns.run(() -> handleOrdinary(tool, request, principal, null, false));
        if (INGEST.equals(tool) && coordinator == null)
            return RootBatches.error("UNSUPPORTED_CONTRACT", "Nested ingestion requires managed writes");
        if (RootBatches.supports(tool)) {
            if ((request.get("operation_id") instanceof String id && id.startsWith(RootBatches.CHILD))
                    || request.containsKey("source_root_id"))
                return RootBatches.error("INVALID_REQUEST", "Reserved batch operation field or identity");
            return ns.run(() -> rootBatches.isBatch(tool, request, principal)
                    ? rootBatches.call(tool, request, principal) : handleSingle(tool, request, principal));
        }
        return handleSingle(tool, request, principal);
    }

    private Map<String, Object> handleSingle(String tool, Map<String, Object> request, String principal) {
        if (coordinator != null) {
            if ((Set.of("insert_source_trees", "bind_source_concepts", INGEST, ASSERT_SYNONYM).contains(tool)
                    || SemanticMaintenance.writes(tool))
                    && !request.containsKey("cursor"))
                return ns.run(() -> coordinator.call(tool, request, principal));
            return ns.run(() -> handleScoped(tool, request, principal));
        }
        if (!(request.get("operation_id") instanceof String operation))
            return ns.run(() -> handleScoped(tool, request, principal));
        String key = "write:" + operation;
        if (!activeJournalRecords.add(key))
            return RootBatches.error("GRAPH_BUSY", "This operation is already advancing. Retry the same operation ID.");
        try {
            return ns.run(() -> handleScoped(tool, request, principal));
        } finally {
            activeJournalRecords.remove(key);
        }
    }

    private SemanticMaintenance maintenance() {
        return new SemanticMaintenance(graph,journal,work,responseBytes,roles,conceptContract);
    }

    public Map<String, Object> overlayRead(Map<String, Object> request, Set<String> allowed) {
        if (allowed != null) fail("INVALID_REQUEST", "An endpoint view requires full export scope");
        return ns.run(() -> {
            graph.ready();
            boolean topologyOnly = !Boolean.TRUE.equals(request.get("include_root_text"));
            var managed = (ManagedGraph) graph;
            if (request.containsKey("endpoint_generations")) {
                if (!Set.of("edge", "edges").contains(request.get("operation")))
                    fail("INVALID_REQUEST", "Endpoint generations are only applicable to edges");
                var selection = new LinkedHashMap<>(request);
                var generations = new TreeMap<String, String>();
                var supplied = obj(selection.remove("endpoint_generations"));
                for (String prefix : supplied.keySet()) {
                    Namespaces.validPrefix(prefix);
                    // A locally backed namespace does not rely on an overlay generation.
                    if (!ns.reads.contains(prefix)) generations.put(prefix, text(supplied, prefix));
                }
                return managed.readExport(topologyOnly, Boolean.TRUE.equals(request.get("boolean_recall")),
                        generations, reader -> OverlayReads.read(reader, selection, generations.keySet()));
            }
            if (Boolean.TRUE.equals(request.get("boolean_recall")))
                return managed.readLocalBoolean(reader -> OverlayReads.read(reader, request));
                    if ("roots".equals(request.get("operation"))) {
                        fields(request, "operation", "after", "limit");
                        if (!(request.get("after") instanceof String after)
                                || !(request.get("limit") instanceof Number n)
                                || n.longValue() < 1
                                || n.longValue() > 512)
                            fail("INVALID_REQUEST", "Invalid root scan");
                        int limit = ((Number) request.get("limit")).intValue();
                        String from = (String) request.get("after");
                        var first = reviewFeed.rootCandidates(from, limit);
                        return managed.readLocalBoolean(
                                r -> {
                                    var result = new ArrayList<Map<String, Object>>();
                                    var page = first;
                                    while (!page.isEmpty()) {
                                        for (String id : page) {
                                            if (!ns.owned(id)) continue;
                                            var root = r.node(id);
                                            if (root == null || !"source_root".equals(type(root)))
                                                continue;
                                            var marker = r.node(SourceIds.marker(id));
                                            if (marker == null
                                                    || !"complete".equals(marker.get("lifecycle")))
                                                continue;
                                            SourceLifecycle.published(r, root, false);
                                            result.add(m("id", id));
                                            if (result.size() == limit) break;
                                        }
                                        if (result.size() == limit || page.size() < limit) break;
                                        page = reviewFeed.rootCandidates(page.getLast(), limit);
                                    }
                                    return m("revision", r.revision(), "records", result);
                                });
                    }
                    if ("review_changes".equals(request.get("operation"))) {
                fields(request,"operation","after","limit");
                long after=((Number)request.get("after")).longValue();
                int limit=((Number)request.get("limit")).intValue();
                if(after<0 || limit<0 || limit>512) fail("INVALID_REQUEST","Invalid review feed selection");
                var changes=reviewFeed.export(after,limit);
                return managed.readLocal(true,r -> m("revision",r.revision(),"records",List.of(changes)));
            }
            if ("review_tree".equals(request.get("operation"))) {
                fields(request,"operation","id","exact","offset");
                String id=sourceId(request,"id");
                ns.requireOwned(id);
                boolean exact=Boolean.TRUE.equals(request.get("exact"));
                return managed.readLocal(!exact,r -> {
                    int offset=((Number)request.getOrDefault("offset",0)).intValue();
                    String key="review-export:"+hash(List.of(r.revision(),id,exact));
                    Map<String,Object> data=offset==0?null:journal.read(key);
                    if(offset<0 || (offset!=0 && data==null)) fail("GRAPH_CHANGED","Review export changed");
                    if(data==null) {
                        var service=maintenance();
                        long end=Long.MAX_VALUE;
                        var tree=service.tree(r,id,end,exact);
                        data=tree==null?m("revision",null,"rows",List.of()):m("revision",tree.revision(),
                                "rows",exact?service.detailRows(r,tree,end):List.of());
                    }
                    var all=objects(data.get("rows"));
                    var records=new ArrayList<Map<String,Object>>();
                    int next=offset,bytes=0;
                    while(next<all.size()) {
                        var item=all.get(next);
                        int size=Json.bytes(item);
                        if(!records.isEmpty() && bytes+size>196608) break;
                        records.add(item); next++; bytes+=size;
                    }
                    if(offset==0 && next<all.size()) journal.write(key,data);
                    var row=m("revision",data.get("revision"),"rows",records,"next",next<all.size()?next:null);
                    return m("revision",r.revision(),"records",List.of(row));
                });
            }
            return managed.readLocal(topologyOnly, reader -> OverlayReads.read(reader, request));
        });
    }

    public <T> T withManagementMutation(java.util.function.Supplier<T> work) {
        var managed = graph instanceof ManagedGraph store ? store : null;
        synchronized (managedGate) {
            if (hasPendingWrites() || managed != null && managed.administrativeWriteActive()) {
                throw new IllegalStateException("A write is pending in this namespace. Retry after it finishes.");
            }
            if (managed != null) managed.administrativeWrite(true);
        }
        boolean cachedLocators = publishedLocators != null;
        try {
            // In-flight reads may complete into the retired cache, never its replacement.
            publishedLocators = null;
            if (managed != null) managed.cacheCommittedOwners(false);
            if (reviewFeed != null) reviewFeed.invalidate();
            return work.get();
        } finally {
            try {
                if (reviewFeed != null) reviewFeed.invalidate();
                if (cachedLocators) publishedLocators = new ConcurrentHashMap<>();
                if (managed != null) managed.cacheCommittedOwners(true);
            } finally {
                synchronized (managedGate) {
                    if (managed != null) managed.administrativeWrite(false);
                }
            }
        }
    }

    public boolean hasPendingWrites() {
        return rootBatches.hasActiveWrites() || coordinator != null && coordinator.hasPendingWrites();
    }

    private Map<String, Object> listSourceRoots(Map<String, Object> request, String principal) {
        fields(request, "cursor");
        String after = request.containsKey("cursor")
                ? text(journal.decode(text(request, "cursor"), principal, SourceMetadata.LIST_ROOTS), "key")
                : "";
        int limit = Math.min(work, 64);
        long end = Long.MAX_VALUE;
        if (graph instanceof ManagedGraph managed) {
            var ids = reviewFeed.rootCandidates(after, limit + 1);
            return managed.readLocal(true,
                    reader -> SourceMetadata.listRoots(reader, ids, limit, responseBytes, end, journal, principal));
        }
        return graph.readSourceTopology(reader -> SourceMetadata.listRoots(reader,
                reader.rootIdsAfter(after, limit + 1), limit, responseBytes, end, journal, principal));
    }

    private Map<String, Object> handleScoped(
            String tool, Map<String, Object> request, String principal) {
        if (PhraseParents.WRITE.equals(tool)) {
            if (!journal.viewGeneration().equals(request.get("namespace_view")))
                fail("VIEW_CHANGED", "Phrase parent comparison belongs to a previous namespace view");
            return PhraseParents.write(graph, request, principal);
        }
        if (INGEST.equals(tool)) return ingest(request, principal);
        if (SourceMetadata.READ.equals(tool) || SourceMetadata.BACKFILL.equals(tool)) {
            try {
                if (SourceMetadata.READ.equals(tool) && request.containsKey("content_origin_locators"))
                    return SourceMetadata.matchLocators(graph, request, publishedLocators);
                graph.ready();
                var selection = request;
                return SourceMetadata.READ.equals(tool)
                        ? graph.read(reader -> SourceMetadata.read(reader, selection, responseBytes))
                        : SourceMetadata.backfill(graph, request, principal);
            } catch (Failure e) {
                return m("contract", CONTRACT, "status", "error", "code", e.code, "message", e.getMessage());
            }
        }
        if (WriteProvenance.TOOL.equals(tool)) {
            try {
                graph.ready();
                var selection = request;
                return graph.read(reader -> WriteProvenance.read(reader, selection));
            } catch (Failure e) {
                return m("contract", CONTRACT, "status", "error", "code", e.code, "message", e.getMessage());
            }
        }
        if (ASSERT_SYNONYM.equals(tool)) {
            try {
                graph.ready();
                String operation = text(request, "operation_id");
                String scope = Bindings.operationScope(graph.target(), principal, tool, operation);
                long deadline = Long.MAX_VALUE;
                var selection = request;
                var observed = graph.read(reader -> {
                    var unit = TypedBindingPlan.synonym(reader, selection, scope, deadline,
                            TypedIds.securityPrincipal(ns.primary, principal));
                    return m("revision", reader.revision(), "unit", unit);
                });
                var unit = obj(observed.get("unit"));
                if (graph.read(reader -> reader.node(text(unit, "receipt"))) == null) {
                    graph.validateUnit(unit);
                    graph.commit(unit, text(observed, "revision"));
                } else {
                    graph.read(reader -> { reader.verifyUnit(unit); return null; });
                }
                return m("contract", CONTRACT, "status", "complete", "operation_id", operation,
                        "synonym_id", text(objects(unit.get("edges")).getFirst(), "id"));
            } catch (Failure e) {
                return m("contract", CONTRACT, "status", "error", "code", e.code, "message", e.getMessage());
            }
        }
        if (SemanticMaintenance.isTool(tool)) {
            try {
                graph.ready();
                if (SourceMetadata.LIST_ROOTS.equals(tool)) return listSourceRoots(request, principal);
                if (reviewFeed!=null && SemanticMaintenance.LIST.equals(tool))
                    return reviewFeed.list(request, principal);
                return maintenance().handle(tool,request,principal);
            } catch (Failure e) {
                return m("contract", CONTRACT, "status", "error", "code", e.code,
                        "message", e.getMessage());
            }
        }
        if (tool.equals("insert_source_trees")) {
            if (request.containsKey("trees")) {
                var normalized = new LinkedHashMap<>(request);
                if (!normalized.containsKey("source_contract"))
                    normalized.put("source_contract", SourceIds.SCHEME);
                request = normalized;
            }
            return sourceEngine().handle(request, principal);
        }
        if (tool.equals("bind_source_concepts")
                && !request.containsKey("cursor")
                && !request.containsKey("resume")
                && !request.containsKey("status")) {
            var normalized = new LinkedHashMap<>(request);
            normalized.putIfAbsent("concept_contract", conceptContract);
            return handleOrdinary(tool, normalized, principal);
        }
        return handleOrdinary(tool, request, principal);
    }

    public Map<String, Object> handle(
            String tool, Map<String, Object> request, String principal) {
        return handleData(tool, request, principal);
    }

    private DeterministicSourceService sourceEngine() {
        return new DeterministicSourceService(graph, journal,
                responseBytes, work, fault, clock);
    }

    private Map<String, Object> ingest(Map<String, Object> request, String principal) {
        var managed = (ManagedGraph) graph;
        var tree = obj(request.get("tree"));
        String operation = text(request, "operation_id");
        String root = SourceIdentity.root(tree);
        String owner = Bindings.operationScope(graph.target(), principal, RootBatches.INSERT, operation);
        var bindings = objects(request.get("bindings"));
        var metadata = obj(request.getOrDefault(SourceMetadata.INSERT_FIELD, m()));
        long deadline = Long.MAX_VALUE;

        var write = managed.currentWrite();
        var construction = sourceEngine();
        if (!write.state.containsKey("nested_reused")) {
            var progress = journal.read(managed.engineKey());
            if (progress == null && request.get(SourceVersions.REPLACES) instanceof String predecessor)
                managed.readCommitted(reader -> {
                    SourceVersions.checkPredecessor(reader, predecessor, principal);
                    return null;
                });
            if ((progress == null || !Boolean.FALSE.equals(progress.get("shared_complete")))
                    && managed.awaitingSourceReservation(root))
                fail("GRAPH_CHANGED", "Waiting for a concurrent source reservation");
            if (progress == null) {
                var explicitConcepts = bindings.stream()
                        .flatMap(binding -> java.util.stream.Stream.concat(java.util.stream.Stream.of(binding),
                                objects(binding.getOrDefault("synonyms", List.of())).stream()))
                        .filter(selection -> selection.containsKey("concept_id")).toList();
                if (!explicitConcepts.isEmpty())
                    graph.read(reader -> {
                        explicitConcepts.forEach(selection -> validateIngestConcept(reader, selection, deadline));
                        return null;
                    });
            }
            var structure = construction.handle(
                    DeterministicSourceService.nestedConstructionRequest(operation, tree), principal, false);
            if (!"complete".equals(structure.get("status"))) return structure;
            boolean reused = !construction.constructedHere() && graph.read(r -> {
                var marker = require(r, SourceIds.marker(root), "_n2_source_tree");
                return !owner.equals(marker.get("owner"));
            });
            if (reused && managed.awaitingSourceReservation(root))
                fail("GRAPH_CHANGED", "Waiting for a concurrent source reservation");
            write.state.put("nested_reused", reused);
            managed.persist(write);
            return m("status", "partial");
        }
        boolean reused = Boolean.TRUE.equals(write.state.get("nested_reused"));
        var bind = m("operation_id", operation, "source_root_id", root, "bindings", bindings,
                "language", text(tree, "language"), "concept_contract", conceptContract, "compact", true);
        if (reused) {
            try {
                managed.readCommitted(reader -> {
                    var expanded = CompactBindings.expand(reader, bind, deadline);
                    var plan = TypedBindingPlan.prepare(reader, expanded, operationScope(principal, operation),
                            deadline, TypedIds.securityPrincipal(ns.primary, principal));
                    for (var unit : objects(plan.get("units"))) {
                        if (!objects(unit.get("nodes")).isEmpty()
                                || !objects(unit.get("updates")).isEmpty()
                                || objects(unit.get("edges")).stream().anyMatch(
                                        edge -> !Boolean.TRUE.equals(edge.get("_existing"))))
                            fail("SOURCE_CONFLICT", "The published root is missing a requested binding or synonym");
                    }
                    if (!SourceMetadata.alreadyRecorded(reader, root, metadata))
                        fail("SOURCE_CONFLICT", "The published root does not have the requested source metadata");
                    return null;
                });
            } catch (Failure failure) {
                if ("PRIMARY_BINDING_CONFLICT".equals(failure.code))
                    fail("SOURCE_CONFLICT", "The published root has a different primary binding");
                throw failure;
            }
        } else {
            var outcome = handleOrdinary(RootBatches.BIND, bind, principal, () -> construction.acknowledgedSources(root));
            if (!"complete".equals(outcome.get("status"))) {
                if ("partial".equals(outcome.get("status"))) fault.accept("nested_binding_progress");
                return outcome;
            }
            if (!(outcome.get("completed_assignments") instanceof Number count)
                    || count.intValue() != bindings.size())
                fail("INTEGRITY", "Completed binding count does not cover the nested tree");
            SourceMetadata.stageInsert(managed, write, root, text(tree, "tree_ref"), metadata);
        }
        var result = m("status", "complete", "effects", "complete", "source_id", root,
                "source_nodes", bindings.size(), "completed_assignments", bindings.size(),
                "ingestion_complete", true, "results_complete", true, "reused", reused);
        if (request.containsKey(SourceVersions.REPLACES))
            result.put(SourceVersions.REPLACES, request.get(SourceVersions.REPLACES));
        return result;
    }

    private static void validateIngestConcept(BulkGraph.Reader reader, Map<String, Object> selection, long end) {
        deadline(end);
        if (selection.containsKey("concept_id")) {
            var concept = require(reader, sourceId(selection, "concept_id"), "concept_leaf", "concept_branch");
            TypedConcepts.validateMetadata(concept);
        }
    }

    private Map<String, Object> handleOrdinary(
            String tool, Map<String, Object> request, String principal) {
        return handleOrdinary(tool, request, principal, null);
    }

    private Map<String, Object> handleOrdinary(
            String tool, Map<String, Object> request, String principal,
            Supplier<List<Map<String, Object>>> acknowledgedSources) {
        return handleOrdinary(tool, request, principal, acknowledgedSources, true);
    }

    private Map<String, Object> handleOrdinary(
            String tool, Map<String, Object> request, String principal,
            Supplier<List<Map<String, Object>>> acknowledgedSources, boolean mayWrite) {
        boolean nested = acknowledgedSources != null;
        Map<String, Object> activeState = null;
        try {
            if (!tool.equals("bind_source_concepts") && !isRead(tool))
                fail("INVALID_REQUEST", "Unknown bulk tool");
            graph.ready();
            if (request.containsKey("cursor")) {
                fields(request, "cursor");
                return continuePage(tool, text(request, "cursor"), principal, mayWrite);
            }
            long deadline = Long.MAX_VALUE;
            if (isRead(tool)) {
                var state = graph.read(reader -> {
                    var prepared = prepareRead(tool, request, reader, mayWrite);
                    prepared.put("read_version", reader.readVersion());
                    return prepared;
                });
                String key = "read:" + uuid();
                if (SearchReads.rootRecall(state)) {
                    RootRecall.options(state, request, scoring);
                }
                if (SearchReads.streamedResults(state))
                    state.put("source_result_version", streamedResultVersion(tool));
                state.putAll(
                        m(
                                "key",
                                key,
                                "tool",
                                tool,
                                "principal",
                                principal,
                                "selection",
                                hash(request),
                                "generation",
                                0,
                                "expires",
                                System.currentTimeMillis() + 3600000L,
                                "responses",
                                m()));
                advanceRead(state, deadline);
                completePhraseComparison(state, principal, mayWrite);
                state.put("api_revision", API_REVISION);
                persist(state);
                return page(state, 0);
            }
            String operation = text(request, "operation_id");
            String key = graph instanceof ManagedGraph managed ? managed.engineKey() : "write:" + operation;
            if (nested) key += ":nested-bind";
            var state = journal.read(key);
            hydrate(state);
            boolean control = request.containsKey("resume") || request.containsKey("status");
            if (control) {
                fields(request, "operation_id", "resume", "status");
                if (state == null) fail("NOT_FOUND", "No operation at this target");
            }
            if (state != null) {
                if (!principal.equals(state.get("principal")) || !tool.equals(state.get("tool")))
                    fail("OPERATION_CONFLICT", "Operation belongs to another caller or tool");
                if (!API_REVISION.equals(state.get("api_revision")))
                    fail(
                            "UNSUPPORTED_OPERATION_STATE",
                            "Only the current namespace operation format is accepted");
                if (!principal.equals(state.get("principal"))
                        || !tool.equals(state.get("tool"))
                        || (!control && !hash(request).equals(state.get("selection"))))
                    fail("OPERATION_CONFLICT", "Operation ID is bound to another intent or caller");
                if (Boolean.TRUE.equals(request.get("status"))) return summary(state);
                if (!journal.viewGeneration().equals(state.get("namespace_view"))) {
                    journal.bindView(state);
                    state.put("result_revision", graph.read(BulkGraph.Reader::revision));
                    state.put("responses", m());
                    state.put("generation", ((Number) state.get("generation")).intValue() + 1);
                }
            } else {
                if (coordinator == null && !conceptContract.equals(request.get("concept_contract")))
                    fail("UNSUPPORTED_CONTRACT", "New bindings require language-qualified concepts");
                if (coordinator == null && !operation.startsWith(RootBatches.CHILD))
                    LexicalLanguage.validateWrite(tool, request);
                boolean compact = CompactBindings.requested(request);
                String writerPrincipal = TypedIds.securityPrincipal(ns.primary, principal);
                var sourceOrder = nested ? acknowledgedSources.get() : List.<Map<String, Object>>of();
                var sourceIds = sourceOrder.stream().map(Bulk::nodeId).collect(java.util.stream.Collectors.toSet());
                var prepared = graph.read(r -> {
                    var expanded = nested ? CompactBindings.expandAcknowledged(request, sourceOrder)
                            : CompactBindings.expand(r, request, deadline);
                    return m("request", expanded, "plan", TypedBindingPlan.prepare(r, expanded,
                            operationScope(principal, operation), deadline, writerPrincipal, sourceIds, nested));
                });
                var plan = obj(prepared.get("plan"));
                validateBindingUnits(plan);
                state =
                        m(
                                "key",
                                key,
                                "operation_id",
                                operation,
                                "tool",
                                tool,
                                "principal",
                                principal,
                                "writer_principal",
                                writerPrincipal,
                                "selection",
                                hash(request),
                                "plan",
                                plan,
                                "completed",
                                0,
                                "stage",
                                "writing",
                                "records",
                                new ArrayList<>(),
                                "generation",
                                0,
                                "expires",
                                System.currentTimeMillis() + 3600000L,
                                "responses",
                                m());
                if (graph instanceof ManagedGraph managed)
                    state.put("managed_operation", managed.operationId());
                if (compact) state.put("compact", true);
                if (TypedIds.supportsConceptContract(plan.get("concept_contract"))) {
                    state.put("binding_request", prepared.get("request"));
                    var assertions = new LinkedHashMap<String, Object>();
                    for (var u : objects(plan.get("units")))
                        for (var c : objects(u.get("checks")))
                            assertions.put(text(c, "id"), c.get("hash"));
                    state.put("binding_assertions", assertions);
                    var edgeAssertions = new LinkedHashMap<String, Object>();
                    for (var u : objects(plan.get("units")))
                        for (var edge : objects(u.get("edges")))
                            if (Boolean.TRUE.equals(edge.get("_existing")))
                                edgeAssertions.put(text(edge, "id"), edgeImage(edge));
                    state.put("binding_edge_assertions", edgeAssertions);
                }
                state.put("api_revision", API_REVISION);
                persist(state);
                fault.accept("plan_persisted");
            }
            activeState = state;
            if (Boolean.TRUE.equals(state.get("replan"))) {
                try {
                    var sourceIds = nested ? acknowledgedSources.get().stream().map(Bulk::nodeId)
                            .collect(java.util.stream.Collectors.toSet()) : Set.<String>of();
                    replanBindings(state, deadline, sourceIds);
                } catch (Failure failure) {
                    if (Set.of(
                                    "CONFLICT",
                                    "CONCEPT_CONFLICT",
                                    "PRIMARY_BINDING_CONFLICT",
                                    "WRONG_TYPE",
                                    "INCOMPLETE_TREE")
                            .contains(failure.code)) {
                        state.put("stage", "conflict");
                        state.put(
                                "error", m("code", failure.code, "message", failure.getMessage()));
                        persist(state);
                    }
                    throw failure;
                }
            }
            execute(state, nested ? Long.MAX_VALUE : deadline);
            return page(state, 0);
        } catch (Failure e) {
            var result =
                    activeState == null
                            ? m("contract", CONTRACT, "effects", "none")
                            : summary(activeState);
            result.put("status", "error");
            result.putAll(e.problem());
            return result;
        } catch (IllegalArgumentException e) {
            return m(
                    "contract",
                    CONTRACT,
                    "status",
                    "error",
                    "code",
                    "INVALID_REQUEST",
                    "message",
                    e.getMessage(),
                    "effects",
                    "none");
        }
    }

    private static boolean visibleUnit(Map<String, Object> unit) {
        return objects(unit.get("edges")).stream().allMatch(
                e -> Namespaces.current().readable(text(e, "out")) && Namespaces.current().readable(text(e, "in")));
    }

    static String bindingReceipt(BulkGraph.Reader reader, Map<String, Object> unit) {
        var v = reader.node(text(unit, "receipt"));
        if (v == null) return reader.revision();
        if (!text(unit, "hash").equals(v.get("unit_hash")))
            fail("CONFLICT", "Native receipt binds another unit");
        if (visibleUnit(unit)) verify(reader, unit);
        return null;
    }

    private void execute(Map<String, Object> state, long deadline) {
        var plan = obj(state.get("plan"));
        var units = objects(plan.get("units"));
        if (state.get("stage").equals("complete")) {
            graph.read(r -> {
                for (var unit : units)
                    if (visibleUnit(unit)) verify(r, unit);
                return null;
            });
            return;
        }
        int done = ((Number) state.get("completed")).intValue();
        int stop = graph instanceof ManagedGraph ? Math.min(done + 1, units.size()) : units.size();
        try {
            while (done < stop && System.nanoTime() < deadline) {
                var unit = units.get(done);
                String revision = graph instanceof ManagedGraph managed ? managed.observeBindingReceipt(unit)
                        : graph.read(r -> bindingReceipt(r, unit));
                if (revision != null) {
                    if (Boolean.TRUE.equals(state.get("submitting"))
                            && !graph.absentReceiptProvesAbort()) {
                        state.put("stage", "outcome_unknown");
                        persist(state);
                        return;
                    }
                    fault.accept("before_submission");
                    state.put("submitting", true);
                    persist(state);
                    try {
                        graph.commit(unit, revision);
                    } catch (KnownAbort e) {
                        state.put("submitting", false);
                        persist(state);
                        throw e;
                    }
                    fault.accept("after_native_commit");
                }
                state.put("submitting", false);
                done++;
                state.put("completed", done);
                ((List<Object>) state.get("records"))
                        .addAll(list(unit.getOrDefault("result_records", List.of())));
                state.put("stage", "writing");
                state.remove("error");
                persist(state);
                fault.accept("after_unit_recorded");
            }
            if (done < units.size()) return;
            state.put("stage", "complete");
            state.put("result_revision", graph.read(BulkGraph.Reader::revision));
            state.remove("error");
            persist(state);
            fault.accept("before_reply");
        } catch (KnownAbort e) {
            if (TypedIds.supportsConceptContract(plan.get("concept_contract"))
                    && Set.of("CONFLICT", "NATIVE_ABORT", "GRAPH_CHANGED").contains(e.code)) {
                state.put("replan", true);
                state.put("stage", "writing");
            } else if (Set.of("CONFLICT", "PRIMARY_BINDING_CONFLICT").contains(e.code))
                state.put("stage", "conflict");
            state.put("error", e.problem());
            persist(state);
        } catch (Failure e) {
            if (e.code.equals("GRAPH_CHANGED") && state.get("stage").equals("discovering")) {
                ((List<Map<String, Object>>) state.get("records"))
                        .removeIf(x -> "candidate_group".equals(x.get("record_type")));
                state.remove("discovery_revision");
                state.put("discovered", 0);
                state.put("generation", ((Number) state.get("generation")).intValue() + 1);
                state.put("responses", m());
            }
            state.put("error", e.problem());
            persist(state);
        } catch (RuntimeException e) {
            if (state.get("stage").equals("complete")) throw e;
            state.put(
                    "stage",
                    Boolean.TRUE.equals(state.get("submitting")) ? "outcome_unknown" : "writing");
            state.put(
                    "error",
                    m(
                            "code",
                            "EXECUTION_INTERRUPTED",
                            "message",
                            "Inspect or resume the same operation ID; no blind retries"));
            persist(state);
            throw e;
        }
    }

    private String operationScope(String principal, String operation) {
        return Bindings.operationScope(graph.target(), principal, "bind_source_concepts", operation);
    }

    private void replanBindings(Map<String, Object> state, long deadline, Set<String> acknowledgedSources) {
        var request = new LinkedHashMap<>(obj(state.get("binding_request")));
        var doneRefs = new HashSet<String>();
        for (var record : objects(state.get("records")))
            if ("binding".equals(record.get("record_type")))
                doneRefs.add(text(record, "assignment_ref"));
        var remaining =
                objects(request.get("assignments")).stream()
                        .filter(a -> !doneRefs.contains(a.get("ref")))
                        .toList();
        request.put("assignments", remaining);
        var used = new HashSet<String>();
        for (var a : remaining) {
            var picks = new ArrayList<>(objects(a.get("selections")));
            picks.addAll(objects(a.getOrDefault("synonyms", List.of())));
            for (var pick : picks) if (pick.containsKey("new_ref")) used.add(text(pick, "new_ref"));
        }
        // Keep all equivalent aliases of a remaining selected content identity.
        var bodies = new HashSet<String>();
        for (var d : objects(request.getOrDefault("new_concepts", List.of())))
            if (used.contains(d.get("ref")))
                bodies.add(definitionId(request, d));
        request.put(
                "new_concepts",
                objects(request.getOrDefault("new_concepts", List.of())).stream()
                        .filter(
                                d ->
                                        bodies.contains(definitionId(request, d)))
                        .toList());
        var committedEdges = new HashSet<String>();
        for (var record : objects(state.get("records")))
            if ("binding".equals(record.get("record_type")))
                committedEdges.add(text(record, "edge_id"));
        graph.read(
                r -> {
                    for (var entry :
                            obj(state.getOrDefault("binding_edge_assertions", m())).entrySet())
                        if (!committedEdges.contains(entry.getKey())
                                && !(graph instanceof ManagedGraph && ManagedGraph.synonymEdge(obj(entry.getValue())))) {
                            var actual = r.edge(entry.getKey());
                            try {
                                Bindings.verifyAfter(actual, obj(entry.getValue()));
                            } catch (Failure conflict) {
                                fail(
                                        "CONFLICT",
                                        "An observed binding changed; additive replan cannot"
                                                + " recreate or replace it");
                            }
                        }
                    return null;
                });
        var plan = graph.read(r -> TypedBindingPlan.prepare(r, request,
                operationScope(text(state, "principal"), text(state, "operation_id")), deadline,
                (String) state.get("writer_principal"), acknowledgedSources));
        validateBindingUnits(plan);
        var frozen = obj(state.get("binding_assertions"));
        for (var u : objects(plan.get("units")))
            for (var c : objects(u.get("checks")))
                if (frozen.containsKey(text(c, "id"))
                        && !frozen.get(text(c, "id")).equals(c.get("hash")))
                    fail(
                            "CONFLICT",
                            "A frozen source/explicit target changed; additive replan cannot weaken"
                                    + " its observation");
        state.put("plan", plan);
        state.put("completed", 0);
        state.remove("replan");
        state.put("submitting", false);
        state.put("stage", "writing");
        replaceBindingPlan(state);
    }

    private void validateBindingUnits(Map<String, Object> plan) {
        for (var unit : objects(plan.get("units"))) graph.validateUnit(unit);
    }

    private static String definitionId(Map<String, Object> request, Map<String, Object> definition) {
        String type = (String) definition.getOrDefault("node_type", "concept_leaf");
        String body = TypedIds.storedConceptBody(text(definition, "content"));
        if (!TypedIds.CONCEPT.equals(request.get("concept_contract")))
            return TypedIds.concept(type, body);
        return TypedIds.concept(type, LexicalLanguage.choose(definition,
                LexicalLanguage.choose(request, null)), body);
    }

    /** Definite native rollback/CAS rejection, never a transport timeout. */
    public static class KnownAbort extends Failure {
        public KnownAbort(String code, String message) {
            super(code, message);
        }

        public KnownAbort(String code, String message, Map<String, Object> details) {
            super(code, message, details);
        }
    }

    public static void verify(BulkGraph.Reader r, Map<String, Object> unit) {
        var receipt = r.node(text(unit, "receipt"));
        if (receipt == null || !text(unit, "hash").equals(receipt.get("unit_hash")))
            fail("RECOVERY_NEEDED", "Missing native completion receipt");
        r.verifyUnit(unit);
    }

    static void prefetchBindingUnit(BulkGraph.Reader reader, Map<String, Object> unit) {
        var nodes = new LinkedHashSet<String>();
        var edges = new LinkedHashSet<String>();
        nodes.add(text(unit, "receipt"));
        for (String field : List.of("checks", "concept_checks", "updates"))
            for (var row : objects(unit.getOrDefault(field, List.of()))) nodes.add(text(row, "id"));
        for (var row : objects(unit.getOrDefault("nodes", List.of()))) nodes.add(nodeId(row));
        for (var row : objects(unit.getOrDefault("primary_checks", List.of()))) {
            String source = text(row, "source_id");
            nodes.add(source);
            nodes.add(Bindings.primaryMarker(source));
        }
        for (String field : List.of("edges", "edge_updates"))
            for (var row : objects(unit.getOrDefault(field, List.of()))) {
                edges.add(text(row, "id"));
                if (row.get("out") instanceof String out) nodes.add(out);
                if (row.get("in") instanceof String in) nodes.add(in);
            }
        reader.prefetch(List.copyOf(nodes), List.copyOf(edges), List.of());
    }

    private boolean visibleRecord(Map<String, Object> record) {
        for (String k : List.of("concept_id", "source_id", "synonym_id", "edge_id"))
            if (record.get(k) instanceof String id && !Namespaces.current().readable(id)) return false;
        return true;
    }

    private static boolean isRead(String tool) {
        return isRecall(tool) || LOOKUP_TERMS.equals(tool);
    }

    private static int streamedResultVersion(String tool) {
        return SOURCE_RESULTS.equals(tool) ? SOURCE_RESULT_VERSION : PATH_EXPLANATION_RESULT_VERSION;
    }

    private Map<String, Object> prepareRead(
            String tool, Map<String, Object> request, BulkGraph.Reader reader, boolean mayWrite) {
        if (LOOKUP_TERMS.equals(tool)) return SearchReads.prepareTerms(reader, request);
        if (request.containsKey("expression"))
            fail("INVALID_REQUEST", "Postfix expression has been retired. Use search_tree.");
        if (SOURCE_RESULTS.equals(tool) && request.containsKey("search_tree"))
            return TreeSearch.prepare(reader, request, roles, thesaurus, mayWrite);
        if (request.containsKey(PhraseParents.OPTION))
            fail("INVALID_REQUEST", "compare_result_parents requires a search_tree");
        if (!SOURCE_RESULTS.equals(tool) && !request.containsKey("explain_root"))
            return PathTraversal.prepare(reader, request, roles);
        if (request.containsKey("explain_root")) {
            if (SOURCE_RESULTS.equals(tool))
                fail("INVALID_REQUEST", "Use get_source_concept_paths for explanations");
            var root = require(reader, sourceId(request, "explain_root"), "source_root");
            SourceLifecycle.published(reader, root);
        }
        return RootRecall.seeds(reader, request, roles);
    }

    private static boolean hasReadWork(Map<String, Object> state) {
        return state.containsKey("search_mode") ? SearchReads.hasWork(state) : PathTraversal.hasWork(state);
    }

    private void advanceRead(Map<String, Object> state, long deadline) {
        if (state.containsKey("search_mode"))
            SearchReads.advance(graph,
                    recallCatalog,
                    scoring,
                    state, work, responseBytes - 2048, deadline, treeSearchParallelism);
        else graph.read(r -> {
            long pathDeadline = graph.sourceWindow() > 1
                    ? Math.min(deadline, System.nanoTime() + 4_000_000_000L) : deadline;
            PathTraversal.advance(r, state, work, pathDeadline);
            return null;
        });
    }

    private void completePhraseComparison(Map<String, Object> state, String principal, boolean mayWrite) {
        if (!state.containsKey("phrase_matches") || !Boolean.TRUE.equals(state.get("search_complete"))) return;
        var groups = mayWrite ? PhraseParents.deliveredGroups(state) : List.of();
        state.remove("phrase_matches");
        state.remove("phrase_normal_roots");
        if (groups.isEmpty()) return;

        String operation = "phrase-parents:" + hash(state.get("key"));
        var request = m("operation_id", operation, "groups", groups, "namespace_view", journal.viewGeneration());
        var report = m("operation_id", operation);
        try {
            var outcome = coordinator == null ? PhraseParents.write(graph, request, principal)
                    : coordinator.enqueue(PhraseParents.WRITE, request, principal);
            switch (text(outcome, "status")) {
                case "in_progress" -> report.put("status", "accepted");
                case "complete" -> {
                    report.put("status", "complete");
                    if (outcome.containsKey("candidate_edges"))
                        report.put("candidate_edges", outcome.get("candidate_edges"));
                }
                default -> {
                    report.put("status", "error");
                    report.put("code", outcome.getOrDefault("code", "PHRASE_PARENT_WRITE_FAILED"));
                }
            }
        } catch (Failure failure) {
            report.put("status", "error");
            report.put("code", failure.code);
            report.put("message", failure.getMessage());
        }
        state.put("parent_comparison", report);
    }

    private Map<String, Object> summary(Map<String, Object> state) {
        boolean read = isRecall(text(state, "tool"));
        if (state.containsKey("search_mode")) {
            boolean done = !SearchReads.hasWork(state);
            var summary =
                    m("contract", CONTRACT, "api_revision", API_REVISION,
                    "status", done ? "complete" : "partial",
                    LOOKUP_TERMS.equals(state.get("tool")) ? "lookup_complete" : "traversal_complete",
                    TreeSearch.readyResults(state) ? Boolean.TRUE.equals(state.get("traversal_complete"))
                            : SearchReads.streamedResults(state)
                                ? state.containsKey("result_ids") && !state.containsKey("depth_frontier") : done);
            if (TreeSearch.active(state)) {
                if (state.containsKey("parent_comparison")) summary.put("parent_comparison", state.get("parent_comparison"));
                if (state.containsKey("thesaurus_resource"))
                    summary.put("thesaurus_resource", state.get("thesaurus_resource"));
                summary.put("stop_reason", state.getOrDefault("stop_reason", "none"));
                summary.put("more_available", state.get("more_available"));
            }
            if (SearchReads.rootRecall(state)) {
                summary.put("scoring", state.get("scoring"));
                if (state.containsKey("recall_progress"))
                    summary.put("recall_progress", state.get("recall_progress"));
                summary.put("threshold", state.get("threshold"));
                summary.put("stop_reason", state.getOrDefault("stop_reason", "none"));
                summary.put("more_available", state.get("more_available"));
            }
            return summary;
        }
        boolean complete =
                read ? !PathTraversal.hasWork(state) : state.get("stage").equals("complete");
        boolean unknown =
                "outcome_unknown".equals(state.get("stage"))
                        || Boolean.TRUE.equals(state.get("submitting"));
        boolean conflict = "conflict".equals(state.get("stage"));
        var out =
                m(
                        "contract",
                        CONTRACT,
                        "operation_id",
                        state.get("operation_id"),
                        "status",
                        unknown
                                ? "outcome_unknown"
                                : conflict ? "conflict" : complete ? "complete" : "partial",
                        "stage",
                        read ? "traversing" : state.get("stage"),
                        "effects",
                        read
                                ? "none"
                                : complete
                                        ? "complete"
                                        : unknown
                                                ? "unknown"
                                                : (((Number) state.get("completed")).intValue() > 0
                                                                || !list(state.get("records"))
                                                                        .isEmpty())
                                                        ? "partial"
                                                        : "none",
                        "completed_units",
                        state.getOrDefault("completed", 0),
                        "pending_units",
                        read
                                ? PathTraversal.pending(state)
                                : objects(obj(state.get("plan")).get("units")).size()
                                        - ((Number) state.get("completed")).intValue(),
                        "safe_continuation",
                        !unknown && !conflict && !complete,
                        "error",
                        state.get("error"));
        if (state.get("plan") instanceof Map<?, ?> p && p.containsKey("concept_contract"))
            out.put("concept_contract", p.get("concept_contract"));
        out.put("api_revision", API_REVISION);
        if (!read) {
            out.put("completion_scope", "submitted_assignments");
            out.put("ingestion_complete", null);
        }
        if (read) {
            out.put("phase", state.get("phase"));
            out.put("expanded_nodes", obj(state.getOrDefault("expanded", m())).size());
            out.put("adjacency_edges_examined", state.getOrDefault("adjacency_edges_examined", 0));
            out.put("skipped_revisits", state.getOrDefault("skipped_revisits", 0));
            out.put("observation", state.get("revision"));
            out.put(
                    "traversal_complete",
                    complete && ((Number) state.get("frontiers")).intValue() == 0);
            out.put("frontier_count", state.get("frontiers"));
        } else out.put("observation", state.get("discovery_revision"));
        return out;
    }

    private Map<String, Object> page(Map<String, Object> state, int offset) {
        if (SearchReads.streamedResults(state) || graph instanceof ManagedGraph managed && managed.composesEndpoint()) {
            return graph.read(reader -> {
                if (isRead(text(state, "tool"))) SearchReads.verifyVersion(reader, state);
                return pageScoped(state, offset);
            });
        }
        return pageScoped(state, offset);
    }

    private Map<String, Object> pageScoped(Map<String, Object> state, int offset) {
        journal.verifyView(state);
        boolean compact = Boolean.TRUE.equals(state.get("compact"));
        var records =
                (compact ? List.of() : list(state.get("records"))).stream()
                        .filter(x -> !(x instanceof Map<?, ?>) || visibleRecord(obj(x)))
                        .toList();
        var items = new ArrayList<Object>();
        var updates = list(state.getOrDefault("page_provenance_updates", List.of()));
        int bytes = 2 + (updates.isEmpty() ? 0 : Json.bytes(updates));
        int base = SearchReads.streamedResults(state)
                ? ((Number) state.get("position")).intValue() - records.size() : 0;
        int next = offset - base;
        if (next < 0 || next > records.size()) fail("INVALID_CURSOR", "Invalid result offset");
        while (next < records.size()) {
            Object item = records.get(next);
            int size = Json.bytes(item);
            if (size > responseBytes - 2050)
                fail(
                        "RESULT_TOO_LARGE",
                        "An indivisible path or result exceeds the MCP response budget");
            int extra = size + (items.isEmpty() ? 0 : 1);
            if (bytes + extra > responseBytes - 2048) break;
            items.add(item);
            bytes += extra;
            next++;
        }
        var out = summary(state);
        if (compact) {
            out.put("compact", true);
            out.put("completed_assignments", list(state.get("records")).stream()
                    .map(Bulk::obj).filter(x -> "binding".equals(x.get("record_type"))).count());
        }
        out.put("records", items.stream().filter(Objects::nonNull).toList());
        if (!updates.isEmpty()) out.put("provenance_updates", updates);
        if (Boolean.TRUE.equals(state.get("incomplete_observation"))) out.put("coverage", "partial");
        out.put("offset", offset);
        boolean more =
                next < records.size()
                        || isRead(text(state, "tool")) && hasReadWork(state);
        out.put("results_complete", !more && out.get("status").equals("complete"));
        out.put("safe_continuation", more || Boolean.TRUE.equals(out.get("safe_continuation")));
        out.put(
                "next_cursor",
                more
                        ? journal.cursor(
                                text(state, "key"),
                                next + base,
                                ((Number) state.get("generation")).intValue(),
                                text(state, "principal"),
                                text(state, "tool"),
                                text(state, "selection"),
                                ((Number) state.get("expires")).longValue())
                        : null);
        return out;
    }

    private Map<String, Object> continuePage(String tool, String cursor, String principal, boolean mayWrite) {
        var c = journal.decode(cursor, principal, tool);
        String key = text(c, "key");
        if (!activeJournalRecords.add(key))
            fail("GRAPH_BUSY", "This result is already advancing. Retry the same cursor.");
        try {
            return advancePage(tool, cursor, c, key, principal, mayWrite);
        } finally {
            activeJournalRecords.remove(key);
        }
    }

    private Map<String, Object> advancePage(String tool, String cursor, Map<String, Object> c, String key,
                                            String principal, boolean mayWrite) {
        var state = journal.read(key);
        hydrate(state);
        if (state == null
                || !API_REVISION.equals(state.get("api_revision"))
                || !c.get("selection").equals(state.get("selection")))
            fail("INVALID_CURSOR", "Result observation no longer available");
        if ((SOURCE_RESULTS.equals(tool) || SearchReads.streamedResults(state))
                && !Integer.valueOf(streamedResultVersion(tool)).equals(state.get("source_result_version")))
            fail("INVALID_CURSOR", "Source result schema changed. Start a new search.");
        if (TreeSearch.staleCursor(state))
            fail("INVALID_CURSOR", "Search tree matching rules changed. Start a new search.");
        boolean streamed = SearchReads.streamedResults(state);
        journal.verifyView(state);
        if (state.containsKey("result_revision") && graph instanceof ManagedGraph managed
                && !isRead(tool))
            managed.verifyReleasedPage(state);
        if (isRead(tool))
            graph.read(
                    r -> {
                        SearchReads.verifyVersion(r, state);
                        return null;
                    });
        var responses = obj(state.get("responses"));
        String cache = hash(cursor);
        if (responses.containsKey(cache)) {
            var previous = obj(responses.get(cache));
            if (!streamed) return previous;
            var replay = new LinkedHashMap<>(previous);
            int count = ((Number) replay.remove("row_count")).intValue();
            int offset = ((Number) replay.get("offset")).intValue();
            var records = TreeSearch.active(state)
                    ? TreeSearch.replay(graph, state, offset, count)
                    : SearchReads.replayPage(graph, recallCatalog, state, offset, count, Long.MAX_VALUE);
            replay.put("records", records);
            if (records.size() != count || Boolean.TRUE.equals(state.get("incomplete_observation")))
                replay.put("coverage", "partial");
            return replay;
        }
        if (((Number) c.get("generation")).intValue()
                != ((Number) state.get("generation")).intValue())
            fail("INVALID_CURSOR", "Result observation no longer available");
        int offset = ((Number) c.get("offset")).intValue();
        if (offset < 0 || (streamed ? offset != ((Number) state.get("position")).intValue()
                : offset > list(state.get("records")).size()))
            fail("INVALID_CURSOR", "Invalid result offset");
        if (isRead(tool) && hasReadWork(state)) {
            long deadline = Long.MAX_VALUE;
            if (streamed) state.put("records", new ArrayList<>());
            advanceRead(state, deadline);
            completePhraseComparison(state, principal, mayWrite);
            state.put("generation", ((Number) state.get("generation")).intValue() + 1);
        }
        var result = page(state, offset);
        if (streamed) {
            var descriptor = new LinkedHashMap<>(result);
            descriptor.remove("records");
            descriptor.put("row_count", ((Number) state.get("position")).intValue() - offset);
            responses.put(cache, descriptor);
        } else responses.put(cache, result);
        persist(state);
        return result;
    }

    public String viewGeneration() {
        return journal.viewGeneration();
    }

    void compactJournalForTest() {
        if (coordinator != null) coordinator.compactReleasedNow();
    }

    public void close() {
        rootBatches.close();
        if (coordinator != null) coordinator.close();
        if (graph instanceof ManagedGraph store) store.closeSiblingWrites();
        recallCatalog.close();
        if (graph instanceof ManagedGraph store) ns.run(() -> store.saveRecallHistory(true));
        if (reviewFeed != null) reviewFeed.close();
        journal.close();
    }
}
