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

package us.solkirkman.jezero.api;

import org.apache.tinkerpop.gremlin.language.grammar.GremlinAntlrToJava;
import org.apache.tinkerpop.gremlin.process.traversal.*;
import org.apache.tinkerpop.gremlin.process.traversal.step.sideEffect.LambdaSideEffectStep;
import org.apache.tinkerpop.gremlin.process.traversal.strategy.AbstractTraversalStrategy;
import org.apache.tinkerpop.gremlin.structure.io.graphson.*;
import org.janusgraph.graphdb.tinkerpop.JanusGraphIoRegistry;

import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.config.NamespaceProfiles;
import us.solkirkman.jezero.bulk.BulkService;
import us.solkirkman.jezero.bulk.TypedIds;
import us.solkirkman.jezero.jg.api.JanusGraphBackendLoader;
import us.solkirkman.jezero.jg.api.NamespaceTraversal;
import us.solkirkman.jezero.jg.bulk.JanusBulkGraph;
import us.solkirkman.jezero.jg.management.JanusManagement;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.query.SafeGremlin;

import java.util.*;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

public class JanusGraphBackend implements Backend {
    private us.solkirkman.jezero.jg.api.JanusGraphBackend storage;
    private org.apache.tinkerpop.shaded.jackson.databind.ObjectMapper graphson;
    private JanusManagement management;
    private volatile java.util.concurrent.ExecutorService queries;
    private final org.janusgraph.core.JanusGraph sharedGraph;

    public JanusGraphBackend() {
        sharedGraph = null;
    }

    /** Embedded multi-instance hosting shares one open native graph, never two BDB opens. */
    public JanusGraphBackend(org.janusgraph.core.JanusGraph sharedGraph) {
        this.sharedGraph = Objects.requireNonNull(sharedGraph);
    }

    private Namespaces namespaces;
    private BulkService bulk;
    private us.solkirkman.jezero.bulk.EndpointGraph endpointGraph;
    private NamespaceProfiles policy;
    private record Profile(JanusManagement management, BulkService bulk, JanusBulkGraph store) {}
    private final Map<String, Profile> profiles = new LinkedHashMap<>();

    @Override
    public synchronized boolean configure(Properties config) {
        close();
        try {
            policy = NamespaceProfiles.from(config);
            namespaces = policy.root();
            boolean bulkEnabled = Configuration.flag(config, "bulk.enabled", false);
            storage =
                    sharedGraph == null
                            ? JanusGraphBackendLoader.load()
                            : new us.solkirkman.jezero.jg.api.JanusGraphBackend() {
                                public boolean configure(Properties c) {
                                    return true;
                                }

                                public org.janusgraph.core.JanusGraph graph() {
                                    return sharedGraph;
                                }

                                public void close() {}
                            };
            if (!storage.configure(config)) {
                close();
                return false;
            }
            String storageTarget = storage.storageTarget(config);
            graphson =
                    GraphSONMapper.build()
                            .version(GraphSONVersion.V3_0)
                            .addRegistry(JanusGraphIoRegistry.instance())
                            .create()
                            .createMapper();
            Path bulkBase = config.containsKey("bulk.state-directory")
                    ? Configuration.path(config, "bulk.state-directory")
                    : config.containsKey("janusgraph.storage.directory")
                            ? Path.of(Configuration.path(config, "janusgraph.storage.directory") + ".bulk")
                            : null;
            Path managementBase = config.containsKey("management.state-directory")
                    ? Configuration.path(config, "management.state-directory")
                    : config.containsKey("janusgraph.storage.directory")
                            ? Path.of(Configuration.path(config, "janusgraph.storage.directory") + ".management")
                            : null;
            Path policyDirectory = bulkBase == null ? managementBase : bulkBase;
            if (policy.scoped() && policyDirectory == null)
                throw new IllegalArgumentException("Scoped operation policy requires a local state directory");
            String generation = policy.generation(policyDirectory);
            for (String prefix : policy.keys()) {
                var scoped = policy.config(config, prefix, generation);
                if (policy.scoped() && managementBase != null)
                    scoped.setProperty("management.state-directory", managementBase.resolve(prefix).toString());
                var manager = new JanusManagement(storage.graph(), scoped, storageTarget);
                try {
                    BulkService service = null;
                    JanusBulkGraph store = null;
                    if (bulkEnabled) {
                        if (bulkBase == null) throw new IllegalArgumentException("Bulk state directory is required");
                        store = new JanusBulkGraph(
                                storage.graph(), manager, scoped, storageTarget,
                                storage.supportsAtomicWrites());
                        service = BulkService.managed(store, scoped,
                                policy.scoped() ? bulkBase.resolve(prefix) : bulkBase,
                                prefix.equals(namespaces.primary) ? endpointGraph : null);
                    }
                    profiles.put(prefix, new Profile(manager, service, store));
                } catch (RuntimeException e) {
                    manager.close();
                    throw e;
                }
            }
            var root = profiles.get(namespaces.primary);
            management = root.management();
            bulk = root.bulk();
            queries = java.util.concurrent.Executors.newThreadPerTaskExecutor(
                    Thread.ofVirtual().name("janusgraph-query-", 0).factory());
            return true;
        } catch (RuntimeException | ServiceConfigurationError e) {
            System.err.println("JanusGraph configuration failed: " + e.getMessage());
            close();
            return false;
        }
    }

    @Override
    public Map<String, Object> verifyEmptyPrototype() {
        record Control(String key, String id) {}
        var controls = new HashMap<String, Control>();
        for (var profile : profiles.entrySet()) {
            if (profile.getValue().store() == null)
                throw new IllegalStateException("Prototype bulk indexes are unavailable");
            profile.getValue().store().ready();
            var prefix = profile.getKey();
            var key = Namespaces.name(prefix, "node_id");
            controls.put(Namespaces.name(prefix, "_n2_control"), new Control(key, Namespaces.control(prefix)));
            controls.put(Namespaces.name(prefix, "_n2_write_operation"), new Control(key, TypedIds.writeAdmission(prefix)));
        }
        // The installation-wide scan deliberately has no namespace traversal filter.
        var seen = new HashSet<String>();
        var tx = storage.graph().newTransaction();
        try (var traversal = tx.traversal()) {
            if (traversal.E().limit(1).hasNext())
                throw new IllegalStateException("Fresh prototype database contains an edge");
            var vertices = traversal.V();
            while (vertices.hasNext()) {
                var vertex = vertices.next();
                var control = controls.get(vertex.label());
                if (control == null || !vertex.property(control.key()).isPresent()
                        || !control.id().equals(vertex.value(control.key())))
                    throw new IllegalStateException("Fresh prototype database contains a non-control vertex");
                if (!seen.add(vertex.label()))
                    throw new IllegalStateException("Duplicate prototype control");
            }
        } catch (Exception e) {
            throw new IllegalStateException("Fresh prototype verification failed", e);
        } finally {
            if (tx.isOpen()) tx.rollback();
        }
        if (!seen.equals(controls.keySet()))
            throw new IllegalStateException("Fresh prototype controls are incomplete");
        return Map.of("semantic_vertices", 0, "edges", 0, "indexes_ready", true,
                "internal_vertices", seen.size());
    }

    @Override
    public List<Object> executeGremlin(String query) {
        var tree = SafeGremlin.parse(query);
        boolean mutation = SafeGremlin.mutates(tree);
        var executor = queries;
        if (executor == null) throw new IllegalStateException("Backend not configured");
        java.util.concurrent.Future<List<Object>> result;
        try {
            result = executor.submit(() -> {
                if (mutation)
                    us.solkirkman.jezero.query.NamespaceGremlin.validateMutationNames(
                            query, management.nameCatalog()); // Validate every statement before graph effects.
                var service = bulk;
                return mutation && service != null
                        ? service.withManagementMutation(() -> executeParsed(tree))
                        : executeParsed(tree);
            });
        } catch (java.util.concurrent.RejectedExecutionException e) {
            throw new IllegalStateException(
                    "Backend query capacity is busy; query not admitted", e);
        }
        try {
            return result.get();
        } catch (java.util.concurrent.ExecutionException e) {
            if (e.getCause() instanceof RuntimeException r) throw r;
            throw new IllegalStateException("Native query failed", e.getCause());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Request interrupted; native cleanup continues. Outcome may be unknown; do not"
                            + " automatically retry writes",
                    e);
        }
    }

    private List<Object> executeParsed(
            org.apache.tinkerpop.gremlin.language.grammar.GremlinParser.QueryListContext tree) {
        boolean interrupted = Thread.interrupted();
        try {
            var graph = storage.graph();
            if (graph.tx().isOpen()) graph.tx().rollback();
            List<Object> output = List.of();
            var policy = new NamespaceTraversal(namespaces);
            boolean committingWrite = false;
            try (var source =
                    graph.traversal()
                            .withStrategies(
                                    policy.view(),
                                    policy.events(),
                                    policy.guard())) {
                for (var q : tree.query()) {
                    try (var traversal =
                            (Traversal<?, ?>)
                                    new org.apache.tinkerpop.gremlin.language.grammar
                                                    .TraversalRootVisitor(
                                                    new GremlinAntlrToJava(source))
                                            .visitRootTraversal(q.rootTraversal())) {
                        String terminal =
                                q.traversalTerminalMethod() == null
                                        ? ""
                                        : q.traversalTerminalMethod().getText();
                        if (terminal.equals("hasNext()")) output = List.of(traversal.hasNext());
                        else if (terminal.equals("iterate()")) {
                            while (traversal.hasNext()) {
                                traversal.next();
                            }
                            output = List.of();
                        } else if (terminal.equals("next()"))
                            output =
                                    materialize(
                                            Collections.singleton(traversal.next()).iterator());
                        else if (terminal.startsWith("next(")) {
                            int n = Integer.parseInt(terminal.substring(5, terminal.length() - 1));
                            if (n < 0) throw new IllegalArgumentException("next count must be nonnegative");
                            var selected = new ArrayList<Object>();
                            while (selected.size() < n && traversal.hasNext()) {
                                selected.add(traversal.next());
                            }
                            output =
                                    materialize(
                                            Collections.singleton(selected).iterator());
                        } else {
                            output = materialize(traversal);
                            if (terminal.equals("toSet()"))
                                output = new ArrayList<>(new LinkedHashSet<>(output));
                        }
                    }
                }
                policy.verify();
                if (bulk != null && SafeGremlin.mutates(tree))
                    us.solkirkman.jezero.jg.bulk.JanusBulkGraph.advanceRevision(graph, namespaces);
                committingWrite = !storage.supportsAtomicWrites() && SafeGremlin.mutates(tree);
                graph.tx().commit();
                return output;
            } catch (Exception e) {
                if (graph.tx().isOpen()) graph.tx().rollback();
                if (committingWrite)
                    throw new IllegalStateException(
                            "Gremlin write outcome is unknown; inspect native state before retrying",
                            e);
                throw new IllegalStateException("Gremlin query failed: " + e.getMessage(), e);
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private List<Object> materialize(Iterator<?> values) throws Exception {
        List<Object> output = new ArrayList<>();
        while (values.hasNext()) output.add(Json.parse(graphson.writeValueAsString(values.next())));
        return output;
    }

    @Override
    public Map<String, Object> manageGraph(Map<String, Object> request) {
        return manageGraph(request, "stdio");
    }

    @Override
    public Map<String, Object> manageGraph(Map<String, Object> request, String principal) {
        if (management == null)
            throw new IllegalStateException("JanusGraph backend is not configured");
        boolean mutation = Set.of("ensure_schema", "ensure_index", "maintain_index", "get_operation")
                .contains(String.valueOf(request.get("operation")));
        var selected = policy.select(request, principal, mutation);
        var profile = profiles.get(selected.prefix());
        var manager = profile.management();
        var service = profile.bulk();
        var scoped = us.solkirkman.jezero.management.ManagementRequest.validate(
                policy.operation(selected, principal));
        String operation = String.valueOf(scoped.get("operation"));
        var result = new LinkedHashMap<>(mutation && service != null && !"get_operation".equals(operation)
                ? finishManagementMutation(manager, scoped) : manager.handle(scoped));
        if (policy.scoped() && request.containsKey("operation_id") && result.containsKey("operation_id"))
            result.put("operation_id", request.get("operation_id"));
        result.put("view_generation", service == null ? null : service.viewGeneration());
        return policy.result(selected, result);
    }

    private Map<String, Object> finishManagementMutation(JanusManagement management, Map<String, Object> request) {
        var result = management.handle(request);
        // Keep the completion contract for a submitted DDL operation. Native index
        // lifecycle and readiness checks govern concurrent access to that definition.
        while (Set.of("accepted", "running").contains(result.get("status"))) {
            java.util.concurrent.locks.LockSupport.parkNanos(25_000_000L);
            result = management.handle(Map.of("operation", "get_operation",
                    "operation_id", request.get("operation_id")));
        }
        return result;
    }

    @Override
    public Map<String, Object> overlayRead(Map<String, Object> request, Set<String> allowed) {
        if (bulk == null) throw new UnsupportedOperationException("N2 bulk reads must be enabled");
        return bulk.overlayRead(request, allowed);
    }

    @Override
    public void configureEndpointGraph(us.solkirkman.jezero.bulk.EndpointGraph endpointGraph) {
        this.endpointGraph = Objects.requireNonNull(endpointGraph);
    }

    @Override
    public boolean supportsBulkTools() {
        return storage != null && (storage.supportsAtomicWrites() || bulk != null);
    }

    @Override
    public java.util.Map<String, Object> dataOperation(
            String tool, java.util.Map<String, Object> request, String principal) {
        var selected = policy.select(request, principal,
                Set.of("insert_source_trees", "bind_source_concepts",
                        us.solkirkman.jezero.bulk.Bulk.INGEST,
                        us.solkirkman.jezero.bulk.Bulk.ASSERT_SYNONYM).contains(tool)
                        || us.solkirkman.jezero.bulk.SemanticMaintenance.writes(tool));
        return runDataOperation(tool, selected, principal);
    }

    @Override
    public Map<String, Object> semanticMaintenanceOperation(
            String tool, Map<String, Object> request, String principal, String grantedNamespace) {
        return runDataOperation(tool, policy.selectMaintenance(tool, request, grantedNamespace), principal);
    }

    private Map<String, Object> runDataOperation(
            String tool, NamespaceProfiles.Selection selected, String principal) {
        var service = profiles.get(selected.prefix()).bulk();
        if (service == null)
            throw new UnsupportedOperationException(
                    "Configure bulk.enabled and prepare N2 bulk indexes/journal");
        return policy.result(selected, service.handleData(tool, selected.request(), principal,
                policy.canWrite(selected.prefix(), principal)));
    }

    @Override
    public synchronized void close() {
        if (queries != null) {
            queries.shutdown();
            boolean interrupted = Thread.interrupted();
            while (!queries.isTerminated())
                try {
                    queries.awaitTermination(1, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            queries = null;
            if (interrupted) Thread.currentThread().interrupt();
        }
        for (Profile profile : profiles.values()) {
            if (profile.bulk() != null) profile.bulk().close();
            profile.management().close();
        }
        profiles.clear();
        bulk = null;
        management = null;
        if (storage != null) {
            storage.close();
            storage = null;
        }
    }
}
