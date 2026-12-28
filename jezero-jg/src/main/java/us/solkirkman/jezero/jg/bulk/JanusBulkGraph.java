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

package us.solkirkman.jezero.jg.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import org.apache.tinkerpop.gremlin.structure.*;
import org.janusgraph.core.*;
import org.janusgraph.core.schema.*;

import us.solkirkman.jezero.bulk.*;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.jg.management.JanusManagement;
import us.solkirkman.jezero.json.Json;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

public final class JanusBulkGraph implements BulkGraph {
    private final JanusGraph graph;
    private final Namespaces ns;
    private final String target;
    private final JanusManagement management;
    private final boolean bootstrapRequested;
    private final boolean atomicWrites;
    private static final Map<JanusGraph, ConcurrentMap<String, String>> PUBLICATION_CLOCKS =
            Collections.synchronizedMap(new WeakHashMap<>());
    private final ConcurrentMap<String, String> publications;
    private volatile boolean initialized;

    public JanusBulkGraph(JanusGraph graph, JanusManagement management, Properties config) {
        this(graph, management, config, "jg:" + Configuration.path(config, "janusgraph.storage.directory"), false);
    }

    public JanusBulkGraph(JanusGraph graph, JanusManagement management, Properties config, String storageTarget) {
        this(graph, management, config, storageTarget, false);
    }

    public JanusBulkGraph(JanusGraph graph, JanusManagement management, Properties config,
                          String storageTarget, boolean atomicWrites) {
        this.atomicWrites = atomicWrites;
        this.graph = graph;
        publications = PUBLICATION_CLOCKS.computeIfAbsent(graph, ignored -> new ConcurrentHashMap<>());
        ns = Namespaces.from(config);
        this.management = management;
        target = ns.target(storageTarget);
        bootstrapRequested = Configuration.flag(config, "bulk.bootstrap-schema", false);
    }

    public String target() {
        return target;
    }

    @Override
    public int sourceConstructionWindow() {
        return atomicWrites ? 64 : 1;
    }

    @Override
    public int asyncRootInsertConcurrency() {
        return atomicWrites ? 2 : 1;
    }

    @Override
    public int rootWriteConcurrency() {
        return atomicWrites ? 4 : 1;
    }

    @Override public boolean independentManagedWrites() { return true; }

    @Override public String managedPublication() { return publications.get(ns.primary); }

    @Override public void restoreManagedPublication(String publication) {
        if (publication == null) publications.remove(ns.primary);
        else publications.put(ns.primary, publication);
    }

    private Map<String, String> peerPublications() {
        var peers = new TreeMap<String, String>();
        for (String owner : ns.reads) {
            String token = publications.get(owner);
            if (!owner.equals(ns.primary) && token != null) peers.put(owner, token);
        }
        return peers;
    }

    private String revision(Map<String, Object> vector, String publication, Map<String, String> peers) {
        if (peers.isEmpty() && publication == null) return ns.hash(Json.string(vector));
        var managed = new TreeMap<>(peers);
        if (publication != null) managed.put(ns.primary, publication);
        return ns.hash(Json.string(List.of(vector, managed)));
    }

    private void management(Map<String, Object> request) {
        var result = management.handle(request);
        long end = System.nanoTime() + 120000000000L;
        while (List.of("accepted", "running").contains(result.get("status"))
                && System.nanoTime() < end) {
            try {
                Thread.sleep(20);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException(e);
            }
            result =
                    management.handle(
                            m(
                                    "operation",
                                    "get_operation",
                                    "operation_id",
                                    request.get("operation_id")));
        }
        if (!"succeeded".equals(result.get("status")))
            fail(
                    "INDEX_NOT_READY",
                    "Bulk schema preparation did not complete: " + Json.string(result));
    }

    private void bootstrap() {
        management(
                m(
                        "operation",
                        "ensure_schema",
                        "operation_id",
                        "namespace-v4-schema",
                        "schema",
                        m(
                                "properties",
                                List.of(
                                        m(
                                                "name",
                                                ns.name("edge_id"),
                                                "type",
                                                "string",
                                                "cardinality",
                                                "SINGLE"),
                                        m(
                                                "name",
                                                ns.name("node_id"),
                                                "type",
                                                "string",
                                                "cardinality",
                                                "SINGLE"),
                                        m(
                                                "name",
                                                ns.name("lookup_key"),
                                                "type",
                                                "string",
                                                "cardinality",
                                                "SET"),
                                        m(
                                                "name",
                                                ns.name("bulk_revision"),
                                                "type",
                                                "string",
                                                "cardinality",
                                                "SINGLE")))));
        for (var definition :
                List.of(
                        m("name", "n2_by_node_id", "key", "node_id", "unique", true),
                        m("name", "n2_by_lookup_key", "key", "lookup_key", "unique", false),
                        m(
                                "name",
                                "n2_by_edge_id",
                                "key",
                                "edge_id",
                                "unique",
                                false,
                                "element",
                                "edge")))
            management(
                    m(
                            "operation",
                            "ensure_index",
                            "operation_id",
                            "namespace-v4-index-" + definition.get("name"),
                            "index",
                            m(
                                    "name",
                                    ns.name((String) definition.get("name")),
                                    "kind",
                                    "composite",
                                    "element",
                                    definition.getOrDefault("element", "vertex"),
                                    "keys",
                                    List.of(ns.name((String) definition.get("key"))),
                                    "unique",
                                    definition.get("unique"))));
        var mgmt = graph.openManagement();
        try {
            var key = mgmt.getPropertyKey(ns.name("bulk_revision"));
            if (mgmt.getConsistency(key) != ConsistencyModifier.LOCK) {
                mgmt.setConsistency(key, ConsistencyModifier.LOCK);
                mgmt.commit();
            } else mgmt.rollback();
        } finally {
            if (mgmt.isOpen()) mgmt.rollback();
        }
        var tx = graph.newTransaction();
        try {
            var found = tx.traversal().V().has(ns.name("node_id"), ns.control()).toList();
            if (found.isEmpty()) {
                putNode(
                        tx,
                        m(
                                "node_id",
                                ns.control(),
                                "node_type",
                                "_n2_control",
                                "bulk_revision",
                                uuid(),
                                "n2_namespace",
                                CONTRACT));
                tx.commit();
            } else tx.rollback();
        } finally {
            if (tx.isOpen()) tx.rollback();
        }
    }

    public void ready() {
        if (initialized) return;
        synchronized (this) {
            if (initialized) return;
            if (bootstrapRequested) ns.run(this::bootstrap);
            ns.run(this::prepareManagedSchema);
            inspect(r -> {
                r.revision();
                return null;
            });
            initialized = true;
        }
    }

    private void prepareManagedSchema() {
        var schema = graph.openManagement();
        try {
            boolean changed = false;
            for (String label : List.of("source_root", "source_branch", "source_leaf", "source_edge",
                    "concept_branch", "concept_leaf", "concept_edge", "source_occurrence_metadata",
                    "_n2_control", "_n2_source_tree", "_n2_source_receipt", "_n2_edge_identity",
                    "_n2_primary_binding", "_n2_synonym_identity", "_n2_vocabulary_assertion",
                    "_n2_receipt", "_n2_semantic_review", "_n2_write_operation", "_n2_write_effect")) {
                String physical = ns.name(label);
                if (schema.getVertexLabel(physical) == null) {
                    schema.makeVertexLabel(physical).make();
                    changed = true;
                }
            }
            for (String label : List.of("source_edge", "source_mutation", "concept_edge", "synonym", "antonym",
                    "category", "composition", "ordering", "phrase_parent_match")) {
                String physical = ns.name(label);
                if (schema.getEdgeLabel(physical) == null) {
                    schema.makeEdgeLabel(physical).make();
                    changed = true;
                }
            }
            for (String key : List.of("namespace", "node_type", "node_content", "n2_namespace",
                    "n2_source_root", "n2_source_identity", "n2_creation_owner", "n2_operation_id", "n2_concept_contract",
                    "n2_relation_kind", "n2_assertions", "hash_scheme", "manifest_hash", "lifecycle",
                    "root_id", "owner", "source_index", "action_id", "unit_hash", "after_hash",
                    "edge_role", "out_id", "in_id", "canonical_edge_id", "edge_type", "edge_direction",
                    "concept_type", "concept_language", "concept_role", "source_id", "concept_id",
                    "source_root_id", "relation", "pair_id", "low", "high", "vocabulary",
                    "vocabulary_assertions", "definition_hash", "writer_principal", "write_owner",
                    "write_phase", "write_intent", "write_sequence", "write_payload", "write_target",
                    "write_edge")) {
                String physical = ns.name(key);
                if (schema.getPropertyKey(physical) == null) {
                    Class<?> type = switch (key) {
                        case "source_index" -> Integer.class;
                        case "write_sequence" -> Long.class;
                        case "write_edge" -> Boolean.class;
                        default -> String.class;
                    };
                    schema.makePropertyKey(physical).dataType(type).make();
                    changed = true;
                }
            }
            if (changed) schema.commit();
        } finally {
            if (schema.isOpen()) schema.rollback();
        }
    }

    private void checkIndexes() {
        var m = graph.openManagement();
        try {
            for (String owner : ns.reads) {
                if (m.getPropertyKey(Namespaces.name(owner, "node_id")) == null) {
                    if (owner.equals(ns.primary))
                        fail("INDEX_NOT_READY", "Primary namespace has not been bootstrapped");
                    continue;
                }
                for (String keyName : List.of("node_id", "lookup_key", "edge_id")) {
                    String name = Namespaces.name(owner, "by_" + keyName);
                    var i = m.getGraphIndex(name);
                    boolean unique = keyName.equals("node_id");
                    if (i == null
                            || !i.isCompositeIndex()
                            || i.isUnique() != unique
                            || !(keyName.equals("edge_id") ? Edge.class : Vertex.class)
                                    .isAssignableFrom(i.getIndexedElement())
                            || i.getFieldKeys().length != 1
                            || !i.getFieldKeys()[0]
                                    .name()
                                    .equals(Namespaces.name(owner, keyName)))
                        fail("INDEX_NOT_READY", "Incompatible namespace index: " + name);
                    if (unique && m.getConsistency(i) != ConsistencyModifier.LOCK)
                        fail("INDEX_NOT_READY", "Unique index requires LOCK");
                    for (var k : i.getFieldKeys())
                        if (i.getIndexStatus(k) != SchemaStatus.ENABLED)
                            fail("INDEX_NOT_READY", name + " is not ENABLED");
                }
                var key = m.getPropertyKey(Namespaces.name(owner, "bulk_revision"));
                if (key == null || m.getConsistency(key) != ConsistencyModifier.LOCK)
                    fail("INDEX_NOT_READY", "Revision requires LOCK");
            }
        } finally {
            m.rollback();
        }
    }

    private void property(Vertex v, String key, Object value) {
        String physical = ns.name(key);
        Object stored = ns.storedValue(key, value);
        if (stored instanceof List<?> values) {
            v.properties(physical).forEachRemaining(Property::remove);
            for (Object x : values) v.property(VertexProperty.Cardinality.set, physical, x);
        } else v.property(VertexProperty.Cardinality.single, physical, stored);
    }

    private Vertex putNode(JanusGraphTransaction tx, Map<String, Object> node) {
        ns.requireOwned(nodeId(node));
        var v = tx.addVertex(T.label, ns.name(text(node, "node_type")));
        v.property(ns.name("namespace"), ns.primary);
        node.forEach((k, x) -> property(v, k, x));
        return v;
    }

    private void putEdge(Read reader, Map<String, Object> edge) {
        String id = text(edge, "id");
        ns.requireOwned(id);
        if (reader.tx.traversal().E().has(ns.name("edge_id"), id).hasNext())
            throw new BulkService.KnownAbort("CONFLICT", "Physical edge identity is occupied");
        var out = reader.vertex(text(edge, "out"));
        var in = reader.vertex(text(edge, "in"));
        if (out == null || in == null)
            throw new BulkService.KnownAbort("CONFLICT", "Endpoint outside view");
        var e = out.addEdge(ns.name(text(edge, "label")), in);
        e.property(ns.name("edge_id"), id);
        e.property(ns.name("namespace"), ns.primary);
        obj(edge.get("properties")).forEach((k, x) -> e.property(ns.name(k), ns.storedValue(k, x)));
    }

    private String referenceStorageId(String id) {
        return TypedIds.hashFieldsFor(ns.primary, "n2-endpoint-edge-storage-v1", id);
    }

    private static String referenceKey(String id, boolean outgoing) {
        return (outgoing ? "n2-endpoint-edge-out:" : "n2-endpoint-edge-in:") + id;
    }

    private void putManagedEdge(Read reader, Map<String, Object> edge) {
        String out = text(edge, "out"), in = text(edge, "in");
        if (reader.vertex(out) != null && reader.vertex(in) != null) {
            putEdge(reader, edge);
            return;
        }
        if ((ns.readable(out) && reader.vertex(out) == null) || (ns.readable(in) && reader.vertex(in) == null))
            throw new BulkService.KnownAbort("GRAPH_CHANGED", "A local relationship endpoint is missing");
        String id = text(edge, "id"), storage = referenceStorageId(id);
        if (reader.edge(id) != null || reader.vertex(storage) != null)
            throw new BulkService.KnownAbort("GRAPH_CHANGED", "Relationship address occupied");
        putNode(reader.tx, m("node_id", storage, "node_type", "_n2_write_effect", "write_edge", true,
                "lookup_key", List.of(referenceKey(out, true), referenceKey(in, false)),
                "node_content", Json.string(edge)));
    }

    /** Stream compact topology once. Only the ordinary managed reader decides visibility. */
    @Override
    public RecallSnapshot recallSnapshot() {
        if (ns.reads.size() != 1) return null;
        // An independent read-only transaction may overlap normal writes. The consumer validates
        // the
        // captured native revision and excludes every changed root before using these candidates.
        var tx = inventoryTransaction();
        try (var traversal=tx.traversal()) {
            var snapshot = new RecallSnapshot(new Read(tx, true, true).revision());
            var labels = new HashMap<String, String>();
            for (String type : RecallSnapshot.TYPES) labels.put(ns.name(type), type);
            var names = new HashMap<String, String>();
            var fields = new HashSet<>(RecallSnapshot.FIELDS);
            fields.addAll(List.of("lookup_key", "write_target", "write_edge", "write_payload"));
            for (String field : fields) names.put(ns.name(field), field);
            var regular =
                    names.keySet().stream()
                            .filter(
                                    k ->
                                            !Set.of("node_content", "lookup_key", "write_payload")
                                                    .contains(names.get(k)))
                            .toArray(String[]::new);
            var concept =
                    java.util.stream.Stream.concat(
                                    Arrays.stream(regular),
                                    java.util.stream.Stream.of(ns.name("node_content")))
                            .toArray(String[]::new);
            var effect = names.keySet().toArray(String[]::new);
            var rows = traversal.V().has(ns.name("namespace"), ns.primary);

            while (rows.hasNext()) {
                if (!snapshot.withinBudget()) return null;
                if (Thread.currentThread().isInterrupted()) throw new CancellationException();
                var v = rows.next();
                String type = labels.get(v.label());
                if (type == null) continue;
                boolean isEffect = type.equals("_n2_write_effect");
                var keys = isEffect ? effect : type.startsWith("concept_") ? concept : regular;
                var row = new HashMap<String, Object>();
                var props = v.properties(keys);
                while (props.hasNext()) {
                    var prop = props.next();
                    String key = names.get(prop.key());
                    // Only effect lookup keys enter the cold reader. The other indexes are
                    // irrelevant here.
                    if (key.equals("lookup_key")) {
                        @SuppressWarnings("unchecked")
                        var values =
                                (List<Object>) row.computeIfAbsent(key, k -> new ArrayList<>());
                        values.add(prop.value());
                    } else if (row.put(key, Namespaces.logicalValue(ns.primary, key, prop.value()))
                            != null) fail("INTEGRITY", "Non-scalar recall topology property");
                }
                String id = nodeId(row);
                ns.requireOwned(id);
                if (!type.equals(type(row)))
                    fail("INTEGRITY", "Physical and semantic node types differ");
                if (isEffect) {
                    if (row.containsKey("write_target")) snapshot.addEffect(row);
                    else if (Boolean.TRUE.equals(row.get("write_edge"))
                            && row.get("node_content") instanceof String body)
                        snapshot.externalSource(text(Json.object(body), "out"));
                    continue;
                }
                snapshot.addNode(v.id(), row);
                if (!type.startsWith("source_")) continue;
                var edges =
                        v.edges(
                                Direction.OUT,
                                ns.name("source_edge"),
                                ns.name("category"),
                                ns.name("synonym"),
                                ns.name("antonym"));
                while (edges.hasNext()) {
                    var edge = edges.next();
                    if (!ns.primary.equals(edge.property(ns.name("namespace")).orElse("")))
                        continue;
                    String edgeId = edge.value(ns.name("edge_id"));
                    ns.requireOwned(edgeId);
                    if (edge.label().equals(ns.name("category"))) {
                        snapshot.externalSource(id);
                        continue;
                    }
                    var endpoint = edge.inVertex();
                    String role = Namespaces.logicalType(ns.primary, edge.label());
                    String edgeType =
                            (String)
                                    Namespaces.logicalValue(
                                            ns.primary,
                                            "edge_type",
                                            edge.value(ns.name("edge_type")));
                    snapshot.addEdge(
                            id,
                            edgeId,
                            endpoint.id(),
                            role,
                            edgeType,
                            (String) edge.property(ns.name("edge_direction")).orElse(null),
                            (String) edge.property(ns.name("write_owner")).orElse(null));
                }
            }
            snapshot.skipForeignReservations(ns.primary);
            return snapshot;
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Scanning cold recall topology", e);
        } finally {
            if(tx.isOpen()) tx.rollback();
        }
    }

    private JanusGraphTransaction inventoryTransaction() {
        var transaction = graph.buildTransaction().readOnly().vertexCacheSize(1024);
        if ("berkeleyje".equals(graph.configuration().getString("storage.backend", "")))
            transaction
                    .customOption("storage.berkeleyje.isolation-level", "READ_COMMITTED")
                    .customOption("storage.berkeleyje.cache-mode", "EVICT_LN");
        return transaction.start();
    }

    @Override public void scanRoots(java.util.function.Consumer<List<String>> sink) {
        scanRoots(ns.primary, sink);
    }

    @Override
    public void scanRecallRoots(java.util.function.Consumer<List<String>> sink) {
        for (String prefix : ns.reads) scanRoots(prefix, sink);
    }

    private void scanRoots(String prefix, java.util.function.Consumer<List<String>> sink) {
        // Stream inventory from one native read transaction. Revision checks and change
        // feeds account for concurrent writes in the consuming index.
        var tx = inventoryTransaction();
        try (var traversal = tx.traversal()) {
            var rows=traversal.V().hasLabel(Namespaces.name(prefix, "source_root"))
                            .has(Namespaces.name(prefix, "namespace"), prefix)
                            .<String>values(Namespaces.name(prefix, "node_id"));
            var batch=new ArrayList<String>(256);
            while(rows.hasNext()) {
                batch.add(rows.next());
                if(batch.size()==256) { sink.accept(batch); batch.clear(); }
            }
            if(!batch.isEmpty()) sink.accept(batch);
        } catch(RuntimeException e) { throw e; }
        catch(Exception e) { throw new IllegalStateException("Cannot enumerate source roots",e); }
        finally { if(tx.isOpen()) tx.rollback(); }
    }

    public <T> T read(Function<Reader, T> work) {
        return ns.run(() -> readScoped(work, false, false));
    }

    @Override
    public <T> T readSourceTopology(Function<Reader, T> work) {
        return ns.run(() -> readScoped(work, true, false));
    }

    @Override public <T> T readBooleanTopology(Function<Reader, T> work) {
        return ns.run(() -> readScoped(work, true, true));
    }

    @Override
    public <T> T inspect(Function<Reader, T> work) {
        return ns.run(() -> readScoped(work, false, false));
    }

    private <T> T readScoped(Function<Reader, T> work, boolean omitRootText, boolean booleanRecall) {
        checkIndexes();
        var tx = graph.newTransaction();
        try {
            return work.apply(new Read(tx, omitRootText, booleanRecall));
        } finally {
            if (tx.isOpen()) tx.rollback();
        }
    }

    /** Detached planning reads release JE read locks before a native CAS write. */
    public <T> T planSourceChange(Function<Reader, T> work) {
        var captured = read(r -> List.of(r.revision(), r.sourceObservationRevision()));
        return work.apply(
                new Reader() {
                    public String revision() {
                        return captured.get(0);
                    }

                    public String sourceObservationRevision() { return captured.get(1); }

                    public Map<String, Object> node(String id) {
                        return read(r -> r.node(id));
                    }

                    public Map<String, Object> edge(String id) {
                        return read(r -> r.edge(id));
                    }

                    public List<Map<String, Object>> find(String property, String value) {
                        return read(r -> r.find(property, value));
                    }

                    public List<Map<String, Object>> edges(String id, boolean outgoing) {
                        return read(r -> r.edges(id, outgoing));
                    }

                    public boolean hasEdge(String id, boolean outgoing, String family) {
                        return read(r -> r.hasEdge(id, outgoing, family));
                    }

                    public boolean containsEdge(String endpoint, boolean outgoing, String edgeId) {
                        return read(r -> r.containsEdge(endpoint, outgoing, edgeId));
                    }

                    public List<String> edgeIds(String id, boolean outgoing, String family) {
                        return read(r -> r.edgeIds(id, outgoing, family));
                    }
                });
    }

    public boolean absentReceiptProvesAbort() {
        return true;
    }

    public static void advanceRevision(JanusGraph graph, Namespaces ns) {
        var control = graph.traversal().V().has(ns.name("node_id"), ns.control()).limit(2).toList();
        if (control.size() != 1) fail("INTEGRITY", "Missing or duplicate owned control");
        control.getFirst().property(ns.name("bulk_revision"), ns.run(Bulk::uuid));
    }

    public void commit(Map<String, Object> unit, String revision) {
        ns.run(() -> commitScoped(unit, revision));
    }

    private void commitScoped(Map<String, Object> unit, String revision) {
        validateOwnership(unit);
        checkIndexes();
        var tx = graph.newTransaction();
        try {
            var reader = new Read(tx);
            if (!revision.equals(reader.revision()))
                throw new BulkService.KnownAbort(
                        "CONFLICT", "Graph changed before native transaction");
            for (var check : objects(unit.get("checks"))) {
                var n = reader.node(text(check, "id"));
                if (n != null && hasChildren(reader, n))
                    throw new BulkService.KnownAbort(
                            "CONFLICT", "Observed leaf acquired children");
                if (n == null || !hash(n).equals(check.get("hash")))
                    throw new BulkService.KnownAbort("CONFLICT", "Observed node changed");
            }
            for (var node : objects(unit.get("nodes"))) {
                if (reader.node(nodeId(node)) != null)
                    throw new BulkService.KnownAbort("CONFLICT", "Logical ID already exists");
            }
            for (var expectedEdge : objects(unit.get("edges")))
                if (Boolean.TRUE.equals(expectedEdge.get("_existing"))) {
                    var actual =
                            reader.edges(text(expectedEdge, "out"), true).stream()
                                    .filter(e -> expectedEdge.get("id").equals(e.get("id")))
                                    .toList();
                    if (actual.size() != 1
                            || !hash(edgeImage(expectedEdge)).equals(hash(actual.getFirst())))
                        throw new BulkService.KnownAbort(
                                "CONFLICT", "Observed binding changed or disappeared");
                }
            for (var e : objects(unit.get("edges")))
                if (!Boolean.TRUE.equals(e.get("_existing"))
                        && LEXICAL.contains(text(e, "label"))
                        && reader.edges(text(e, "out"), true).stream()
                                .anyMatch(
                                        old ->
                                                ns.owned(text(old, "id"))
                                                        && e.get("in").equals(old.get("in"))
                                                        && e.get("label")
                                                                .equals(old.get("label"))))
                    throw new BulkService.KnownAbort(
                            "CONFLICT", "Binding already exists after observation");
            us.solkirkman.jezero.bulk.TypedConcepts.validatePreimages(reader, unit);
            var control = reader.vertex(ns.control());
            control.property(ns.name("bulk_revision"), uuid());
            for (var node : objects(unit.get("nodes"))) putNode(tx, node);
            for (var update : objects(unit.getOrDefault("updates", List.of()))) {
                var vertex = reader.vertex(text(update, "id"));
                obj(update.get("set")).forEach((k, x) -> property(vertex, k, x));
            }
            for (var edge : objects(unit.get("edges"))) {
                if (Boolean.TRUE.equals(edge.get("_existing"))) continue;
                putEdge(reader, edge);
            }
            for (var update : objects(unit.getOrDefault("edge_updates", List.of()))) {
                var found =
                        tx.traversal().E().has(ns.name("edge_id"), text(update, "id")).toList();
                if (found.size() != 1)
                    throw new BulkService.KnownAbort(
                            "CONFLICT", "Ambiguous relationship update");
                obj(update.get("set"))
                        .forEach(
                                (k, x) ->
                                        found.getFirst()
                                                .property(ns.name(k), ns.storedValue(k, x)));
            }
            putNode(
                    tx,
                    m(
                            "node_id",
                            text(unit, "receipt"),
                            "node_type",
                            "_n2_receipt",
                            "unit_hash",
                            text(unit, "hash")));
            tx.commit();
        } catch (BulkService.KnownAbort e) {
            if (tx.isOpen()) tx.rollback();
            throw e;
        } catch (RuntimeException e) {
            if (tx.isOpen()) tx.rollback();
            else if (us.solkirkman.jezero.bulk.TypedIds.supportsConceptContract(
                    unit.get("concept_contract")))
                throw new IllegalStateException(
                        "Typed binding commit outcome needs receipt reconciliation", e);
            throw new BulkService.KnownAbort(
                    "NATIVE_ABORT",
                    e.getMessage() == null ? "Native transaction rolled back" : e.getMessage());
        } finally {
            if (tx.isOpen()) tx.rollback();
        }
    }

    private void validateOwnership(Map<String, Object> unit) {
        ns.requireOwned(text(unit, "receipt"));
        for (var n : objects(unit.get("nodes"))) ns.requireOwned(nodeId(n));
        for (String key : List.of("updates", "edge_updates"))
            for (var u : objects(unit.getOrDefault(key, List.of()))) ns.requireOwned(text(u, "id"));
        for (var e : objects(unit.get("edges")))
            if (!Boolean.TRUE.equals(e.get("_existing"))) {
                ns.requireOwned(text(e, "id"));
                if (!ns.readable(text(e, "out")) || !ns.readable(text(e, "in")))
                    throw new BulkService.KnownAbort(
                            "NAMESPACE_EXCLUDED", "Remaining foreign endpoint is outside view");
            }
    }

    public boolean sourceIdentitiesSupported() {
        return true;
    }

    public void commitSource(Map<String, Object> delta, String revision) {
        ns.run(() -> commitSourceScoped(delta, revision));
    }

    private void commitSourceScoped(Map<String, Object> delta, String revision) {
        validateOwnership(delta);
        checkIndexes();
        var tx = graph.newTransaction();
        boolean committing = false;
        try {
            var reader = new Read(tx);
            if (!revision.equals(reader.revision()))
                throw new BulkService.KnownAbort(
                        "SOURCE_CONFLICT", "Source native revision changed");
            us.solkirkman.jezero.bulk.SourceDelta.checkPreimages(reader, delta);
            if (reader.node(text(delta, "receipt")) != null)
                throw new BulkService.KnownAbort(
                        "SOURCE_CONFLICT", "Source change already receipted");
            reader.vertex(ns.control()).property(ns.name("bulk_revision"), uuid());
            for (var node : objects(delta.get("nodes"))) putNode(tx, node);
            for (var update : objects(delta.get("updates"))) {
                var v = reader.vertex(text(update, "id"));
                obj(update.get("set")).forEach((k, x) -> property(v, k, x));
            }
            for (var edge : objects(delta.get("edges"))) {
                putEdge(reader, edge);
            }
            for (var update : objects(delta.get("edge_updates"))) {
                var found =
                        tx.traversal().E().has(ns.name("edge_id"), text(update, "id")).toList();
                if (found.size() != 1)
                    throw new BulkService.KnownAbort(
                            "SOURCE_CONFLICT", "Ambiguous source edge");
                obj(update.get("set"))
                        .forEach(
                                (k, x) ->
                                        found.getFirst()
                                                .property(ns.name(k), ns.storedValue(k, x)));
            }
            var receipt = us.solkirkman.jezero.bulk.SourceDelta.receipt(delta);
            putNode(tx, receipt);
            committing = true;
            tx.commit();
        } catch (BulkService.KnownAbort e) {
            if (tx.isOpen()) tx.rollback();
            throw e;
        } catch (RuntimeException e) {
            if (tx.isOpen()) {
                tx.rollback();
                throw new BulkService.KnownAbort(
                        "NATIVE_ABORT",
                        e.getMessage() == null ? "Source write rolled back" : e.getMessage());
            }
            if (committing)
                throw new IllegalStateException(
                        "Source native commit outcome needs reconciliation", e);
            throw e;
        } finally {
            if (tx.isOpen()) tx.rollback();
        }
    }

    @Override
    public void writeManaged(String revision, List<Map<String, Object>> changes) {
        writeManaged(revision, changes, false);
    }

    @Override
    public void writeManaged(String revision, List<Map<String, Object>> changes, boolean sourceAppend) {
        writeManagedObserved(revision, changes, sourceAppend);
    }

    @Override
    public ManagedRevisions writeManagedObserved(
            String revision, List<Map<String, Object>> changes, boolean sourceAppend) {
        return ns.run(() -> {
            try (var tx = graph.newTransaction()) {
                var reader = new Read(tx);
                boolean publishing = false;
                var stagingOwners = new HashSet<String>();
                for (var change : changes) {
                    String kind = text(change, "kind");
                    var image = obj(change.get("image"));
                    String id = text(image, kind.endsWith("edge") ? "id" : "node_id");
                    ns.requireOwned(id);
                    switch (kind) {
                        case "node" -> {
                            if (image.get("write_owner") instanceof String owner)
                                checkStagingOwner(reader, owner, stagingOwners);
                            if (reader.vertex(id) != null)
                                throw new BulkService.KnownAbort("GRAPH_CHANGED", "Managed vertex occupied");
                            putNode(tx, image);
                        }
                        case "complete_concept" -> {
                            us.solkirkman.jezero.bulk.TypedIds.verifyConcept(image);
                            var vertex = reader.vertex(id);
                            var before = reader.node(id);
                            if (vertex == null || !vertex.label().equals(ns.name(type(image)))
                                    || obj(change.get("expected")).entrySet().stream().anyMatch(
                                            entry -> !Objects.equals(before.get(entry.getKey()), entry.getValue())))
                                throw new BulkService.KnownAbort("GRAPH_CHANGED", "Concept completion preimage changed");
                            obj(change.get("set")).forEach((key, value) -> property(vertex, key, value));
                            vertex.properties(ns.name("write_owner")).forEachRemaining(Property::remove);
                        }
                        case "edge" -> {
                            if (obj(image.get("properties")).get("write_owner") instanceof String owner)
                                checkStagingOwner(reader, owner, stagingOwners);
                            putManagedEdge(reader, image);
                        }
                        case "phase" -> {
                            var v = reader.vertex(id);
                            var previous = reader.node(id);
                            if (v == null || !"_n2_write_operation".equals(type(previous))
                                    || !Objects.equals(previous.get("write_phase"), change.get("prior_phase"))
                                    || !Objects.equals(previous.get("write_intent"), image.get("write_intent"))
                                    || change.containsKey("prior_payload")
                                    && !Objects.equals(previous.get("write_payload"), change.get("prior_payload")))
                                throw new BulkService.KnownAbort("GRAPH_CHANGED", "Write lifecycle changed");
                            publishing |= "committed".equals(image.get("write_phase"));
                            property(v, "write_phase", image.get("write_phase"));
                            if (image.containsKey("write_payload")) property(v, "write_payload", image.get("write_payload"));
                        }
                        case "drop_edge" -> {
                            var found = tx.traversal().E().has(ns.name("edge_id"), id).limit(2).toList();
                            if (found.size() > 1) fail("INTEGRITY", "Duplicate managed edge ID");
                            var backing = reader.vertex(referenceStorageId(id));
                            if (backing != null) {
                                var record = reader.reference(backing);
                                var fields = obj(record.get("properties"));
                                if (Objects.equals(fields.get("write_owner"), obj(image.get("properties")).get("write_owner")))
                                    backing.remove();
                            }
                            if (!found.isEmpty()) {
                                var e = found.getFirst();
                                Object expected = obj(image.get("properties")).get("write_owner");
                                if (e.property(ns.name("write_owner")).isPresent()
                                        && Objects.equals(expected, e.value(ns.name("write_owner"))))
                                    e.remove();
                            }
                        }
                        case "drop_node" -> {
                            var v = reader.vertex(id);
                            if (v != null && v.property(ns.name("write_owner")).isPresent()
                                    && Objects.equals(image.get("write_owner"), v.value(ns.name("write_owner")))) {
                                if (v.edges(Direction.BOTH).hasNext())
                                    fail("RECOVERY_NEEDED", "Managed vertex still has an incident edge");
                                v.remove();
                            }
                        }
                        default -> throw new IllegalArgumentException("Unknown managed effect");
                    }
                }
                if (publishing) reader.revision();
                try {
                    tx.commit();
                } catch (RuntimeException uncertain) {
                    if (atomicWrites && abortedForContention(uncertain))
                        throw new BulkService.KnownAbort("GRAPH_CHANGED", "Native address contention");
                    if (publishing) publications.put(ns.primary, uuid());
                    throw uncertain;
                }
                if (!publishing) return new ManagedRevisions(revision, null);
                String next = uuid();
                var peers = peerPublications();
                String previous = publications.put(ns.primary, next);
                return new ManagedRevisions(revision(reader.observedVector, previous, peers),
                        revision(reader.observedVector, next, peers));
            }
        });
    }

    private void checkStagingOwner(Read reader, String owner, Set<String> checked) {
        if (!checked.add(owner)) return;
        ns.requireOwned(owner);
        var operation = reader.node(owner);
        if (operation == null || !"_n2_write_operation".equals(type(operation))
                || !"in_progress".equals(operation.get("write_phase")))
            throw new BulkService.KnownAbort("GRAPH_CHANGED", "Write operation is no longer staging");
    }

    private static boolean abortedForContention(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof org.janusgraph.diskstorage.locking.PermanentLockingException
                    || cause instanceof org.janusgraph.diskstorage.locking.TemporaryLockingException)
                return true;
            // Berkeley JE marks the locker abort-only on this native timeout.
            // Match the optional provider's exception without linking JE into the common adapter.
            if (cause.getClass().getName().equals("com.sleepycat.je.LockTimeoutException"))
                return true;
        }
        return false;
    }

    private final class Read implements Reader {
        private final JanusGraphTransaction tx;
        private int hydrated;
        private final Map<String, Map<String, Object>> cache = new HashMap<>();
        private final Map<String, List<Map<String, Object>>> adjacencyCache = new HashMap<>();

        private final boolean omitRootText;
        private final boolean booleanRecall;
        private int reads;
        private long adjacencyScanned;
        private final Map<String, Vertex> recallVertices = new HashMap<>();
        private String recallAnchor;
        private boolean recallOutgoing;
        private String recallBase;
        private TreeMap<String, Object> recallCandidates;
        private boolean recallMore;

        Read(JanusGraphTransaction tx) {
            this(tx, false);
        }

        Read(JanusGraphTransaction tx, boolean omitRootText) {
            this(tx, omitRootText, false);
        }

        Read(JanusGraphTransaction tx, boolean omitRootText, boolean booleanRecall) {
            this.tx = tx;
            this.omitRootText = omitRootText;
            this.booleanRecall = booleanRecall;
        }

        Vertex vertex(String id) {
            if (!ns.readable(id)) return null;
            if (booleanRecall && recallVertices.containsKey(id)) return recallVertices.get(id);
            reads++;
            String owner = Namespaces.owner(id);
            var found =
                    tx.traversal().V().has(Namespaces.name(owner, "node_id"), id).limit(2).toList();
            if (found.size() > 1) fail("INTEGRITY", "Duplicate qualified identity");
            if (found.isEmpty()) {
                if (booleanRecall) recallVertices.put(id, null);
                return null;
            }
            var v = found.getFirst();
            if (!v.property(Namespaces.name(owner, "namespace")).isPresent()
                    || !owner.equals(v.value(Namespaces.name(owner, "namespace"))))
                fail("INTEGRITY", "Namespace ownership disagrees with identity");
            if (booleanRecall) recallVertices.put(id, v);
            return v;
        }

        void measure(Object value) {
            hydrated += Json.bytes(value);
        }

        @Override
        public <T> T reviewDetailWindow(Function<Reader, T> work) {
            return work.apply(new Read(tx, omitRootText, booleanRecall));
        }

        @Override public Map<String, Object> recallMetrics() {
            return m("native_reads", reads, "physical_adjacency_scanned", adjacencyScanned,
                    "hydrated_bytes", hydrated);
        }

        Map<String, Object> properties(Vertex v) {
            String owner = null;
            for (String p : ns.reads)
                if (v.property(Namespaces.name(p, "namespace")).isPresent()) {
                    if (owner != null || !p.equals(v.value(Namespaces.name(p, "namespace"))))
                        fail("INTEGRITY", "Conflicting owner claims");
                    owner = p;
                }
            if (owner == null) fail("INTEGRITY", "Missing owner metadata");
            String p = owner, id = v.value(Namespaces.name(p, "node_id"));
            if (!Namespaces.owner(id).equals(p)) fail("INTEGRITY", "ID owner mismatch");
            if (cache.containsKey(id)) return cache.get(id);
            boolean omitContent = omitRootText && v.label().equals(Namespaces.name(p, "source_root"))
                    || booleanRecall && Set.of("source_branch", "source_leaf", "source_edge").stream()
                    .anyMatch(kind -> v.label().equals(Namespaces.name(p, kind)));
            var result = new TreeMap<String, Object>();
            for (String k : v.keys()) {
                if (k.equals(Namespaces.name(p, "namespace"))) continue;
                if (!k.startsWith(p)) fail("INTEGRITY", "Foreign physical property on owned node");
                String logical = Namespaces.logical(p, k);
                if (omitContent && logical.equals("node_content")) continue;
                var values = new ArrayList<Object>();
                v.values(k).forEachRemaining(values::add);
                if (Set.of("node_type", "n2_relation_kind").contains(logical)) {
                    if (values.size() != 1) fail("INTEGRITY", "Ambiguous type");
                    values.set(0, Namespaces.logicalValue(p, logical, values.getFirst()));
                }
                if (logical.equals("lookup_key")) {
                    values.sort(Comparator.comparing(Object::toString));
                    result.put(logical, values);
                } else result.put(logical, values.size() == 1 ? values.getFirst() : values);
            }
            measure(result);
            cache.put(id, result);
            return result;
        }

        public Map<String, Object> node(String id) {
            if (cache.containsKey(id)) return cache.get(id);
            var v = vertex(id);
            return v == null ? null : properties(v);
        }

        public String revision() { return revision(false); }

        @Override public String sourceObservationRevision() { return revision(true); }

        private Map<String,Object> observedVector;

        private String revision(boolean sourceObservation) {
            var vector = new TreeMap<String, Object>();
            for (String p : ns.reads) {
                String id = Namespaces.control(p);
                var c = node(id);
                if (c == null) {
                    if (p.equals(ns.primary))
                        fail("INDEX_NOT_READY", "Primary control unavailable");
                    if (!tx.traversal()
                            .V()
                            .has(Namespaces.name(p, "namespace"), p)
                            .limit(1)
                            .toList()
                            .isEmpty())
                        fail("INDEX_NOT_READY", "Owned records without a namespace control");
                    vector.put(p, "absent");
                } else {
                    if (!CONTRACT.equals(c.get("n2_namespace")))
                        fail("UNSUPPORTED_CONTRACT", "Incompatible namespace control");
                    String revision = text(c, "bulk_revision");
                    vector.put(p, sourceObservation && p.equals(ns.primary) ? sourceObservationBase(revision) : revision);
                }
            }
            if(!sourceObservation) observedVector=vector;
            return JanusBulkGraph.this.revision(vector, sourceObservation ? null : managedPublication(),
                    sourceObservation ? Map.of() : peerPublications());
        }

        @Override
        public List<String> rootIdsAfter(String after, int limit) {
            String key = ns.name("node_id");
            return tx.traversal().V().hasLabel(ns.name("source_root"))
                    .has(ns.name("namespace"), ns.primary)
                    .has(key, org.apache.tinkerpop.gremlin.process.traversal.P.gt(after))
                    .order().by(key).limit(limit).<String>values(key).toList();
        }

        public List<Map<String, Object>> find(String property, String value) {
            if (!Set.of("node_id", "lookup_key").contains(property))
                throw new IllegalArgumentException("Unindexed lookup");
            var result = new ArrayList<Map<String, Object>>();
            for (String p : ns.reads) {
                reads++;
                var lookup = tx.traversal().V().has(Namespaces.name(p, property), value);
                while (lookup.hasNext()) result.add(properties(lookup.next()));
            }
            return result;
        }

        private Map<String, Object> edgeRecord(Edge e, boolean candidateLookup) {
            String owner = null;
            for (String p : ns.reads)
                if (e.property(Namespaces.name(p, "namespace")).isPresent()) {
                    if (owner != null || !p.equals(e.value(Namespaces.name(p, "namespace"))))
                        fail("INTEGRITY", "Conflicting edge owner");
                    owner = p;
                }
            if (owner == null) return null; // an excluded edge owner is outside this view
            String p = owner, id = e.value(Namespaces.name(p, "edge_id"));
            if (!Namespaces.owner(id).equals(p)) fail("INTEGRITY", "Edge ID owner mismatch");
            // Read endpoint identity from its exact owner metadata, including an excluded owner.
            String out = endpointId(e.outVertex()), in = endpointId(e.inVertex());
            if (out == null || in == null || !ns.readable(out) || !ns.readable(in)) return null;
            String label = Namespaces.logicalType(p, e.label());
            if (vertex(out) == null || vertex(in) == null) {
                if (candidateLookup && "synonym".equals(label)) return null;
                fail("INTEGRITY", "Visible edge endpoint missing");
            }
            var props = new TreeMap<String, Object>();
            e.properties()
                    .forEachRemaining(
                            x -> {
                                if (x.key().equals(Namespaces.name(p, "edge_id"))
                                        || x.key().equals(Namespaces.name(p, "namespace"))) return;
                                String k = Namespaces.logical(p, x.key());
                                props.put(k, Namespaces.logicalValue(p, k, x.value()));
                            });
            return m(
                    "id",
                    id,
                    "out",
                    out,
                    "in",
                    in,
                    "label",
                    label,
                    "properties",
                    props);
        }

        private String endpointId(Vertex v) {
            String found = null;
            for (String k : v.keys())
                if (k.endsWith("node_id")) {
                    Object x = v.value(k);
                    if (x instanceof String id)
                        try {
                            String p = Namespaces.owner(id);
                            if (k.equals(Namespaces.name(p, "node_id"))) {
                                if (found != null) fail("INTEGRITY", "Conflicting endpoint IDs");
                                if (!v.property(Namespaces.name(p, "namespace")).isPresent()
                                        || !p.equals(v.value(Namespaces.name(p, "namespace"))))
                                    fail("INTEGRITY", "Endpoint owner mismatch");
                                found = id;
                            }
                        } catch (IllegalArgumentException ignored) {
                        }
                }
            return found;
        }

        public Map<String, Object> edge(String id) {
            if (!ns.readable(id)) return null;
            var backing = ns.owned(id) ? vertex(referenceStorageId(id)) : null;
            if (backing != null) {
                var record = reference(backing);
                if (!id.equals(record.get("id"))) fail("INTEGRITY", "Relationship address mismatch");
                measure(record);
                return record;
            }
            var found =
                    tx.traversal()
                            .E()
                            .has(Namespaces.name(Namespaces.owner(id), "edge_id"), id)
                            .limit(2)
                            .toList();
            if (found.size() > 1) fail("INTEGRITY", "Duplicate edge ID");
            if (found.isEmpty()) return null;
            var result = edgeRecord(found.getFirst(), false);
            if (result != null) measure(result);
            return result;
        }

        public List<Map<String, Object>> edges(String id, boolean outgoing) {
            return adjacency(id, outgoing, Adjacency.ALL);
        }

        @Override
        public List<Map<String, Object>> localTypedEdges(String id, boolean outgoing) {
            return adjacency(id, outgoing, Adjacency.MAINTENANCE);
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
            return candidateEdges(id, out).stream()
                    .filter(e -> "synonym".equals(e.get("label"))).toList();
        }

        private RecallPage recallPage(String id, boolean outgoing, String after, int limit,
                                      boolean conceptsOnly, boolean structureOnly) {
            int pageSize = limit;
            if (!id.equals(recallAnchor) || outgoing != recallOutgoing
                    || lastConceptsOnly != conceptsOnly || lastStructureOnly != structureOnly
                    || after.compareTo(recallBase) < 0
                    || recallMore && after.compareTo(recallCandidates.lastKey()) >= 0)
                gatherRecallWindow(id, outgoing, after, Math.max(pageSize, 4096),
                        conceptsOnly, structureOnly);
            var pending = recallCandidates.tailMap(after, false).entrySet().iterator();
            var result = new ArrayList<Map<String, Object>>();
            String last = null;
            for (int i = 0; i < pageSize && pending.hasNext(); i++) {
                var candidate = pending.next();
                last = candidate.getKey();
                var value = candidate.getValue();
                var row = value instanceof Edge edge ? edgeRecord(edge, false) : obj(value);
                if (row != null) {
                    measure(row);
                    result.add(row);
                }
            }
            return new RecallPage(result, pending.hasNext() || recallMore ? last : null);
        }

        private boolean lastConceptsOnly;
        private boolean lastStructureOnly;

        private void gatherRecallWindow(String id, boolean outgoing, String after, int limit,
                                        boolean conceptsOnly, boolean structureOnly) {
            lastConceptsOnly = conceptsOnly;
            lastStructureOnly = structureOnly;
            var page = new TreeMap<String, Object>();
            var v = vertex(id);
            var roles = outgoing ? List.of("synonym", "antonym", "category")
                            : List.of("category", "composition", "concept_edge", "synonym", "antonym");
            var labels = ns.reads.stream().flatMap(p -> roles.stream().map(role -> Namespaces.name(p, role)))
                    .toArray(String[]::new);
            if (v != null) {
                reads++;
                var incoming = v.edges(outgoing ? Direction.OUT : Direction.IN, labels);
                while (incoming.hasNext()) {
                    adjacencyScanned++;
                    var edge = incoming.next();
                    String owner = ns.reads.stream().filter(p -> edge.property(Namespaces.name(p, "namespace")).isPresent())
                            .findFirst().orElse(null);
                    if (owner == null) continue;
                    if (structureOnly && Namespaces.name(owner, "synonym").equals(edge.label())) {
                        var kind = edge.property(Namespaces.name(owner, "n2_relation_kind"));
                        if (kind.isPresent() && Namespaces.name(owner, "concept_synonym").equals(kind.value()))
                            continue;
                    }
                    if (conceptsOnly && !outgoing) {
                        var kind=edge.property(Namespaces.name(owner,"n2_relation_kind"));
                        if(kind.isPresent() && (Namespaces.name(owner,"primary_binding").equals(kind.value())
                                        || Namespaces.name(owner, "source_annotation")
                                                .equals(kind.value()))) continue;
                        if(!kind.isPresent() && Set.of(Namespaces.name(owner,"source_root"),
                                Namespaces.name(owner,"source_branch"),Namespaces.name(owner,"source_leaf"))
                                .contains(edge.outVertex().label())) continue;
                    }
                    String edgeId = edge.value(Namespaces.name(owner, "edge_id"));
                    addRecallCandidate(page, after, limit, edgeId, edge);
                }
            }
            if (Namespaces.hashId(id)) {
                reads++;
                try (var lookup = tx.traversal().V().has(ns.name("lookup_key"), referenceKey(id, outgoing))) {
                    while (lookup.hasNext()) {
                        var row = reference(lookup.next());
                        if (!id.equals(row.get(outgoing ? "out" : "in")))
                            fail("INTEGRITY", "Relationship adjacency key mismatch");
                        if (roles.contains(row.get("label")) && (!structureOnly || !BulkGraph.lateralSynonym(row))
                                && (!conceptsOnly
                                        || !"primary_binding"
                                                .equals(
                                                        obj(row.get("properties"))
                                                                .get("n2_relation_kind"))))
                            addRecallCandidate(page, after, limit, text(row, "id"), row);
                    }
                } catch (RuntimeException e) { throw e; }
                catch (Exception e) { throw new IllegalStateException("Relationship adjacency unavailable", e); }
            }
            recallAnchor = id;
            recallOutgoing = outgoing;
            recallBase = after;
            recallMore = page.size() > limit;
            if (recallMore) page.pollLastEntry();
            recallCandidates = page;
        }

        private void addRecallCandidate(TreeMap<String, Object> page, String after, int limit,
                                        String id, Object row) {
            if (id.compareTo(after) <= 0 || page.size() > limit && id.compareTo(page.lastKey()) > 0) return;
            if (page.putIfAbsent(id, row) != null) fail("INTEGRITY", "Duplicate incoming edge ID");
            if (page.size() > limit + 1) page.pollLastEntry();
        }

        @Override
        public boolean hasEdge(String id, boolean outgoing, String family) {
            var v = vertex(id);
            if (v == null) return false;
            var direction = outgoing ? Direction.OUT : Direction.IN;
            if (family == null) return v.edges(direction).hasNext();
            return v.edges(direction, Namespaces.name(Namespaces.owner(id), family)).hasNext();
        }

        @Override
        public boolean containsEdge(String endpoint, boolean outgoing, String edgeId) {
            if (!ns.readable(edgeId)) return false;
            var found = tx.traversal().E()
                    .has(Namespaces.name(Namespaces.owner(edgeId), "edge_id"), edgeId)
                    .limit(2)
                    .toList();
            if (found.size() > 1) fail("INTEGRITY", "Duplicate edge ID");
            if (found.isEmpty()) {
                var backing = ns.owned(edgeId) ? vertex(referenceStorageId(edgeId)) : null;
                if (backing == null) return false;
                var row = reference(backing);
                if (!edgeId.equals(row.get("id"))) fail("INTEGRITY", "Relationship address mismatch");
                return endpoint.equals(row.get(outgoing ? "out" : "in"))
                        && list(properties(backing).get("lookup_key")).contains(referenceKey(endpoint, outgoing));
            }
            var edge = found.getFirst();
            var vertex = outgoing ? edge.outVertex() : edge.inVertex();
            var property = vertex.property(Namespaces.name(Namespaces.owner(endpoint), "node_id"));
            return property.isPresent() && endpoint.equals(property.value());
        }

        @Override
        public List<Map<String, Object>> candidateEdges(String id, boolean outgoing) {
            return adjacency(id, outgoing, Adjacency.CANDIDATES);
        }

        private Map<String, Object> reference(Vertex backing) {
            var image = properties(backing);
            if (!"_n2_write_effect".equals(type(image)) || !Boolean.TRUE.equals(image.get("write_edge")))
                fail("INTEGRITY", "Invalid relationship backing record");
            return Json.object(text(image, "node_content"));
        }

        private enum Adjacency { ALL, CANDIDATES, MAINTENANCE }

        private List<Map<String, Object>> adjacency(String id, boolean outgoing, Adjacency selection) {
            String key = id + ":" + outgoing + ":" + selection;
            if (adjacencyCache.containsKey(key)) return adjacencyCache.get(key);
            boolean candidates = selection == Adjacency.CANDIDATES;
            boolean maintenance = selection == Adjacency.MAINTENANCE;
            var v = vertex(id);
            reads++;
            var result = new ArrayList<Map<String, Object>>();
            if (Namespaces.hashId(id)) {
                try (var lookup = tx.traversal().V().has(ns.name("lookup_key"), referenceKey(id, outgoing))) {
                    while (lookup.hasNext()) {
                        var row = reference(lookup.next());
                        if (candidates && !BulkGraph.candidateEdge(row)) continue;
                        if (maintenance && !SemanticMaintenance.typedEdge(row)) continue;
                        if (!id.equals(row.get(outgoing ? "out" : "in")))
                            fail("INTEGRITY", "Relationship adjacency key mismatch");
                        measure(row);
                        result.add(row);
                    }
                } catch (RuntimeException e) {
                    throw e;
                } catch (Exception e) {
                    throw new IllegalStateException("Relationship adjacency unavailable", e);
                }
            }
            Direction direction = outgoing ? Direction.OUT : Direction.IN;
            var roles = switch (selection) {
                case ALL -> List.<String>of();
                case CANDIDATES -> List.of("concept_edge", "synonym");
                case MAINTENANCE -> SemanticMaintenance.TYPED_EDGE_ROLES;
            };
            String[] labels = ns.reads.stream()
                    .flatMap(prefix -> roles.stream().map(role -> Namespaces.name(prefix, role)))
                    .toArray(String[]::new);
            var it = v == null ? Collections.<Edge>emptyIterator() : v.edges(direction, labels);
            while (it.hasNext()) {
                adjacencyScanned++;
                var edge = it.next();
                if (candidates && ns.reads.stream().anyMatch(prefix -> {
                    var kind = edge.property(Namespaces.name(prefix, "n2_relation_kind"));
                    return kind.isPresent() && Namespaces.name(prefix, "primary_binding").equals(kind.value());
                })) continue;
                if (maintenance && ns.reads.stream().noneMatch(prefix -> {
                    var kind = edge.property(Namespaces.name(prefix, "n2_relation_kind"));
                    return kind.isPresent() && Namespaces.name(prefix, "semantic_assertion").equals(kind.value());
                })) continue;
                var e = edgeRecord(edge, candidates);
                if (e != null) {
                    if (maintenance && !SemanticMaintenance.typedEdge(e)) continue;
                    measure(e);
                    result.add(e);
                }
            }
            result.sort(Comparator.comparing(e -> text(e, "id")));
            adjacencyCache.put(key, result);
            return result;
        }
    }
}
