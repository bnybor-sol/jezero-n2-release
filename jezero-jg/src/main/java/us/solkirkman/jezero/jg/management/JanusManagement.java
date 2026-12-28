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

package us.solkirkman.jezero.jg.management;

import static us.solkirkman.jezero.management.ManagementRequest.*;

import org.apache.tinkerpop.gremlin.process.traversal.Order;
import org.apache.tinkerpop.gremlin.structure.*;
import org.janusgraph.core.*;
import org.janusgraph.core.schema.*;
import org.janusgraph.graphdb.database.management.RelationTypeIndexWrapper;

import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.jg.api.JanusGraphBackend;
import us.solkirkman.jezero.management.ManagementService;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

/** Native management only; no generated scripts and no ordinary data transaction. */
public final class JanusManagement extends ManagementService {
    private final JanusGraph graph;
    private final Set<String> mixed;
    private static final Map<String, Class<?>> TYPES =
            Map.of(
                    "string",
                    String.class,
                    "boolean",
                    Boolean.class,
                    "integer",
                    Integer.class,
                    "long",
                    Long.class,
                    "float",
                    Float.class,
                    "double",
                    Double.class,
                    "date",
                    Date.class,
                    "uuid",
                    UUID.class);

    public JanusManagement(JanusGraph graph, Properties c) {
        this(graph, c, JanusGraphBackend.directoryTarget(c));
    }

    public JanusManagement(JanusGraph graph, Properties c, String storageTarget) {
        super(
                "janusgraph",
                Namespaces.from(c).target(storageTarget),
                state(c),
                Namespaces.from(c));
        this.graph = graph;
        var configured = new HashSet<String>();
        for (String key : c.stringPropertyNames())
            if (key.startsWith("janusgraph.index.") && key.endsWith(".backend"))
                configured.add(key.substring(17, key.length() - 8));
        mixed = Set.copyOf(configured);
        try {
            nameCatalog();
        } catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    /**
     * Schema metadata is an indexed ownership catalog, including excluded namespaces. It never
     * expands the data read view. No graph-wide data scan is needed.
     */
    public Namespaces nameCatalog() {
        var m = graph.openManagement();
        try {
            return nameCatalog(m);
        } finally {
            m.rollback();
        }
    }

    private Namespaces nameCatalog(JanusGraphManagement m) {
        var known = new TreeSet<String>(namespaces.reads);
        for (var i : m.getGraphIndexes(Vertex.class)) {
            String name = i.name(), suffix = "by_node_id";
            if (!name.endsWith(suffix)) continue;
            String p = name.substring(0, name.length() - suffix.length());
            try {
                Namespaces.validPrefix(p);
            } catch (IllegalArgumentException e) {
                continue;
            }
            if (i.isCompositeIndex()
                    && i.isUnique()
                    && i.getFieldKeys().length == 1
                    && i.getFieldKeys()[0].name().equals(Namespaces.name(p, "node_id")))
                known.add(p);
        }
        return new Namespaces(namespaces.primary, known);
    }

    private boolean readableName(Namespaces catalog, String name) {
        return namespaces.reads.contains(catalog.schemaOwner(name));
    }

    private static Path state(Properties c) {
        if (c.getProperty("management.state-directory") != null)
            return Configuration.path(c, "management.state-directory");
        if (c.getProperty("janusgraph.storage.directory") == null) return null;
        return Path.of(Configuration.path(c, "janusgraph.storage.directory") + ".management");
    }

    private JanusGraphManagement open() {
        if (graph.tx().isOpen()) graph.tx().rollback();
        return graph.openManagement();
    }

    @Override
    protected Map<String, Object> inspect(String op) {
        if (op.equals("capabilities"))
            return Map.of(
                    "version",
                    JanusGraph.class.getPackage().getImplementationVersion() == null
                            ? "1.2.0"
                            : JanusGraph.class.getPackage().getImplementationVersion(),
                    "operations",
                    List.of(
                            "capabilities",
                            "inspect_schema",
                            "ensure_schema",
                            "inspect_indexes",
                            "ensure_index",
                            "maintain_index",
                            "get_operation"),
                    "schema",
                    "enforced_native_with_configured_automatic_inference",
                    "index_kinds",
                    List.of("composite", "relation", "mixed"),
                    "configured_mixed_backends",
                    mixed,
                    "mixed_index_prerequisite",
                    "An installed compatible indexing provider must already be configured",
                    "query_language",
                    "TinkerPop 3.8.2 parsed allowlist; no Groovy",
                    "out_of_scope",
                    List.of(
                            "cluster_provisioning",
                            "database_deletion",
                            "shell",
                            "arbitrary_configuration"));
        var m = open();
        try {
            var catalog = nameCatalog(m);
            return op.equals("inspect_schema")
                    ? schema(m, catalog)
                    : Map.of("indexes", indexes(m, catalog), "coverage", "all_native_definitions");
        } finally {
            if (m.isOpen()) m.rollback();
        }
    }

    private Map<String, Object> schema(JanusGraphManagement m, Namespaces catalog) {
        var vertices = new ArrayList<Object>();
        for (var v : m.getVertexLabels())
            if (readableName(catalog, v.name()))
                vertices.add(
                        Map.of(
                                "name",
                                v.name(),
                                "partitioned",
                                v.isPartitioned(),
                                "static",
                                v.isStatic()));
        var edges = new ArrayList<Object>();
        for (var e : m.getRelationTypes(EdgeLabel.class))
            if (readableName(catalog, e.name()))
                edges.add(
                        Map.of(
                                "name",
                                e.name(),
                                "multiplicity",
                                e.multiplicity().name(),
                                "unidirected",
                                e.isUnidirected()));
        var props = new ArrayList<Object>();
        for (var p : m.getRelationTypes(PropertyKey.class))
            if (readableName(catalog, p.name()))
                props.add(
                        Map.of(
                                "name",
                                p.name(),
                                "type",
                                p.dataType().getName(),
                                "cardinality",
                                p.cardinality().name()));
        return Map.of(
                "enforced",
                true,
                "coverage",
                "all_native_definitions",
                "vertices",
                vertices,
                "edges",
                edges,
                "properties",
                props);
    }

    private List<Map<String, Object>> indexes(JanusGraphManagement m, Namespaces catalog) {
        var output = new ArrayList<Map<String, Object>>();
        for (var c : List.of(Vertex.class, Edge.class, VertexProperty.class))
            for (var i : m.getGraphIndexes(c))
                if (readableName(catalog, i.name())) output.add(describe(m, i, catalog));
        for (var t : m.getRelationTypes(RelationType.class))
            for (var i : m.getRelationIndexes(t))
                if (readableName(catalog, i.name())) output.add(describe(m, i, catalog));
        output.sort(Comparator.comparing(v -> v.get("name").toString()));
        return output;
    }

    private Map<String, Object> definition(JanusGraphManagement m, Index index) {
        var d = new LinkedHashMap<String, Object>();
        d.put("name", index.name());
        if (index instanceof JanusGraphIndex i) {
            d.put("id", Long.toString(i.longId()));
            d.put("kind", i.isCompositeIndex() ? "composite" : "mixed");
            d.put(
                    "element",
                    Vertex.class.isAssignableFrom(i.getIndexedElement())
                            ? "vertex"
                            : Edge.class.isAssignableFrom(i.getIndexedElement())
                                    ? "edge"
                                    : "property");
            // Composite native key order is canonicalized by JanusGraph, not user-defined sort
            // order.
            d.put("keys", Arrays.stream(i.getFieldKeys()).map(PropertyKey::name).toList());
            d.put("unique", i.isUnique());
            if (i.getSchemaTypeConstraint() != null)
                d.put("label", i.getSchemaTypeConstraint().name());
            if (i.isMixedIndex()) d.put("backend", i.getBackingIndex());
            var params = new TreeMap<String, Object>();
            for (var k : i.getFieldKeys())
                params.put(
                        k.name(),
                        Arrays.stream(i.getParametersFor(k))
                                .map(
                                        p ->
                                                Map.of(
                                                        "key",
                                                        p.key(),
                                                        "value",
                                                        String.valueOf(p.value())))
                                .toList());
            d.put("inline_keys", List.of(i.getInlineFieldKeys()));
            d.put("parameters", params);
            d.put("consistency", m.getConsistency(i).name());
        } else if (index instanceof RelationTypeIndex i) {
            d.put("id", String.valueOf(((RelationTypeIndexWrapper) i).getWrappedType().longId()));
            d.put("kind", "relation");
            d.put("relation", i.getType().name());
            d.put("element", i.getType().isEdgeLabel() ? "edge" : "property");
            d.put("keys", Arrays.stream(i.getSortKey()).map(RelationType::name).toList());
            d.put("unique", false);
            d.put("direction", i.getDirection().name());
            d.put("order", i.getSortOrder().name());
        }
        return d;
    }

    private List<String> states(Index index) {
        if (index instanceof RelationTypeIndex r) return List.of(r.getIndexStatus().name());
        var i = (JanusGraphIndex) index;
        return Arrays.stream(i.getFieldKeys())
                .map(k -> i.getIndexStatus(k).name())
                .distinct()
                .sorted()
                .toList();
    }

    private Map<String, Object> describe(JanusGraphManagement m, Index index) {
        return describe(m, index, namespaces);
    }

    private Map<String, Object> describe(JanusGraphManagement m, Index index, Namespaces catalog) {
        var d = definition(m, index);
        var output = new LinkedHashMap<>(d);
        String owner = catalog.schemaOwner(index.name());
        output.put("fingerprint", new Namespaces(owner, List.of()).run(() -> hash(canonical(d))));
        output.put("states", states(index));
        output.put("usable", states(index).equals(List.of("ENABLED")));
        output.put("classification", "configurable");
        output.put("owner", owner);
        return output;
    }

    @Override
    protected Outcome mutate(Map<String, Object> r) throws Exception {
        validateNamespace(r);
        return switch (text(r, "operation")) {
            case "ensure_schema" -> ensureSchema(object(r.get("schema")));
            case "ensure_index" -> ensureIndex(object(r.get("index")));
            case "maintain_index" -> maintain(r);
            default -> throw new IllegalArgumentException("Unsupported mutation");
        };
    }

    @Override
    protected void validateTarget(Map<String, Object> r) {
        if (Set.of("capabilities", "inspect_schema", "inspect_indexes", "get_operation")
                .contains(r.get("operation"))) return;
        validateNamespace(r);
    }

    private void validateNamespace(Map<String, Object> r) {
        var names = nameCatalog();
        String op = text(r, "operation");
        if (op.equals("ensure_schema")) {
            var schema = object(r.get("schema"));
            for (String k : List.of("vertices", "edges", "properties"))
                for (var item :
                        us.solkirkman.jezero.bulk.Bulk.objects(schema.getOrDefault(k, List.of())))
                    names.requireOwnName(text(item, "name"));
        } else if (op.equals("ensure_index")) {
            var index = object(r.get("index"));
            names.requireOwnName(text(index, "name"));
            for (Object key : (List<?>) index.get("keys")) names.requireOwnName((String) key);
            for (String k : List.of("label", "relation"))
                if (index.containsKey(k)) names.requireOwnName(text(index, k));
        } else {
            names.requireOwnName(text(r, "name"));
            if (r.containsKey("relation")) names.requireOwnName(text(r, "relation"));
        }
    }

    private Outcome ensureSchema(Map<String, Object> s) {
        // Reject native reserved names for the WHOLE request before creating a type.
        for (String kind : List.of("vertices", "edges", "properties"))
            for (var d : objects(s.getOrDefault(kind, List.of()))) {
                var category =
                        switch (kind) {
                            case "vertices" ->
                                    org.janusgraph.graphdb.internal.JanusGraphSchemaCategory
                                            .VERTEXLABEL;
                            case "edges" ->
                                    org.janusgraph.graphdb.internal.JanusGraphSchemaCategory
                                            .EDGELABEL;
                            default ->
                                    org.janusgraph.graphdb.internal.JanusGraphSchemaCategory
                                            .PROPERTYKEY;
                        };
                try {
                    org.janusgraph.graphdb.types.system.SystemTypeManager.throwIfSystemName(
                            category, text(d, "name"));
                } catch (IllegalArgumentException e) {
                    conflict(
                            "Schema name is reserved or invalid for JanusGraph: "
                                    + text(d, "name"));
                }
            }
        var m = open();
        boolean changed = false;
        try {
            // Validate the complete existing schema before creating anything.
            for (var d : objects(s.getOrDefault("vertices", List.of()))) {
                String n = text(d, "name");
                if (m.containsRelationType(n)) conflict("Name already belongs to a relation type");
                if (m.containsVertexLabel(n)) {
                    var v = m.getVertexLabel(n);
                    if (v.isPartitioned() || v.isStatic())
                        conflict("Vertex label has incompatible native options");
                }
            }
            for (var d : objects(s.getOrDefault("edges", List.of()))) {
                String n = text(d, "name");
                if (m.containsVertexLabel(n)
                        || (m.containsRelationType(n) && !m.containsEdgeLabel(n)))
                    conflict("Name has another schema type");
                if (m.containsEdgeLabel(n)) {
                    var e = m.getEdgeLabel(n);
                    if (!e.multiplicity().name().equals(text(d, "multiplicity"))
                            || e.isUnidirected()) conflict("Edge definition conflicts");
                }
            }
            for (var d : objects(s.getOrDefault("properties", List.of()))) {
                String n = text(d, "name");
                if (m.containsVertexLabel(n)
                        || (m.containsRelationType(n) && !m.containsPropertyKey(n)))
                    conflict("Name has another schema type");
                if (m.containsPropertyKey(n)) {
                    var p = m.getPropertyKey(n);
                    if (p.dataType() != TYPES.get(text(d, "type"))
                            || !p.cardinality().name().equals(text(d, "cardinality")))
                        conflict("Property definition conflicts");
                }
            }
            starting();
            for (var d : objects(s.getOrDefault("vertices", List.of())))
                if (!m.containsVertexLabel(text(d, "name"))) {
                    m.makeVertexLabel(text(d, "name")).make();
                    changed = true;
                }
            for (var d : objects(s.getOrDefault("edges", List.of())))
                if (!m.containsEdgeLabel(text(d, "name"))) {
                    m.makeEdgeLabel(text(d, "name"))
                            .multiplicity(Multiplicity.valueOf(text(d, "multiplicity")))
                            .make();
                    changed = true;
                }
            for (var d : objects(s.getOrDefault("properties", List.of())))
                if (!m.containsPropertyKey(text(d, "name"))) {
                    m.makePropertyKey(text(d, "name"))
                            .dataType(TYPES.get(text(d, "type")))
                            .cardinality(Cardinality.valueOf(text(d, "cardinality")))
                            .make();
                    changed = true;
                }
            if (changed) m.commit();
            else m.rollback();
            return new Outcome("succeeded", changed, inspect("inspect_schema"));
        } finally {
            if (m.isOpen()) m.rollback();
        }
    }

    private Index find(JanusGraphManagement m, String name, String relation) {
        return relation == null
                ? m.getGraphIndex(name)
                : m.containsRelationType(relation)
                        ? m.getRelationIndex(m.getRelationType(relation), name)
                        : null;
    }

    private void matches(JanusGraphManagement m, Index index, Map<String, Object> desired) {
        var d = definition(m, index);
        for (var e : desired.entrySet()) {
            // Composite graph indexes are unordered key sets in native JanusGraph.
            if (e.getKey().equals("keys") && !text(desired, "kind").equals("relation")) {
                if (!new HashSet<>(strings(e.getValue()))
                        .equals(new HashSet<>(strings(d.get("keys")))))
                    conflict("Index key definition conflicts");
            } else if (!Objects.equals(d.get(e.getKey()), e.getValue()))
                conflict("Index definition conflicts at " + e.getKey());
        }
        if (d.get("inline_keys") instanceof List<?> inline && !inline.isEmpty())
            conflict("Existing index includes unsupported inline keys");
        if (!desired.containsKey("label") && d.containsKey("label"))
            conflict("Existing index is label restricted");
        if (Boolean.TRUE.equals(desired.get("unique")) && !"LOCK".equals(d.get("consistency")))
            conflict("Unique index is missing LOCK consistency");
    }

    private Outcome ensureIndex(Map<String, Object> desired) throws Exception {
        String name = text(desired, "name"),
                kind = text(desired, "kind"),
                relation = (String) desired.get("relation");
        String fingerprint;
        var m = open();
        try {
            var existing = find(m, name, relation);
            if (existing != null) {
                matches(m, existing, desired);
                return new Outcome(
                        "succeeded",
                        false,
                        Map.of(
                                "index",
                                describe(m, existing),
                                "completion",
                                "definition_verified"));
            }
            var keyList = new ArrayList<PropertyKey>();
            for (String n : strings(desired.get("keys"))) {
                if (!m.containsPropertyKey(n)) conflict("Index key is not defined");
                keyList.add(m.getPropertyKey(n));
            }
            PropertyKey[] keys = keyList.toArray(PropertyKey[]::new);
            if (kind.equals("relation")) {
                starting();
                if (!m.containsRelationType(relation)) conflict("Relation type is not defined");
                var t = m.getRelationType(relation);
                Order order = Order.valueOf(text(desired, "order"));
                if (t.isEdgeLabel() && text(desired, "element").equals("edge"))
                    m.buildEdgeIndex(
                            (EdgeLabel) t,
                            name,
                            Direction.valueOf(text(desired, "direction")),
                            order,
                            keys);
                else if (t.isPropertyKey() && text(desired, "element").equals("property"))
                    m.buildPropertyIndex((PropertyKey) t, name, order, keys);
                else conflict("Relation element kind conflicts");
            } else {
                if (kind.equals("mixed") && !mixed.contains(text(desired, "backend")))
                    return new Outcome(
                            "unavailable",
                            false,
                            Map.of("reason", "Requested mixed-index backend is not configured"));
                Class<? extends Element> c =
                        switch (text(desired, "element")) {
                            case "vertex" -> Vertex.class;
                            case "edge" -> Edge.class;
                            default -> VertexProperty.class;
                        };
                starting();
                var builder = m.buildIndex(name, c);
                for (var k : keys) builder.addKey(k);
                if (desired.containsKey("label")) {
                    String label = text(desired, "label");
                    JanusGraphSchemaType t =
                            c == Vertex.class
                                    ? m.getVertexLabel(label)
                                    : c == Edge.class
                                            ? m.getEdgeLabel(label)
                                            : m.getPropertyKey(label);
                    if (t == null) conflict("Label restriction is not defined");
                    builder.indexOnly(t);
                }
                if (Boolean.TRUE.equals(desired.get("unique"))) builder.unique();
                JanusGraphIndex i =
                        kind.equals("mixed")
                                ? builder.buildMixedIndex(text(desired, "backend"))
                                : builder.buildCompositeIndex();
                if (i.isUnique()) m.setConsistency(i, ConsistencyModifier.LOCK);
            }
            fingerprint = hash(canonical(definition(m, find(m, name, relation))));
            m.commit();
        } finally {
            if (m.isOpen()) m.rollback();
        }
        // A new index must cover existing records and be natively ENABLED before completion.
        transition(name, relation, "reindex", fingerprint, null);
        m = open();
        try {
            var i = find(m, name, relation);
            if (i == null) throw new IllegalStateException("Created index not found");
            matches(m, i, desired);
            if (!states(i).equals(List.of("ENABLED")))
                throw new IllegalStateException("Index not enabled");
            return new Outcome("succeeded", true, Map.of("index", describe(m, i)));
        } finally {
            m.rollback();
        }
    }

    private Outcome maintain(Map<String, Object> r) throws Exception {
        String name = text(r, "name"), relation = (String) r.get("relation");
        var expected = object(r.get("expect"));
        var m = open();
        try {
            var i = find(m, name, relation);
            if (i == null) conflict("Index does not exist");
            var d = describe(m, i);
            if (!Objects.equals(d.get("fingerprint"), expected.get("fingerprint"))
                    || !new HashSet<>(strings(d.get("states")))
                            .equals(new HashSet<>(strings(expected.get("states")))))
                conflict("Index identity, definition or native state changed");
        } finally {
            m.rollback();
        }
        transition(
                name,
                relation,
                text(r, "action"),
                text(expected, "fingerprint"),
                strings(expected.get("states")));
        m = open();
        try {
            var i = find(m, name, relation);
            return new Outcome(
                    "succeeded",
                    true,
                    i == null
                            ? Map.of("removed", true, "name", name)
                            : Map.of("index", describe(m, i)));
        } finally {
            m.rollback();
        }
    }

    private void transition(
            String name,
            String relation,
            String action,
            String fingerprint,
            List<String> initialStates)
            throws Exception {
        for (int attempt = 0; attempt < 20; attempt++) {
            var m = open();
            org.janusgraph.diskstorage.keycolumnvalue.scan.ScanJobFuture future = null;
            try {
                var i = find(m, name, relation);
                if (i == null) {
                    if (action.equals("remove")) return;
                    conflict("Index disappeared");
                }
                if (!hash(canonical(definition(m, i))).equals(fingerprint))
                    conflict("Native index incarnation or definition changed");
                var state = states(i);
                if (attempt == 0
                        && initialStates != null
                        && !new HashSet<>(state).equals(new HashSet<>(initialStates)))
                    conflict("Native index state changed before mutation");
                SchemaAction nativeAction;
                if (action.equals("remove")) {
                    if (state.equals(List.of("DISCARDED"))) nativeAction = SchemaAction.DROP_INDEX;
                    else if (state.equals(List.of("DISABLED")))
                        nativeAction = SchemaAction.DISCARD_INDEX;
                    else nativeAction = SchemaAction.DISABLE_INDEX;
                } else if (action.equals("disable")) {
                    if (state.equals(List.of("DISABLED"))) return;
                    nativeAction = SchemaAction.DISABLE_INDEX;
                } else if (action.equals("register")) {
                    if (state.equals(List.of("REGISTERED")) || state.equals(List.of("ENABLED")))
                        return;
                    nativeAction = SchemaAction.REGISTER_INDEX;
                } else if (state.contains("INSTALLED") || state.contains("DISABLED"))
                    nativeAction = SchemaAction.REGISTER_INDEX;
                else if (action.equals("enable")) {
                    if (state.equals(List.of("ENABLED"))) return;
                    nativeAction = SchemaAction.ENABLE_INDEX;
                } else nativeAction = SchemaAction.REINDEX;
                for (String s : state)
                    if (!nativeAction.isApplicableStatus(SchemaStatus.valueOf(s)))
                        conflict("Lifecycle action does not apply to current native state");
                progress(
                        Map.of(
                                "index",
                                name,
                                "action",
                                nativeAction.name(),
                                "native_states",
                                state));
                future = m.updateIndex(i, nativeAction);
                // Scan jobs must finish before committing their management transaction.
                if (future != null) {
                    while (true)
                        try {
                            future.get(500, TimeUnit.MILLISECONDS);
                            break;
                        } catch (TimeoutException e) {
                            progress(
                                    Map.of(
                                            "index",
                                            name,
                                            "action",
                                            nativeAction.name(),
                                            "native_job",
                                            "running"));
                        }
                }
                m.commit();
                if (nativeAction == SchemaAction.DROP_INDEX) return;
                if (nativeAction == SchemaAction.REINDEX
                        || nativeAction == SchemaAction.ENABLE_INDEX) {
                    waitState(name, relation, "ENABLED");
                    return;
                }
                if (nativeAction == SchemaAction.REGISTER_INDEX) {
                    waitState(name, relation, "REGISTERED", "ENABLED");
                    if (action.equals("register")) return;
                }
                if (nativeAction == SchemaAction.DISABLE_INDEX) {
                    waitState(name, relation, "DISABLED");
                    if (action.equals("disable")) return;
                }
                if (nativeAction == SchemaAction.DISCARD_INDEX)
                    waitState(name, relation, "DISCARDED");
            } finally {
                if (m.isOpen()) m.rollback();
            }
        }
        throw new IllegalStateException("Lifecycle did not reach intended state");
    }

    private void waitState(String name, String relation, String... expected) throws Exception {
        long until = System.nanoTime() + TimeUnit.MINUTES.toNanos(2);
        while (System.nanoTime() < until) {
            var m = open();
            try {
                var i = find(m, name, relation);
                if (i == null) throw new IllegalStateException("Index disappeared");
                if (Arrays.asList(expected).containsAll(states(i))) return;
            } finally {
                m.rollback();
            }
            Thread.sleep(100); // normal wait, never interrupt/cancel a native BDB worker
        }
        throw new IllegalStateException("Native lifecycle state not yet verified");
    }
}
