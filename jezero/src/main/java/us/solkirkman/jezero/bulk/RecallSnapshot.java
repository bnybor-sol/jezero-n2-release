/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.json.Json;

import java.util.*;

/**
 * Private cold-build projection. The normal managed visibility reader interprets these base images
 * and their committed effects. Bodies of sources and operational receipts are unnecessary.
 */
public final class RecallSnapshot implements BulkGraph.Reader {
    public static final Set<String> TYPES =
            Set.of(
                    "source_root",
                    "source_branch",
                    "source_leaf",
                    "source_edge",
                    "concept_leaf",
                    "concept_branch",
                    "_n2_source_tree",
                    "_n2_primary_binding",
                    "_n2_write_operation",
                    "_n2_write_effect");
    public static final Set<String> FIELDS =
            Set.of(
                    "node_id",
                    "node_type",
                    "n2_namespace",
                    "n2_source_root",
                    "source_index",
                    "n2_concept_contract",
                    "concept_language",
                    "node_content",
                    "write_owner",
                    "root_id",
                    "hash_scheme",
                    "lifecycle",
                    "source_id",
                    "concept_id",
                    "relation",
                    "write_sequence",
                    "write_phase",
                    "edge_type",
                    "edge_direction");
    private final String revision;
    // Conservative accounting for the optional bootstrap's retained strings, maps, arcs and
    // indexes.
    // Larger stores continue through the disk-backed, bounded root reader.
    private long retainedBytes;

    public boolean withinBudget() {
        return retainedBytes < Runtime.getRuntime().maxMemory() / 3;
    }

    private final Map<String, String> symbols = new HashMap<>();

    private String symbol(String value) {
        if (value == null) return null;
        return symbols.computeIfAbsent(
                value,
                k -> {
                    retainedBytes += 80L + 2L * k.length();
                    return k;
                });
    }

    private void shareValues(Map<String, Object> row) {
        row.replaceAll(
                (key, value) ->
                        value instanceof String s
                                        && !key.equals("node_content")
                                        && !key.equals("write_payload")
                                ? symbol(s)
                                : value);
    }

    private final Map<Object, String> handles = new HashMap<>();
    private final Map<String, Map<String, Object>> nodes = new HashMap<>();
    private final Map<String, List<Map<String, Object>>> effects = new HashMap<>();
    private final Map<String, List<Arc>> outgoing = new HashMap<>();
    private final Map<String, List<String>> annotations = new HashMap<>();
    private final Set<String> external = new HashSet<>();
    private final Set<String> deferred = new HashSet<>();
    private final List<String> roots = new ArrayList<>();

    private record Arc(
            String id,
            Object target,
            String role,
            String edgeType,
            String direction,
            String owner) {}

    public RecallSnapshot(String revision) {
        this.revision = revision;
    }

    public void addNode(Object handle, Map<String, Object> node) {
        retainedBytes += 192L + 24L * node.size();
        if (node.get("node_content") instanceof String content)
            retainedBytes += 48L + 2L * content.length();
        shareValues(node);
        String id = nodeId(node);
        if (!type(node).startsWith("_")) handles.put(handle, id);
        nodes.put(id, Map.copyOf(node));
        if ("source_root".equals(type(node))) roots.add(id);
    }

    public void externalSource(String id) {
        external.add(id);
    }

    public void sourceAnnotation(String source, String edge) {
        retainedBytes += 112;
        annotations.computeIfAbsent(source, ignored -> new ArrayList<>()).add(edge);
    }

    List<String> annotationEdges(String root) {
        return annotations.getOrDefault(root, List.of()).stream().sorted().toList();
    }

    public void deferRoot(String id) {
        if (deferred.add(id) && !roots.contains(id)) roots.add(id);
    }

    public void addEdge(
            String source,
            String id,
            Object target,
            String role,
            String edgeType,
            String direction,
            String owner) {
        retainedBytes += 112;
        outgoing.computeIfAbsent(source, ignored -> new ArrayList<>())
                .add(
                        new Arc(
                                symbol(id),
                                target,
                                symbol(role),
                                symbol(edgeType),
                                symbol(direction),
                                symbol(owner)));
    }

    public static Map<String, Object> projectEffect(Map<String, Object> effect) {
        String key = ManagedGraph.effectKey(text(effect, "write_target"));
        if (!list(effect.get("lookup_key")).contains(key)) return null;
        var payload = obj(Json.parse(text(effect, "write_payload")));
        var set = new LinkedHashMap<>(obj(payload.get("set")));
        set.keySet().retainAll(FIELDS);
        var add = new LinkedHashMap<>(obj(payload.get("add")));
        add.keySet().retainAll(FIELDS);
        if (set.isEmpty() && add.isEmpty()) return null;
        var projected = new LinkedHashMap<>(effect);
        projected.put("lookup_key", List.of(key));
        projected.put("write_payload", Json.string(m("set", set, "add", add)));
        return projected;
    }

    public void addEffect(Map<String, Object> effect) {
        var projected = projectEffect(effect);
        if (projected == null) return;
        shareValues(projected);
        String key = ManagedGraph.effectKey(text(projected, "write_target"));
        retainedBytes += 280 + 2L * text(projected, "write_payload").length();
        effects.computeIfAbsent(key, ignored -> new ArrayList<>()).add(projected);
    }

    public void skipForeignReservations(String prefix) {
        for (var node : nodes.values())
            if ("_n2_primary_binding".equals(type(node))
                    && !us.solkirkman.jezero.config.Namespaces.owner(text(node, "concept_id"))
                            .equals(prefix)) external.add(text(node, "source_id"));
    }

    Set<String> slowRoots() {
        var result = new HashSet<>(deferred);
        outgoing.forEach(
                (source, edges) -> {
                    for (var edge : edges)
                        if (!handles.containsKey(edge.target)) external.add(source);
                });
        for (String id : external) {
            var source = node(id);
            if (source != null && source.get("n2_source_root") instanceof String)
                result.add(text(source, "n2_source_root"));
        }
        return result;
    }

    List<String> roots() {
        return roots;
    }

    @Override
    public String revision() {
        return revision;
    }

    @Override
    public Map<String, Object> node(String id) {
        return nodes.get(id);
    }

    @Override
    public List<Map<String, Object>> find(String property, String key) {
        if (!"lookup_key".equals(property))
            throw new IllegalStateException("Unexpected cold index lookup");
        return effects.getOrDefault(key, List.of());
    }

    @Override
    public List<Map<String, Object>> edges(String id, boolean out) {
        if (!out) throw new IllegalStateException("Unexpected cold index direction");
        var rows = new ArrayList<Map<String, Object>>();
        for (var edge : outgoing.getOrDefault(id, List.of())) {
            String target = handles.get(edge.target);
            if (target == null) continue;
            var props = m("edge_type", edge.edgeType);
            if (edge.direction != null) props.put("edge_direction", edge.direction);
            if (edge.owner != null) props.put("write_owner", edge.owner);
            rows.add(
                    m(
                            "id",
                            edge.id,
                            "out",
                            id,
                            "in",
                            target,
                            "label",
                            edge.role,
                            "properties",
                            props));
        }
        return rows;
    }
}
