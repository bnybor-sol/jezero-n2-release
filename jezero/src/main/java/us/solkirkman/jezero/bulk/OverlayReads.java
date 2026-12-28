/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;

import java.util.List;
import java.util.Map;
import java.util.Set;

/** Read-only projections of the exporting installation's published graph. */
final class OverlayReads {
    private static final Set<String> TYPES = Set.of("source_root", "source_branch", "source_leaf", "source_edge",
            "concept_leaf", "concept_branch", "_n2_source_tree", "_n2_primary_binding", "_n2_vocabulary_assertion",
            "_n2_synonym_identity");

    private OverlayReads() {}

    static Map<String, Object> read(BulkGraph.Reader reader, Map<String, Object> request) {
        return read(reader, request, Set.of());
    }

    static Map<String, Object> read(BulkGraph.Reader reader, Map<String, Object> request,
                                    Set<String> endpointNamespaces) {
        String operation = text(request, "operation");
        List<Map<String, Object>> records = switch (operation) {
            case "boundary" -> {
                fields(request, "operation");
                yield List.of(m("boolean_recall_paging", true, "outgoing_recall_paging",
                                        true,
                                        "concept_only_paging",
                                        true, "fenced_edge_exports", true, "scope_recheck", true));
            }
            case "node" -> {
                fields(request, "operation", "id", "include_root_text", "boolean_recall");
                String id = sourceId(request, "id");
                if (!Namespaces.current().owned(id) || !(request.get("include_root_text") instanceof Boolean))
                    fail("INVALID_REQUEST", "Invalid graph node selection");
                var node = visible(reader, reader.node(id));
                yield node == null ? List.of() : List.of(node);
            }
            case "edge", "edges" -> {
                String id = sourceId(request, "id");
                boolean direct = operation.equals("edge");
                if (!Namespaces.current().owned(id) && (direct || !endpointNamespaces.contains(Namespaces.owner(id))))
                    fail("INVALID_REQUEST", "Invalid graph edge selection");
                if (direct) {
                    fields(request, "operation", "id");
                    var edge = reader.edge(id);
                    yield visibleEdge(reader, edge, endpointNamespaces) ? List.of(edge) : List.of();
                }
                fields(request, "operation", "id", "outgoing", "boolean_recall", "after", "limit",
                                "concepts_only");
                if (!(request.get("outgoing") instanceof Boolean)) fail("INVALID_REQUEST", "Missing direction");
                if (request.containsKey("limit") || request.containsKey("after")) {
                    if (!Boolean.TRUE.equals(request.get("boolean_recall"))
                            || !(request.get("after") instanceof String)
                            || !(request.get("limit") instanceof Integer limit) || limit < 1 || limit > 512)
                        fail("INVALID_REQUEST", "Invalid recall edge page");
                    var page = reader.recallPage(id, Boolean.TRUE.equals(request.get("outgoing")), (String) request.get("after"),
                            ((Number) request.get("limit")).intValue(),
                                            Boolean.TRUE.equals(request.get("concepts_only")));
                    yield List.of(m("edges", page.edges().stream().filter(edge -> visibleEdge(reader, edge, endpointNamespaces)).toList(),
                            "after", page.after()));
                }
                yield reader.edges(id, Boolean.TRUE.equals(request.get("outgoing"))).stream()
                        .filter(edge -> visibleEdge(reader, edge, endpointNamespaces)).toList();
            }
            case "find" -> {
                fields(request, "operation", "property", "value");
                String property = text(request, "property");
                if (!Set.of("lookup_key", "node_id").contains(property))
                    fail("INVALID_REQUEST", "Unindexed graph selection");
                yield reader.find(property, text(request, "value")).stream()
                        .map(row -> visible(reader, row)).filter(java.util.Objects::nonNull).toList();
            }
            case "roots" -> {
                fields(request, "operation", "after", "limit");
                if (!(request.get("after") instanceof String)
                        || !(request.get("limit") instanceof Number limit)
                        || limit.longValue() < 1 || limit.longValue() > 512)
                    fail("INVALID_REQUEST", "Invalid root scan");
                yield reader.rootIdsAfter((String) request.get("after"), ((Number) request.get("limit")).intValue())
                        .stream().map(id -> m("id", id)).toList();
            }
            default -> throw new Failure("INVALID_REQUEST", "Unknown graph selection");
        };
        return m("revision", reader.revision(), "records", records);
    }

    private static Map<String, Object> visible(BulkGraph.Reader reader, Map<String, Object> node) {
        if (node == null || !Namespaces.current().owned(nodeId(node)) || !TYPES.contains(type(node))) return null;
        if (Set.of("source_root", "source_branch", "source_leaf", "source_edge").contains(type(node))) {
            var marker = reader.node(SourceIds.marker(SourceLifecycle.root(reader, node)));
            if (marker == null || !"complete".equals(marker.get("lifecycle"))) return null;
        }
        return node;
    }

    private static boolean visibleEdge(BulkGraph.Reader reader, Map<String, Object> edge,
                                       Set<String> endpointNamespaces) {
        return edge != null && Namespaces.current().owned(text(edge, "id"))
                && visibleEndpoint(reader, text(edge, "out"), endpointNamespaces)
                && visibleEndpoint(reader, text(edge, "in"), endpointNamespaces);
    }

    private static boolean visibleEndpoint(BulkGraph.Reader reader, String id, Set<String> endpointNamespaces) {
        return endpointNamespaces.contains(Namespaces.owner(id)) || visible(reader, reader.node(id)) != null;
    }
}
