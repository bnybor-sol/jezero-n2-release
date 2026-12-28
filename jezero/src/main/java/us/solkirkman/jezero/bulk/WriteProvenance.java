// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Robyn Kirkman
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

public final class WriteProvenance {
    public static final String TOOL = "get_source_attribution";
    public static final String PRINCIPAL = "writer_principal";
    static final String ASSERTION_WRITERS = "n2_assertion_writers";
    private static final Set<String> PUBLIC_VERTICES = Set.of(
            "source_root", "source_branch", "source_leaf", "source_edge", "concept_leaf", "concept_branch");
    private static final Set<String> PUBLIC_EDGES = Set.of("source_edge", "synonym", "antonym",
            "composition", "category", "ordering");

    private WriteProvenance() {}

    static void stamp(Map<String, Object> properties, String principal) {
        if (principal == null) return;
        properties.put(PRINCIPAL, principal);
    }

    static Map<String, Object> sourceResult(String id, Map<String, Object> root) {
        var result = m("source_id", id, "text", text(root, "node_content"));
        String writer = writerPrincipal(id, root);
        if (writer != null) result.put(PRINCIPAL, writer);
        var identity = SourceIdentity.stored(root);
        Object origin = identity != null && identity.get("source_metadata") instanceof Map<?, ?> metadata
                ? metadata.get("content_origin") : null;
        result.put("source_locator", origin instanceof Map<?, ?> fields ? fields.get("locator") : null);
        result.put("original_author", identity == null ? null : identity.get("original_author"));
        result.put("original_timestamp", identity == null ? null : identity.get("original_timestamp"));
        return result;
    }

    private static String writerPrincipal(String id, Map<String, Object> properties) {
        return validateWriter(id, properties.get(PRINCIPAL));
    }

    private static String validateWriter(String id, Object principal) {
        if (principal == null) return null;
        if (!(principal instanceof String hash) || !SourceIds.canonical(hash)
                || !Namespaces.owner(id).equals(Namespaces.owner(hash))) {
            fail("INTEGRITY", "Invalid source writer attribution");
        }
        return (String) principal;
    }

    public static Map<String, Object> schema() {
        var string = m("type", "string", "minLength", 1);
        var element = m("type", "object", "properties", m("id", string,
                        "kind", m("enum", List.of("vertex", "edge"))),
                "required", List.of("id", "kind"), "additionalProperties", false);
        return m("type", "object", "properties", m("namespace", string,
                        "elements", m("type", "array", "minItems", 1, "items", element)),
                "required", List.of("elements"), "additionalProperties", false);
    }

    static Map<String, Object> read(BulkGraph.Reader reader, Map<String, Object> request) {
        fields(request, "elements");
        var elements = objects(request.get("elements"));
        if (elements.isEmpty()) fail("INVALID_REQUEST", "Select at least one element ID");
        var records = new ArrayList<Map<String, Object>>();
        for (var element : elements) {
            fields(element, "id", "kind");
            String id = sourceId(element, "id"), kind = text(element, "kind");
            if (!Set.of("vertex", "edge").contains(kind)) fail("INVALID_REQUEST", "Unknown element kind");
            var row = m("id", id, "kind", kind, "status", "missing_or_forbidden");
            var properties = Namespaces.current().readable(id) ? visible(reader, id, kind) : null;
            if (properties != null) {
                String writer = writerPrincipal(id, properties);
                if ("edge".equals(kind) && "concept_synonym".equals(properties.get("n2_relation_kind"))) {
                    var writers = new TreeSet<String>();
                    if (writer != null) writers.add(writer);
                    if (properties.get(ASSERTION_WRITERS) instanceof String legacyWriters)
                        for (Object legacyWriter : list(Json.parse(legacyWriters)))
                            writers.add(validateWriter(id, legacyWriter));
                    for (var assertion : Bindings.assertions(m("properties", properties))) {
                        String author = writerPrincipal(id, assertion);
                        if (author != null) writers.add(author);
                    }
                    row.put("writer_principals", new ArrayList<>(writers));
                    if (writer == null && writers.size() == 1) writer = writers.first();
                    row.put("status", writers.isEmpty() ? "unattributed" : "attributed");
                } else row.put("status", writer == null ? "unattributed" : "attributed");
                if (writer != null) row.put(PRINCIPAL, writer);
                if ("vertex".equals(kind) && "source_edge".equals(properties.get("node_type"))) {
                    var incident = new ArrayList<String>();
                    for (boolean outgoing : List.of(false, true)) {
                        for (var edge : reader.edges(id, outgoing)) {
                            if ("source_edge".equals(edge.get("label"))) incident.add(text(edge, "id"));
                        }
                    }
                    row.put("source_edge_ids", incident.stream().distinct().sorted().toList());
                }
            }
            records.add(row);
        }
        return m("contract", CONTRACT, "api_revision", API_REVISION, "status", "complete", "records", records);
    }

    private static Map<String, Object> visible(BulkGraph.Reader reader, String id, String kind) {
        Map<String, Object> properties;
        if ("edge".equals(kind)) {
            var edge = reader.edge(id);
            properties = edge != null && PUBLIC_EDGES.contains(edge.get("label"))
                    ? obj(edge.get("properties")) : null;
        } else {
            var vertex = reader.node(id);
            properties = vertex != null && PUBLIC_VERTICES.contains(type(vertex)) ? vertex : null;
        }
        if (properties != null && properties.get("n2_source_root") instanceof String root) {
            var marker = reader.node(SourceIds.marker(root));
            if (marker == null || !"complete".equals(marker.get("lifecycle"))) return null;
        }
        return properties;
    }
}
