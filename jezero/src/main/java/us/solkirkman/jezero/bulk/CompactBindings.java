/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;
import java.util.function.BiFunction;
import us.solkirkman.jezero.config.Namespaces;

/** Compile positional binding choices into the existing guarded per-source plan. */
final class CompactBindings {
    private CompactBindings() {}

    static boolean requested(Map<String, Object> request) {
        Object value = request.getOrDefault("compact", request.containsKey("bindings"));
        if (!(value instanceof Boolean)) fail("INVALID_REQUEST", "compact must be Boolean");
        return Boolean.TRUE.equals(value);
    }

    static Map<String, Object> expand(BulkGraph.Reader reader, Map<String, Object> request, long deadline) {
        return expand(request, (root, count) -> sourceOrder(reader, root, count, deadline));
    }

    static Map<String, Object> expandAcknowledged(Map<String, Object> request, List<Map<String, Object>> sources) {
        return expand(request, (root, count) -> {
            if (sources.isEmpty() || sources.size() != count || !root.equals(nodeId(sources.getFirst())))
                fail("INTEGRITY", "Binding choices do not match the acknowledged source order");
            return sources;
        });
    }

    private static Map<String, Object> expand(
            Map<String, Object> request, BiFunction<String, Integer, List<Map<String, Object>>> sourceOrder) {
        if (!request.containsKey("bindings")) return request;
        fields(request, "operation_id", "concept_contract", "source_id", "source_root_id", "language", "compact", "bindings");
        if (request.containsKey("source_id") == request.containsKey("source_root_id"))
            fail("INVALID_REQUEST", "Supply one source root ID for positional bindings");
        String root = sourceId(request, request.containsKey("source_id") ? "source_id" : "source_root_id");
        Namespaces.current().requireOwned(root);
        String language = LexicalLanguage.requireLanguage(request, null);
        var selections = list(request.get("bindings"));
        var observed = sourceOrder.apply(root, selections.size());
        var definitions = new ArrayList<Map<String, Object>>();
        var assignments = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < selections.size(); i++) {
            Object value = selections.get(i);
            if (value == null) continue;
            Map<String, Object> primary;
            if (value instanceof String id) primary = m("concept_id", id);
            else if (Boolean.TRUE.equals(value)) primary = m("source_body", true);
            else primary = obj(value);
            fields(primary, "concept_id", "source_body", "content", "node_type", "language", "relation",
                    "vocabulary", "synonyms");
            var source = observed.get(i);
            String ref = Integer.toString(i);
            var choice = compile(primary, source, language, "primary-" + ref, definitions);
            choice.put("relation", primary.getOrDefault("relation", "synonym"));
            var assignment = m("ref", ref, "source_id", nodeId(source), "selections", List.of(choice));
            if (primary.containsKey("synonyms")) {
                var synonyms = new ArrayList<Map<String, Object>>();
                int j = 0;
                for (Object alternative : list(primary.get("synonyms"))) {
                    var pick = alternative instanceof String body ? m("content", body) : obj(alternative);
                    fields(pick, "concept_id", "content", "node_type", "language", "vocabulary");
                    synonyms.add(compile(pick, source, LexicalLanguage.choose(primary, language),
                            "synonym-" + ref + "-" + j++, definitions));
                }
                assignment.put("synonyms", synonyms);
            }
            assignments.add(assignment);
        }
        return m("operation_id", request.get("operation_id"), "concept_contract", request.get("concept_contract"),
                "source_root_id", root, "language", language, "assignments", assignments, "new_concepts", definitions);
    }

    private static Map<String, Object> compile(Map<String, Object> choice, Map<String, Object> source,
                                                String inherited, String alias,
                                                List<Map<String, Object>> definitions) {
        String language = LexicalLanguage.requireLanguage(choice, inherited);
        int alternatives = 0;
        for (String field : List.of("concept_id", "content", "source_body"))
            if (choice.containsKey(field)) alternatives++;
        if (alternatives != 1 || choice.containsKey("source_body") && !Boolean.TRUE.equals(choice.get("source_body")))
            fail("INVALID_REQUEST", "Choose one concept ID, custom content, or source_body:true");
        if (choice.containsKey("concept_id")) {
            if (choice.containsKey("node_type") || choice.containsKey("vocabulary"))
                fail("INVALID_REQUEST", "An existing concept choice only accepts a language override");
            return m("concept_id", sourceId(choice, "concept_id"), "language", language);
        }
        String body = choice.containsKey("content") ? text(choice, "content") : text(source, "node_content");
        var definition = m("ref", alias, "content", body, "language", language);
        for (String field : List.of("node_type", "vocabulary"))
            if (choice.containsKey(field)) definition.put(field, choice.get(field));
        definitions.add(definition);
        return m("new_ref", alias, "language", language);
    }

    private static List<Map<String, Object>> sourceOrder(BulkGraph.Reader reader, String root, int entries,
                                                          long deadline) {
        var nodes = new HashMap<String, Map<String, Object>>();
        var childIds = new HashMap<String, List<String>>();
        record ParentLink(String parent, String link) {}
        var level = List.of(root);
        reader.prefetchIncidence(level);
        while (!level.isEmpty()) {
            deadline(deadline);
            if (level.size() > entries - nodes.size())
                fail("INVALID_REQUEST", "bindings must have one slot per source node");
            var childLinks = new LinkedHashMap<String, List<String>>();
            for (String id : level) {
                var node = id.equals(root) ? require(reader, id, "source_root")
                        : require(reader, id, "source_branch", "source_leaf");
                if (nodes.putIfAbsent(id, node) != null)
                    fail("INTEGRITY", "Cycle or duplicate child in source tree");
                if (!root.equals(SourceLifecycle.root(reader, node)))
                    fail("INTEGRITY", "Source child belongs to another root");
                if (id.equals(root)) SourceLifecycle.published(reader, node);
                childLinks.put(id, reader.edges(id, true).stream()
                        .filter(edge -> "source_edge".equals(edge.get("label"))
                                || "source_edge".equals(obj(edge.get("properties")).get("edge_type")))
                        .map(edge -> text(edge, "in")).toList());
            }
            reader.prefetchIncidence(childLinks.values().stream().flatMap(List::stream).distinct().toList());
            var parents = new LinkedHashMap<String, ParentLink>();
            for (var entry : childLinks.entrySet()) {
                String id = entry.getKey();
                var children = new TreeMap<Long, String>();
                for (String linkId : entry.getValue()) {
                    var link = require(reader, linkId, "source_edge");
                    var outgoing = reader.edges(linkId, true);
                    if (outgoing.size() != 1) fail("INTEGRITY", "Source link does not have one child");
                    String child = text(outgoing.getFirst(), "in");
                    if (parents.putIfAbsent(child, new ParentLink(id, linkId)) != null)
                        fail("INTEGRITY", "Cycle or duplicate child in source tree");
                    if (children.putIfAbsent(sourceIndex(link.get("source_index")), child) != null)
                        fail("INTEGRITY", "Duplicate source sibling index");
                }
                if ("source_leaf".equals(type(nodes.get(id))) && !children.isEmpty())
                    fail("WRONG_TYPE", "Source leaf has decomposition children");
                childIds.put(id, List.copyOf(children.values()));
            }
            level = List.copyOf(parents.keySet());
            reader.prefetchIncidence(level);
            for (var entry : parents.entrySet()) {
                var ascent = BulkTopology.parents(reader, entry.getKey(), "source_edge");
                if (ascent.size() != 1 || !entry.getValue().parent().equals(ascent.getFirst().get("to"))
                        || !entry.getValue().link().equals(ascent.getFirst().get("witness")))
                    fail("INTEGRITY", "Source child has a different parent link");
            }
        }
        if (nodes.size() != entries) fail("INVALID_REQUEST", "bindings must have one slot per source node");
        var ordered = new ArrayList<Map<String, Object>>(entries);
        var pending = new ArrayDeque<String>();
        pending.push(root);
        while (!pending.isEmpty()) {
            String id = pending.pop();
            ordered.add(nodes.get(id));
            childIds.get(id).reversed().forEach(pending::push);
        }
        return ordered;
    }
}
