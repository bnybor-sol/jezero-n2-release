/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.math.BigDecimal;
import java.util.*;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

/** Compiles the nested authoring form to the existing tree and binding inputs. */
final class NestedIngestion {
    private record Node(Object value, String path, String parent, String navigation) {}
    private record Ascend() {}

    static Map<String, Object> schema(Map<String, Object> namespace) {
        var string = m("type", "string", "minLength", 1);
        var choice = m("oneOf", List.of(string, m("type", "object", "additionalProperties", false,
                "properties", m("content", string, "concept_id", string, "language", string,
                        "node_type", m("enum", List.of("concept_leaf", "concept_branch"))),
                "oneOf", List.of(m("required", List.of("content")), m("required", List.of("concept_id"))))));
        var child = m("type", "object", "additionalProperties", false, "required", List.of("quote"),
                "properties", m("quote", string, "occurrence", m("type", "integer", "minimum", 1),
                        "is", choice, "also", m("type", "array", "items", choice),
                        "parts", m("type", "array", "items", m("$ref", "#/$defs/part"))));
        var root = RootBatches.itemSchema(m("ref", string, "language", string, "text", string,
                "source_metadata", SourceMetadata.fieldsSchema(false), SourceVersions.REPLACES, string,
                "is", choice, "also", m("type", "array", "items", choice),
                "parts", m("type", "array", "minItems", 1, "items", m("$ref", "#/$defs/part"))),
                "ref", "text", "is", "parts");
        var id = m("type", "string", "minLength", 1);
        return m("type", "object", "$defs", m("part", child), "oneOf", List.of(
                RootBatches.itemSchema(m("namespace", namespace, "batch_id", id, "language", string,
                        "roots", m("type", "array", "minItems", 1, "items", root,
                                "description", "Supply exactly one root for a new ingestion request.")),
                        "batch_id", "language", "roots"),
                RootBatches.itemSchema(m("namespace", namespace, "batch_id", id, "status", m("const", true)),
                        "batch_id", "status"),
                RootBatches.itemSchema(m("namespace", namespace, "batch_id", id, "resume", m("const", true)),
                        "batch_id", "resume"),
                RootBatches.itemSchema(m("namespace", namespace, "cursor", string), "cursor")));
    }

    static List<Map<String, Object>> prepare(Map<String, Object> request,
                                             String principal, java.time.Instant acceptedAt) {
        String language = LexicalLanguage.requireLanguage(request, null);
        var roots = objects(request.get("roots"));
        if (roots.isEmpty()) fail("INVALID_REQUEST", "At least one root is required");
        var refs = new HashSet<String>();
        var ids = new HashSet<String>();
        var items = new ArrayList<Map<String, Object>>();
        var identities = new ArrayList<String>();
        for (var root : roots) {
            String ref = text(root, "ref");
            SourceIds.unicode(ref);
            if (!refs.add(ref)) fail("INVALID_REQUEST", "Duplicate root ref: " + ref);
            String identity = null, id = null;
            try {
                identity = SourceIdentity.freeze(root, principal, acceptedAt);
                id = SourceIdentity.root(text(root, "text"), identity);
            } catch (Failure invalid) {
                // Invalid text or provenance is reported with the root's other diagnostics.
            }
            if (id != null && !ids.add(id)) fail("DUPLICATE_ROOT", "A batch may select each root once");
            identities.add(identity);
            items.add(m("ref", ref, "source_id", id));
        }
        for (int i = 0; i < roots.size(); i++) {
            var item = items.get(i);
            var root = roots.get(i);
            var diagnostics = new ArrayList<Map<String, Object>>();
            var path = "/roots/" + i;
            try {
                prepareRoot(root, path, language, Long.MAX_VALUE,
                        item, diagnostics);
                if (diagnostics.isEmpty()) {
                    var tree = obj(obj(item.get("input")).get("tree"));
                    tree.put(SourceIdentity.FIELD, identities.get(i));
                }
            } catch (Failure failure) {
                diagnostic(diagnostics, path, failure, root);
            }
            if (!diagnostics.isEmpty()) {
                item.remove("input");
                var error = RootBatches.error("INVALID_TREE", "Nested root failed validation");
                error.put("effects", "none");
                error.put("diagnostics", diagnostics);
                item.put("error", error);
            }
        }
        return items;
    }

    private static void prepareRoot(Map<String, Object> root, String path, String language,
                                    long end, Map<String, Object> item,
                                    List<Map<String, Object>> diagnostics) {
        fields(root, "ref", "language", "text", "source_metadata", "is", "also", "parts", SourceVersions.REPLACES);
        String predecessor = root.containsKey(SourceVersions.REPLACES)
                ? sourceId(root, SourceVersions.REPLACES) : null;
        if (predecessor != null) Namespaces.current().requireOwned(predecessor);
        SourceMetadata.validateInsert(root);
        String effectiveLanguage = LexicalLanguage.requireLanguage(root, language);
        String body = text(root, "text");
        SourceIds.unicode(body);
        var children = list(root.get("parts"));
        if (children.isEmpty()) fail("INVALID_TREE", "Supply at least one part");
        var operations = new ArrayList<Map<String, Object>>();
        var bindings = new ArrayList<Map<String, Object>>();
        try {
            bindings.add(binding(root, effectiveLanguage, true));
        } catch (Failure failure) {
            diagnostic(diagnostics, path, failure, Map.of());
        }

        var pending = new ArrayDeque<Object>();
        schedule(pending, children, path, body);
        while (!pending.isEmpty()) {
            deadline(end);
            Object work = pending.pop();
            if (work instanceof Ascend) {
                operations.add(m("op", "pop"));
                continue;
            }
            var node = (Node) work;
            Map<String, Object> part = Map.of();
            List<Object> parts;
            String slice;
            try {
                part = obj(node.value());
                fields(part, "quote", "occurrence", "is", "also", "parts");
                parts = list(part.getOrDefault("parts", List.of()));
                slice = locate(part, node.parent(), end);
                if (trim(slice).isEmpty() || (parts.isEmpty() && punctuationOnly(trim(slice))))
                    fail("INVALID_TREE", "Part has no usable source body");
            } catch (Failure failure) {
                diagnostic(diagnostics, node.path(), failure, part);
                continue;
            }
            try {
                bindings.add(binding(part, effectiveLanguage, !parts.isEmpty()));
            } catch (Failure failure) {
                diagnostic(diagnostics, node.path(), failure, Map.of());
            }
            operations.add(m("op", node.navigation(), "content", slice));
            if (!parts.isEmpty()) schedule(pending, parts, node.path(), slice);
        }
        if (!diagnostics.isEmpty()) return;
        var tree = m("tree_ref", root.get("ref"), "content", body, "operations", operations,
                "language", effectiveLanguage);
        var input = m("tree", tree, "bindings", bindings);
        if (predecessor != null) input.put(SourceVersions.REPLACES, predecessor);
        if (root.containsKey(SourceMetadata.INSERT_FIELD))
            input.put(SourceMetadata.INSERT_FIELD, root.get(SourceMetadata.INSERT_FIELD));
        item.put("input", input);
    }

    private static void schedule(ArrayDeque<Object> pending, List<Object> children, String path,
                                 String parent) {
        pending.push(new Ascend());
        for (int i = children.size() - 1; i >= 0; i--)
            pending.push(new Node(children.get(i), path + "/parts/" + i, parent,
                    i == 0 ? "push" : "sibling"));
    }

    private static String locate(Map<String, Object> part, String parent, long end) {
        if (!(part.get("quote") instanceof String quote) || quote.isEmpty())
            fail("MISSING_QUOTE", "Supply a nonempty exact quote");
        String quote = (String) part.get("quote");
        SourceIds.unicode(quote);
        int selected = 0;
        if (part.containsKey("occurrence")) {
            if (!(part.get("occurrence") instanceof Number number))
                fail("INVALID_OCCURRENCE", "Occurrence must be a positive integer");
            try {
                selected = new BigDecimal(part.get("occurrence").toString()).intValueExact();
            } catch (IllegalArgumentException | ArithmeticException bad) {
                fail("INVALID_OCCURRENCE", "Occurrence must be a positive integer");
            }
            if (selected < 1) fail("INVALID_OCCURRENCE", "Occurrence must be a positive integer");
        }
        int match = parent.indexOf(quote);
        if (match < 0) fail("QUOTE_NOT_FOUND", "Quote is absent from its parent");
        if (selected == 0) {
            if (parent.indexOf(quote, match + 1) >= 0)
                fail("AMBIGUOUS_QUOTE", "Quote matches more than once in its parent");
        } else {
            for (int i = 1; i < selected; i++) {
                deadline(end);
                match = parent.indexOf(quote, match + 1);
                if (match < 0) fail("OCCURRENCE_OUT_OF_RANGE", "Requested occurrence is absent from its parent");
            }
        }
        return parent.substring(match, match + quote.length());
    }

    private static Map<String, Object> binding(Map<String, Object> node, String language, boolean explicit) {
        Map<String, Object> primary;
        if (node.containsKey("is")) primary = concept(node.get("is"), language);
        else {
            if (explicit) fail("MISSING_CONCEPT", "Root and branch parts require an explicit concept");
            primary = m("source_body", true);
        }
        if (node.containsKey("also")) {
            String inherited = LexicalLanguage.requireLanguage(primary, language);
            primary.put("synonyms", list(node.get("also")).stream().map(value -> concept(value, inherited)).toList());
        }
        return primary;
    }

    private static Map<String, Object> concept(Object choice, String inherited) {
        var concept = choice instanceof String s ? m("content", s) : new LinkedHashMap<>(obj(choice));
        fields(concept, "content", "concept_id", "language", "node_type");
        LexicalLanguage.requireLanguage(concept, inherited);
        if (concept.containsKey("content") == concept.containsKey("concept_id"))
            fail("INVALID_CONCEPT", "Choose one concept body or qualified concept ID");
        if (concept.containsKey("concept_id")) {
            if (!Namespaces.current().readable(sourceId(concept, "concept_id")))
                fail("NAMESPACE_DENIED", "Select a readable concept namespace");
            if (concept.containsKey("node_type")) fail("INVALID_CONCEPT", "Existing concepts have a fixed type");
        } else {
            SourceIds.unicode(text(concept, "content"));
            var type = concept.getOrDefault("node_type", "concept_leaf");
            if (!"concept_leaf".equals(type) && !"concept_branch".equals(type))
                fail("INVALID_CONCEPT", "Expected a concept_leaf or concept_branch");
        }
        return concept;
    }

    private static void diagnostic(List<Map<String, Object>> diagnostics, String path, Failure failure,
                                   Map<String, Object> part) {
        var diagnostic = m("path", path, "code", failure.code, "message", failure.getMessage());
        if (part.containsKey("parts") && part.get("parts") instanceof List<?> children && !children.isEmpty())
            diagnostic.put("descendants_skipped", true);
        diagnostics.add(diagnostic);
    }

    static Map<String, Object> pageError(Map<String, Object> error, String cursor, int bytes) {
        if (!error.containsKey("diagnostics")) return error;
        var diagnostics = list(error.get("diagnostics"));
        int start = cursor == null ? 0 : Integer.parseInt(cursor);
        int end = start;
        int size = 512;
        while (end < diagnostics.size()) {
            int length = Json.bytes(diagnostics.get(end)) + 1;
            if (end != start && size + length > bytes) break;
            size += length;
            end++;
        }
        var page = new LinkedHashMap<>(error);
        page.put("diagnostics", diagnostics.subList(start, end));
        if (end < diagnostics.size()) page.put("next_cursor", Integer.toString(end));
        return page;
    }

}
