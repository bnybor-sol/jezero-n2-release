/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;

/** Resolve caller-supplied lexical languages before admitting a new write. */
final class LexicalLanguage {
    private LexicalLanguage() {}

    static String choose(Map<String, Object> fields, String inherited) {
        if (!fields.containsKey("language")) return inherited;
        Object value = fields.get("language");
        if (!(value instanceof String)) fail("INVALID_REQUEST", "language must be a string");
        return (String) value;
    }

    static String requireLanguage(Map<String, Object> fields, String inherited) {
        String language = choose(fields, inherited);
        if (language == null || normalize(language).isEmpty())
            fail("INVALID_REQUEST", "Specify a language for lexical input (use und when unknown)");
        return language;
    }

    static List<Map<String, Object>> inheritVocabulary(Object input, String language) {
        var rows = new ArrayList<Map<String, Object>>();
        for (var term : objects(input)) {
            var row = new LinkedHashMap<>(term);
            var selected = choose(row, language);
            if (selected != null) row.put("language", selected);
            rows.add(row);
        }
        return rows;
    }

    static void validateWrite(String tool, Map<String, Object> request) {
        if (RootBatches.INSERT.equals(tool)) {
            String language = choose(request, null);
            for (var tree : objects(request.get("trees"))) validateTree(tree, language);
        } else if (RootBatches.BIND.equals(tool)) validateBinding(request, null);
    }

    static void validateTree(Map<String, Object> tree, String inherited) {
        String language = requireLanguage(tree, inherited);
        validateVocabulary(tree.getOrDefault("vocabulary", List.of()), language);
        for (var navigation : objects(tree.get("operations"))) {
            if ("pop".equals(navigation.get("op"))) continue;
            validateVocabulary(navigation.getOrDefault("vocabulary", List.of()), requireLanguage(navigation, language));
        }
    }

    private static void validateVocabulary(Object input, String language) {
        for (var term : objects(input)) requireLanguage(term, language);
    }

    static void validateBinding(Map<String, Object> request, String inherited) {
        String language = choose(request, inherited);
        if (request.containsKey("bindings")) {
            requireLanguage(request, inherited);
            return;
        }
        var declarations = new HashMap<String, String>();
        for (var definition : objects(request.getOrDefault("new_concepts", List.of()))) {
            String selected = requireLanguage(definition, language);
            declarations.put(text(definition, "ref"), selected);
            validateVocabulary(definition.getOrDefault("vocabulary", List.of()),
                    language == null ? null : selected);
        }
        for (var assignment : objects(request.get("assignments"))) {
            for (String field : List.of("selections", "synonyms"))
                for (var reference : objects(assignment.getOrDefault(field, List.of()))) {
                    String declared = declarations.get(reference.get("new_ref"));
                    requireLanguage(reference, declared != null ? declared : language);
                }
        }
    }
}
