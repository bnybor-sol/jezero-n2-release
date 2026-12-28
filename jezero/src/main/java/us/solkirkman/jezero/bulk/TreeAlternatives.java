/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;
import us.solkirkman.jezero.config.Namespaces;

/** Plans query-time alternatives without changing the graph or the matcher’s relationship rules. */
final class TreeAlternatives {
    private TreeAlternatives() {}

    record Plan(List<Map<String, Object>> normal, List<Map<String, Object>> variants, String resource) {}

    static Plan prepare(BulkGraph.Reader reader, List<Map<String, Object>> program, int result,
                        boolean antonyms, OfflineThesaurus.Index thesaurus, boolean occurrenceSensitive) {
        var normal = new ArrayList<>(program);
        var variants = new ArrayList<Map<String, Object>>();
        var signatures = new HashSet<String>();
        var graphAntonyms = new HashMap<String, Map<String, String>>();
        var dictionarySynonyms = new HashMap<String, Set<String>>();
        var dictionaryAntonyms = new HashMap<String, Set<String>>();
        for (int i = 0; i < program.size(); i++) {
            var step = program.get(i);
            if (!(step.get("anchor") instanceof String anchor)) continue;
            if (thesaurus != null && !Boolean.FALSE.equals(step.get("follow_synonyms"))) {
                var synonyms = dictionarySynonyms.computeIfAbsent(anchor,
                        id -> dictionary(reader, thesaurus, id, false));
                if (!synonyms.isEmpty()) {
                    var expanded = new LinkedHashMap<>(step);
                    expanded.put("dictionary_synonyms", List.copyOf(synonyms));
                    normal.set(i, expanded);
                }
            }
            if (!antonyms || !Boolean.TRUE.equals(step.get("eligible"))) continue;
            var edges = graphAntonyms.computeIfAbsent(anchor, id -> explicitAntonyms(reader, id));
            var lexical = thesaurus == null ? Set.<String>of() : dictionaryAntonyms.computeIfAbsent(anchor,
                    id -> dictionary(reader, thesaurus, id, true));
            var targets = new TreeSet<>(edges.keySet());
            targets.addAll(lexical);
            for (String target : targets) {
                if (!occurrenceSensitive && !signatures.add(signature(program, result, i, target))) continue;
                var evidence = m("path", step.get("path"), "from_concept_id", anchor, "to_concept_id", target);
                if (edges.containsKey(target)) evidence.put("antonym_edge_id", edges.get(target));
                if (lexical.contains(target)) evidence.put("thesaurus_resource", thesaurus.resource());
                variants.add(m("step", i, "target", target, "evidence", evidence));
            }
        }
        return new Plan(normal, variants, thesaurus == null ? null : thesaurus.resource());
    }

    static List<Map<String, Object>> substitute(List<Map<String, Object>> program, Map<String, Object> variant) {
        int index = ((Number) variant.get("step")).intValue();
        var steps = new ArrayList<>(program);
        var replacement = new LinkedHashMap<>(steps.get(index));
        replacement.put("anchor", text(variant, "target"));
        steps.set(index, replacement);
        return steps;
    }

    private static Map<String, String> explicitAntonyms(BulkGraph.Reader reader, String anchor) {
        var targets = new TreeMap<String, String>();
        for (var edge : reader.edgesByFamily(anchor, true, "antonym")) {
            var properties = obj(edge.get("properties"));
            if (!"antonym".equals(edge.get("label")) || !"antonym".equals(properties.get("edge_type"))
                    || Boolean.TRUE.equals(properties.get("historical"))) continue;
            String to = text(edge, "in"), id = text(edge, "id");
            if (anchor.equals(to) || !anchor.equals(edge.get("out")) || !Namespaces.current().readable(to)
                    || !Namespaces.current().readable(id)) continue;
            var concept = reader.node(to);
            if (!Bindings.concept(concept)) continue;
            TypedConcepts.validateMetadata(concept);
            TypedIds.verifyConcept(concept);
            targets.merge(to, id, (a, b) -> a.compareTo(b) <= 0 ? a : b);
        }
        return targets;
    }

    private static Set<String> dictionary(BulkGraph.Reader reader, OfflineThesaurus.Index thesaurus,
                                          String anchor, boolean contrast) {
        var concept = reader.node(anchor);
        String language = (String) concept.getOrDefault("concept_language", "");
        String normalized = normalize(language);
        if (!normalized.equals("en") && !normalized.startsWith("en-")) return Set.of();
        var languages = normalized.equals("en") ? List.of(language) : List.of(language, "en");
        var entries = thesaurus.entries(text(concept, "node_content"), contrast);
        var lookups = entries.stream().flatMap(term -> languages.stream().map(tag -> termKey(term, tag))).toList();
        reader.prefetch(List.of(), List.of(), lookups);
        var targets = new TreeSet<String>();
        for (String term : entries)
            for (String tag : languages)
                targets.addAll(CandidateLookup.exactSynonyms(reader, term, tag));
        targets.remove(anchor);
        return targets;
    }

    /** Canonicalize commutative sibling constraints while retaining branch roles and exclusions. */
    private static String signature(List<Map<String, Object>> program, int index, int replaced, String target) {
        var step = program.get(index);
        if (step.containsKey("anchor"))
            return hash(List.of("anchor", index == replaced ? target : step.get("anchor"),
                    !Boolean.FALSE.equals(step.get("follow_synonyms"))));
        if (Set.of("group", "phrase_roots").contains(step.get("kind"))) {
            var branches = new TreeSet<String>();
            for (var branch : objects(step.get("branches")))
                branches.add(hash(List.of(branch.get("exclude"), branch.get("contextual"),
                        signature(program, ((Number) branch.get("step")).intValue(), replaced, target))));
            return hash(List.of(step.get("kind"), step.get("mode"), step.get("type"), List.copyOf(branches)));
        }
        var shape = new LinkedHashMap<>(step);
        int child = ((Number) shape.remove("child")).intValue();
        // This filter is derived from the group and does not change its meaning.
        shape.remove("source_seed_roots");
        shape.put("child", signature(program, child, replaced, target));
        return hash(shape);
    }
}
