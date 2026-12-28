/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;

/** Weights apply per concept transition. Distinct bound concepts contribute once per root. */
final class RecallScoring {
    record Policy(
            double synonym,
            double category,
            double composition,
            double cooccurrence,
            double threshold,
            double epsilon,
            double hubFraction) {
        static Policy from(Properties properties) {
            return new Policy(
                    setting(properties, "synonym", .9),
                    setting(properties, "category", .8),
                    setting(properties, "composition", .8),
                    setting(properties, "cooccurrence", .35),
                    setting(properties, "threshold", .15),
                    setting(properties, "epsilon", .005),
                    setting(properties, "hub-fraction", .9));
        }

        private static double setting(Properties p, String name, double fallback) {
            double value =
                    Double.parseDouble(
                            p.getProperty("bulk.recall." + name, Double.toString(fallback)));
            if (!(value > 0 && value <= 1))
                throw new IllegalArgumentException("Invalid recall " + name);
            return value;
        }

        Map<String, Object> describe() {
            return m(
                    "synonym",
                    synonym,
                    "category",
                    category,
                    "composition",
                    composition,
                    "cooccurrence",
                    cooccurrence,
                    "threshold",
                    threshold,
                    "epsilon",
                    epsilon,
                    "hub_fraction",
                    hubFraction,
                    "max_cooccurrence_steps",
                    1);
        }
    }

    record Step(String to, String kind, double factor, String witness) {}

    /** All memberships and frequencies come from the same published, visible root inventory. */
    static final class Corpus {
        final NavigableMap<String, Map<String, String>> conceptsByRoot = new TreeMap<>();
        final Map<String, NavigableMap<String, String>> rootsByConcept = new HashMap<>();

        final Map<String, Integer> provenance = new HashMap<>();
        private final Map<String, Set<String>> provenanceByRoot = new HashMap<>();
        private final Map<String, Map<String, String>> effectiveByRoot = new HashMap<>();
        private final Map<String, Set<String>> annotationOnly = new HashMap<>();
        private final Map<String, Map<String, List<Map<String, Object>>>> annotations =
                new HashMap<>();
        private Set<String> copiedPostings;

        /** Preserve the published view for readers. Only postings changed by this refresh are copied. */
        Corpus forUpdate() {
            var update = new Corpus();
            update.conceptsByRoot.putAll(conceptsByRoot);
            update.rootsByConcept.putAll(rootsByConcept);
            update.provenance.putAll(provenance);
            update.provenanceByRoot.putAll(provenanceByRoot);
            update.effectiveByRoot.putAll(effectiveByRoot);
            update.annotationOnly.putAll(annotationOnly);
            update.annotations.putAll(annotations);
            update.copiedPostings = new HashSet<>();
            return update;
        }

        private void editPosting(String concept) {
            if (copiedPostings != null && copiedPostings.add(concept)) {
                rootsByConcept.computeIfPresent(concept, (key, posting) -> new TreeMap<>(posting));
                annotationOnly.computeIfPresent(concept, (key, roots) -> new HashSet<>(roots));
            }
        }

        void add(String root, Map<String, String> bindings, List<Map<String, Object>> facts) {
            conceptsByRoot.put(root, bindings);
            bindings.forEach(
                    (concept, source) -> {
                        editPosting(concept);
                        rootsByConcept
                                .computeIfAbsent(concept, k -> new TreeMap<>())
                                    .put(root, source);
                    });
            for (var fact : facts) {
                String concept = text(fact, "concept_id");
                if ("provenance_concept".equals(fact.get("role"))) {
                    if (provenanceByRoot.computeIfAbsent(root, key -> new HashSet<>()).add(concept))
                        provenance.merge(concept, 1, Integer::sum);
                    continue;
                }
                editPosting(concept);
                var posting = rootsByConcept.computeIfAbsent(concept, k -> new TreeMap<>());
                if (posting.putIfAbsent(root, root) == null)
                    annotationOnly.computeIfAbsent(concept, key -> new HashSet<>()).add(root);
                effectiveByRoot
                        .computeIfAbsent(root, k -> new TreeMap<>(bindings))
                        .putIfAbsent(concept, root);
                annotations
                        .computeIfAbsent(root, k -> new HashMap<>())
                        .computeIfAbsent(concept, k -> new ArrayList<>())
                        .add(fact);
            }
        }

        void remove(String root) {
            for (String concept : bindings(root).keySet()) {
                editPosting(concept);
                var posting = rootsByConcept.get(concept);
                posting.remove(root);
                if (posting.isEmpty()) rootsByConcept.remove(concept);
                var extra = annotationOnly.get(concept);
                if (extra != null && extra.remove(root) && extra.isEmpty()) annotationOnly.remove(concept);
            }
            var origins = provenanceByRoot.remove(root);
            if (origins != null)
                for (String concept : origins)
                    provenance.computeIfPresent(concept, (key, count) -> count == 1 ? null : count - 1);
            conceptsByRoot.remove(root);
            effectiveByRoot.remove(root);
            annotations.remove(root);
        }

        Map<String, String> bindings(String root) {
            return effectiveByRoot.getOrDefault(root, conceptsByRoot.getOrDefault(root, Map.of()));
        }

        List<Map<String, Object>> annotations(String root, String concept) {
            return annotations.getOrDefault(root, Map.of()).getOrDefault(concept, List.of());
        }

        NavigableMap<String, String> roots(String concept) {
            return rootsByConcept.getOrDefault(concept, Collections.emptyNavigableMap());
        }

        int primaryFrequency(String concept) {
            return roots(concept).size() - annotationOnly.getOrDefault(concept, Set.of()).size();
        }

        double compositionFactor(String whole, Policy policy) {
            return policy.composition() / Math.max(1, primaryFrequency(whole));
        }

        List<Step> cooccurring(String concept, Policy p, double strength) {
            var roots = roots(concept);
            var excluded = annotationOnly.getOrDefault(concept, Set.of());
            int primaryCount = roots.size() - excluded.size();
            int total = conceptsByRoot.size();
            if (provenance.containsKey(concept)
                    || total < 2
                    || primaryCount == 0
                    || primaryCount >= total * p.hubFraction
                    || strength * p.cooccurrence < p.epsilon) return List.of();
            var frequencies = new TreeMap<String, Integer>();
            var witnesses = new HashMap<String, String>();
            for (String root : roots.keySet()) {
                if (excluded.contains(root)) continue;
                for (String other : conceptsByRoot.get(root).keySet()) {
                    if (other.equals(concept) || provenance.containsKey(other)) continue;
                    frequencies.merge(other, 1, Integer::sum);
                    witnesses.putIfAbsent(other, root);
                }
            }
            var output = new ArrayList<Step>();
            frequencies.forEach(
                    (other, shared) -> {
                        int frequency = primaryFrequency(other);
                        if (frequency >= total * p.hubFraction) return;
                        double conditional = (double) shared / primaryCount;
                        double idf =
                                StrictMath.log((double) total / frequency) / StrictMath.log(total);
                        double factor = p.cooccurrence * conditional * idf * Math.min(1.0, shared / 3.0);
                        if (strength * factor >= p.epsilon)
                            output.add(
                                    new Step(other, "cooccurrence", factor, witnesses.get(other)));
                    });
            return output;
        }
    }

    record Hit(double strongest, double score) {
        Hit add(double activation) {
            double best = Math.max(strongest, activation);
            // A long string of weaker ties can round to 1 in binary floating point.
            double combined = best == 1 ? 1 : Math.min(Math.nextDown(1.0), score + (1 - score) * activation);
            return new Hit(best, combined);
        }
    }
}
