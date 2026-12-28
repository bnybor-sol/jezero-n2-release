/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

/** Learns a concept correspondence from the enclosing structure of delivered phrase hits. */
final class PhraseParents {
    static final String OPTION = "compare_result_parents";
    static final String RELATION = "phrase_parent_match";
    static final String WRITE = "_record_phrase_parent_matches";
    private static final int WRITE_WINDOW = 32;

    private record Parent(String concept, String root, String id, String branch) {}
    private record Context(long position, List<String> siblings) {}
    private record ContextKey(long position, int size, String first) {
        static ContextKey of(Context context, String first) {
            return new ContextKey(context.position(), context.siblings().size(), first);
        }
    }

    private PhraseParents() {}

    static List<List<String>> deliveredGroups(Map<String, Object> state) {
        var byRoot = obj(state.getOrDefault("phrase_matches", m()));
        var normal = obj(state.getOrDefault("phrase_normal_roots", m()));
        var delivered = new HashSet<>(list(state.get("result_ids")));
        var groups = new TreeMap<String, List<List<String>>>();
        byRoot.forEach((root, phraseGroups) -> {
            if (!delivered.contains(root) || !normal.containsKey(root)) return;
            obj(phraseGroups).forEach((group, ids) -> groups.computeIfAbsent(group, ignored -> new ArrayList<>())
                    .add(list(ids).stream().map(String.class::cast).toList()));
        });
        return groups.values().stream().filter(roots -> roots.size() > 1)
                .map(roots -> roots.stream().flatMap(Collection::stream).distinct().sorted().toList()).toList();
    }

    private static List<Map<String, Object>> compare(BulkGraph.Reader reader, List<Object> groups) {
        var proofs = new TreeMap<String, Map<String, Object>>();
        var contexts = new HashMap<String, Optional<Map.Entry<Context, Parent>>>();
        var synonyms = new HashMap<String, Set<String>>();
        for (Object group : groups) {
            // Simple phrase matches also occur on enclosing branches. Compare the innermost
            // occurrences so a matching ancestor does not get counted as another phrase.
            var innermost = new TreeSet<String>();
            var parents = new HashSet<String>();
            for (Object value : list(group)) {
                String branch = (String) value;
                if (!readableSource(reader, branch)) continue;
                var links = BulkTopology.parents(reader, branch, "source_edge");
                if (links.isEmpty()) continue;
                innermost.add(branch);
                parents.add(text(links.getFirst(), "to"));
            }
            innermost.removeAll(parents);
            var byContext = new LinkedHashMap<Context, TreeMap<String, Map<String, Parent>>>();
            for (String branch : innermost) {
                var match = contexts.computeIfAbsent(branch, id -> context(reader, id));
                match.ifPresent(entry -> {
                    var parent = entry.getValue();
                    byContext.computeIfAbsent(entry.getKey(), ignored -> new TreeMap<>())
                            .computeIfAbsent(parent.concept(), ignored -> new TreeMap<>())
                            .putIfAbsent(parent.root(), parent);
                });
            }
            var index = new HashMap<ContextKey, List<Context>>();
            byContext.keySet().forEach(context -> index.computeIfAbsent(
                    ContextKey.of(context, context.siblings().getFirst()), ignored -> new ArrayList<>()).add(context));
            var compared = new HashSet<Context>();
            byContext.forEach((left, concepts) -> {
                var first = left.siblings().getFirst();
                var alternatives = new TreeSet<>(synonyms.computeIfAbsent(first, id -> directSynonyms(reader, id)));
                alternatives.add(first);
                for (String alternative : alternatives) {
                    for (var right : index.getOrDefault(ContextKey.of(left, alternative), List.of())) {
                        if (compared.contains(right) || !matches(reader, synonyms, left, right)) continue;
                        pair(proofs, left, concepts, right, byContext.get(right));
                    }
                }
                compared.add(left);
            });
        }
        return List.copyOf(proofs.values());
    }

    private static Set<String> directSynonyms(BulkGraph.Reader reader, String concept) {
        var synonyms = new TreeSet<String>();
        for (boolean outgoing : List.of(false, true)) {
            String after = "";
            do {
                var page = reader.recallPage(concept, outgoing, after, 128, true);
                for (var edge : page.edges())
                    if (BulkGraph.lateralSynonym(edge)
                            && !Boolean.TRUE.equals(obj(edge.get("properties")).get("historical")))
                        synonyms.add(text(edge, outgoing ? "in" : "out"));
                after = page.after();
            } while (after != null);
        }
        return synonyms;
    }

    private static boolean matches(BulkGraph.Reader reader, Map<String, Set<String>> synonyms,
                                   Context left, Context right) {
        for (int i = 0; i < left.siblings().size(); i++) {
            String a = left.siblings().get(i), b = right.siblings().get(i);
            if (!a.equals(b) && !synonyms.computeIfAbsent(a, id -> directSynonyms(reader, id)).contains(b))
                return false;
        }
        return true;
    }

    private static void pair(Map<String, Map<String, Object>> proofs, Context left,
                             TreeMap<String, Map<String, Parent>> leftConcepts, Context right,
                             TreeMap<String, Map<String, Parent>> rightConcepts) {
        for (var a : leftConcepts.entrySet()) {
            var candidates = left.equals(right) ? rightConcepts.tailMap(a.getKey(), false) : rightConcepts;
            for (var b : candidates.entrySet()) {
                if (a.getKey().equals(b.getKey())) continue;
                Parent first = a.getValue().values().iterator().next();
                Parent second = otherRoot(b.getValue(), first.root());
                if (second == null) {
                    second = b.getValue().values().iterator().next();
                    first = otherRoot(a.getValue(), second.root());
                }
                if (first == null) continue;
                boolean ordered = first.concept().compareTo(second.concept()) < 0;
                Parent low = ordered ? first : second, high = ordered ? second : first;
                String id = TypedIds.hashFields("n2-phrase-parent-match-v1", low.concept(), high.concept());
                proofs.putIfAbsent(id, m("id", id, "out", low.concept(), "in", high.concept(),
                        "evidence", List.of(low.root(), high.root()),
                        "source_parents", List.of(low.id(), high.id()),
                        "phrase_branches", List.of(low.branch(), high.branch()),
                        "phrase_position", left.position(),
                        "sibling_concepts", ordered ? List.of(left.siblings(), right.siblings())
                                : List.of(right.siblings(), left.siblings())));
            }
        }
    }

    private static Parent otherRoot(Map<String, Parent> parents, String root) {
        return parents.values().stream().filter(parent -> !root.equals(parent.root())).findFirst().orElse(null);
    }

    private static Optional<Map.Entry<Context, Parent>> context(BulkGraph.Reader reader, String branch) {
        var link = BulkTopology.parents(reader, branch, "source_edge").getFirst();
        String parent = text(link, "to");
        String concept = positiveConcept(reader, parent);
        if (concept == null) return Optional.empty();

        var siblings = BulkTopology.siblings(reader, branch);
        if (siblings.isEmpty()) return Optional.empty();
        var concepts = new ArrayList<String>();
        for (var sibling : siblings) {
            String bound = positiveConcept(reader, text(sibling, "to"));
            if (bound == null) return Optional.empty();
            concepts.add(bound);
        }
        var context = new Context(sourceIndex(link.get("source_index")), List.copyOf(concepts));
        String root = SourceLifecycle.root(reader, reader.node(parent));
        return Optional.of(Map.entry(context, new Parent(concept, root, parent, branch)));
    }

    private static String positiveConcept(BulkGraph.Reader reader, String source) {
        var binding = Bindings.primary(reader, source, false, false);
        return "synonym".equals(binding.get("relation")) && !list(binding.get("edges")).isEmpty()
                ? (String) binding.get("concept_id") : null;
    }

    private static boolean readableSource(BulkGraph.Reader reader, String id) {
        if (!Namespaces.current().readable(id)) return false;
        var node = reader.node(id);
        if (node == null || !"source_branch".equals(type(node))) return false;
        try {
            SourceLifecycle.published(reader, node, false);
            return SourceVersions.current(reader, SourceLifecycle.root(reader, node));
        } catch (Failure failure) {
            if ("INCOMPLETE_TREE".equals(failure.code)) return false;
            throw failure;
        }
    }

    static boolean edge(Map<String, Object> edge) {
        return RELATION.equals(edge.get("label"))
                && RELATION.equals(obj(edge.get("properties")).get("n2_relation_kind"));
    }

    static List<Map<String, Object>> visibleWitnesses(BulkGraph.Reader reader, Map<String, Object> edge) {
        return Bindings.assertions(edge).stream().filter(witness -> {
            var branches = list(witness.get("phrase_branches"));
            return branches.size() == 2 && branches.stream()
                    .allMatch(branch -> branch instanceof String id && readableSource(reader, id));
        }).toList();
    }

    static Map<String, Object> write(BulkGraph graph, Map<String, Object> request, String principal) {
        String operation = text(request, "operation_id");
        String owner = Bindings.operationScope(graph.target(), principal, WRITE, operation);
        String writer = TypedIds.securityPrincipal(Namespaces.current().primary, principal);
        var managed = graph instanceof ManagedGraph g ? g : null;
        var write = managed == null ? null : managed.currentWrite();
        var progress = write == null ? m() : write.state;
        if (!progress.containsKey("phrase_parent_proofs")) {
            var proofs = graph.readBooleanTopology(reader -> compare(reader, list(request.get("groups"))));
            progress.put("phrase_parent_proofs", proofs);
            if (write != null) managed.persist(write);
        }
        var proofs = objects(progress.get("phrase_parent_proofs"));
        int from = ((Number) progress.getOrDefault("phrase_parent_offset", 0)).intValue();
        while (from < proofs.size()) {
            int to = Math.min(proofs.size(), from + WRITE_WINDOW);
            String receipt = TypedIds.hashFields("n2-phrase-parent-receipt-v1", owner, Integer.toString(from));
            var window = proofs.subList(from, to);
            var plan = graph.read(reader -> plan(reader, window, receipt, writer));
            if (plan != null) {
                var unit = obj(plan.get("unit"));
                graph.validateUnit(unit);
                graph.commit(unit, text(plan, "revision"));
            }
            from = to;
            if (write != null) {
                progress.put("phrase_parent_offset", from);
                managed.persist(write);
                if (from < proofs.size()) return m("status", "partial");
            }
        }
        return m("contract", CONTRACT, "status", "complete", "operation_id", operation,
                "candidate_edges", proofs.size());
    }

    private static Map<String, Object> plan(BulkGraph.Reader reader, List<Map<String, Object>> proofs,
                                             String receipt, String writer) {
        if (reader.node(receipt) != null) return null;
        var edges = new ArrayList<Map<String, Object>>();
        var updates = new ArrayList<Map<String, Object>>();
        for (var proof : proofs) {
            String id = text(proof, "id"), out = text(proof, "out"), in = text(proof, "in");
            if (!Bindings.concept(reader.node(out)) || !Bindings.concept(reader.node(in))) continue;
            if (list(proof.get("phrase_branches")).stream()
                    .anyMatch(branch -> !readableSource(reader, (String) branch))) continue;
            var witness = new LinkedHashMap<>(proof);
            witness.keySet().removeAll(Set.of("id", "out", "in"));
            witness.put(WriteProvenance.PRINCIPAL, writer);
            var old = reader.edge(id);
            if (old == null) {
                var properties = m("edge_type", RELATION, "n2_relation_kind", RELATION,
                        WriteProvenance.PRINCIPAL, writer, "n2_assertions", Json.string(List.of(witness)));
                edges.add(m("id", id, "out", out, "in", in, "label", RELATION, "properties", properties));
            } else {
                var properties = new LinkedHashMap<>(obj(old.get("properties")));
                if (!RELATION.equals(old.get("label")) || !RELATION.equals(properties.get("n2_relation_kind"))
                        || !out.equals(old.get("out")) || !in.equals(old.get("in")))
                    fail("RELATIONSHIP_CONFLICT", "Phrase parent match identity is occupied");
                var assertions = new ArrayList<>(Bindings.assertions(old));
                if (assertions.stream().anyMatch(assertion -> hash(assertion).equals(hash(witness)))) continue;
                assertions.add(witness);
                String stored = Json.string(assertions);
                properties.put("n2_assertions", stored);
                var after = new LinkedHashMap<>(old);
                after.put("properties", properties);
                updates.add(m("id", id, "before_hash", hash(old), "after", after,
                        "set", m("n2_assertions", stored)));
            }
        }
        if (edges.isEmpty() && updates.isEmpty()) return null;
        var unit = unit(receipt, List.of(), edges, List.of());
        unit.remove("hash");
        unit.put("edge_updates", updates);
        unit.put("hash", hash(unit));
        return m("unit", unit, "revision", reader.revision());
    }
}
