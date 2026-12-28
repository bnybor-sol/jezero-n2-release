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

package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.util.*;

/** Bounded lexical discovery and one-hop synonym evidence for one source subject. */
final class CandidateLookup {
    private final BulkGraph.Reader reader;
    private final long deadline;
    private final boolean followSynonyms;
    private final Map<String, Map<String, Object>> candidates = new LinkedHashMap<>();
    private final Map<String, Map<String, Object>> evidence = new LinkedHashMap<>();
    private final Map<String, List<Map<String, Object>>> outgoing = new HashMap<>(), incoming = new HashMap<>();
    private final Map<String, List<Map<String, Object>>> parents = new HashMap<>();

    private CandidateLookup(BulkGraph.Reader reader, long deadline, boolean followSynonyms) {
        this.reader = reader;
        this.deadline = deadline;
        this.followSynonyms = followSynonyms;
    }

    static Map<String, Object> group(BulkGraph.Reader reader, Map<String, Object> subject, long deadline) {
        var discovery = discover(reader, objects(subject.get("vocabulary")), deadline);
        String source = text(subject, "source_id");
        var primary = Bindings.primary(reader, source);
        var group = m("record_type", "candidate_group", "tree_ref", subject.get("tree_ref"),
                "node_ref", subject.get("node_ref"), "source_id", source,
                "source_type", subject.get("node_type"), "binding_status", Bindings.status(primary),
                "primary_concept_id", Boolean.TRUE.equals(primary.get("outside_view"))
                        ? null : primary.get("concept_id"));
        group.putAll(discovery);
        return group;
    }

    static Map<String, Object> discover(BulkGraph.Reader reader,
            List<Map<String, Object>> vocabulary, long deadline) {
        return discover(reader, vocabulary, true, deadline);
    }

    static Map<String, Object> discover(BulkGraph.Reader reader,
            List<Map<String, Object>> vocabulary, boolean followSynonyms, long deadline) {
        var lookup = new CandidateLookup(reader, deadline, followSynonyms);
        lookup.direct(vocabulary);
        // Only direct hits seed expansion, even when a neighbor is also indexed.
        if (followSynonyms)
            for (String seed : List.copyOf(lookup.candidates.keySet())) lookup.expand(seed);
        return m(
                "candidates", new ArrayList<>(lookup.candidates.values()),
                "candidate_evidence", new ArrayList<>(lookup.evidence.values()));
    }

    private List<Map<String, Object>> edges(String id, boolean out) {
        return (out ? outgoing : incoming).computeIfAbsent(id, key -> reader.candidateEdges(key, out));
    }

    private void direct(List<Map<String, Object>> queries) {
        for (var query : queries) {
            deadline(deadline);
            String key = text(query, "key");
            direct(query, key);
            if ("und".equals(normalize((String) query.get("language"))))
                direct(query, termKey(text(query, "term"), ""));
        }
    }

    static Set<String> exactSynonyms(BulkGraph.Reader reader, String term, String language) {
        var lookup = new CandidateLookup(reader, Long.MAX_VALUE, false);
        String key = termKey(term, language);
        var matches = new HashSet<String>();
        for (var indexed : reader.find("lookup_key", key)) {
            var concept = lookup.indexedConcept(indexed);
            if (concept == null || !terms(indexed).stream().anyMatch(v -> key.equals(v.get("key"))
                    && "synonym".equals(v.get("relation")))) continue;
            TypedIds.verifyConcept(concept);
            TypedConcepts.validateMetadata(concept);
            matches.add(nodeId(concept));
        }
        return matches;
    }

    private Map<String, Object> indexedConcept(Map<String, Object> indexed) {
        if (!readable(nodeId(indexed))) return null;
        boolean assertion = "_n2_vocabulary_assertion".equals(type(indexed));
        var concept = assertion ? conceptAt(indexed.get("target_id")) : indexed;
        if (!Bindings.concept(concept) || !readable(nodeId(concept))) return null;
        if (assertion) TypedConcepts.validateMetadata(indexed);
        return concept;
    }

    private void direct(Map<String, Object> query, String key) {
        for (var indexed : reader.find("lookup_key", key)) {
            deadline(deadline);
            var concept = indexedConcept(indexed);
            if (concept == null) continue;
            String id = nodeId(concept);
            for (var term : terms(indexed)) {
                if (!key.equals(term.get("key"))) continue;
                addCandidate(concept);
                var links = parents.computeIfAbsent(id,
                        candidate -> BulkTopology.parents(reader, candidate, "concept_edge", followSynonyms
                                ? edges(candidate, false) : reader.edgesByFamily(candidate, false, "concept_edge")));
                if (links.isEmpty()) addLexical(id, indexed, query, term, null);
                else for (var link : links) addLexical(id, indexed, query, term, link);
            }
        }
    }

    private void addLexical(String id, Map<String, Object> indexed, Map<String, Object> query,
                            Map<String, Object> term, Map<String, Object> parent) {
        deadline(deadline);
        addEvidence(m("kind", "lexical", "concept_id", id,
                "query_term", query.get("term"), "query_language", query.get("language"),
                "matched_term", term.get("term"), "language", term.get("language"),
                "query_relation", query.get("relation"), "term_relation", term.get("relation"),
                "index_witness", nodeId(indexed), "parent",
                parent == null ? null : visible(require(reader, text(parent, "to"),
                        "concept_leaf", "concept_branch")), "parent_hop", parent));
    }

    private void expand(String seed) {
        for (boolean out : List.of(true, false))
            for (var edge : edges(seed, out)) {
                deadline(deadline);
                if (!"synonym".equals(edge.get("label")) || !readable(edge.get("id"))) continue;
                var properties = obj(edge.get("properties"));
                if (!"synonym".equals(properties.get("edge_type"))
                        || properties.containsKey("n2_relation_kind")
                            && !"concept_synonym".equals(properties.get("n2_relation_kind")))
                    continue;
                String from = out ? "out" : "in", to = out ? "in" : "out";
                if (!seed.equals(edge.get(from)) || seed.equals(edge.get(to))) continue;
                var neighbor = conceptAt(edge.get(to));
                if (!Bindings.concept(neighbor)) continue;
                addCandidate(neighbor);
                addEvidence(m("kind", "synonym", "concept_id", nodeId(neighbor),
                        "seed_concept_id", seed, "synonym_edge_id", edge.get("id")));
            }
    }

    private Map<String, Object> conceptAt(Object id) {
        return readable(id) ? reader.node((String) id) : null;
    }

    private static boolean readable(Object id) {
        return id instanceof String s && Namespaces.hashId(s) && Namespaces.current().readable(s);
    }

    private void addCandidate(Map<String, Object> node) {
        String id = nodeId(node);
        if (candidates.containsKey(id)) return;
        TypedIds.verifyConcept(node);
        TypedConcepts.validateMetadata(node);
        if ("concept_leaf".equals(type(node)) && (followSynonyms
                ? edges(id, true).stream().anyMatch(e -> "concept_edge".equals(e.get("label")))
                : reader.hasEdge(id, true, "concept_edge")))
            fail("INTEGRITY", "Indexed concept leaf has composition children");
        candidates.put(id, m("concept", visible(node)));
    }

    private void addEvidence(Map<String, Object> reason) {
        evidence.putIfAbsent(hash(reason), reason);
    }

    static List<Map<String, Object>> split(Map<String, Object> group, int budget) {
        var base = new LinkedHashMap<>(group);
        var fields = List.of("candidates", "candidate_evidence");
        fields.forEach(base::remove);
        var output = new ArrayList<Map<String, Object>>();
        var part = part(base, 0);
        for (String field : fields) {
            for (var item : list(group.get(field))) {
                var entries = list(part.get(field));
                entries.add(item);
                if (Json.bytes(part) <= budget) continue;
                entries.removeLast();
                if (list(part.get("candidates")).isEmpty() && list(part.get("candidate_evidence")).isEmpty())
                    fail("RESULT_TOO_LARGE", "One candidate or evidence item exceeds the response budget");
                output.add(part);
                part = part(base, output.size());
                list(part.get(field)).add(item);
                if (Json.bytes(part) > budget)
                    fail("RESULT_TOO_LARGE", "One candidate or evidence item exceeds the response budget");
            }
        }
        part.put("group_complete", true);
        if (Json.bytes(part) > budget) fail("RESULT_TOO_LARGE", "Candidate group exceeds response budget");
        output.add(part);
        return output;
    }

    private static Map<String, Object> part(Map<String, Object> base, int index) {
        var result = new LinkedHashMap<>(base);
        result.putAll(m("candidates", new ArrayList<>(), "candidate_evidence", new ArrayList<>(),
                "part", index, "group_complete", false));
        return result;
    }
}
