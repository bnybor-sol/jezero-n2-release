/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;
import java.util.function.Function;

/** Reuses the tree matcher with source incidence supplied by the candidate's own tree. */
final class TreeCandidateScope implements BulkGraph {
    private final Reader parent;
    private final Reader scoped;
    private final Map<String, Object> incidence;

    private TreeCandidateScope(Reader parent, List<Object> sources, Map<String, Object> incidence) {
        this.parent = parent;
        this.incidence = incidence;
        scoped = new CandidateReader(parent, new HashSet<>(sources), incidence);
    }

    static TreeCandidateScope prepare(Reader reader, Map<String, Object> candidate, String root, int work,
                                      long deadline) {
        var walk = obj(candidate.computeIfAbsent("scope", ignored ->
                m("sources", new ArrayList<>(List.of(root)), "position", 0, "incidence", m())));
        var sources = list(walk.get("sources"));
        var incidence = obj(walk.get("incidence"));
        int at = ((Number) walk.get("position")).intValue();
        while (at < sources.size() && work-- > 0 && !deadlineReached(deadline) && !reader.recallSliceFull()) {
            String id = (String) sources.get(at++);
            for (String family : List.of("synonym", "category"))
                for (var edge : reader.edgesByFamily(id, true, family))
                    if (Bindings.concept(reader.node(text(edge, "in"))))
                        list(incidence.computeIfAbsent(text(edge, "in"), key -> new ArrayList<>())).add(edge);
            sources.addAll(TreeSearch.sourceNeighbors(reader, id, true));
        }
        walk.put("position", at);
        return at == sources.size() ? new TreeCandidateScope(reader, sources, incidence) : null;
    }

    boolean full() { return parent.recallSliceFull(); }

    static boolean simpleRootTerm(Map<String, Object> tree) {
        if (!"source_root".equals(tree.get("node_type")) || tree.containsKey("branches")) return false;
        var children = objects(tree.getOrDefault("children", List.of()));
        return children.size() == 1 && children.getFirst().containsKey("concept_id");
    }

    /**
     * Follow the descendant relation backwards from this root's own attachments.
     * A complete match can be proven without opening the search term's source incidence.
     */
    Boolean matchesTerm(Map<String, Object> state, Map<String, Object> probe, Map<String, Object> anchor,
                        Map<String, Object> dictionary, int work, long deadline) {
        String term = text(anchor, "concept_id");
        boolean follow = !Boolean.FALSE.equals(anchor.get("follow_synonyms"));
        var lexical = follow ? list(dictionary.getOrDefault(term, List.of())) : List.of();
        var initial = new ArrayList<>(incidence.keySet());
        if (initial.remove(term)) initial.addFirst(term);
        var pending = list(probe.computeIfAbsent("pending", ignored -> new ArrayList<>()));
        var visited = obj(probe.computeIfAbsent("visited", ignored -> m()));
        int sourceIndex = ((Number) probe.getOrDefault("source_index", 0)).intValue();
        int cursor = ((Number) probe.getOrDefault("position", 0)).intValue();
        while (sourceIndex < initial.size() && work > 0 && !deadlineReached(deadline) && !full()) {
            String concept = initial.get(sourceIndex++);
            boolean present = objects(incidence.get(concept)).stream()
                    .anyMatch(edge -> TreeSearch.prioritySourceEdge(parent, state, edge));
            if (present) {
                if (term.equals(concept) || lexical.contains(concept)) return true;
                enqueue(pending, visited, concept, follow);
            }
            work--;
        }
        probe.put("source_index", sourceIndex);
        if (sourceIndex < initial.size()) return null;
        while (cursor < pending.size() && work > 0 && !deadlineReached(deadline) && !full()) {
            var next = obj(pending.get(cursor++));
            String concept = text(next, "concept");
            boolean lateral = Boolean.TRUE.equals(next.get("lateral"));
            if (term.equals(concept) || lateral && lexical.contains(concept)) return true;
            for (String component : TreeSearch.priorityComponents(parent, state, concept))
                enqueue(pending, visited, component, follow);
            if (lateral) {
                for (boolean out : List.of(true, false))
                    for (var edge : parent.recallConceptSynonyms(concept, out)) {
                        String other = text(edge, out ? "in" : "out");
                        if (TreeSearch.priorityConceptSynonym(parent, edge, other)) {
                            if (term.equals(other)) return true;
                            enqueue(pending, visited, other, false);
                        }
                    }
            }
            work--;
        }
        probe.put("position", cursor);
        return cursor == pending.size() ? false : null;
    }

    private static void enqueue(List<Object> pending, Map<String, Object> seen, String concept, boolean lateral) {
        if (seen.putIfAbsent(concept + ":" + lateral, true) == null)
            pending.add(m("concept", concept, "lateral", lateral));
    }

    @Override public String target() { return "candidate source tree"; }
    @Override public void ready() {}
    @Override public <T> T read(Function<Reader, T> work) { return work.apply(scoped); }
    @Override public void commit(Map<String, Object> unit, String revision) {
        throw new UnsupportedOperationException("Candidate search is read only");
    }
    @Override public boolean absentReceiptProvesAbort() { return false; }

    private record CandidateReader(Reader parent, Set<Object> sources, Map<String, Object> incidence)
            implements Reader {
        @Override public boolean readsCurrentImages() { return parent.readsCurrentImages(); }
        @Override public String revision() { return parent.revision(); }
        @Override public String readVersion() { return parent.readVersion(); }
        @Override public boolean remoteSource(String id) { return parent.remoteSource(id); }
        @Override public String sourceVersionRevision() { return parent.sourceVersionRevision(); }
        @Override public Map<String, Object> node(String id) { return parent.node(id); }
        @Override public Map<String, Object> publicationRecord(String id) { return parent.publicationRecord(id); }
        @Override public String sourcePublicationTime(String operation) { return parent.sourcePublicationTime(operation); }
        @Override public String publicationSource(String operation) { return parent.publicationSource(operation); }
        @Override public boolean recallSliceFull() { return parent.recallSliceFull(); }
        @Override public Map<String, Object> edge(String id) { return parent.edge(id); }
        @Override public boolean containsEdge(String endpoint, boolean out, String edge) {
            return parent.containsEdge(endpoint, out, edge);
        }
        @Override public List<Map<String, Object>> find(String key, String value) { return parent.find(key, value); }
        @Override public void prefetch(List<String> nodes, List<String> edges, List<String> lookups) {
            parent.prefetch(nodes, edges, lookups);
        }

        @Override public List<Map<String, Object>> edges(String id, boolean out) {
            return parent.edges(id, out).stream().filter(this::inScope).toList();
        }

        @Override public List<Map<String, Object>> edgesByFamily(String id, boolean out, String family) {
            return parent.edgesByFamily(id, out, family).stream().filter(this::inScope).toList();
        }

        private boolean inScope(Map<String, Object> edge) {
            return visibleSource(text(edge, "out")) && visibleSource(text(edge, "in"));
        }

        private boolean visibleSource(String id) {
            return sources.contains(id) || !Bindings.source(parent.node(id));
        }

        @Override public RecallPage recallPage(String id, boolean out, String after, int limit) {
            return recallPage(id, out, after, limit, false);
        }

        @Override public RecallPage recallPage(String id, boolean out, String after, int limit, boolean conceptsOnly) {
            return recall(id, out, after, limit, conceptsOnly, false);
        }

        @Override public RecallPage recallStructurePage(String id, String after, int limit) {
            return recall(id, false, after, limit, false, true);
        }

        private RecallPage recall(String id, boolean out, String after, int limit,
                                  boolean conceptsOnly, boolean structural) {
            if (!Bindings.concept(parent.node(id))) {
                var page = structural ? parent.recallStructurePage(id, after, limit)
                        : parent.recallPage(id, out, after, limit, conceptsOnly);
                return new RecallPage(page.edges().stream().filter(this::inScope).toList(), page.after());
            }
            var conceptual = parent.recallPage(id, out, after, limit, true);
            String frontier = conceptual.after();
            var merged = new TreeMap<String, Map<String, Object>>();
            for (var edge : conceptual.edges()) {
                if (structural && BulkGraph.lateralSynonym(edge) || !inScope(edge)) continue;
                merged.put(text(edge, "id"), edge);
            }
            if (!conceptsOnly && !out) {
                for (var edge : objects(incidence.getOrDefault(id, List.of()))) {
                    String key = text(edge, "id");
                    if (key.compareTo(after) > 0 && (frontier == null || key.compareTo(frontier) <= 0))
                        merged.putIfAbsent(key, edge);
                }
            }
            if (merged.size() > limit) {
                while (merged.size() > limit) merged.pollLastEntry();
                frontier = merged.lastKey();
            }
            return new RecallPage(new ArrayList<>(merged.values()), frontier);
        }
    }
}
