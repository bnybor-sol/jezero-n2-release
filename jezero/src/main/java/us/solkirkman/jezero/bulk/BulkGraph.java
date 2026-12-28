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

import java.util.*;
import java.util.function.Function;
import us.solkirkman.jezero.config.Namespaces;

/** Provider boundary. A receipt and its indivisible unit commit in the same transaction. */
public interface BulkGraph {

    String target();

    /** Remote providers can read a bounded source window without holding a native transaction. */
    default int sourceWindow() { return 1; }

    /** Bound a source construction write or verification read slice. */
    default int sourceConstructionWindow() { return sourceWindow(); }

    /** Maximum concurrent inserts within the head of the durable async queue. */
    default int asyncRootInsertConcurrency() { return 1; }

    /** Maximum independent root writes the provider can commit without self-contention. */
    default int rootWriteConcurrency() {
        return Runtime.getRuntime().availableProcessors();
    }

    default int rootInsertConcurrency() {
        return Runtime.getRuntime().availableProcessors();
    }

    void ready();

    <T> T read(Function<Reader, T> work);

    /** Read one bounded slice of a local source manifest before publication. */
    default <T> T readSourceManifest(Function<Reader, T> work) { return read(work); }

    /** A read-only callback that can share provider admission with other inspections. */
    default <T> T inspect(Function<Reader, T> work) { return read(work); }

    /** Observe topology without fetching source-root bodies for Boolean operands. */
    default <T> T readSourceTopology(Function<Reader, T> work) {
        return read(work);
    }

    /** Boolean recall needs source topology, but no source text. */
    default <T> T readBooleanTopology(Function<Reader, T> work) {
        return readSourceTopology(work);
    }

    default void validateUnit(Map<String, Object> unit) {}

    void commit(Map<String, Object> unit, String revision);

    default boolean sourceIdentitiesSupported() {
        return false;
    }

    default void commitSource(Map<String, Object> delta, String revision) {
        throw new UnsupportedOperationException("Source lifecycle writes are unavailable");
    }

    default void validateSource(Map<String, Object> delta) {}

    /**
     * Internal planning only: every change must CAS the captured revision; never a public read
     * proof.
     */
    default <T> T planSourceChange(Function<Reader, T> work) {
        return read(work);
    }

    /** True only when an absent receipt proves the previous native transaction ended. */
    boolean absentReceiptProvesAbort();

    /** Physical managed writes after the service has frozen intent and recorded ancestry. */
    default void writeManaged(String revision, List<Map<String, Object>> changes) {
        throw new UnsupportedOperationException("Managed write effects are unavailable");
    }

    /** Only guarded, additive source construction may preserve the source observation boundary. */
    default void writeManaged(String revision, List<Map<String, Object>> changes, boolean sourceAppend) {
        writeManaged(revision, changes);
    }

    /** Post-commit revision derived from the same guarded transaction, when available. */
    default String writeManagedFenced(
            String revision, List<Map<String, Object>> changes, boolean append) {
        writeManaged(revision, changes, append);
        return null;
    }

    record ManagedRevisions(String before, String after) {}

    /** Publication coordinates for the derived recall index. */
    default ManagedRevisions writeManagedObserved(
            String revision, List<Map<String, Object>> changes, boolean append) {
        return new ManagedRevisions(revision, writeManagedFenced(revision, changes, append));
    }

    default boolean independentManagedWrites() { return false; }

    default boolean unconstrainedLocalResources() { return false; }

    default String managedPublication() { return null; }

    default void restoreManagedPublication(String publication) {}

    /** Candidate projection. The writer enqueues a changed root again before publishing. */
    default <T> T readReviewProjection(Function<Reader,T> work) { return readSourceTopology(work); }

    /** One-time inventory for building a derived index. Incremental reads use the feed. */
    default void scanRoots(java.util.function.Consumer<List<String>> sink) {
        String after="";
        while (true) {
            String position=after;
            var ids=readSourceTopology(r -> r.rootIdsAfter(position,256));
            if (ids.isEmpty()) return;
            sink.accept(ids);
            after=ids.getLast();
            if (ids.size()<256) return;
        }
    }

    /** Streaming inventory of every readable namespace used by scored recall. */
    default void scanRecallRoots(java.util.function.Consumer<List<String>> sink) {
        scanRoots(sink);
    }

    /** Optional, single-snapshot local incidence bootstrap. Never a public graph reader. */
    default RecallSnapshot recallSnapshot() {
        return null;
    }

    /** Providers may stream disjoint local projections instead of holding a full native snapshot. */
    default boolean scanRecallSnapshots(java.util.function.Consumer<RecallSnapshot> sink) {
        var snapshot = recallSnapshot();
        if (snapshot == null) return false;
        sink.accept(snapshot);
        return true;
    }

    /** Optional native projection of a known set of local roots. */
    default boolean scanRecallSnapshots(List<String> roots, java.util.function.Consumer<RecallSnapshot> sink) {
        return false;
    }

    /** A managed provider can account for changed roots during a projection window. */
    default boolean scanRecallSnapshots(List<String> roots, java.util.function.Consumer<RecallSnapshot> sink,
            java.util.function.BiFunction<String, String, Set<String>> changes) {
        return scanRecallSnapshots(roots, sink);
    }

    record RecallPage(List<Map<String, Object>> edges, String after) {
        public static RecallPage select(List<Map<String, Object>> edges, String after, int limit) {
            var rows = edges.stream().filter(RecallPage::role)
                    .filter(e -> Bulk.text(e, "id").compareTo(after) > 0)
                    .sorted(Comparator.comparing(e -> Bulk.text(e, "id")))
                    .limit(limit + 1L).toList();
            return rows.size() <= limit ? new RecallPage(rows, null)
                    : new RecallPage(rows.subList(0, limit), Bulk.text(rows.get(limit - 1), "id"));
        }

        private static boolean role(Map<String, Object> edge) {
            return switch (Bulk.text(edge, "label")) {
                case "category", "composition", "concept_edge", "synonym", "antonym" -> true;
                default -> false;
            };
        }
    }

    static boolean lateralSynonym(Map<String, Object> edge) {
        return "synonym".equals(edge.get("label"))
                && "concept_synonym".equals(Bulk.obj(edge.get("properties")).get("n2_relation_kind"));
    }

    static boolean candidateEdge(Map<String, Object> edge) {
        return switch (Bulk.text(edge, "label")) {
            case "concept_edge" -> true;
            case "synonym" -> !"primary_binding".equals(Bulk.obj(edge.get("properties")).get("n2_relation_kind"));
            default -> false;
        };
    }

    interface Reader {
        /** Individual native lookups can observe commits made after this reader was opened. */
        default boolean readsCurrentImages() { return false; }
        /** Independent hydration window within this read's transaction or revision fence. */
        default <T> T reviewDetailWindow(Function<Reader, T> work) { return work.apply(this); }

        /** Optional bounded read-ahead. Point reads retain their usual visibility and integrity checks. */
        default void prefetch(List<String> nodes, List<String> edges, List<String> lookups) {}

        /** Endpoints and relationships read while prefetching incident edges. */
        record Incidence(List<String> nodes, List<String> edges) {
            public static final Incidence EMPTY = new Incidence(List.of(), List.of());
        }

        default Incidence prefetchIncidence(List<String> ids) { return Incidence.EMPTY; }

        default boolean remoteSource(String id) { return false; }
        default List<Map<String,Object>> localTypedEdges(String id,boolean out) {
            return edges(id,out).stream().filter(SemanticMaintenance::typedEdge).toList();
        }
        default Map<String,Object> foreignReviewTree(String root, boolean exact) { return null; }

        String revision();

        /** Boundary that must survive between pages of an ordinary read. */
        default String readVersion() { return "n2-live-read-v1"; }

        default String recallLocalRevision() {
            return revision();
        }

        default String recallScope() {
            return "local";
        }

        /** Source verification and candidate discovery may ignore disjoint source additions. */
        default String sourceObservationRevision() { return revision(); }

        Map<String, Object> node(String id);

        /** Read a publication receipt even when a topology projection omits its payload. */
        default Map<String, Object> publicationRecord(String id) { return node(id); }

        default String sourcePublicationTime(String operation) { return null; }

        default String sourceVersionRevision() { return ""; }

        /** Source root of an existing publication, if its receipt identifies just one. */
        default String publicationSource(String operation) { return null; }

        List<Map<String, Object>> find(String property, String value);

        /** Stable owner-local root IDs. Bodies are read separately when inspecting a tree. */
        default List<String> rootIdsAfter(String after, int limit) {
            throw new UnsupportedOperationException("Source enumeration is unavailable");
        }

        List<Map<String, Object>> edges(String id, boolean outgoing);

        /** Owner-local edges between two concepts for canonical synonym validation. */
        default List<Map<String, Object>> localSynonymPair(String a, String b) {
            return java.util.stream.Stream.concat(edges(a, true).stream(), edges(a, false).stream())
                    .filter(e -> "synonym".equals(e.get("label")) && Namespaces.current().owned(Bulk.text(e, "id")))
                    .filter(e -> a.equals(e.get("out")) && b.equals(e.get("in"))
                            || b.equals(e.get("out")) && a.equals(e.get("in")))
                    .toList();
        }

        /** Recall evidence ordered by qualified edge ID. Empty visible pages may advance. */
        default RecallPage recallPage(String id, boolean outgoing, String after, int limit) {
            return RecallPage.select(edges(id, outgoing), after, limit);
        }

        default RecallPage recallPage(
                String id, boolean out, String after, int limit, boolean conceptsOnly) {
            var page = recallPage(id, out, after, limit);
            if (!conceptsOnly) return page;
            return new RecallPage(
                    page.edges().stream()
                            .filter(
                                    e -> {
                                        var kind =
                                                Bulk.obj(e.get("properties"))
                                                                    .get("n2_relation_kind");
                                        return !"primary_binding".equals(kind)
                                                && !SourceAnnotations.KIND.equals(kind);
                                    })
                            .toList(),
                    page.after());
        }

        /** Inbound structural recall, including positive bindings with the synonym edge label. */
        default RecallPage recallStructurePage(String id, String after, int limit) {
            var page = recallPage(id, false, after, limit);
            return new RecallPage(page.edges().stream().filter(e -> !lateralSynonym(e)).toList(), page.after());
        }

        /** Lateral links between concepts, excluding primary source bindings. */
        default List<Map<String, Object>> recallConceptSynonyms(String id, boolean out) {
            return edgesByFamily(id, out, "synonym").stream()
                    .filter(edge -> !"primary_binding".equals(Bulk.obj(edge.get("properties")).get("n2_relation_kind")))
                    .toList();
        }

        default boolean recallSliceFull() { return false; }

        default Map<String, Object> recallMetrics() { return Map.of(); }

        static boolean matchesFamily(Map<String, Object> edge, String family) {
            return family.equals(edge.get("label"))
                    || family.equals(Bulk.obj(edge.get("properties")).get("edge_type"));
        }

        default List<Map<String, Object>> edgesByFamily(String id, boolean outgoing, String family) {
            return edges(id, outgoing).stream().filter(e -> matchesFamily(e, family)).toList();
        }

        /** Test for one relationship family without hydrating unrelated high-degree adjacency. */
        default boolean hasEdge(String id, boolean outgoing, String family) {
            return !(family == null ? edges(id, outgoing) : edgesByFamily(id, outgoing, family)).isEmpty();
        }

        /** Verify one exact relationship at one endpoint without hydrating the endpoint adjacency. */
        default boolean containsEdge(String endpoint, boolean outgoing, String edgeId) {
            return edges(endpoint, outgoing).stream().anyMatch(e -> edgeId.equals(e.get("id")));
        }

        /** Candidate discovery may ignore a dangling synonym without treating it as evidence. */
        default List<Map<String, Object>> candidateEdges(String id, boolean outgoing) {
            return edges(id, outgoing).stream().filter(BulkGraph::candidateEdge).toList();
        }

        default List<String> edgeIds(String id, boolean outgoing, String family) {
            return edges(id, outgoing).stream()
                    .filter(
                            e ->
                                    family == null
                                            || family.equals(e.get("label"))
                                            || family.equals(
                                                    Bulk.obj(e.get("properties")).get("edge_type")))
                    .map(e -> (String) e.get("id"))
                    .toList();
        }

        /** Select a relationship from an adjacency read for use in a write. */
        default void use(String id) {}

        default Map<String, Object> edge(String id) {
            throw new UnsupportedOperationException("Indexed edge identity lookup is unavailable");
        }

        default void verifySource(Map<String, Object> delta) {
            var vertices = new java.util.LinkedHashSet<String>();
            for (var node : Bulk.objects(delta.get("nodes"))) vertices.add(Bulk.nodeId(node));
            var edgeIds = new java.util.ArrayList<String>();
            for (var edge : Bulk.objects(delta.get("edges"))) {
                edgeIds.add(Bulk.text(edge, "id"));
                vertices.add(Bulk.text(edge, "out"));
                vertices.add(Bulk.text(edge, "in"));
            }
            prefetch(List.copyOf(vertices), edgeIds, List.of());
            for (var node : Bulk.objects(delta.get("nodes"))) {
                var actual = node(Bulk.nodeId(node));
                if (actual == null || !Bulk.hash(node).equals(Bulk.hash(actual)))
                    Bulk.fail("RECOVERY_NEEDED", "Source node after-image mismatch");
            }
            for (var value : Bulk.objects(delta.get("updates"))) {
                var expected = Bulk.obj(value.get("after"));
                var actual = node(Bulk.text(value, "id"));
                if (actual == null || !Bulk.hash(expected).equals(Bulk.hash(actual)))
                    Bulk.fail("RECOVERY_NEEDED", "Updated source node mismatch");
            }
            for (var expected : Bulk.objects(delta.get("edges"))) {
                var actual = edge(Bulk.text(expected, "id"));
                if (actual == null || !Bulk.hash(expected).equals(Bulk.hash(actual)))
                    Bulk.fail("RECOVERY_NEEDED", "Source edge after-image mismatch");
            }
            for (var value : Bulk.objects(delta.get("edge_updates"))) {
                var actual = edge(Bulk.text(value, "id"));
                if (actual == null || !Bulk.hash(value.get("after")).equals(Bulk.hash(actual)))
                    Bulk.fail("RECOVERY_NEEDED", "Updated source edge mismatch");
            }
        }

        default void verifyUnit(Map<String, Object> unit) {
            for (var check : Bulk.objects(unit.getOrDefault("primary_checks", List.of()))) {
                var primary = Bindings.primary(this, Bulk.text(check, "source_id"));
                if (primary.get("marker") == null
                        || !check.get("concept_id").equals(primary.get("concept_id"))
                        || !check.get("relation").equals(primary.get("relation")))
                    Bulk.fail("RECOVERY_NEEDED", "Primary binding pair is incomplete or changed");
            }
            for (var expected : Bulk.objects(unit.get("nodes"))) {
                var actual = node(Bulk.nodeId(expected));
                if (TypedIds.supportsConceptContract(unit.get("concept_contract"))
                        && (Bindings.concept(expected)
                                || "_n2_vocabulary_assertion".equals(Bulk.type(expected))))
                    TypedConcepts.verifyAfter(actual, expected);
                else if (actual == null || !Bulk.hash(expected).equals(Bulk.hash(actual)))
                    Bulk.fail(
                            "RECOVERY_NEEDED", "Committed node changed: " + Bulk.nodeId(expected));
            }
            for (var update : Bulk.objects(unit.getOrDefault("updates", List.of())))
                TypedConcepts.verifyAfter(
                        node(Bulk.text(update, "id")), Bulk.obj(update.get("after")));
            for (var update : Bulk.objects(unit.getOrDefault("edge_updates", List.of())))
                Bindings.verifyAfter(edge(Bulk.text(update, "id")), Bulk.obj(update.get("after")));
            for (var expected : Bulk.objects(unit.get("edges"))) {
                var actual =
                        edges(Bulk.text(expected, "out"), true).stream()
                                .filter(e -> expected.get("id").equals(e.get("id")))
                                .toList();
                if (actual.size() != 1)
                    Bulk.fail("RECOVERY_NEEDED", "Committed relationship missing or duplicated");
                if (TypedIds.supportsConceptContract(unit.get("concept_contract")))
                    Bindings.verifyAfter(actual.getFirst(), Bulk.edgeImage(expected));
                else if (!Bulk.hash(Bulk.edgeImage(expected)).equals(Bulk.hash(actual.getFirst())))
                    Bulk.fail("RECOVERY_NEEDED", "Committed edge changed");
            }
        }
    }
}
