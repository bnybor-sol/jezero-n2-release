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

import us.solkirkman.jezero.json.Json;

import java.util.*;

/** Term discovery and publication of settled source-root sets. */
final class SearchReads {
    private static final System.Logger LOG = System.getLogger(SearchReads.class.getName());

    private SearchReads() {}

    static Map<String, Object> prepareTerms(BulkGraph.Reader reader, Map<String, Object> request) {
        fields(request, "terms");
        var terms = new ArrayList<Map<String, Object>>();
        var refs = new HashSet<String>();
        for (var input : objects(request.get("terms"))) {
            fields(input, "ref", "term", "language", "follow_synonyms");
            String ref = text(input, "ref");
            if (!refs.add(ref)) fail("INVALID_REQUEST", "Duplicate term ref");
            String language = LexicalLanguage.requireLanguage(input, null);
            String term = text(input, "term");
            var query = vocabulary(List.of(m("term", term, "language", language, "relation", "synonym")));
            terms.add(m("ref", ref, "term", term, "language", language, "vocabulary", query,
                    "follow_synonyms", booleanOption(input, "follow_synonyms", true)));
        }
        if (terms.isEmpty()) fail("INVALID_REQUEST", "At least one term is required");
        return m("search_mode", "terms", "terms", terms, "position", 0,
                "source_version_revision", reader.sourceVersionRevision(),
                "revision", reader.revision(), "records", new ArrayList<>());
    }

    static boolean hasWork(Map<String, Object> state) {
        return !Boolean.TRUE.equals(state.get("search_complete"));
    }

    static boolean rootRecall(Map<String, Object> state) {
        return "roots".equals(state.get("search_mode"));
    }

    static boolean streamedResults(Map<String, Object> state) {
        return rootRecall(state) || TreeSearch.active(state);
    }

    static void advance(BulkGraph graph,
            RecallCatalog catalog,
            RecallScoring.Policy policy,
            Map<String, Object> state, int work,
                        int pageBytes, long deadline, int treeParallelism) {
        if (pageBytes <= 0) fail("RESULT_TOO_LARGE", "No response budget remains for search records");
        if (TreeSearch.active(state)) {
            TreeSearch.advance(graph, state, work, pageBytes, deadline, treeParallelism);
            return;
        }
        if ("terms".equals(state.get("search_mode"))) {
            graph.read(reader -> {
                verifyVersion(reader, state);
                discover(reader, state, work, pageBytes, deadline);
                return null;
            });
            return;
        }
        var corpus = state.containsKey("result_ids") ? null
                : RootRecall.advance(graph, catalog, state, policy, work, deadline);
        if (state.containsKey("result_ids")) {
            var witnesses = state.containsKey("witness_operands")
                    ? RootRecall.witnesses(catalog, state, deadline, corpus) : null;
            if (witnesses == null && state.containsKey("witness_operands")) return;
            graph.read(reader -> {
                verifyVersion(reader, state);
                hydrate(reader, state, work, pageBytes, deadline, witnesses);
                return null;
            });
        }
    }

    static void verifyVersion(BulkGraph.Reader reader, Map<String, Object> state) {
        if (!reader.readVersion().equals(state.get("read_version")))
            fail("VIEW_CHANGED", "Read visibility changed during search");
        if (state.containsKey("source_version_revision")
                && !reader.sourceVersionRevision().equals(state.get("source_version_revision")))
            fail("GRAPH_CHANGED", "A source was republished during search; restart the query");
    }

    private static int position(Map<String, Object> state) {
        return ((Number) state.get("position")).intValue();
    }

    private static void discover(BulkGraph.Reader reader, Map<String, Object> state, int work,
                                 int pageBytes, long deadline) {
        var terms = objects(state.get("terms"));
        int position = position(state);
        int bytes = 0;
        for (; position < terms.size() && work > 0 && bytes < pageBytes
                && !deadlineReached(deadline);
             position++, work--) {
            var query = terms.get(position);
            var group = m("record_type", "term_group", "ref", query.get("ref"),
                    "term", query.get("term"), "language", query.get("language"));
            group.putAll(CandidateLookup.discover(reader, objects(query.get("vocabulary")),
                    !Boolean.FALSE.equals(query.get("follow_synonyms")), deadline));
            var parts = CandidateLookup.split(group, pageBytes);
            list(state.get("records")).addAll(parts);
            bytes += Json.bytes(parts);
        }
        state.put("position", position);
        state.put("search_complete", position == terms.size());
    }

    private static void hydrate(BulkGraph.Reader reader, Map<String, Object> state, int work,
                                int pageBytes, long deadline, RootRecall.Witnesses witnesses) {
        var ids = list(state.getOrDefault("explanation", state.get("result_ids")));
        int position = position(state);
        var rows = list(state.get("records"));
        int bytes = 2;
        long start = System.nanoTime();
        String outcome = "partial";
        try {
            for (; position < ids.size() && work > 0 && bytes < pageBytes
                    && !deadlineReached(deadline) && !reader.recallSliceFull();
                 position++, work--) {
                var row = resultRow(reader, state, position, witnesses);
                long previousBytes =
                        ((Number) state.getOrDefault("delivered_bytes", 0)).longValue();
                long textBytes =
                        row != null && row.get("text") instanceof String body
                                ? Json.utf8Length(body)
                                : 0;
                if (textBytes
                        > ((Number) state.getOrDefault("max_bytes", Long.MAX_VALUE)).longValue()
                                - previousBytes) {
                    state.put("stop_reason", "max_bytes");
                    state.put("more_available", true);
                    state.put("byte_limit_reached", true);
                    break;
                }
                int size = Json.bytes(row);
                if (size + 2 > pageBytes) fail("RESULT_TOO_LARGE", "One source root exceeds the response budget");
                int extra = size + (rows.isEmpty() ? 0 : 1);
                if (bytes + extra > pageBytes) break;
                rows.add(row);
                state.put("delivered_bytes", previousBytes + textBytes);
                bytes += extra;
            }
            state.put("position", position);
            state.put("search_complete", position == ids.size() || Boolean.TRUE.equals(state.get("byte_limit_reached")));
            if (position == ids.size()) outcome = "complete";
        } catch (Failure failure) {
            outcome = failure.code;
            if ("WORK_LIMIT".equals(failure.code))
                fail("WORK_LIMIT", "Recall publication: " + failure.getMessage());
            throw failure;
        } finally {
            var metrics = new LinkedHashMap<>(reader.recallMetrics());
            metrics.putAll(m("phase", "publication", "rows", rows.size(), "response_bytes", bytes,
                    "elapsed_ms", (System.nanoTime() - start) / 1_000_000, "outcome", outcome));
            LOG.log(System.Logger.Level.INFO, "Source recall {0}", metrics);
        }
    }

    private static Map<String, Object> resultRow(
            BulkGraph.Reader reader, Map<String, Object> state, int position, RootRecall.Witnesses witnesses) {
        if (state.containsKey("explanation"))
            return obj(list(state.get("explanation")).get(position));
        String id = (String) list(state.get("result_ids")).get(position);
        var root = sourceResult(reader, id);
        if (root == null) {
            state.put("incomplete_observation", true);
            return null;
        }
        var row = new LinkedHashMap<>(root);
        row.put("score", list(state.get("result_scores")).get(position));
        if (witnesses != null) row.put("witnesses", witnesses.forRoot(id));
        else if (state.containsKey("result_witnesses"))
            row.put("witnesses", list(state.get("result_witnesses")).get(position));
        return row;
    }

    private static Map<String, Object> sourceResult(BulkGraph.Reader reader, String id) {
        var root = reader.node(id);
        if (root == null || !"source_root".equals(type(root))) return null;
        try {
            SourceLifecycle.published(reader, root);
        } catch (Failure failure) {
            if ("INCOMPLETE_TREE".equals(failure.code)) return null;
            throw failure;
        }
        return WriteProvenance.sourceResult(id, root);
    }

    static List<Map<String, Object>> replayPage(BulkGraph graph, RecallCatalog catalog,
                                                Map<String, Object> state, int offset, int count, long deadline) {
        if (count == 0) return List.of();
        var witnesses = state.containsKey("witness_operands")
                ? RootRecall.witnesses(catalog, state, deadline, null) : null;
        if (witnesses == null && state.containsKey("witness_operands"))
            state.put("incomplete_observation", true);
        return graph.read(reader -> {
            verifyVersion(reader, state);
            var rows = new ArrayList<Map<String, Object>>(count);
            for (int i = offset; i < offset + count; i++) {
                var row = resultRow(reader, state, i, witnesses);
                if (row != null) rows.add(row);
            }
            return rows;
        });
    }
}
