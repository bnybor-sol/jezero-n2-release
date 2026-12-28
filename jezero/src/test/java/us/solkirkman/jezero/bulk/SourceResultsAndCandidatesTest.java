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

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

class SourceResultsAndCandidatesTest {
    private static final String PREFIX = "sol_n2_";
    private static final String OWNER = "caller";

    private static Map<String, Object> rootResult(String id, String body) {
        return m("source_id", id, "text", body, "writer_principal", TypedIds.securityPrincipal(PREFIX, OWNER),
                "source_locator", null, "original_author", null, "original_timestamp", null);
    }

    private static Map<String, Object> directResult(String id, String body) {
        var row = rootResult(id, body);
        row.put("score", 1.0);
        return row;
    }
    @TempDir Path dir;
    private final TypedIdentityTest.NativeFixture graph =
            new Namespaces(PREFIX, List.of()).run(TypedIdentityTest.NativeFixture::new);

    @Test
    void incrementalCorpusReplacementRetainsOtherRootsAndRecountsPrimaryAndProvenance() {
        var corpus = new RecallScoring.Corpus();
        var origin = m("concept_id", "author", "role", "provenance_concept");
        corpus.add("root-1", Map.of("subject", "occurrence"),
                List.of(origin, m("concept_id", "genre", "role", "genre")));
        corpus.add("root-2", Map.of("genre", "second-occurrence"), List.of(origin));
        assertEquals(1, corpus.primaryFrequency("genre"));
        assertEquals(List.of("root-1", "root-2"), List.copyOf(corpus.roots("genre").keySet()));
        var published = corpus;
        corpus = published.forUpdate();
        corpus.remove("root-1");
        assertEquals(1, corpus.provenance.get("author"));
        assertEquals(Set.of("root-2"), corpus.roots("genre").keySet());
        corpus.add("root-1", Map.of("genre", "new-occurrence"), List.of());
        assertEquals(2, corpus.primaryFrequency("genre"));
        assertEquals("new-occurrence", corpus.bindings("root-1").get("genre"));
        corpus.remove("root-2");
        assertFalse(corpus.provenance.containsKey("author"));
        assertEquals(1, corpus.primaryFrequency("genre"));
        assertTrue(corpus.roots("subject").isEmpty());
        assertEquals(List.of("root-1", "root-2"), List.copyOf(published.roots("genre").keySet()));
        assertEquals(1, published.primaryFrequency("genre"));
        assertEquals(2, published.provenance.get("author"));
        assertEquals("occurrence", published.bindings("root-1").get("subject"));
    }

    @Test
    void recallPreservesExactLegacyTextAndValidatesStoredWriterWhenPresent() {
        new Namespaces(PREFIX, List.of()).run(() -> {
            String body = "  A source from before writer attribution.\r\n";
            String id = TypedIds.hashFieldsFor(PREFIX, "source_root", body);
            var root = m("node_content", body);
            assertEquals(m("source_id", id, "text", body, "source_locator", null,
                    "original_author", null, "original_timestamp", null), WriteProvenance.sourceResult(id, root));

            root.put(WriteProvenance.PRINCIPAL, TypedIds.securityPrincipal(PREFIX, OWNER));
            assertEquals(rootResult(id, body), WriteProvenance.sourceResult(id, root));

            root.put(WriteProvenance.PRINCIPAL, TypedIds.securityPrincipal("puppis_", OWNER));
            assertEquals("INTEGRITY", assertThrows(Failure.class,
                    () -> WriteProvenance.sourceResult(id, root)).code);
        });
    }

    @Test
    void candidateGroupsDeduplicateConceptsWithoutLosingLexicalOrSynonymEvidence() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("candidate", 1000)) {
            String a = concept("seed A", vocabulary(List.of(term("anchor"), term("entry"))));
            String b = concept("neighbor B", vocabulary(List.of(term("other seed"))));
            String c = concept("two-hop C", List.of());
            String d = concept("neighbor D", List.of());
            String antonym = concept("antonym only", List.of());
            String hidden = new Namespaces("outside_", List.of()).run(() -> concept("hidden", List.of()));
            String dangling = TypedIds.concept("concept_leaf", "missing");
            String ba = link(b, a, "synonym"); // Explicitly reverse the walk from A.
            String ad = link(a, d, "synonym");
            String bd = link(b, d, "synonym"); // Triangle and two ways to reach D.
            link(b, c, "synonym");
            link(a, antonym, "antonym");
            link(a, hidden, "synonym");
            link(a, dangling, "synonym");

            var queries = new ArrayList<Map<String, Object>>();
            for (int mask = 0; mask < 24; mask++) {
                StringBuilder variant = new StringBuilder("anchor");
                for (int bit = 0; bit < variant.length(); bit++)
                    if ((mask & (1 << bit)) != 0)
                        variant.setCharAt(bit, Character.toUpperCase(variant.charAt(bit)));
                queries.add(term(variant.toString()));
            }
            queries.add(m("term", "entry", "language", "EN", "relation", "antonym"));
            var firstRequest = forest("only-A", "one-hop request", queries);
            var first = service.handleData("insert_source_trees", firstRequest, OWNER);
            assertEquals("complete", first.get("status"), Json.string(first));
            assertNotNull(first.get("next_cursor"), "Evidence must cross response pages");
            var result = pages(service, "insert_source_trees", first);
            assertEquals(Set.of(a, b, d), rootCandidates(result));
            assertEquals(3, groupItems(result, "candidates").size());
            var reasons = groupItems(result, "candidate_evidence");
            assertEquals(25, reasons.stream().filter(e -> "lexical".equals(e.get("kind"))).count());
            assertTrue(reasons.stream().anyMatch(e -> "entry".equals(e.get("query_term"))
                    && "en".equals(e.get("language")) && "EN".equals(e.get("query_language"))
                    && "antonym".equals(e.get("query_relation")) && "synonym".equals(e.get("term_relation"))
                    && a.equals(e.get("index_witness"))));
            assertTrue(reasons.contains(synonymEvidence(b, a, ba)));
            assertTrue(reasons.contains(synonymEvidence(d, a, ad)));
            assertFalse(Json.string(result).contains(hidden));
            assertFalse(Json.string(result).contains(dangling));
            assertFalse(Json.string(result).contains(antonym));
            assertEquals(result, pages(service, "insert_source_trees",
                    service.handleData("insert_source_trees", firstRequest, OWNER)));

            var both = pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                    forest("A-and-B", "two direct seeds", List.of(term("anchor"), term("other seed"))), OWNER));
            assertEquals(Set.of(a, b, c, d), rootCandidates(both));
            assertEquals(4, groupItems(both, "candidates").size());
            var evidence = groupItems(both, "candidate_evidence");
            assertTrue(evidence.contains(synonymEvidence(d, a, ad)));
            assertTrue(evidence.contains(synonymEvidence(d, b, bd)));
            assertTrue(evidence.contains(synonymEvidence(b, a, ba)));
            assertTrue(evidence.stream().anyMatch(e -> b.equals(e.get("concept_id")) && "lexical".equals(e.get("kind"))));

            var empty = pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                    forest("empty", "no candidate", List.of(term("no hit"))), OWNER));
            assertEquals(Set.of(), rootCandidates(empty));
            assertTrue(groupItems(empty, "candidate_evidence").isEmpty());

            String insertedRoot = SourceIdentityFixture.root("one-hop request", OWNER);
            assertNull(graph.read(r -> Bindings.primary(r, insertedRoot)).get("concept_id"));
            assertEquals("complete", bind(service, "bind-discovered-neighbor", insertedRoot, b, List.of()).get("status"));
            assertEquals(b, graph.read(r -> Bindings.primary(r, insertedRoot)).get("concept_id"));
        }
    }

    @Test
    void termDiscoveryUsesIngestEvidenceAndFencesReadOnlyContinuation() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("terms", 1)) {
            String a = concept("bank", vocabulary(List.of(term("bank"))));
            String b = concept("banking institution", vocabulary(List.of(term("bank"))));
            String c = concept("credit house", vocabulary(List.of(term("credit house"))));
            String hidden = new Namespaces("outside_", List.of()).run(() -> concept("hidden", List.of()));
            link(b, a, "synonym");
            link(c, b, "synonym"); // B is a direct hit here, so C is eligible.
            link(a, hidden, "synonym");
            link(a, TypedIds.concept("concept_leaf", "dangling"), "synonym");
            var request = m("terms", List.of(
                    m("ref", "b", "term", " ＢＡＮＫ ", "language", "EN"),
                    m("ref", "x", "term", "unmatched", "language", "en")));
            int nodes = graph.nodes.size(), edges = graph.edges.size();
            String revision = graph.revision;
            var first = service.handleData(LOOKUP_TERMS, request, OWNER);
            String cursor = text(first, "next_cursor");
            assertFalse((Boolean) first.get("lookup_complete"));
            assertEquals("INVALID_CURSOR",
                    service.handleData(LOOKUP_TERMS, m("cursor", cursor), "other").get("code"));
            var rows = pages(service, LOOKUP_TERMS, first);
            var hits = rows.stream().filter(r -> "b".equals(r.get("ref")))
                    .flatMap(r -> objects(r.get("candidates")).stream()).toList();
            assertEquals(Set.of(a, b, c), new HashSet<>(hits.stream()
                    .map(x -> text(obj(x.get("concept")), "id")).toList()));
            var reasons = rows.stream().filter(r -> "b".equals(r.get("ref")))
                    .flatMap(r -> objects(r.get("candidate_evidence")).stream()).toList();
            assertEquals(Set.of("lexical", "synonym"), new HashSet<>(reasons.stream()
                    .filter(e -> b.equals(e.get("concept_id"))).map(e -> text(e, "kind")).toList()));
            assertTrue(rows.stream().anyMatch(x -> "x".equals(x.get("ref"))
                    && x.get("candidates").equals(List.of()) && Boolean.TRUE.equals(x.get("group_complete"))));
            assertEquals(nodes, graph.nodes.size());
            assertEquals(edges, graph.edges.size());
            assertEquals(revision, graph.revision);
            var repeat = service.handleData(LOOKUP_TERMS, m("cursor", cursor), OWNER);
            assertEquals(repeat, service.handleData(LOOKUP_TERMS, m("cursor", cursor), OWNER));
            assertEquals("INVALID_REQUEST", service.handleData(LOOKUP_TERMS,
                    m("terms", List.of(m("language", "und", "ref", "dup", "term", "bank"), m("language", "und", "ref", "dup", "term", "river"))),
                    OWNER).get("code"));
            graph.revision = uuid();
            assertEquals(repeat, service.handleData(LOOKUP_TERMS, m("cursor", cursor), OWNER));
        }
    }

    @Test
    void termLookupFollowsSynonymsOnlyForTermsThatAllowIt() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
                var service = open("per-term-lookup", 1)) {
            String sol = englishConcept("Sol"), alias = englishConcept("related name");
            String story = englishConcept("story"), tale = englishConcept("tale");
            link(sol, alias, "synonym");
            link(story, tale, "synonym");
            var result = service.handleData(LOOKUP_TERMS, m("terms", List.of(
                    m("ref", "exact", "term", "Sol", "language", "en", "follow_synonyms", false),
                    m("ref", "expanded", "term", "story", "language", "en"))), OWNER);
            var rows = pages(service, LOOKUP_TERMS, result);
            var candidates = new HashMap<String, Set<String>>();
            for (var group : rows) {
                var ids = candidates.computeIfAbsent(text(group, "ref"), ignored -> new HashSet<>());
                for (var candidate : objects(group.get("candidates")))
                    ids.add(text(obj(candidate.get("concept")), "id"));
            }
            assertEquals(Map.of("exact", Set.of(sol), "expanded", Set.of(story, tale)), candidates);
            assertEquals("INVALID_REQUEST", service.handleData(LOOKUP_TERMS, m("terms", List.of(
                    m("ref", "invalid", "term", "Sol", "language", "en", "follow_synonyms", "false"))), OWNER).get("code"));
        }
    }

    @Test
    void exactTreeTermsStayExactThroughStructuralSteps() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
                var service = open("per-term-tree", 1)) {
            String sol = concept("Sol", List.of()), alias = concept("related name", List.of());
            String story = concept("story", List.of()), tale = concept("tale", List.of());
            String whole = concept("containing concept", List.of());
            String wholeAlias = concept("lateral alternative to the whole", List.of());
            link(sol, alias, "synonym");
            link(story, tale, "synonym");
            member(whole, sol);
            link(whole, wholeAlias, "synonym");
            String direct = fixtureRoot(service, "Exact anchor and expanded companion", sol, tale);
            String structural = fixtureRoot(service, "Exact descendant and expanded companion", whole, tale);
            fixtureRoot(service, "Match only through a direct lateral hop", alias, tale);
            fixtureRoot(service, "Match only through a hop after composing", wholeAlias, tale);
            var query = m("node_type", "source_root", "children", List.of(
                    m("concept_id", sol, "follow_synonyms", false), anchor(story)));
            var result = service.handleData(SOURCE_RESULTS, m("search_tree", query,
                    "antonym_search", false), OWNER);
            assertEquals(Set.of(direct, structural), pages(service, SOURCE_RESULTS, result).stream()
                    .map(row -> text(row, "source_id")).collect(java.util.stream.Collectors.toSet()));
            var defaultQuery = m("node_type", "source_root", "children", List.of(anchor(sol), anchor(story)));
            var defaultResult = service.handleData(SOURCE_RESULTS, m("search_tree", defaultQuery,
                    "antonym_search", false), OWNER);
            assertEquals(4, pages(service, SOURCE_RESULTS, defaultResult).size());
            assertEquals("INVALID_REQUEST", service.handleData(SOURCE_RESULTS,
                    m("search_tree", m("concept_id", sol, "follow_synonyms", 0)), OWNER).get("code"));
        }
    }

    @Test
    void reconstructsTreeWitnessesAfterReopeningTheJournal() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter()) {
            String cursor = null;
            Map<String, Object> expected = null;
            List<String> witnesses = List.of();
            try (var service = open("witness-replay", 1)) {
                String left = concept("leaf anchor", List.of());
                String middle = concept("middle of chain", List.of());
                String right = concept("last of chain", List.of());
                link(left, middle, "synonym");
                link(middle, right, "synonym");
                link(right, left, "synonym");
                fixtureRoot(service, "One result with two witnesses", left, right);
                fixtureRoot(service, "Another result", left, right);
                witnesses = List.copyOf(new TreeSet<>(List.of(left, right)));

                var page = service.handleData(SOURCE_RESULTS, tree(left), OWNER);
                while (page.get("next_cursor") instanceof String next) {
                    page = service.handleData(SOURCE_RESULTS, m("cursor", next), OWNER);
                    if (!objects(page.get("records")).isEmpty()) {
                        cursor = next;
                        expected = page;
                        var row = objects(page.get("records")).getFirst();
                        assertEquals(List.of(left), row.get("matched_root_ids"));
                        assertEquals(false, page.get("traversal_complete"));
                        break;
                    }
                }
            }
            assertNotNull(cursor);
            try (var reopened = open("witness-replay", 1)) {
                assertEquals(expected, reopened.handleData(SOURCE_RESULTS, m("cursor", cursor), OWNER));
                graph.revision = uuid();
                assertEquals(expected, reopened.handleData(SOURCE_RESULTS, m("cursor", cursor), OWNER));
                String next = text(expected, "next_cursor");
                var remaining = treePages(reopened, reopened.handleData(SOURCE_RESULTS, m("cursor", next), OWNER));
                assertEquals(1, treeRows(remaining, "records").size());
                String firstId = text(objects(expected.get("records")).getFirst(), "source_id");
                var late = treeRows(remaining, "provenance_updates").stream()
                        .filter(row -> firstId.equals(row.get("source_id"))).findFirst().orElseThrow();
                assertEquals(witnesses, late.get("matched_root_ids"));
                assertEquals(expected, reopened.handleData(SOURCE_RESULTS, m("cursor", cursor), OWNER));
            }
        }
    }

    @Test
    void treeUsesOneSynonymHopUntilTheNextStructuralStep() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("one-lateral-hop", 1)) {
            String a = concept("Anchor A", List.of()), b = concept("Direct synonym B", List.of());
            String c = concept("Two-hop synonym C", List.of());
            String whole = concept("Containing concept", List.of());
            String alias = concept("Containing concept alias", List.of());
            String tail = concept("Second alias of the containing concept", List.of());
            String enclosing = concept("Enclosing concept", List.of());
            String enclosingAlias = concept("Enclosing concept alias", List.of());
            link(a, b, "synonym");
            link(b, c, "synonym");
            link(whole, alias, "synonym");
            link(alias, tail, "synonym");
            link(enclosing, enclosingAlias, "synonym");

            member(whole, b);
            member(enclosing, alias);
            String aRoot = fixtureRoot(service, "Anchor occurrence.", a);
            String bRoot = fixtureRoot(service, "Direct synonym occurrence.", b);
            fixtureRoot(service, "Two consecutive synonyms.", c);
            String wholeRoot = fixtureRoot(service, "Composition occurrence.", whole);
            String aliasRoot = fixtureRoot(service, "One synonym after composition.", alias);
            fixtureRoot(service, "Two synonyms after composition.", tail);
            String enclosingRoot = fixtureRoot(service, "A second structural step.", enclosing);
            String enclosingAliasRoot = fixtureRoot(service, "One synonym after a second structural step.", enclosingAlias);

            var direct = Set.of(aRoot, bRoot);
            assertEquals(direct, matchedSources(service, anchor(a)));
            assertEquals(direct, matchedSources(service, follow("self", "out", anchor(a))));
            assertEquals(direct, matchedSources(service, m("branches", List.of(
                    m("via", "self", "tree", anchor(a)), m("via", "self", "tree", anchor(b))))));
            assertEquals(Set.of(wholeRoot, aliasRoot, enclosingRoot, enclosingAliasRoot),
                    matchedSources(service, m("node_type", "concept", "children", List.of(anchor(a)))));
        }
    }

    private void member(String whole, String component) {
        var props = obj(graph.edges.get(link(whole, component, "composition")).get("properties"));
        props.putAll(m("n2_relation_kind", "semantic_assertion", "concept_role", "member"));
    }

    private Set<String> matchedSources(BulkService service, Map<String, Object> searchTree) {
        return pages(service, SOURCE_RESULTS,
                service.handleData(SOURCE_RESULTS, m("search_tree", searchTree), OWNER)).stream()
                .map(row -> text(row, "source_id")).collect(java.util.stream.Collectors.toSet());
    }

    @Test
    void scopedTreeExclusionAndDepthAreCheckedBeforeDelivery() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("source-tree", 1)) {
            String bank = concept("bank", List.of());
            String river = concept("river", List.of());
            String shallow = "A one-line statement.";
            String found = "  Bank, μ.\r\n", excluded = "The bank financed the river cleanup.";
            bindRoot(service, shallow, bank);
            String kept = fixtureRoot(service, found, bank);
            fixtureRoot(service, excluded, bank, river);
            var selection = m("search_tree", m("node_type", "source_root", "branches", List.of(
                    atRoot(anchor(bank)), m("via", "source_descendant", "exclude", true,
                            "tree", follow("binding", "out", anchor(river))))),
                    "source_filter", m("min_depth", 1), "max_roots", 1);
            var first = service.handleData(SOURCE_RESULTS, selection, OWNER);
            assertEquals(List.of(), first.get("records"));
            var expected = rootResult(kept, found);
            expected.put("matched_root_ids", List.of(kept));
            expected.put("stream", "normal");
            expected.put("streams", List.of("normal"));
            assertEquals(List.of(expected), pages(service, SOURCE_RESULTS, first));

            assertEquals("INVALID_REQUEST", service.handleData(SOURCE_RESULTS,
                    m("expression", List.of(m("op", "push", "concept_id", bank))), OWNER).get("code"));
            assertEquals("INVALID_REQUEST", service.handleData("get_source_concept_paths",
                    m("explain_root", kept, "expression", List.of(m("op", "push", "concept_id", bank))), OWNER).get("code"));
            assertEquals("INVALID_REQUEST", service.handleData(SOURCE_RESULTS,
                    m("search_tree", anchor(bank), "source_filter", m("min_depth", -1)), OWNER).get("code"));
            assertEquals("CONFLICT", service.handleData(SOURCE_RESULTS,
                    m("search_tree", m("branches", List.of(atRoot(anchor(bank)),
                            atRoot(anchor(TypedIds.concept("concept_leaf", "missing")))))), OWNER).get("code"));
        }
    }

    @Test
    void unchangedBranchHasOneEvaluationAcrossOrdinaryAndContrastPlans() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter()) {
            var program = List.of(m("kind", "synonyms", "anchor", "left", "path", "/children/0"),
                    m("kind", "arm", "child", 0, "via", "descendant"),
                    m("kind", "synonyms", "anchor", "right", "path", "/children/1"),
                    m("kind", "arm", "child", 2, "via", "descendant"),
                    m("kind", "group", "mode", "all", "type", "source_root", "branches",
                            List.of(m("step", 1, "exclude", false), m("step", 3, "exclude", false))));
            var variants = List.of(m("step", 0, "target", "opposite one", "evidence", m()),
                    m("step", 0, "target", "opposite two", "evidence", m()));
            var plan = TreeSearchPlan.prepare(new TreeAlternatives.Plan(program, variants, null), program, 4);
            var tasks = obj(plan.get("tasks"));
            var right = tasks.entrySet().stream()
                    .filter(e -> "right".equals(obj(obj(e.getValue()).get("definition")).get("anchor")))
                    .map(Map.Entry::getKey).toList();
            assertEquals(1, right.size());
            var rightArm = tasks.entrySet().stream()
                    .filter(e -> right.getFirst().equals(obj(obj(e.getValue()).get("definition")).get("child")))
                    .map(Map.Entry::getKey).toList();
            assertEquals(1, rightArm.size());
            assertEquals(3, obj(plan.get("consumers")).get(rightArm.getFirst()));
            assertEquals(3, tasks.values().stream().map(Bulk::obj)
                    .filter(task -> "project".equals(obj(task.get("definition")).get("kind"))).count());
        }
    }

    @Test
    void explicitAntonymsChangeOnePositiveOccurrenceAndMergeAcrossPages() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
                var service = open("contrast-pagination", 1)) {
            String enable = concept("enable", List.of());
            String block = concept("block", List.of());
            String audit = concept("audit", List.of());
            String ignore = concept("ignore", List.of());
            String expired = concept("expired", List.of());
            String active = concept("active", List.of());
            String edge = link(enable, block, "antonym");
            link(audit, ignore, "antonym");
            link(expired, active, "antonym");

            String normal = fixtureRoot(service, "Enable with auditing", enable, audit, active);
            String normal2 = fixtureRoot(service, "Enable with an independent audit", enable, audit);
            String shared = fixtureRoot(service, "Discuss enabling and blocking with auditing", enable, block, audit);
            String contrast = fixtureRoot(service, "Block with auditing", block, audit);
            String otherContrast = fixtureRoot(service, "Enable while ignoring audits", enable, ignore);
            fixtureRoot(service, "Block and ignore", block, ignore);
            fixtureRoot(service, "Expired enable with auditing", enable, audit, expired);
            fixtureRoot(service, "Not enabled is merely text", audit);
            var selection = m("search_tree", m("node_type", "source_root",
                    "children", List.of(anchor(enable), anchor(audit)),
                    "branches", List.of(m("via", "source_descendant", "exclude", true,
                            "tree", follow("binding", "out", anchor(expired))))),
                    "source_filter", m("min_depth", 1));
            var first = service.handleData(SOURCE_RESULTS, selection, OWNER);
            assertEquals(List.of(), first.get("records"));
            assertNotNull(first.get("next_cursor"));
            var responses = treePages(service, first);
            var rows = treeRows(responses, "records");
            assertEquals(5, rows.size());
            assertEquals(Set.of(normal, normal2, shared, contrast, otherContrast),
                    rows.stream().map(r -> text(r, "source_id")).collect(java.util.stream.Collectors.toSet()));
            var earliest = responses.stream().filter(p -> !objects(p.get("records")).isEmpty()).findFirst().orElseThrow();
            assertEquals(false, earliest.get("traversal_complete"));
            assertEquals(List.of("normal", "contrast", "normal", "contrast"),
                    rows.subList(0, 4).stream().map(r -> r.get("stream")).toList());
            var sharedRow = rows.stream().filter(r -> shared.equals(r.get("source_id"))).findFirst().orElseThrow();
            var updated = treeRows(responses, "provenance_updates").stream()
                    .filter(row -> shared.equals(row.get("source_id"))).reduce((a, b) -> b).orElse(sharedRow);
            assertEquals(List.of("normal", "contrast"), updated.get("streams"));
            assertEquals(List.of(m("path", "/children/0", "from_concept_id", enable,
                    "to_concept_id", block, "antonym_edge_id", edge)), updated.get("antonym_substitutions"));
            var contrastRow = rows.stream().filter(r -> contrast.equals(r.get("source_id"))).findFirst().orElseThrow();
            assertEquals(List.of(m("path", "/children/0", "from_concept_id", enable,
                    "to_concept_id", block, "antonym_edge_id", edge)), contrastRow.get("antonym_substitutions"));
            var limited = new LinkedHashMap<>(selection);
            limited.put("max_roots", 2);
            var limitedPages = treePages(service, service.handleData(SOURCE_RESULTS, limited, OWNER));
            var firstTwo = treeRows(limitedPages, "records");
            assertEquals(2, firstTwo.size());
            assertEquals(List.of("normal", "contrast"), firstTwo.stream().map(r -> r.get("stream")).toList());
            assertEquals(2, new HashSet<>(firstTwo.stream().map(r -> text(r, "source_id")).toList()).size());
            assertEquals(false, limitedPages.getLast().get("traversal_complete"));
            assertEquals("max_roots", limitedPages.getLast().get("stop_reason"));
            assertEquals(responses, treePages(service, first));
        }
    }

    @Test
    void readyHitsWaitForTheirTurnUntilTheOtherStreamIsExhausted() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
                var service = open("ready-streams", 1)) {
            String concept = concept("match witness", List.of());
            String firstContrast = fixtureRoot(service, "First contrast hit", concept);
            String secondContrast = fixtureRoot(service, "Second contrast hit", concept);
            String thirdContrast = fixtureRoot(service, "Third contrast hit", concept);
            String ordinary = fixtureRoot(service, "Normal hit", concept);
            var state = m("tree_plan", m("ordinary", "normal", "tasks", m("normal", m(), "opposite", m()),
                            "variants", List.of(m("projection", "opposite", "evidence", m("path", "",
                                    "from_concept_id", concept, "to_concept_id", concept)))),
                    "result_ids", new ArrayList<>(), "position", 0, "origins", m(), "roots", m(),
                    "records", new ArrayList<>(), "max_roots", 3, "max_bytes", Long.MAX_VALUE);
            var first = new TreeReadyResults(state);
            first.offer("opposite", firstContrast, Set.of(concept));
            first.offer("opposite", secondContrast, Set.of(concept));
            first.offer("opposite", thirdContrast, Set.of(concept));
            assertFalse(first.hasDeliverable());
            assertTrue(first.needsMatches(), "Queued contrast hits cannot consume the normal stream's turn");
            graph.read(reader -> { first.deliver(reader, 128, 16384, Long.MAX_VALUE); return null; });
            assertEquals(List.of(), objects(state.get("records")));
            assertEquals(false, state.get("search_complete"));

            var next = new TreeReadyResults(state);
            next.offer("normal", ordinary, Set.of(concept));
            graph.read(reader -> { next.deliver(reader, 128, 16384, Long.MAX_VALUE); return null; });
            var records = objects(state.get("records"));
            assertEquals(List.of(ordinary, firstContrast),
                    records.stream().map(row -> text(row, "source_id")).toList());
            assertEquals(List.of("normal", "contrast"), records.stream().map(row -> text(row, "stream")).toList());
            assertFalse(next.hasDeliverable());
            assertTrue(next.needsMatches());

            state.put("records", new ArrayList<>());
            var end = new TreeReadyResults(state);
            end.offer("opposite", ordinary, Set.of(concept));
            end.finishProjection("normal");
            assertTrue(end.hasDeliverable());
            graph.read(reader -> { end.deliver(reader, 128, 16384, Long.MAX_VALUE); return null; });
            assertEquals(List.of(secondContrast), objects(state.get("records")).stream()
                    .map(row -> text(row, "source_id")).toList());
            assertEquals("max_roots", state.get("stop_reason"));
            assertEquals(true, state.get("search_complete"));
            var update = objects(state.get("page_provenance_updates")).getFirst();
            assertEquals(ordinary, update.get("source_id"));
            assertEquals(List.of("normal", "contrast"), update.get("streams"));
        }
    }

    @Test
    void offlineEnglishThesaurusKeepsFlagsAndProvenanceIndependent() throws Exception {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
                var service = open("thesaurus", 1000)) {
            String enabled = englishConcept("enable");
            String allowed = englishConcept("allow");
            String disabled = englishConcept("disable");
            String blocked = englishConcept("block");
            String edge = link(enabled, blocked, "antonym");
            bindEnglishRoot(service, "enable source", enabled);
            bindEnglishRoot(service, "allow source", allowed);
            bindEnglishRoot(service, "disable source", disabled);
            bindEnglishRoot(service, "block source", blocked);

            var search = tree(enabled);
            assertEquals(Set.of("enable source", "block source"), bodySet(pages(service, SOURCE_RESULTS,
                    service.handleData(SOURCE_RESULTS, search, OWNER))));
            assertEquals("THESAURUS_CONFIGURATION", service.handleData(SOURCE_RESULTS,
                    m("search_tree", anchor(enabled), "thesaurus", true), OWNER).get("code"));
            Files.writeString(dir.resolve("thesaurus.tsv"), "# n2-thesaurus-v1\tEnglish fixture 1\n"
                    + "synonym\tenable\tallow\nantonym\tenable\tdisable\nantonym\tenable\tblock\n");
            assertEquals(Set.of("enable source"), bodySet(pages(service, SOURCE_RESULTS, service.handleData(
                    SOURCE_RESULTS, m("search_tree", anchor(enabled), "antonym_search", false), OWNER))));
            assertEquals(Set.of("enable source", "allow source"), bodySet(pages(service, SOURCE_RESULTS,
                    service.handleData(SOURCE_RESULTS, m("search_tree", anchor(enabled),
                            "antonym_search", false, "thesaurus", true), OWNER))));
            assertEquals(Set.of("enable source"), bodySet(pages(service, SOURCE_RESULTS,
                    service.handleData(SOURCE_RESULTS, m("search_tree", m("concept_id", enabled,
                            "follow_synonyms", false), "antonym_search", false, "thesaurus", true), OWNER))));
            var first = service.handleData(SOURCE_RESULTS, m("search_tree", anchor(enabled),
                    "antonym_search", true, "thesaurus", true), OWNER);
            assertEquals("English fixture 1", first.get("thesaurus_resource"));
            var rows = pages(service, SOURCE_RESULTS, first);
            assertEquals(Set.of("enable source", "allow source", "disable source", "block source"), bodySet(rows));
            for (var row : rows) {
                if ("disable source".equals(row.get("text"))) assertEquals(
                        List.of(m("path", "", "from_concept_id", enabled, "to_concept_id", disabled,
                                "thesaurus_resource", "English fixture 1")), row.get("antonym_substitutions"));
                if ("block source".equals(row.get("text"))) assertEquals(
                        List.of(m("path", "", "from_concept_id", enabled, "to_concept_id", blocked,
                                "antonym_edge_id", edge, "thesaurus_resource", "English fixture 1")),
                        row.get("antonym_substitutions"));
            }
        }
    }

    @Test
    void treeUsesTypedDirectionAndRejectsSplitCausalEvidence() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("relationship-tree", 1)) {
            String a = concept("A cause", List.of()), b = concept("B effect", List.of());
            String whole = concept("causal occurrence", List.of());
            String split = concept("shared concept", List.of());
            String reverse = concept("reverse occurrence", List.of());
            String legitimate = fixtureRoot(service, "A causes B.", whole);
            String other = fixtureRoot(service, "Shared concept with independent reviews.", split);
            String backwards = fixtureRoot(service, "B causes A.", reverse);
            assertion(whole, a, "cause", "one-occurrence", legitimate);
            assertion(whole, b, "effect", "one-occurrence", legitimate);
            assertion(split, a, "cause", "first-occurrence", other);
            assertion(split, b, "effect", "second-occurrence", other);
            assertion(reverse, b, "cause", "reversed", backwards);
            assertion(reverse, a, "effect", "reversed", backwards);
            var query = m("search_tree", m("node_type", "concept", "branches", List.of(
                    m("via", "composition", "role", "cause", "tree", anchor(a)),
                    m("via", "composition", "role", "effect", "tree", anchor(b)))));
            var pages = pages(service, SOURCE_RESULTS, service.handleData(SOURCE_RESULTS, query, OWNER));
            assertEquals(List.of(legitimate), pages.stream().map(row -> row.get("source_id")).toList());
            assertEquals(List.of(whole), pages.getFirst().get("matched_root_ids"));
        }
    }

    @Test
    void nestedChildrenCanMatchAtUnequalDepthsAndRequireAProperInnerAncestor() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("nested-ancestors", 1)) {
            String a = concept("Sol", List.of()), b = concept("Puppis", List.of());
            String c = concept("Story", List.of()), d = concept("setting", List.of());
            String e = concept("event", List.of());
            String aligned = nestedFixture(service, "A source with unequal matching depths", a, b, c, d, e);
            String flat = fixtureRoot(service, "The groups share only the top of this source", a, b, c, d, e);
            var simple = m("search_tree", m("node_type", "source_root",
                    "children", List.of(anchor(a), anchor(b), anchor(c))));
            assertEquals(Set.of(aligned, flat), pages(service, SOURCE_RESULTS,
                    service.handleData(SOURCE_RESULTS, simple, OWNER)).stream()
                    .map(row -> text(row, "source_id")).collect(java.util.stream.Collectors.toSet()));
            var nested = m("search_tree", m("node_type", "source_root", "children",
                    List.of(anchor(a), m("children", List.of(anchor(b), anchor(c))),
                            m("children", List.of(anchor(d), anchor(e))))));
            var matches = pages(service, SOURCE_RESULTS, service.handleData(SOURCE_RESULTS, nested, OWNER));
            assertEquals(List.of(aligned), matches.stream().map(row -> row.get("source_id")).toList());
            assertEquals(List.of(aligned), matches.getFirst().get("matched_root_ids"));
        }
    }

    @Test
    void phraseSearchJoinsWithinTheSameBranchAcrossContinuations() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("phrase-branch-join", 1)) {
            String other = concept("Outside the phrase", List.of());
            String rare = concept("Rare expression", List.of());
            String alias = concept("Rare equivalent", List.of());
            String common = concept("Common subject", List.of());
            link(rare, alias, "synonym");
            String nested = nestedFixture(service, "Both terms share one branch", other, alias, common, other, other);
            fixtureRoot(service, "Both terms are direct children of the root", alias, common);
            String separated = nestedFixture(service, "The terms sit in separate branches", other, alias, other, common, other);

            var terms = List.of(anchor(rare), m("concept_id", common, "follow_synonyms", false));
            var phrase = m("node_type", "source_branch", "children", terms);
            var expected = matchedSources(service, m("node_type", "source_branch", "branches",
                    terms.stream().map(term -> m("via", "descendant", "tree", term)).toList()));
            assertEquals(Set.of(nested), expected);
            assertEquals(expected, matchedSources(service, phrase));

            var reversed = m("node_type", "source_branch", "children", terms.reversed());
            var request = m("search_tree", m("node_type", "source_root", "children", List.of(reversed)),
                    "source_filter", m("min_depth", 3), "antonym_search", false);
            var hits = pages(service, SOURCE_RESULTS, service.handleData(SOURCE_RESULTS, request, OWNER));
            assertEquals(List.of(nested), hits.stream().map(row -> row.get("source_id")).toList());
            assertEquals(List.of(nested), hits.getFirst().get("matched_root_ids"));

            assertEquals(Set.of(nested, separated), matchedSources(service,
                    m("node_type", "source_branch", "match", "any", "children", terms)));

            String opposite = concept("Opposite expression", List.of());
            link(rare, opposite, "antonym");
            String contrast = nestedFixture(service, "Opposite term shares the common branch", other,
                    opposite, common, other, other);
            var contrastRequest = m("search_tree", m("node_type", "source_root", "children", List.of(phrase)));
            var both = pages(service, SOURCE_RESULTS, service.handleData(SOURCE_RESULTS, contrastRequest, OWNER));
            assertEquals(List.of(nested, contrast), both.stream().map(row -> row.get("source_id")).toList());
            assertEquals(List.of("normal", "contrast"), both.stream().map(row -> row.get("stream")).toList());
        }
    }

    @Test
    void phraseParentsRecordConceptCorrespondenceFromReturnedContextsByDefault() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("phrase-parent-contexts", 1)) {
            String n2 = concept("N2", List.of());
            String memory = concept("Memory", List.of());
            String phrase = concept("N2 memory", List.of());
            String retrieve = concept("Retrieve a turn", List.of());
            String recover = concept("Recover an exchange", List.of());
            String heap = concept("Measure heap usage", List.of());
            String first = concept("Look up an old turn", List.of());
            String second = concept("Recover yesterday's exchange", List.of());
            String third = concept("N2 memory used by an import", List.of());
            obj(graph.edges.get(link(retrieve, recover, "synonym")).get("properties"))
                    .put("n2_relation_kind", "concept_synonym");
            String left = phraseContext(service, "First source passage", first, phrase, n2, memory, retrieve);
            String right = phraseContext(service, "Second source passage", second, phrase, n2, memory, recover);
            String unrelated = phraseContext(service, "Memory used by an import", third, phrase, n2, memory, heap);
            var inner = m("node_type", "source_branch", "children", List.of(anchor(n2), anchor(memory)));
            var selection = m("search_tree", m("node_type", "source_root", "children", List.of(inner)),
                    "antonym_search", false);
            var optedOut = new LinkedHashMap<>(selection);
            optedOut.put(PhraseParents.OPTION, false);

            var off = treePages(service, service.handleData(SOURCE_RESULTS, optedOut, OWNER));
            var readOnly = treePages(service, service.handleData(SOURCE_RESULTS, selection, OWNER, false));
            assertEquals(treeRows(off, "records"), treeRows(readOnly, "records"));
            assertFalse(readOnly.getLast().containsKey("parent_comparison"));
            assertFalse(off.getLast().containsKey("parent_comparison"));
            assertTrue(graph.edges.values().stream().noneMatch(PhraseParents::edge));

            var limited = new LinkedHashMap<>(selection);
            limited.put("max_roots", 1);
            var limitedPages = treePages(service, service.handleData(SOURCE_RESULTS, limited, OWNER));
            assertEquals(1, treeRows(limitedPages, "records").size());
            assertFalse(limitedPages.getLast().containsKey("parent_comparison"));
            assertTrue(graph.edges.values().stream().noneMatch(PhraseParents::edge));

            var result = treePages(service, service.handleData(SOURCE_RESULTS, selection, OWNER));
            assertEquals(Set.of(left, right, unrelated), treeRows(result, "records").stream()
                    .map(hit -> text(hit, "source_id")).collect(java.util.stream.Collectors.toSet()));
            var comparison = obj(result.getLast().get("parent_comparison"));
            assertEquals("complete", comparison.get("status"), comparison.toString());
            var edges = graph.edges.values().stream().filter(PhraseParents::edge).toList();
            assertEquals(1, edges.size());
            var edge = edges.getFirst();
            assertEquals(Set.of(first, second), Set.of(text(edge, "out"), text(edge, "in")));
            var proof = Bindings.assertions(edge).getFirst();
            assertEquals(Set.of(left, right), new HashSet<>(list(proof.get("evidence"))));
            assertEquals(2, list(proof.get("source_parents")).size());
            assertEquals(2, list(proof.get("phrase_branches")).size());

            treePages(service, service.handleData(SOURCE_RESULTS, selection, OWNER));
            assertEquals(List.of(proof), Bindings.assertions(graph.edges.get(text(edge, "id"))));
            assertEquals(Set.of(right), matchedSources(service, m("node_type", "concept", "branches",
                    List.of(m("via", PhraseParents.RELATION, "tree", anchor(first))))));
            assertEquals(Set.of(left), matchedSources(service, m("node_type", "concept", "branches",
                    List.of(m("via", PhraseParents.RELATION, "tree", anchor(second))))));
        }
    }

    @Test
    void phraseAlternativesJoinAtTheSameBranchAndStreamRootResults() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("phrase-alternative-slots", 1)) {
            String rainbow = concept("rainbow", List.of());
            String capital = concept("Rainbow", List.of());
            String plural = concept("rainbows", List.of());
            String sock = concept("sock", List.of());
            String socks = concept("socks", List.of());
            String branch = concept("rainbow socks", List.of());
            String parent = concept("a colored sock example", List.of());
            String sibling = concept("clothing", List.of());
            String first = phraseContext(service, "Look for a rainbow sock", parent, branch, rainbow, sock, sibling);
            String second = phraseContext(service, "Look for Rainbow socks", parent, branch, capital, socks, sibling);
            String third = phraseContext(service, "The rainbows sock example", parent, branch, plural, sock, sibling);
            fixtureRoot(service, "Only the turn contains both words", capital, socks);
            phraseContext(service, "Only the first slot matches", parent, branch, rainbow, sibling, sibling);

            var colors = m("match", "any", "children", List.of(anchor(rainbow),
                    m("match", "any", "children", List.of(anchor(capital), anchor(plural)))));
            var clothing = m("match", "any", "children", List.of(anchor(sock), anchor(socks)));
            var phrase = m("node_type", "source_branch", "children", List.of(colors, clothing));
            var root = m("node_type", "source_root", "children", List.of(phrase));
            var request = m("search_tree", root, "antonym_search", false, "source_filter", m("min_depth", 3));
            var responses = treePages(service, service.handleData(SOURCE_RESULTS, request, OWNER));
            var rows = treeRows(responses, "records");
            assertEquals(Set.of(first, second, third), rows.stream().map(row -> text(row, "source_id"))
                    .collect(java.util.stream.Collectors.toSet()));
            assertTrue(rows.stream().allMatch(row -> row.get("matched_root_ids").equals(List.of(row.get("source_id")))));
            assertEquals(false, responses.stream().filter(page -> !objects(page.get("records")).isEmpty())
                    .findFirst().orElseThrow().get("traversal_complete"));
            assertEquals("complete", obj(responses.getLast().get("parent_comparison")).get("status"));

            var expanded = new ArrayList<Map<String, Object>>();
            for (String color : List.of(rainbow, capital, plural))
                for (String item : List.of(sock, socks))
                    expanded.add(m("node_type", "source_branch", "children", List.of(anchor(color), anchor(item))));
            assertEquals(Set.of(first, second, third), matchedSources(service,
                    m("node_type", "source_root", "match", "any", "children", expanded)));
            assertEquals(Set.of(first, second, third), matchedSources(service, m("node_type", "source_root", "children",
                    List.of(m("node_type", "source_branch", "children", List.of(clothing, colors))))));
            assertEquals(Set.of(first, second, third), matchedSources(service, m("node_type", "source_root", "children",
                    List.of(m("node_type", "source_branch", "children", List.of(clothing, colors, colors))))));

            var limited = treePages(service, service.handleData(SOURCE_RESULTS, m("search_tree", root,
                    "antonym_search", false, PhraseParents.OPTION, false, "max_roots", 1), OWNER));
            assertEquals(1, treeRows(limited, "records").size());
            assertEquals("max_roots", limited.getLast().get("stop_reason"));
        }
    }

    private String phraseContext(BulkService service, String body, String parent, String phrase,
                                 String left, String right, String context) {
        var steps = List.of(m("op", "push", "node_ref", "parent", "content", "Parent passage"),
                m("op", "push", "node_ref", "phrase", "content", "N2 memory"),
                m("op", "push", "node_ref", "left", "content", "N2"), m("op", "pop"),
                m("op", "push", "node_ref", "right", "content", "memory"), m("op", "pop"), m("op", "pop"),
                m("op", "push", "node_ref", "context", "content", "Other child"), m("op", "pop"), m("op", "pop"));
        var inserted = pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                forest("phrase-parent-" + hash(body), body, List.of(), steps), OWNER));
        var refs = List.of("parent", "phrase", "left", "right", "context");
        var bindings = List.of(parent, phrase, left, right, context);
        for (int i = 0; i < refs.size(); i++) {
            String id = mapping(inserted, refs.get(i));
            assertEquals("complete", finishBind(service, "bind-" + id, id, bindings.get(i)).get("status"));
        }
        return mapping(inserted, "root");
    }

    private String nestedFixture(BulkService service, String body, String a, String b, String c, String d, String e) {
        var ops = new ArrayList<Map<String, Object>>();
        ops.add(m("op", "push", "node_ref", "a", "content", "Sol source atom"));
        ops.add(m("op", "pop"));
        ops.add(m("op", "push", "node_ref", "pair", "content", "Puppis narrative"));
        ops.add(m("op", "push", "node_ref", "b", "content", "Puppis atom"));
        ops.add(m("op", "pop"));
        ops.add(m("op", "push", "node_ref", "deep", "content", "Story clause"));
        ops.add(m("op", "push", "node_ref", "c", "content", "Story atom"));
        ops.add(m("op", "pop"));
        ops.add(m("op", "pop"));
        ops.add(m("op", "pop"));
        ops.add(m("op", "push", "node_ref", "context", "content", "Story context"));
        ops.add(m("op", "push", "node_ref", "d", "content", "Setting atom"));
        ops.add(m("op", "sibling", "node_ref", "e", "content", "Event atom"));
        ops.add(m("op", "pop"));
        ops.add(m("op", "pop"));
        var result = pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                forest("nested-structure-" + hash(body), body, List.of(), ops), OWNER));
        var refs = List.of("a", "b", "c", "d", "e");
        var concepts = List.of(a, b, c, d, e);
        for (int i = 0; i < refs.size(); i++) {
            String id = mapping(result, refs.get(i));
            assertEquals("complete", finishBind(service, "bind-" + id, id, concepts.get(i)).get("status"));
        }
        return mapping(result, "root");
    }

    private void assertion(String whole, String component, String role, String scope, String evidence) {
        var props = obj(graph.edges.get(link(whole, component, "composition")).get("properties"));
        props.putAll(m("n2_relation_kind", "semantic_assertion", "concept_role", role,
                "n2_assertions", Json.string(List.of(m("operation_scope", scope, "evidence", List.of(evidence))))));
    }

    private static Map<String, Object> anchor(String id) {
        return m("concept_id", id);
    }

    private static Map<String, Object> tree(String id) {
        return m("search_tree", anchor(id));
    }

    private static Map<String, Object> follow(String via, String direction, Map<String, Object> tree) {
        return m("branches", List.of(m("via", via, "direction", direction, "tree", tree)));
    }

    private static Map<String, Object> atRoot(Map<String, Object> tree) {
        return m("via", "source_descendant", "tree", follow("binding", "out", tree));
    }

    @Test
    void prioritiesRankVerifiedRootsAcrossWorkPagesAndFallBackOnlyWhenTheTierIsEmpty() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("query-priorities", 2)) {
            String a = concept("priority a", List.of());
            String b = concept("priority b", List.of());
            String c = concept("lower c", List.of());
            String d = concept("lower d", List.of());
            String e = concept("unmarked e", List.of());
            String missing = concept("missing top", List.of());
            String synonym = concept("alternate priority b", List.of());
            link(b, synonym, "synonym");
            String best = nestedFixture(service, "Best source", a, synonym, e, e, e);
            String lower = nestedFixture(service, "Lower score source", a, c, d, c, d);
            String fallback = nestedFixture(service, "Fallback source", c, c, d, c, d);
            var query = m("node_type", "source_root", "match", "any", "children", List.of(
                    m("concept_id", a, "priority", 1), m("concept_id", b, "priority", 1),
                    m("concept_id", c, "priority", 2), m("concept_id", d, "priority", 2), anchor(e)));
            var pages = treePages(service, service.handleData(SOURCE_RESULTS,
                    m("search_tree", query, "max_roots", 1, "antonym_search", false,
                            PhraseParents.OPTION, false), OWNER));
            assertTrue(pages.size() > 1);
            assertEquals(List.of(), pages.getFirst().get("records"));
            var rows = treeRows(pages, "records");
            assertEquals(List.of(best), rows.stream().map(row -> text(row, "source_id")).toList());
            assertEquals(Json.string(List.of(m("path", "/children/0", "priority", 1),
                                 m("path", "/children/1", "priority", 1))),
                    Json.string(rows.getFirst().get("matched_priority_parts")));
            assertEquals("max_roots", pages.getLast().get("stop_reason"));

            assertEquals(List.of(best, lower), rankedRootIds(service, query, false));
            var emptyTop = m("node_type", "source_root", "match", "any", "children", List.of(
                    m("concept_id", missing, "priority", 1), m("concept_id", c, "priority", 2)));
            assertEquals(new ArrayList<>(new TreeSet<>(List.of(lower, fallback))),
                    rankedRootIds(service, emptyTop, false));

            String shallow = concept("filtered priority", List.of());
            bindRoot(service, "Shallow highest source", shallow);
            var filtered = m("node_type", "source_root", "match", "any", "children", List.of(
                    m("concept_id", shallow, "priority", 1), m("concept_id", c, "priority", 2)));
            var eligible = treeRows(treePages(service, service.handleData(SOURCE_RESULTS,
                    m("search_tree", filtered, "antonym_search", false, "source_filter", m("min_depth", 2)), OWNER)),
                    "records");
            assertEquals(new ArrayList<>(new TreeSet<>(List.of(lower, fallback))),
                    eligible.stream().map(row -> text(row, "source_id")).toList());
        }
    }

    @Test
    void prioritiesRequireAWholeBranchAndKeepContrastOnTheSharedDiscoveryTier() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("priority-branches", 40)) {
            String a = concept("priority subject", List.of());
            String b = concept("phrase b", List.of());
            String c = concept("phrase c", List.of());
            String common = concept("common term", List.of());
            String opposite = concept("opposite priority subject", List.of());
            link(a, opposite, "antonym");
            String best = nestedFixture(service, "Whole branch", a, b, c, common, common);
            String split = nestedFixture(service, "Split branches", a, b, common, c, common);
            nestedFixture(service, "Common fallback", common, common, common, common, common);
            var phrase = m("node_type", "source_branch", "priority", 1, "children",
                    List.of(anchor(b), anchor(c)));
            var query = m("node_type", "source_root", "match", "any", "children", List.of(
                    m("concept_id", a, "priority", 1), phrase, m("concept_id", common, "priority", 2)));
            var pages = treePages(service, service.handleData(SOURCE_RESULTS,
                    m("search_tree", query, "antonym_search", true, PhraseParents.OPTION, false), OWNER));
            var rows = treeRows(pages, "records");
            assertEquals(List.of(best, split), rows.stream().map(row -> text(row, "source_id")).toList());
            assertEquals(3, list(rows.getFirst().get("matched_priority_parts")).size());
            assertEquals(2, list(rows.getLast().get("matched_priority_parts")).size());
            assertTrue(rows.stream().allMatch(row -> List.of("normal").equals(row.get("streams"))));

            String contrast = nestedFixture(service, "Eligible contrast", opposite, common, common, common, common);
            var alternating = treeRows(treePages(service, service.handleData(SOURCE_RESULTS,
                    m("search_tree", query, "antonym_search", true, PhraseParents.OPTION, false), OWNER)), "records");
            assertEquals(List.of(best, contrast, split),
                    alternating.stream().map(row -> text(row, "source_id")).toList());
            assertEquals("contrast", alternating.get(1).get("stream"));
            assertEquals("/children/0", objects(alternating.get(1).get("antonym_substitutions")).getFirst().get("path"));

            var excluded = m("node_type", "source_root", "match", "any", "children", List.of(anchor(a)),
                    "branches", List.of(m("via", "descendant", "exclude", true, "priority", 1, "tree", anchor(b))));
            assertEquals("INVALID_REQUEST", service.handleData(SOURCE_RESULTS,
                    m("search_tree", excluded), OWNER).get("code"));
            assertEquals("INVALID_REQUEST", service.handleData(SOURCE_RESULTS,
                    m("search_tree", m("node_type", "source_root", "children", List.of(
                            m("concept_id", a, "priority", 1)))), OWNER).get("code"));
        }
    }

    private List<String> rankedRootIds(BulkService service, Map<String, Object> tree, boolean antonyms) {
        var pages = treePages(service, service.handleData(SOURCE_RESULTS,
                m("search_tree", tree, "antonym_search", antonyms, PhraseParents.OPTION, false), OWNER));
        return treeRows(pages, "records").stream().map(row -> text(row, "source_id")).toList();
    }

    @Test
    void ordinaryResultsKeepExactTextAndOneRootAcrossSeedsAndPages() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("recall", 1)) {
            String original = "  Original,\r\nμετά \uD83E\uDE77\r\n ";
            String another = "A second root.\n", isolated = "Not reachable.";
            var first = pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                    forest("first-root", original, List.of()), OWNER));
            pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                    forest("second-root", another, List.of()), OWNER));
            pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                    forest("unreachable", isolated, List.of()), OWNER));
            String firstId = SourceIdentityFixture.root(original, OWNER), secondId = SourceIdentityFixture.root(another, OWNER);
            String leaf = first.stream().filter(r -> "source_leaf".equals(r.get("node_type"))
                    && "mapping".equals(r.get("record_type"))).map(r -> text(r, "id")).findFirst().orElseThrow();
            String concept = concept("common concept", List.of());
            assertEquals("complete", finishBind(service, "bind-leaf", leaf, concept).get("status"));
            assertEquals("complete", finishBind(service, "bind-second", secondId, concept).get("status"));
            graph.nodes.get(firstId).put("writer_attribution", "backfilled");

            var request = m("source_nodes", List.of(seed("root", firstId), seed("again", firstId), seed("leaf", leaf)),
                    "concept_nodes", List.of(seed("concept", concept), seed("again", concept)));
            var page = service.handleData(SOURCE_RESULTS, request, OWNER);
            String cursor = text(page, "next_cursor");
            assertEquals("INVALID_CURSOR", service.handleData("get_source_concept_paths", m("cursor", cursor), OWNER).get("code"));
            assertEquals("INVALID_CURSOR", service.handleData(SOURCE_RESULTS, m("cursor", cursor), "other").get("code"));
            assertEquals(Set.of("contract", "api_revision", "status", "traversal_complete", "records",
                    "offset", "results_complete", "safe_continuation", "next_cursor",
                            "scoring",
                            "threshold",
                            "stop_reason",
                            "more_available",
                            "recall_progress"), page.keySet());
            var progress = obj(page.get("recall_progress"));
            assertTrue(Set.of("enumerating_roots", "indexing_bindings", "scoring").contains(progress.get("phase")));
            var rows = pages(service, SOURCE_RESULTS, page);
            assertEquals(2, rows.size());
            assertEquals(Set.of(directResult(firstId, original), directResult(secondId, another)), new HashSet<>(rows));
            assertFalse(Json.string(rows).contains(isolated));

            var only = service.handleData(SOURCE_RESULTS,
                    m("source_nodes", List.of(seed("root", SourceIdentityFixture.root(isolated, OWNER)))), OWNER);
            assertEquals(List.of(directResult(SourceIdentityFixture.root(isolated, OWNER), isolated)), only.get("records"));
            String unbound = concept("not bound to anything", List.of());
            var empty = service.handleData(SOURCE_RESULTS, m("concept_nodes", List.of(seed("unused", unbound))), OWNER);
            assertEquals(List.of(), pages(service, SOURCE_RESULTS, empty));

            graph.revision = uuid();
            assertNotEquals("error", service.handleData(SOURCE_RESULTS, m("cursor", cursor), OWNER).get("status"));
        }
    }

    @Test
    void recallContinuationSkipsASelectedRootThatDisappears() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("live-recall", 1)) {
            String first = "First result", second = "Second result";
            for (String body : List.of(first, second))
                pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                        forest("write-" + body, body, List.of()), OWNER));
            var ids = new TreeSet<>(List.of(SourceIdentityFixture.root(first, OWNER), SourceIdentityFixture.root(second, OWNER)));
            var request = m("source_nodes", List.of(seed("first", ids.first()), seed("second", ids.last())));
            var page = service.handleData(SOURCE_RESULTS, request, OWNER);
            for (int attempt = 0; attempt < 20 && objects(page.get("records")).isEmpty(); attempt++)
                page = service.handleData(SOURCE_RESULTS, m("cursor", text(page, "next_cursor")), OWNER);
            assertEquals(ids.first(), objects(page.get("records")).getFirst().get("source_id"));

            graph.nodes.remove(ids.last());
            graph.revision = uuid();
            var continuation = m("cursor", text(page, "next_cursor"));
            var last = service.handleData(SOURCE_RESULTS, continuation, OWNER);
            assertEquals(List.of(), last.get("records"));
            assertEquals("partial", last.get("coverage"));
            assertEquals(true, last.get("results_complete"));
            assertNull(last.get("next_cursor"));
            assertEquals(last, service.handleData(SOURCE_RESULTS, continuation, OWNER));
        }
    }

    @Test
    void seedRecallPreservesRoleSelectionAndTreeUsesExplicitRoles() {
        try (var namespace = new Namespaces(PREFIX, List.of()).enter();
             var service = open("shared-synonyms", 1)) {
            String leaf = concept("leaf concept", List.of());
            String alias = concept("leaf alias", List.of());
            String cycle = concept("cyclic alias", List.of());
            String branch = concept("branch concept", List.of());
            String branchAlias = concept("branch alias", List.of());
            String rootConcept = concept("root concept", List.of());
            String rootAlias = concept("root alias", List.of());
            String antonym = concept("antonym only", List.of());
            String broader = concept("broader seed", List.of());
            String component = concept("component seed", List.of());
            link(leaf, alias, "synonym");
            link(alias, cycle, "synonym");
            link(cycle, leaf, "synonym");
            link(branchAlias, branch, "synonym");
            link(rootConcept, rootAlias, "synonym");
            link(leaf, antonym, "antonym");
            obj(graph.edges.get(link(component, broader, "category")).get("properties"))
                    .put("n2_relation_kind", "semantic_assertion");
            obj(graph.edges.get(link(leaf, component, "composition")).get("properties"))
                    .putAll(m("n2_relation_kind", "semantic_assertion", "concept_role", "member"));

            String first = "Witness from a leaf and branch", second = "Branch synonym witness";
            String third = "Root synonym witness", fourth = "Antonym witness";
            var rows = pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                    forest("layer-tree", first, List.of(), List.of(
                            m("op", "push", "node_ref", "branch", "content", "branch body"),
                            m("op", "push", "node_ref", "leaf", "content", "leaf body"),
                            m("op", "pop"), m("op", "pop"))), OWNER));
            assertEquals("complete", finishBind(service, "layer-leaf", mapping(rows, "leaf"), leaf).get("status"));
            assertEquals("complete", finishBind(service, "layer-branch", mapping(rows, "branch"), branch).get("status"));
            assertEquals("complete", finishBind(service, "layer-root", mapping(rows, "root"), rootConcept).get("status"));
            bindRoot(service, second, branchAlias);
            bindRoot(service, third, rootAlias);
            bindRoot(service, fourth, antonym);

            var expected = Set.of(first);
            for (String id : List.of(leaf, alias, cycle, broader, component))
                assertEquals(expected, sharedRoots(service, id));
            assertEquals(Set.of(first, second), sharedRoots(service, branchAlias));
            assertEquals(Set.of(first, third), sharedRoots(service, rootAlias));
            assertEquals(Set.of(fourth), sharedRoots(service, antonym));
            var filtered = m("concept_nodes", List.of(seed("component", component)), "traversal",
                    m("concept_roles", List.of()));
            assertEquals(List.of(), pages(service, SOURCE_RESULTS,
                    service.handleData(SOURCE_RESULTS, filtered, OWNER)));
            var path = follow("composition", "out", follow("category", "out", anchor(broader)));
            assertEquals(Set.of(first), bodySet(pages(service, SOURCE_RESULTS, service.handleData(
                    SOURCE_RESULTS, m("search_tree", path), OWNER))));
            var exclude = m("search_tree", m("node_type", "source_root", "branches", List.of(
                    atRoot(path), m("via", "source_descendant", "exclude", true,
                            "tree", follow("binding", "out", anchor(rootAlias))))));
            assertEquals(Set.of(), bodySet(pages(service, SOURCE_RESULTS,
                    service.handleData(SOURCE_RESULTS, exclude, OWNER))));

        }
    }

    @Test
    void fullStrengthIsReservedForAFullStrengthPath() {
        var hit = new RecallScoring.Hit(0, 0);
        for (int i = 0; i < 1000; i++) hit = hit.add(0.25);
        assertEquals(0.25, hit.strongest());
        assertTrue(hit.score() < 1);
        assertEquals(1.0, hit.add(1).score());
    }

    private String fixtureRoot(BulkService service, String body, String... bindings) {
        var nav = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < bindings.length; i++) {
            nav.add(m("op", "push", "node_ref", "part" + i, "content", "part " + i));
            nav.add(m("op", "pop"));
        }
        String root = SourceIdentityFixture.root(body, OWNER);
        var rows =
                pages(
                        service,
                        "insert_source_trees",
                        service.handleData(
                                "insert_source_trees",
                                forest("tree-" + root, body, List.of(), nav),
                                OWNER));
        for (int i = 0; i < bindings.length; i++)
            assertEquals(
                    "complete",
                    finishBind(service, "bind-" + root + i, mapping(rows, "part" + i), bindings[i])
                            .get("status"));
        return root;
    }

    @Test
    void hubCutoffAndScoredExplanationKeepInformativeCooccurrence() {
        try (var scope = new Namespaces(PREFIX, List.of()).enter();
                var service = open("hub", 200)) {
            String puppis = concept("Puppis", List.of()), lab = concept("laboratory", List.of());
            String hub = concept("generic topic", List.of()),
                    stories = concept("stories", List.of());
            String direct = fixtureRoot(service, "Puppis works in the lab", puppis, lab, hub);
            String second =
                    fixtureRoot(
                            service, "Puppis tells stories in the lab", puppis, lab, hub, stories);
            String third = fixtureRoot(service, "A third Puppis lab observation", puppis, lab, hub);
            String about = fixtureRoot(service, "The lab collects stories", lab, stories);
            fixtureRoot(service, "Independent control", concept("control", List.of()));
            for (int i = 0; i < 15; i++) fixtureRoot(service, "Unrelated " + i, hub);
            var push = List.of(seed("puppis", puppis));
            var selected = List.of(seed("puppis", puppis), seed("stories", stories));
            var hits =
                    pages(
                            service,
                            SOURCE_RESULTS,
                            service.handleData(
                                    SOURCE_RESULTS, m("concept_nodes", push), OWNER));
            assertEquals(
                    java.util.stream.Stream.concat(
                                    java.util.stream.Stream.of(direct, second, third).sorted(),
                                    java.util.stream.Stream.of(about))
                            .toList(), hits.stream().map(r -> r.get("source_id")).toList());
            assertEquals(1.0, ((Number) hits.getFirst().get("score")).doubleValue());
            var bounded =
                    service.handleData(
                            SOURCE_RESULTS, m("concept_nodes", selected, "max_roots", 1), OWNER);
            var rows = pages(service, SOURCE_RESULTS, bounded);
            assertEquals(1, rows.size());
            assertEquals("max_roots", bounded.get("stop_reason"));
            assertEquals(true, bounded.get("more_available"));
            var evidence =
                    pages(
                            service,
                            "get_source_concept_paths",
                            service.handleData(
                                    "get_source_concept_paths",
                                    m("explain_root", about, "concept_nodes", selected),
                                    OWNER));
            assertTrue(
                    evidence.stream()
                            .anyMatch(
                                    r ->
                                            "root_score".equals(r.get("record_type"))
                                                    && Boolean.TRUE.equals(r.get("member"))));
            assertEquals(
                    2,
                    evidence.stream()
                            .filter(
                                    r ->
                                            "operand".equals(r.get("record_type"))
                                                    && Boolean.TRUE.equals(r.get("member")))
                            .count());
            assertTrue(
                    evidence.stream()
                            .anyMatch(
                                    r ->
                                            "cooccurrence".equals(r.get("type"))
                                                    && Set.of(direct, second, third)
                                                            .contains(r.get("witness"))
                                                    && ((Number) r.get("factor")).doubleValue()
                                                            > 0));
            var byteLimit =
                    service.handleData(
                            SOURCE_RESULTS, m("concept_nodes", push, "max_bytes", 3), OWNER);
            assertEquals(List.of(), pages(service, SOURCE_RESULTS, byteLimit));
            assertEquals("max_bytes", byteLimit.get("stop_reason"));
            assertEquals(true, byteLimit.get("more_available"));
            assertEquals(
                    java.util.stream.Stream.of(direct, second, third).sorted().toList(),
                    pages(
                                    service,
                                    SOURCE_RESULTS,
                                    service.handleData(
                                            SOURCE_RESULTS,
                                            m("concept_nodes", push, "threshold", 1),
                                            OWNER))
                            .stream()
                            .map(r -> r.get("source_id"))
                            .toList());
        }
    }

    @Test
    void treeDeliveryLimitsCountExactUtf8Bytes() {
        try (var scope = new Namespaces(PREFIX, List.of()).enter();
                var service = open("tree-cutoffs", 250)) {
            String anchor = concept("animal", List.of());
            String id = fixtureRoot(service, "π🙂", anchor);
            var cut = service.handleData(SOURCE_RESULTS,
                    m("search_tree", anchor(anchor), "max_bytes", 5), OWNER);
            assertEquals(List.of(), pages(service, SOURCE_RESULTS, cut));
            assertEquals("max_bytes", cut.get("stop_reason"));
            var exact = service.handleData(SOURCE_RESULTS,
                    m("search_tree", anchor(anchor), "max_bytes", 6), OWNER);
            assertEquals(List.of(id), pages(service, SOURCE_RESULTS, exact).stream()
                    .map(row -> row.get("source_id")).toList());
            assertEquals("none", exact.get("stop_reason"));
            var zero = service.handleData(SOURCE_RESULTS,
                    m("search_tree", anchor(anchor), "max_roots", 0), OWNER);
            assertEquals(List.of(), pages(service, SOURCE_RESULTS, zero));
            assertEquals("max_roots", zero.get("stop_reason"));
        }
    }

    @Test
    void ordinaryRecallTraversesCategoriesFromPublishedSourceNodes() {
        try (var scope = new Namespaces(PREFIX, List.of()).enter();
                var service = open("root-category", 250)) {
            String subject = concept("atomic write limit", List.of());
            String category = concept("bug report", List.of());
            String report = "The atomic write limit error lacks sizes.";
            String diagnostic = concept("diagnostic", List.of());
            String observation = concept("observed behavior", List.of());
            var inserted = pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                    forest("report", report, List.of(), List.of(
                            m("op", "push", "node_ref", "body", "content", "error lacks sizes"),
                            m("op", "push", "node_ref", "leaf", "content", "sizes"),
                            m("op", "pop"), m("op", "pop"))), OWNER));
            String root = mapping(inserted, "root");
            String branch = mapping(inserted, "body");
            String leaf = mapping(inserted, "leaf");
            String unrelated = fixtureRoot(service, "We discussed write limits.", subject);
            var assertion = m("kind", "category", "narrower", root, "broader", category,
                    "evidence", List.of(root));
            var review = m("operation_id", "root-category", "source_id", root,
                    "expected_review_revision", "content:" + root, "outcome", "asserted",
                    "assertions", List.of(assertion,
                            m("kind", "category", "narrower", branch, "broader", diagnostic,
                                    "evidence", List.of(root)),
                            m("kind", "category", "narrower", branch, "broader", observation,
                                    "evidence", List.of(root)),
                            m("kind", "category", "narrower", leaf, "broader", observation,
                                    "evidence", List.of(root))));
            var result = service.handleData(SemanticMaintenance.REVIEW, review, OWNER);
            assertEquals("complete", result.get("status"), Json.string(result));
            var edges = list(result.get("witness_ids")).stream().map(graph.edges::get).toList();
            assertEquals(4, edges.size());
            assertEquals(2, edges.stream().filter(edge -> branch.equals(edge.get("out"))).count());
            assertTrue(edges.stream().anyMatch(edge ->
                    leaf.equals(edge.get("out")) && observation.equals(edge.get("in"))));
            var edge = edges.stream().filter(e -> root.equals(e.get("out"))).findFirst().orElseThrow();
            assertEquals(root, edge.get("out"));
            assertEquals(category, edge.get("in"));
            assertEquals("category", edge.get("label"));
            assertTrue(SemanticMaintenance.typedEdge(edge));
            assertEquals(result, service.handleData(SemanticMaintenance.REVIEW, review, OWNER));

            for (var tree : List.of(anchor(category), anchor(diagnostic), anchor(observation),
                    follow("category", "out", anchor(category)),
                    m("node_type", "source_root", "children", List.of(anchor(observation))))) {
                assertEquals(Set.of(report), bodySet(pages(service, SOURCE_RESULTS, service.handleData(
                        SOURCE_RESULTS, m("search_tree", tree, "antonym_search", false), OWNER))));
            }

            assertion.put("narrower", unrelated);
            var wrongRoot = new LinkedHashMap<>(review);
            wrongRoot.put("operation_id", "wrong-root-category");
            assertEquals("INVALID_REQUEST",
                    service.handleData(SemanticMaintenance.REVIEW, wrongRoot, OWNER).get("code"));
        }
    }

    @Test
    void provenanceRemainsDirectlySearchableAndCannotBridgeAnUnrelatedRoot() {
        try (var scope = new Namespaces(PREFIX, List.of()).enter();
                var service = open("provenance", 250)) {
            String subject = concept("repair", List.of()),
                    sender = concept("source speaker", List.of());
            String relevant = fixtureRoot(service, "I repaired the sink.", subject, sender);
            String unrelated = fixtureRoot(service, "Good evening.", sender);
            obj(graph.edges.get(link(sender, subject, "composition")).get("properties"))
                    .putAll(m("n2_relation_kind", "semantic_assertion", "concept_role", "member"));
            var push =
                    m(
                            "concept_nodes", List.of(seed("seed", subject)),
                            "threshold",
                            .02);
            assertEquals(
                    2,
                    pages(service, SOURCE_RESULTS, service.handleData(SOURCE_RESULTS, push, OWNER))
                            .size());
            var intent =
                    m(
                            "operation_id",
                            "mark-provenance",
                            "source_id",
                            relevant,
                            "expected_review_revision",
                            "content:" + relevant,
                            "outcome",
                            "asserted",
                            "assertions",
                            List.of(
                                    m(
                                            "kind",
                                            "source_annotation",
                                            "role",
                                            "provenance_concept",
                                            "concept",
                                            sender,
                                            "evidence",
                                            List.of(relevant))));
            var reviewed = service.handleData(SemanticMaintenance.REVIEW, intent, OWNER);
            assertEquals("complete", reviewed.get("status"), Json.string(reviewed));
            assertEquals(
                    List.of(relevant),
                    pages(service, SOURCE_RESULTS, service.handleData(SOURCE_RESULTS, push, OWNER))
                            .stream()
                            .map(row -> row.get("source_id"))
                            .toList());
            var authors =
                    pages(
                            service,
                            SOURCE_RESULTS,
                            service.handleData(
                                    SOURCE_RESULTS,
                                    m("concept_nodes", List.of(seed("seed", sender))),
                                    OWNER));
            assertEquals(
                    Set.of(relevant, unrelated),
                    authors.stream()
                            .map(row -> text(row, "source_id"))
                            .collect(java.util.stream.Collectors.toSet()));
        }
    }

    @Test
    void anInferredAssociationCannotStartAnotherInferredAssociation() {
        try (var scope = new Namespaces(PREFIX, List.of()).enter();
                var service = open("one-inference", 250)) {
            String a = concept("anchor", List.of()),
                    b = concept("bridge", List.of()),
                    c = concept("incidental", List.of());
            for (int i = 0; i < 3; i++) {
                fixtureRoot(service, "independent anchor observation " + i, a, b);
                fixtureRoot(service, "other observation " + i, b, c);
            }
            String remote = fixtureRoot(service, "only the incidental concept", c);
            for (int i = 0; i < 10; i++)
                fixtureRoot(service, "control " + i, concept("control", List.of()));
            var matches =
                    pages(
                            service,
                            SOURCE_RESULTS,
                            service.handleData(
                                    SOURCE_RESULTS,
                                    m(
                                            "concept_nodes", List.of(seed("seed", a)),
                                            "threshold",
                                            .01),
                                    OWNER));
            assertEquals(6, matches.size());
            assertFalse(matches.stream().anyMatch(row -> remote.equals(row.get("source_id"))));
        }
    }

    @Test
    void weakBindingsCanRankButCannotAdmitARoot() {
        try (var scope = new Namespaces(PREFIX, List.of()).enter()) {
            var config = new Properties();
            config.setProperty("namespace.primary-prefix", PREFIX);
            config.setProperty("bulk.recall.synonym", "0.01");
            try (var service = new BulkService(graph, config, dir.resolve("weak"), ignored -> {}, false, null, SourceIdentityFixture.CLOCK)) {
                String seed = concept("selected", List.of());
                String a = concept("hint a", List.of()),
                        b = concept("hint b", List.of()),
                        c = concept("hint c", List.of());
                for (String hint : List.of(a, b, c)) link(seed, hint, "synonym");
                String weak = fixtureRoot(service, "Just three incidental hints", a, b, c);
                var selected = List.of(seed("selected", seed));
                assertTrue(
                        pages(
                                        service,
                                        SOURCE_RESULTS,
                                        service.handleData(
                                                SOURCE_RESULTS, m("concept_nodes", selected, "threshold", .02), OWNER))
                                .isEmpty());
                var evidence =
                        pages(
                                service,
                                "get_source_concept_paths",
                                service.handleData(
                                        "get_source_concept_paths",
                                        m("concept_nodes", selected, "explain_root", weak,
                                                "threshold",
                                                .02),
                                        OWNER));
                var operand =
                        evidence.stream()
                                .filter(r -> "operand".equals(r.get("record_type")))
                                .findFirst()
                                .orElseThrow();
                assertEquals(false, operand.get("member"));
                assertEquals(.029701, ((Number) operand.get("score")).doubleValue(), 1e-10);
                assertEquals(.01, ((Number) operand.get("strongest")).doubleValue(), 1e-10);
            }
        }
    }

    private Set<String> sharedRoots(BulkService service, String id) {
        var seeds = pages(service, SOURCE_RESULTS, service.handleData(SOURCE_RESULTS,
                m("concept_nodes", List.of(seed("seed", id))), OWNER));
        return bodySet(seeds);
    }

    private static Set<String> bodySet(List<Map<String, Object>> roots) {
        var result = new HashSet<String>();
        for (var root : roots) assertTrue(result.add(text(root, "text")));
        return result;
    }

    private void bindRoot(BulkService service, String body, String concept) {
        pages(service, "insert_source_trees", service.handleData("insert_source_trees",
                forest(body, body, List.of()), OWNER));
        assertEquals("complete", finishBind(service, "bind-" + body, SourceIdentityFixture.root(body, OWNER), concept).get("status"));
    }

    private void bindEnglishRoot(BulkService service, String body, String concept) {
        var request = forest(body, body, List.of());
        request.put("language", "en");
        objects(request.get("trees")).getFirst().put("language", "en");
        var rows = pages(service, "insert_source_trees",
                service.handleData("insert_source_trees", request, OWNER));
        var binding = service.handleData("bind_source_concepts",
                m("language", "en", "operation_id", "bind-" + body, "assignments", List.of(
                        m("ref", "one", "source_id", mapping(rows, "root"), "selections",
                                List.of(m("concept_id", concept, "relation", "synonym"))))), OWNER);
        assertEquals("complete", binding.get("status"), Json.string(binding));
    }

    private static String mapping(List<Map<String, Object>> rows, String ref) {
        return rows.stream().filter(row -> "mapping".equals(row.get("record_type"))
                && ref.equals(row.get("node_ref"))).map(row -> text(row, "id")).findFirst().orElseThrow();
    }

    private BulkService open(String name, int work) {
        var config = new Properties();
        config.setProperty("namespace.primary-prefix", PREFIX);
        config.setProperty("bulk.work-visits", Integer.toString(work));
        config.setProperty("mcp.max-response-bytes", "5376");
        config.setProperty("bulk.thesaurus-file", dir.resolve("thesaurus.tsv").toString());
        return new BulkService(graph, config, dir.resolve(name), ignored -> {}, false, null, SourceIdentityFixture.CLOCK);
    }

    private String englishConcept(String body) {
        return concept(body, "en", vocabulary(List.of(term(body))));
    }

    private String concept(String body, List<Map<String, Object>> terms) {
        return concept(body, "und", terms);
    }

    private String concept(String body, String language, List<Map<String, Object>> terms) {
        String id = TypedIds.concept("concept_leaf", language, body);
        var n = node(id, "concept_leaf", body, "fixture");
        n.put("n2_concept_contract", TypedIds.CONCEPT);
        n.put("concept_language", language);
        n.put("n2_namespace", TypedIds.CONCEPT);
        graph.nodes.put(id, TypedConcepts.withAssertions(n, terms, "fixture"));
        return id;
    }

    private String link(String out, String in, String role) {
        String id = "synonym".equals(role) ? Bindings.pair(out, in)
                : TypedIds.rawEdge(PREFIX, role, out, in, "fixture");
        graph.edges.put(id, m("id", id, "out", out, "in", in, "label", role,
                "properties", m("edge_type", role)));
        return id;
    }

    private static Map<String, Object> seed(String ref, String id) {
        return m("ref", ref, "id", id);
    }

    private static Map<String, Object> term(String text) {
        return m("term", text, "relation", "synonym", "language", "en");
    }

    private static Map<String, Object> synonymEvidence(String id, String seed, String edge) {
        return m("kind", "synonym", "concept_id", id, "seed_concept_id", seed, "synonym_edge_id", edge);
    }

    private static Map<String, Object> forest(String op, String exactText, List<Map<String, Object>> terms) {
        return forest(op, exactText, terms, List.of(
                m("op", "push", "node_ref", "leaf", "content", "source leaf"), m("op", "pop")));
    }

    private static Map<String, Object> forest(String op, String exactText, List<Map<String, Object>> terms,
                                               List<Map<String, Object>> operations) {
        return m("language", "und", "operation_id", op, "trees", List.of(m("language", "und",
                "tree_ref", "example", "content", exactText, "vocabulary", terms, "operations", operations)));
    }

    private static Map<String, Object> bind(BulkService s, String op, String source, String target,
                                           List<Map<String, Object>> synonyms) {
        return s.handleData("bind_source_concepts", m("language", "und", "operation_id", op, "assignments", List.of(
                m("ref", "one", "source_id", source, "selections",
                        List.of(m("concept_id", target, "relation", "synonym")), "synonyms", synonyms))), OWNER);
    }

    private static Map<String, Object> finishBind(BulkService s, String op, String source, String target) {
        var result = bind(s, op, source, target, List.of());
        while ("partial".equals(result.get("status")))
            result = s.handleData("bind_source_concepts", m("operation_id", op, "resume", true), OWNER);
        return result;
    }

    private List<Map<String, Object>> pages(BulkService s, String tool, Map<String, Object> first) {
        var page = first;
        var result = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 1000; i++) {
            assertTrue(Set.of("complete", "partial").contains(page.get("status")), Json.string(page));
            result.addAll(objects(page.get("records")));
            if (page.get("next_cursor") instanceof String cursor) {
                page = s.handleData(tool, m("cursor", cursor), OWNER);
                continue;
            }
            if ("partial".equals(page.get("status")) && "insert_source_trees".equals(tool)) {
                page = s.handleData(tool, m("operation_id", first.get("operation_id"), "resume", true), OWNER);
                result.clear(); // Write progress may replay its accumulated first page.
                continue;
            }
            assertEquals(true, page.get("results_complete"), Json.string(page));
            return result;
        }
        throw new AssertionError("Continuation did not finish");
    }

    private List<Map<String, Object>> treePages(BulkService service, Map<String, Object> page) {
        var replies = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < 1000; i++) {
            replies.add(page);
            if (page.get("next_cursor") instanceof String next)
                page = service.handleData(SOURCE_RESULTS, m("cursor", next), OWNER);
            else {
                assertEquals(true, page.get("results_complete"), Json.string(page));
                return replies;
            }
        }
        throw new AssertionError("Tree continuation did not finish");
    }

    private static List<Map<String, Object>> treeRows(List<Map<String, Object>> pages, String field) {
        return pages.stream().flatMap(page -> objects(page.getOrDefault(field, List.of())).stream()).toList();
    }

    private static List<Map<String, Object>> groupItems(List<Map<String, Object>> rows, String field) {
        return rows.stream().filter(r -> "candidate_group".equals(r.get("record_type")) && "root".equals(r.get("node_ref")))
                .flatMap(r -> objects(r.get(field)).stream()).toList();
    }

    private static Set<String> rootCandidates(List<Map<String, Object>> rows) {
        return new HashSet<>(groupItems(rows, "candidates").stream().map(c -> text(obj(c.get("concept")), "id")).toList());
    }
}
