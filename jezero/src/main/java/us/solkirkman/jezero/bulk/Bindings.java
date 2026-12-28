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

/** Endpoint types distinguish primary source bindings from symmetric concept synonyms. */
public final class Bindings {
    private Bindings() {}

    public static boolean source(Map<String, Object> n) {
        return n != null && Set.of("source_root", "source_branch", "source_leaf").contains(type(n));
    }

    public static boolean concept(Map<String, Object> n) {
        return n != null && Set.of("concept_leaf", "concept_branch").contains(type(n));
    }

    public static String primaryMarker(String source) {
        return TypedIds.hashFieldsFor(Namespaces.owner(source), "n2-primary-binding-v1", source);
    }

    public static String primaryEdge(String source, String concept, String polarity) {
        Namespaces.owner(concept);
        if (!LEXICAL.contains(polarity)) fail("INVALID_REQUEST", "Invalid binding polarity");
        return TypedIds.hashFieldsFor(Namespaces.owner(source),
                "n2-primary-binding-edge-v1", source, concept, polarity);
    }

    public static String operationScope(String target, String principal, String tool, String operation) {
        return TypedIds.hashFields("n2-operation-scope-v1", target, principal, tool, operation);
    }

    public static String unitReceipt(String scope, List<String> sources) {
        var fields = new ArrayList<>(List.of("n2-binding-receipt-v1", scope));
        fields.addAll(new TreeSet<>(sources));
        return TypedIds.hashFields(fields.toArray(String[]::new));
    }

    public static String pair(String a, String b) {
        return a.compareTo(b) < 0
                ? TypedIds.hashFields("n2-concept-synonym-v1", a, b)
                : TypedIds.hashFields("n2-concept-synonym-v1", b, a);
    }

    public static String pairMarker(String pair) {
        return TypedIds.hashFieldsFor(Namespaces.owner(pair), "n2-concept-synonym-identity-v1", pair);
    }

    static Map<String, Object> pairWitness(String pair, String a, String b) {
        boolean sorted = a.compareTo(b) < 0;
        return m("node_id", pairMarker(pair), "node_type", "_n2_synonym_identity",
                "pair_id", pair, "low", sorted ? a : b, "high", sorted ? b : a, "edge_id", pair);
    }

    public static List<Map<String, Object>> assertions(Map<String, Object> edge) {
        return objects(
                Json.parse(
                        (String) obj(edge.get("properties")).getOrDefault("n2_assertions", "[]")));
    }

    public static Map<String, Object> asserted(
            Map<String, Object> edge, String op, String operationScope, String subject, String member, String kind) {
        return asserted(edge, op, operationScope, subject, member, kind, null);
    }

    static Map<String, Object> asserted(
            Map<String, Object> edge, String op, String operationScope, String subject, String member,
            String kind, String language) {
        return asserted(edge, op, operationScope, subject, member, kind, language, List.of());
    }

    static Map<String, Object> asserted(Map<String, Object> edge, String op, String operationScope,
            String subject, String member, String kind, String language, List<String> evidence) {
        return asserted(edge, op, operationScope, subject, member, kind, language, evidence, null);
    }

    static Map<String, Object> asserted(Map<String, Object> edge, String op, String operationScope,
            String subject, String member, String kind, String language, List<String> evidence, String writer) {
        return asserted(edge, op, operationScope, subject, member, kind, language, evidence, writer, null);
    }

    static Map<String, Object> asserted(Map<String, Object> edge, String op, String operationScope,
            String subject, String member, String kind, String language, List<String> evidence, String writer,
            String sourceRoot) {
        var result = edgeImage(edge);
        var props = new LinkedHashMap<>(obj(result.get("properties")));
        var all = new TreeMap<String, Map<String, Object>>();
        for (var a : assertions(edge)) all.put(hash(a), a);
        var a = m("operation_id", op, "operation_scope", operationScope, "subject", subject, "member", member);
        if (language != null) a.put("language", language);
        if (!evidence.isEmpty()) a.put("evidence", evidence);
        if (sourceRoot != null) a.put("source_root", sourceRoot);
        WriteProvenance.stamp(a, writer);
        all.put(hash(a), a);
        if (props.containsKey("n2_relation_kind") && !kind.equals(props.get("n2_relation_kind")))
            fail("INTEGRITY", "Relationship kind conflicts with typed endpoints");
        props.put("n2_relation_kind", kind);
        props.put("n2_assertions", Json.string(new ArrayList<>(all.values())));
        result.put("properties", props);
        return result;
    }

    /**
     * Indexed by source vertex/adjacency. Existing single-target bindings can be adopted unchanged.
     */
    public static Map<String, Object> primary(BulkGraph.Reader r, String id) {
        return primary(r, id, false);
    }

    static Map<String, Object> primary(BulkGraph.Reader r, String id, boolean repair) {
        return primary(r, id, repair, true);
    }

    static Map<String, Object> primary(BulkGraph.Reader r, String id,
                                       boolean repair, boolean verifyRootText) {
        return primary(r, id, repair, verifyRootText, null);
    }

    static Map<String, Object> primary(BulkGraph.Reader r, String id,
                                       boolean repair, boolean verifyRootText,
                                       List<Map<String, Object>> outgoing) {
        var source = require(r, id, "source_root", "source_branch", "source_leaf");
        SourceLifecycle.published(r, source, verifyRootText);
        var edges = new ArrayList<Map<String, Object>>();
        var targets = new TreeSet<String>();
        for (var e : outgoing == null ? r.edges(id, true) : outgoing)
            if (LEXICAL.contains(e.get("label"))
                    && Namespaces.owner(text(e, "id")).equals(Namespaces.owner(id))) {
                var props = obj(e.get("properties"));
                if (!e.get("label").equals(props.get("edge_type")))
                    fail("INTEGRITY", "Malformed primary binding role");
                var other = r.node(text(e, "in"));
                if (!concept(other)) continue;
                TypedIds.verifyConcept(other);
                if (!primaryEdge(id, nodeId(other), text(e, "label")).equals(e.get("id")))
                    fail("PRIMARY_BINDING_CONFLICT", "Binding does not have its canonical ID");
                r.use(text(e, "id"));
                targets.add(nodeId(other));
                edges.add(e);
            }
        if (targets.size() > 1 || edges.size() > 1)
            fail("PRIMARY_BINDING_CONFLICT", "Source has more than one primary concept");
        var marker = r.node(primaryMarker(id));
        String relation = edges.isEmpty() ? null : text(edges.getFirst(), "label");
        if (marker != null) {
            if (!"_n2_primary_binding".equals(marker.get("node_type"))
                    || !id.equals(marker.get("source_id")))
                fail("INTEGRITY", "Malformed primary reservation");
            String target = text(marker, "concept_id");
            String polarity = text(marker, "relation");
            if (!LEXICAL.contains(polarity))
                fail("INTEGRITY", "Malformed primary reservation polarity");
            if (!Namespaces.current().readable(target)) {
                if (!edges.isEmpty())
                    fail("PRIMARY_BINDING_CONFLICT", "Hidden reservation has a conflicting visible edge");
                return m(
                        "concept_id",
                        target,
                        "edges",
                        List.of(),
                        "marker",
                        marker,
                        "relation",
                        polarity,
                        "outside_view",
                        true);
            }
            if ((!targets.isEmpty() && (!targets.contains(target) || !polarity.equals(relation)))
                    || (targets.isEmpty() && !repair))
                fail("PRIMARY_BINDING_CONFLICT", "Primary reservation and binding disagree");
            targets.add(target);
            relation = polarity;
        }
        edges.sort(Comparator.comparing(e -> text(e, "id")));
        return m(
                "concept_id",
                targets.isEmpty() ? null : targets.first(),
                "edges",
                edges,
                "relation",
                relation,
                "marker",
                marker);
    }

    public static String status(Map<String, Object> primary) {
        return Boolean.TRUE.equals(primary.get("outside_view"))
                ? "bound_outside_view"
                : primary.get("concept_id") == null ? "unbound" : "bound";
    }

    public static void validatePreimages(BulkGraph.Reader r, Map<String, Object> unit) {
        for (var expected : objects(unit.getOrDefault("primary_checks", List.of()))) {
            var actual = primary(r, text(expected, "source_id"), true);
            if (actual.get("concept_id") != null
                    && (!expected.get("concept_id").equals(actual.get("concept_id"))
                            || !expected.get("relation").equals(actual.get("relation"))))
                throw new BulkService.KnownAbort(
                        "PRIMARY_BINDING_CONFLICT",
                        "A different primary concept won the native reservation");
        }
        for (var u : objects(unit.getOrDefault("edge_updates", List.of()))) {
            var e = r.edge(text(u, "id"));
            if (e == null || !hash(e).equals(u.get("before_hash")))
                throw new BulkService.KnownAbort(
                        "CONFLICT", "Relationship assertion observation changed");
        }
    }

    /** Additive edge assertions can arrive after an acknowledged native commit. */
    public static void verifyAfter(Map<String, Object> actual, Map<String, Object> expected) {
        if (actual == null) fail("RECOVERY_NEEDED", "Committed relationship disappeared");
        for (String k : List.of("id", "out", "in", "label"))
            if (!Objects.equals(actual.get(k), expected.get(k)))
                fail("RECOVERY_NEEDED", "Relationship identity/endpoints changed");
        var ap = obj(actual.get("properties"));
        boolean sharedPair = "concept_synonym".equals(obj(expected.get("properties")).get("n2_relation_kind"));
        for (var p : obj(expected.get("properties")).entrySet())
            if (!p.getKey().equals("n2_assertions")
                    && !(sharedPair && Set.of("n2_operation_id", WriteProvenance.PRINCIPAL).contains(p.getKey()))
                    && !Objects.equals(ap.get(p.getKey()), p.getValue()))
                fail("RECOVERY_NEEDED", "Relationship role/provenance changed");
        var have = new HashSet<>(assertions(actual).stream().map(Bulk::hash).toList());
        if (!have.containsAll(assertions(expected).stream().map(Bulk::hash).toList()))
            fail("RECOVERY_NEEDED", "Committed relationship assertion is missing");
    }
}
