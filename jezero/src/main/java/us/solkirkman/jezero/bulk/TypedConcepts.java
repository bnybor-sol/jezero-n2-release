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

/** Additive lexical metadata is an observation of content identity, never an identity input. */
public final class TypedConcepts {
    private TypedConcepts() {}

    private static List<Map<String, Object>> union(
            List<Map<String, Object>> a, List<Map<String, Object>> b) {
        var map = new TreeMap<String, Map<String, Object>>();
        for (var item : a) map.put(hash(item), item);
        for (var item : b) map.put(hash(item), item);
        return new ArrayList<>(map.values());
    }

    public static List<Map<String, Object>> assertions(Map<String, Object> n) {
        return objects(Json.parse((String) n.getOrDefault("vocabulary_assertions", "[]")));
    }

    public static Map<String, Object> withAssertions(
            Map<String, Object> before, List<Map<String, Object>> supplied, String operation) {
        TypedIds.verifyConcept(before);
        var out = new LinkedHashMap<>(before);
        var existing = terms(before);
        var existingHashes = new HashSet<>(existing.stream().map(Bulk::hash).toList());
        var all = union(existing, supplied);
        var asserted = new ArrayList<Map<String, Object>>();
        for (var term : supplied) {
            if (existingHashes.contains(hash(term))) continue;
            var a = new LinkedHashMap<>(term);
            a.put("operation_id", operation);
            asserted.add(a);
        }
        var provenance = union(assertions(before), asserted);
        out.put("vocabulary", Json.string(all));
        out.put("vocabulary_assertions", Json.string(provenance));
        out.put(
                "definition_hash",
                hash(m("content", text(before, "node_content"), "vocabulary", all)));
        var keys = all.stream().map(t -> text(t, "key")).distinct().sorted().toList();
        if (!keys.isEmpty()) out.put("lookup_key", keys);
        return out;
    }

    static final Set<String> IDENTITY = Set.of("node_id", "node_type", "node_content",
            "concept_language", "n2_concept_contract", "n2_namespace");

    static boolean completeIdentity(Map<String, Object> node) {
        if (!Bindings.concept(node) || !(node.get("node_content") instanceof String)
                || !(node.get("concept_language") instanceof String)
                || !(node.get("n2_concept_contract") instanceof String)) return false;
        TypedIds.verifyConcept(node);
        return true;
    }

    static Map<String, Object> completeOwnerless(Map<String, Object> observed,
                                                  Map<String, Object> expected) {
        TypedIds.verifyConcept(expected);
        var out = new LinkedHashMap<>(observed);
        for (String key : IDENTITY)
            if (observed.containsKey(key) && expected.containsKey(key)
                    && !Objects.equals(observed.get(key), expected.get(key)))
                fail("CONCEPT_CONFLICT", "Occupied deterministic concept has incompatible identity fields");
        expected.forEach(out::putIfAbsent);
        out.remove(ManagedGraph.OWNER);

        var vocabulary = union(terms(observed), terms(expected));
        out.put("vocabulary", Json.string(vocabulary));
        out.put("vocabulary_assertions", Json.string(union(assertions(observed), assertions(expected))));
        var lookup = vocabulary.stream().map(t -> text(t, "key")).distinct().sorted().toList();
        if (lookup.isEmpty()) out.remove("lookup_key");
        else out.put("lookup_key", lookup);
        out.put("definition_hash", hash(m("content", text(out, "node_content"), "vocabulary", vocabulary)));
        TypedIds.verifyConcept(out);
        validateMetadata(out);
        return out;
    }

    public static void validateMetadata(Map<String, Object> node) {
        new Namespaces(Namespaces.owner(nodeId(node)), List.of())
                .run(() -> validateMetadataScoped(node));
    }

    private static void validateMetadataScoped(Map<String, Object> node) {
        var all = terms(node);
        var canonical = union(List.of(), all);
        if (!Json.string(all).equals(Json.string(canonical)))
            fail("CONCEPT_CONFLICT", "Concept vocabulary is not a deterministic set");
        for (var term : all) {
            if (!termKey(text(term, "term"), (String) term.getOrDefault("language", ""))
                            .equals(term.get("key"))
                    || !LEXICAL.contains(text(term, "relation")))
                fail("CONCEPT_CONFLICT", "Concept lexical metadata is inconsistent");
        }
        var keys = all.stream().map(t -> text(t, "key")).distinct().sorted().toList();
        var actual = list(node.getOrDefault("lookup_key", List.of()));
        if (!actual.equals(keys))
            fail("CONCEPT_CONFLICT", "Concept lookup keys disagree with explicit vocabulary");
        if (node.containsKey("definition_hash")
                && !hash(m("content", text(node, "node_content"), "vocabulary", all))
                        .equals(node.get("definition_hash")))
            fail("CONCEPT_CONFLICT", "Concept definition fingerprint is inconsistent");
        var assertions = assertions(node);
        if (!Json.string(assertions).equals(Json.string(union(List.of(), assertions))))
            fail("CONCEPT_CONFLICT", "Concept assertion provenance is not a deterministic set");
    }

    public static void validatePreimages(BulkGraph.Reader r, Map<String, Object> unit) {
        for (var c : objects(unit.getOrDefault("concept_checks", List.of()))) {
            var n = r.node(text(c, "id"));
            if (n == null
                    || !text(c, "node_type").equals(n.get("node_type"))
                    || !text(c, "node_content").equals(n.get("node_content"))
                    || hasChildren(r, n))
                throw new BulkService.KnownAbort(
                        "CONFLICT", "Shared concept content/type or eligibility changed");
            TypedIds.verifyConcept(n);
            validateMetadata(n);
        }
        Bindings.validatePreimages(r, unit);
        for (var update : objects(unit.getOrDefault("updates", List.of()))) {
            var actual = r.node(text(update, "id"));
            if (actual == null || !hash(actual).equals(update.get("before_hash")))
                throw new BulkService.KnownAbort(
                        "CONFLICT", "Shared vocabulary observation changed before atomic merge");
        }
    }

    /** A later, additive assertion does not invalidate a native commit receipt after a lost ack. */
    public static void verifyAfter(Map<String, Object> actual, Map<String, Object> expected) {
        if (actual == null) fail("RECOVERY_NEEDED", "Shared concept disappeared after commit");
        TypedIds.verifyConcept(actual);
        validateMetadata(actual);
        boolean shared = Bindings.concept(expected);
        for (var entry : expected.entrySet()) {
            String field = entry.getKey();
            if (Set.of("vocabulary", "lookup_key", "vocabulary_assertions", "definition_hash").contains(field))
                continue;
            if (shared && Set.of(ManagedGraph.OWNER, "writer_principal", "n2_operation_id").contains(field))
                continue;
            if (!Objects.equals(entry.getValue(), actual.get(field)))
                fail("RECOVERY_NEEDED", "Shared concept immutable/provenance after-image mismatch");
        }
        var actualTerms = new HashSet<>(terms(actual).stream().map(Bulk::hash).toList());
        if (!actualTerms.containsAll(terms(expected).stream().map(Bulk::hash).toList()))
            fail("RECOVERY_NEEDED", "Committed vocabulary assertion is missing");
        var actualAssertions = new HashSet<>(assertions(actual).stream().map(Bulk::hash).toList());
        if (!actualAssertions.containsAll(assertions(expected).stream().map(Bulk::hash).toList()))
            fail("RECOVERY_NEEDED", "Committed vocabulary provenance is missing");
    }
}
