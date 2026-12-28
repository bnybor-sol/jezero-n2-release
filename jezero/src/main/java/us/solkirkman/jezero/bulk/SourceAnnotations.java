/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;

import java.util.*;

/**
 * Source-scoped evidence written by semantic maintenance. Primary source bindings stay immutable.
 */
final class SourceAnnotations {
    static final Set<String> ROLES = Set.of("subject", "genre", "provenance_concept");
    static final String KIND = "source_annotation";

    static boolean contentReview(Map<String, Object> request) {
        return ("content:" + request.get("source_id"))
                .equals(request.get("expected_review_revision"));
    }

    static boolean assertion(Map<String, Object> item) {
        return KIND.equals(item.get("kind"));
    }

    static boolean edge(Map<String, Object> edge) {
        return "category".equals(edge.get("label"))
                && KIND.equals(obj(edge.get("properties")).get("n2_relation_kind"));
    }

    static List<String> references(Map<String, Object> item) {
        var refs = new TreeSet<String>();
        for (Object ref : list(item.getOrDefault("external_refs", List.of()))) {
            if (!(ref instanceof String id) || id.isBlank())
                fail("INVALID_REQUEST", "Expected a nonempty external evidence reference");
            refs.add((String) ref);
        }
        return List.copyOf(refs);
    }

    static Map<String, Object> proof(BulkGraph.Reader r, String root, Map<String, Object> edge) {
        String id = text(edge, "id"), owner = Namespaces.owner(id);
        var props = obj(edge.get("properties"));
        String role = text(props, "concept_role"), concept = text(edge, "in");
        if (!root.equals(edge.get("out"))
                || !ROLES.contains(role)
                || !TypedIds.hashFieldsFor(owner, "n2-root-annotation-v1", role, root, concept)
                        .equals(id)) fail("INTEGRITY", "Invalid source annotation witness");
        if ("provenance_concept".equals(role) && !owner.equals(Namespaces.owner(concept)))
            fail("INTEGRITY", "A provenance declaration must be owned by its concept namespace");
        require(r, concept, "concept_leaf", "concept_branch");
        var evidence = new TreeSet<String>();
        var refs = new TreeSet<String>();
        for (var claim : Bindings.assertions(edge)) {
            var ids = list(claim.get("evidence"));
            if (!ids.contains(root)) fail("INTEGRITY", "Annotation lacks its source witness");
            boolean visible = true;
            for (Object raw : ids) {
                String source = (String) raw;
                if (!Namespaces.current().readable(source)) {
                    visible = false;
                    break;
                }
                var node = r.node(source);
                if (node == null || !"source_root".equals(type(node))) {
                    visible = false;
                    break;
                }
                SourceLifecycle.published(r, node, false);
            }
            if (visible) {
                ids.forEach(value -> evidence.add((String) value));
                refs.addAll(references(claim));
            }
        }
        if (evidence.isEmpty()) return null;
        return m(
                "role",
                role,
                "concept_id",
                concept,
                "witness_id",
                id,
                "evidence",
                List.copyOf(evidence),
                "external_refs",
                List.copyOf(refs));
    }
}
