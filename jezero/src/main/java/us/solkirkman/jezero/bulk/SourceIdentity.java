// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.time.Instant;
import java.util.Map;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.management.ManagementService;

/** Insertion provenance is frozen at admission, before the source tree is addressed. */
final class SourceIdentity {
    static final String FIELD = "n2_source_identity";
    private static final String DOMAIN = "n2-source-root-provenance-v1";

    private SourceIdentity() {}

    static Map<String, Object> stored(Map<String, Object> root) {
        return root.get(FIELD) instanceof String identity ? Json.object(identity) : null;
    }

    static void rejectCallerField(Map<String, Object> tree) {
        if (tree.containsKey(FIELD)) fail("INVALID_REQUEST", "Source insertion identity is server-owned");
    }

    static String freeze(Map<String, Object> tree, String principal, Instant acceptedAt) {
        SourceMetadata.validateInsert(tree);
        var supplied = obj(tree.getOrDefault(SourceMetadata.INSERT_FIELD, m()));
        var origin = obj(supplied.getOrDefault("content_origin", m()));
        var timestamp = obj(supplied.getOrDefault("content_timestamp", m()));
        String writer = TypedIds.securityPrincipal(Namespaces.current().primary, principal);
        var identity = m("original_author", origin.get("actor"),
                "original_timestamp", timestamp.get("value"), "insertion_author", writer,
                "insertion_timestamp", acceptedAt.toString(), "source_metadata", supplied);
        if (tree.containsKey(SourceVersions.REPLACES))
            identity.put(SourceVersions.REPLACES, sourceId(tree, SourceVersions.REPLACES));
        return ManagementService.canonical(identity);
    }

    static void freezeTrees(Map<String, Object> request, String principal, Instant acceptedAt) {
        request.put("trees", objects(request.get("trees")).stream().map(tree -> {
            rejectCallerField(tree);
            var frozen = m();
            frozen.putAll(tree);
            frozen.put(FIELD, freeze(tree, principal, acceptedAt));
            return frozen;
        }).toList());
    }

    static Map<String, Object> callerIntent(Map<String, Object> request) {
        if (!request.containsKey("trees")) return request;
        var trees = objects(request.get("trees"));
        if (trees.stream().noneMatch(tree -> tree.containsKey(FIELD))) return request;
        var original = m();
        original.putAll(request);
        original.put("trees", trees.stream().map(tree -> {
            var copy = m();
            copy.putAll(tree);
            copy.remove(FIELD);
            return copy;
        }).toList());
        return original;
    }

    static String root(Map<String, Object> tree) {
        return root(text(tree, "content"), tree.get(FIELD));
    }

    static String root(String exact, Object identity) {
        // Already admitted operations and published roots retain their text-only addresses.
        return identity == null ? TypedIds.root(exact) : TypedIds.hashFields(DOMAIN, exact, (String) identity);
    }

    /**
     * The g0 importer and foreground writer can cite the same canonical source with
     * different provenance. This index locates those publications independently of
     * their insertion identities and only matches the same exact canonical text.
     */
    static String g0LookupKey(String exact, String identity) {
        var metadata = obj(Json.object(identity).get("source_metadata"));
        var origin = obj(metadata.getOrDefault("content_origin", m()));
        if (!(origin.get("locator") instanceof String locator)) return null;
        if (locator.startsWith("g0:")) locator = locator.substring(3);
        else if (!(origin.get("system") instanceof String system && system.startsWith("Sol Neptune g0")))
            return null;
        if (!locator.matches("S[0-9]+(:canonical:[0-9]+)?")) return null;
        return TypedIds.hashFields("n2-g0-source-lookup-v1", locator, exact);
    }
}
