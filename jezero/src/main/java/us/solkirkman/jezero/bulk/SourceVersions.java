// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.Map;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

/** A replacement claims the predecessor's one immutable successor address. */
final class SourceVersions {
    static final String REPLACES = "replaces";
    static final String EDGE = "source_mutation";
    static final String PHASE = "source_versions";

    private SourceVersions() {}

    static String edgeId(String predecessor) {
        return TypedIds.hashFieldsFor(Namespaces.owner(predecessor), "n2-source-successor-v1", predecessor);
    }

    static String controlId(String namespace) {
        return TypedIds.hashFieldsFor(namespace, "n2-source-versions-v1");
    }

    static String predecessor(Map<String, Object> root) {
        if (!(root.get(SourceIdentity.FIELD) instanceof String identity)) return null;
        return (String) Json.object(identity).get(REPLACES);
    }

    static String successor(BulkGraph.Reader reader, String root) {
        var edge = reader.edge(edgeId(root));
        if (edge == null) return null;
        if (!EDGE.equals(edge.get("label")) || !root.equals(edge.get("out"))
                || !EDGE.equals(obj(edge.get("properties")).get("edge_type")))
            fail("INTEGRITY", "Invalid source successor edge");
        String target = sourceId(edge, "in");
        if (!Namespaces.owner(root).equals(Namespaces.owner(target)))
            fail("INTEGRITY", "A source chain crosses namespaces");
        return target;
    }

    static boolean current(BulkGraph.Reader reader, String root) {
        return (!reader.remoteSource(root) && reader.sourceVersionRevision().isEmpty())
                || successor(reader, root) == null;
    }

    static void checkPredecessor(BulkGraph.Reader reader, String predecessor, String principal) {
        Namespaces.current().requireOwned(predecessor);
        var source = require(reader, predecessor, "source_root");
        SourceLifecycle.published(reader, source, false);
        if (!TypedIds.securityPrincipal(Namespaces.current().primary, principal)
                .equals(source.get(WriteProvenance.PRINCIPAL)))
            fail("SOURCE_WRITER_MISMATCH", "Only the recorded source writer may republish this root");
        if (successor(reader, predecessor) != null)
            fail("STALE_SOURCE_VERSION", "The supplied predecessor already has a successor");
    }

    static Map<String, Object> edge(String predecessor, String root, String operation) {
        return m("id", edgeId(predecessor), "out", predecessor, "in", root, "label", EDGE,
                "properties", m("edge_type", EDGE, "n2_operation_id", operation));
    }
}
