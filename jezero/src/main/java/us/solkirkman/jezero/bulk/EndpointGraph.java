/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import java.util.List;
import java.util.Map;

/** The current read-only contribution to an installation's graph. */
@FunctionalInterface
public interface EndpointGraph {
    View open();

    interface View extends BulkGraph.Reader {
        /** The namespace of a single upstream contribution, when present. */
        String namespace();

        String generation();
        String policyVersion();

        /** Reset generation of each visible upstream origin, keyed by namespace. */
        default Map<String, String> origins() {
            return namespace() == null ? Map.of() : Map.of(namespace(), generation());
        }

        /** Upstream-owned edges can touch local or other visible upstream nodes. */
        default boolean crossEdges() { return false; }

        /** Allow successive observations within the same visibility policy. */
        default View live() { return this; }

        Map<String,Object> reviewChanges(long after,int limit);

        default Map<String, Object> reviewChanges(String origin, long after, int limit) {
            if (!origins().containsKey(origin))
                throw new Bulk.Failure("GRAPH_CHANGED", "The review origin is outside the view");
            return reviewChanges(after, limit);
        }
        Map<String,Object> reviewTree(String root,boolean exact);

        Map<String, Object> node(String id, boolean includeRootText);

        default Map<String, Object> recallNode(String id) { return node(id, false); }

        default List<Map<String, Object>> recallEdges(String id, boolean out) { return edges(id, out); }

        @Override
        default Map<String, Object> node(String id) {
            return node(id, true);
        }

        void verify();
    }
}
