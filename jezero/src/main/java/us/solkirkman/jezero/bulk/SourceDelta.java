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

import java.util.*;

/** One bounded native change, not a transaction covering a source tree. */
public final class SourceDelta {
    private SourceDelta() {}

    public static Map<String, Object> empty(
            String owner, String root, String action, String subject, Object after) {
        return m(
                "nodes",
                new ArrayList<>(),
                "edges",
                new ArrayList<>(),
                "updates",
                new ArrayList<>(),
                "edge_updates",
                new ArrayList<>(),
                "node_deletes",
                new ArrayList<>(),
                "edge_deletes",
                new ArrayList<>(),
                "checks",
                new ArrayList<>(),
                "absent_edges",
                new ArrayList<>(),
                "receipt",
                SourceIds.receipt(owner, action, subject),
                "proof",
                m("owner", owner, "root_id", root, "action_id", action + ":" + subject, "after_hash", hash(after)));
    }

    public static void seal(Map<String, Object> delta) {
        delta.put("hash", hash(delta));
    }

    public static void check(Map<String, Object> delta, Map<String, Object> node) {
        ((List<Object>) delta.get("checks")).add(m("id", nodeId(node), "hash", hash(node)));
    }

    public static void checkPreimages(BulkGraph.Reader r, Map<String, Object> delta) {
        var nodes = new ArrayList<String>();
        for (var check : objects(delta.get("checks"))) nodes.add(text(check, "id"));
        for (var node : objects(delta.get("nodes"))) nodes.add(nodeId(node));
        var edges = objects(delta.get("edges")).stream().map(edge -> text(edge, "id")).toList();
        r.prefetch(nodes, edges, List.of());
        for (var check : objects(delta.get("checks"))) {
            var n = r.node(text(check, "id"));
            if (n == null || !hash(n).equals(check.get("hash")))
                throw new BulkService.KnownAbort(
                        "SOURCE_CONFLICT", "Source reservation or observed vertex changed");
        }
        for (var n : objects(delta.get("nodes")))
            if (r.node(nodeId(n)) != null)
                throw new BulkService.KnownAbort(
                        "SOURCE_CONFLICT", "Source identity already occupied");
        for (var e : objects(delta.get("edges")))
            if (r.edge(text(e, "id")) != null)
                throw new BulkService.KnownAbort(
                        "SOURCE_CONFLICT", "Source edge identity already occupied");
        for (var value : objects(delta.get("updates"))) {
            var actual = r.node(text(value, "id"));
            if (actual == null || !hash(actual).equals(value.get("before_hash")))
                throw new BulkService.KnownAbort(
                        "SOURCE_CONFLICT", "Source vertex changed before fill");
        }
        for (var value : objects(delta.get("edge_updates"))) {
            var actual = r.edge(text(value, "id"));
            if (actual == null || !hash(actual).equals(value.get("before_hash")))
                throw new BulkService.KnownAbort(
                        "SOURCE_CONFLICT", "Source edge changed before fill");
        }
    }

    public static Map<String, Object> receipt(Map<String, Object> delta) {
        var proof = new LinkedHashMap<>(obj(delta.get("proof")));
        proof.putAll(
                m(
                        "node_id",
                        delta.get("receipt"),
                        "node_type",
                        "_n2_source_receipt",
                        "unit_hash",
                        delta.get("hash")));
        return proof;
    }
}
