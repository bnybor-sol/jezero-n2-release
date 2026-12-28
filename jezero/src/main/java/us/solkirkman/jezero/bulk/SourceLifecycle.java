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

final class SourceLifecycle {
    static String root(BulkGraph.Reader reader, Map<String, Object> node) {
        if (!SourceIds.canonical(nodeId(node)))
            fail("INVALID_ID", "Current source identities must be namespace-qualified");
        if (!SourceIds.SCHEME.equals(node.get("n2_namespace")))
            fail("UNSUPPORTED_CONTRACT", "Current source contract metadata is required");
        return text(node, "n2_source_root");
    }

    static void published(BulkGraph.Reader reader, Map<String, Object> node) {
        published(reader, node, true);
    }

    static void published(BulkGraph.Reader reader, Map<String, Object> node, boolean verifyText) {
        String root = root(reader, node);
        var marker = reader.node(SourceIds.marker(root));
        if (marker == null
                || !"complete".equals(marker.get("lifecycle"))
                || !SourceIds.supported(marker.get("hash_scheme")))
            fail("INCOMPLETE_TREE", "Hash source tree is not durably published: " + root);
        if (verifyText && type(node).equals("source_root")) {
            if (!root.equals(
                    new us.solkirkman.jezero.config.Namespaces(
                                    us.solkirkman.jezero.config.Namespaces.owner(nodeId(node)),
                                    java.util.List.of())
                            .run(
                                    () ->
                                            SourceIdentity.root(
                                                    text(node, "node_content"),
                                                    node.get(SourceIdentity.FIELD)))))
                fail("INTEGRITY", "Root text and insertion provenance do not match typed identity");
        }
    }
}
