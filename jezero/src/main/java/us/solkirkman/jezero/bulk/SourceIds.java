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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;

/** Corrected typed source identity facade; edge and operational witness recipes stay distinct. */
public final class SourceIds {
    public static final String SCHEME = "n2-source-sha256-v3";

    private SourceIds() {}

    public static boolean supported(Object scheme) {
        return SCHEME.equals(scheme);
    }

    public static String root(String scheme, String exact) {
        if (!supported(scheme))
            fail(
                    "UNSUPPORTED_CONTRACT",
                    "Only corrected typed source identities are supported; reset incompatible test"
                            + " data/state");
        return TypedIds.root(exact);
    }

    public static String child(String scheme, String type, String parent, long index) {
        if (!supported(scheme))
            fail("UNSUPPORTED_CONTRACT", "Only typed source identities are supported");
        return TypedIds.child(type, parent, index);
    }

    public static boolean canonical(String id) {
        return Namespaces.hashId(id);
    }

    public static void unicode(String text) {
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (Character.isHighSurrogate(c)) {
                if (i + 1 >= text.length() || !Character.isLowSurrogate(text.charAt(++i)))
                    fail("INVALID_UNICODE", "Unpaired UTF-16 surrogate in source text");
            } else if (Character.isLowSurrogate(c))
                fail("INVALID_UNICODE", "Unpaired UTF-16 surrogate in source text");
        }
    }

    public static String digest(String text) {
        unicode(text);
        try {
            return Namespaces.current().primary
                    + HexFormat.of()
                            .formatHex(
                                    MessageDigest.getInstance("SHA-256")
                                            .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String root(String exact) {
        return TypedIds.root(exact);
    }

    public static String child(String type, String parent, long index) {
        return TypedIds.child(type, parent, index);
    }

    public static String edge(String direction, String out, String in) {
        if (!Set.of("out", "in").contains(direction) || !canonical(out) || !canonical(in))
            fail("INVALID_ID", "Invalid source edge hash inputs");
        if (!Namespaces.owner(out).equals(Namespaces.owner(in)))
            fail("INVALID_ID", "Source topology cannot cross namespace ownership");
        return new Namespaces(Namespaces.owner(out), List.of())
                .run(() -> digest("n2-source-edge-v1\0" + direction + "\0" + out + "\0" + in));
    }

    public static String internal(String... fields) {
        return TypedIds.hashFields(fields);
    }

    public static String marker(String root) {
        return TypedIds.hashFieldsFor(Namespaces.owner(root), "n2-source-tree-v1", root);
    }

    public static String claim(String edge) {
        return TypedIds.hashFieldsFor(Namespaces.owner(edge), "n2-source-edge-claim-v1", edge);
    }

    public static String receipt(String operationScope, String action, String subject) {
        return internal("n2-source-receipt-v1", operationScope, action, subject);
    }

    public static Map<String, Object> markerImage(
            String root, String manifest, String owner, String lifecycle) {
        return markerImage(root, manifest, owner, lifecycle, SCHEME);
    }

    public static Map<String, Object> markerImage(
            String root, String manifest, String owner, String lifecycle, String scheme) {
        return m(
                "node_id",
                marker(root),
                "node_type",
                "_n2_source_tree",
                "root_id",
                root,
                "manifest_hash",
                manifest,
                "hash_scheme",
                scheme,
                "owner",
                owner,
                "lifecycle",
                lifecycle);
    }

    public static Map<String, Object> semanticNode(Map<String, Object> node) {
        var out = m("node_id", node.get("node_id"), "node_type", node.get("node_type"));
        if (node.containsKey("node_content")) out.put("node_content", node.get("node_content"));
        if (node.containsKey("source_index")) out.put("source_index", node.get("source_index"));
        if (node.containsKey(SourceIdentity.FIELD)) {
            out.put(SourceIdentity.FIELD, node.get(SourceIdentity.FIELD));
            if (node.containsKey("lookup_key")) out.put("lookup_key", node.get("lookup_key"));
        }
        return out;
    }

    public static Map<String, Object> semanticEdge(Map<String, Object> edge) {
        var props = obj(edge.get("properties"));
        return m(
                "id",
                edge.get("id"),
                "out",
                edge.get("out"),
                "in",
                edge.get("in"),
                "label",
                edge.get("label"),
                "properties",
                m(
                        "edge_type",
                        props.get("edge_type"),
                        "edge_direction",
                        props.get("edge_direction")));
    }

    public static boolean compatibleNode(Map<String, Object> actual, Map<String, Object> expected) {
        if (actual == null) return false;
        for (var entry : expected.entrySet())
            if (!Objects.equals(actual.get(entry.getKey()), entry.getValue())) {
                if (entry.getValue() instanceof Number a
                        && actual.get(entry.getKey()) instanceof Number b
                        && a.longValue() == b.longValue()) continue;
                return false;
            }
        return true;
    }
}
