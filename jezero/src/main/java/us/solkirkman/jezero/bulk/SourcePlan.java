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

final class SourcePlan {
    static Map<String, Object> prepare(Map<String, Object> request, long deadline) {
        fields(request, "operation_id", "trees", "source_contract", "language", "compact");
        if (request.containsKey("compact") && !(request.get("compact") instanceof Boolean))
            fail("INVALID_REQUEST", "compact must be Boolean");
        String scheme = (String) request.getOrDefault("source_contract", TypedIds.SOURCE);
        if (!SourceIds.supported(scheme))
            fail("UNSUPPORTED_CONTRACT", "Unknown source ID contract");
        var syntaxRequest = new LinkedHashMap<>(request);
        syntaxRequest.remove("source_contract");
        var parsed = SourceTreeParser.prepare(syntaxRequest, deadline);
        var roots = new TreeMap<String, Map<String, Object>>();
        var aliases = new ArrayList<Map<String, Object>>();
        var vocabulary = new ArrayList<Map<String, Object>>();
        for (var unit : objects(parsed.get("trees"))) {
            var all = objects(unit.get("nodes"));
            var rootNode =
                    all.stream()
                            .filter(n -> type(n).equals("source_root"))
                            .findFirst()
                            .orElseThrow();
            String root = SourceIdentity.root(text(rootNode, "node_content"), unit.get(SourceIdentity.FIELD));
            var ids = new HashMap<String, String>();
            ids.put(nodeId(rootNode), root);
            var byTemporary = new HashMap<String, Map<String, Object>>();
            all.forEach(n -> byTemporary.put(nodeId(n), n));
            var edges = objects(unit.get("edges"));
            for (int i = 0; i < edges.size(); i += 2) {
                var up = edges.get(i);
                var down = edges.get(i + 1);
                String parent = ids.get(text(up, "out"));
                if (parent == null) fail("INVALID_TREE", "Parent not yet addressed");
                String link =
                        SourceIds.child(
                                scheme,
                                "source_edge",
                                parent,
                                sourceIndex(byTemporary.get(text(up, "in")).get("source_index")));
                String child =
                        SourceIds.child(scheme, type(byTemporary.get(text(down, "in"))), link, 0);
                ids.put(text(up, "in"), link);
                ids.put(text(down, "in"), child);
            }
            var nodes = new ArrayList<Map<String, Object>>();
            for (var n : all) {
                if (n.containsKey("node_content")) SourceIds.unicode(text(n, "node_content"));
                var target = SourceIds.semanticNode(n);
                target.put("node_id", ids.get(nodeId(n)));
                if (n == rootNode && unit.get(SourceIdentity.FIELD) instanceof String identity) {
                    target.put(SourceIdentity.FIELD, identity);
                    String g0Lookup = SourceIdentity.g0LookupKey(text(rootNode, "node_content"), identity);
                    if (g0Lookup != null) target.put("lookup_key", List.of(g0Lookup));
                }
                nodes.add(target);
            }
            var physical = new ArrayList<Map<String, Object>>();
            for (var edge : edges) {
                var p = obj(edge.get("properties"));
                String direction = text(p, "edge_direction"),
                        out = ids.get(text(edge, "out")),
                        in = ids.get(text(edge, "in"));
                physical.add(
                        m(
                                "id",
                                SourceIds.edge(direction, out, in),
                                "out",
                                out,
                                "in",
                                in,
                                "label",
                                "source_edge",
                                "properties",
                                m("edge_type", "source_edge", "edge_direction", direction)));
            }
            var sortedNodes = new ArrayList<>(nodes);
            sortedNodes.sort(Comparator.comparing(Bulk::nodeId));
            var sortedEdges = new ArrayList<>(physical);
            sortedEdges.sort(Comparator.comparing(e -> text(e, "id")));
            String manifest =
                    hash(m("hash_scheme", scheme, "nodes", sortedNodes, "edges", sortedEdges));
            if (roots.containsKey(root) && !manifest.equals(roots.get(root).get("manifest_hash")))
                fail(
                        "SOURCE_CONFLICT",
                        "One source identity has incompatible decompositions in the forest");
            roots.putIfAbsent(
                    root,
                    m(
                            "root_id",
                            root,
                            "manifest_hash",
                            manifest,
                            "nodes",
                            nodes,
                            "edges",
                            physical));
            for (var mapping : objects(unit.get("result_records"))) {
                var result = new LinkedHashMap<>(mapping);
                result.put("id", ids.get(text(mapping, "id")));
                result.put("root_id", root);
                result.remove("prepared");
                aliases.add(result);
            }
            for (var leaf : objects(unit.get("subjects")))
                if (ids.containsKey(text(leaf, "source_id"))) {
                    var copy = new LinkedHashMap<>(leaf);
                    copy.put("source_id", ids.get(text(leaf, "source_id")));
                    copy.put("root_id", root);
                    vocabulary.add(copy);
                }
        }
        return m(
                "source_contract",
                scheme,
                "roots",
                new ArrayList<>(roots.values()),
                "mappings",
                aliases,
                "subjects",
                vocabulary);
    }
}
