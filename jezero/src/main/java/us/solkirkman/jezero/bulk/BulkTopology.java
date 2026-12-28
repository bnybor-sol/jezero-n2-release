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

/** Explicit stored topology only. No lexical inference or implicit semantic composition. */
public final class BulkTopology {
    private BulkTopology() {}

    public static List<Map<String, Object>> parents(
            BulkGraph.Reader r, String child, String family) {
        return parents(r, child, family, r.edges(child, false));
    }

    static List<Map<String, Object>> parents(
            BulkGraph.Reader r, String child, String family, List<Map<String, Object>> observed) {
        var output = new ArrayList<Map<String, Object>>();
        for (var e : observed) {
            var p = obj(e.get("properties"));
            if (!family.equals(p.get("edge_type")) && !family.equals(e.get("label"))) continue;
            if (!family.equals(p.get("edge_type"))
                    || !family.equals(e.get("label"))
                    || !"in".equals(p.get("edge_direction")))
                fail("INTEGRITY", "Malformed child edge for " + child);
            var link = require(r, text(e, "out"), family);
            var incoming = r.edges(nodeId(link), false);
            var outgoing = r.edges(nodeId(link), true);
            if (incoming.size() != 1
                    || outgoing.size() != 1
                    || !text(outgoing.getFirst(), "id").equals(text(e, "id")))
                fail("INTEGRITY", "Relationship instance does not have one parent and child");
            var up = incoming.getFirst();
            var props = obj(up.get("properties"));
            if (!family.equals(up.get("label"))
                    || !family.equals(props.get("edge_type"))
                    || !"out".equals(props.get("edge_direction")))
                fail("INTEGRITY", "Malformed parent edge");
            String parent = text(up, "out");
            if (family.equals("source_edge")) {
                require(r, parent, "source_root", "source_branch");
                Object index = link.get("source_index");
                sourceIndex(index);
                if (SourceIds.canonical(child)
                        || SourceIds.canonical(parent)
                        || SourceIds.canonical(nodeId(link))) {
                    var childNode = require(r, child, "source_leaf", "source_branch");
                    String scheme = text(link, "n2_namespace");
                    if (!SourceIds.child(scheme, "source_edge", parent, sourceIndex(index))
                                    .equals(nodeId(link))
                            || !SourceIds.child(scheme, type(childNode), nodeId(link), 0)
                                    .equals(child)
                            || !SourceIds.edge("out", parent, nodeId(link)).equals(up.get("id"))
                            || !SourceIds.edge("in", nodeId(link), child).equals(e.get("id")))
                        fail(
                                "INTEGRITY",
                                "Source physical position or canonical edge hash mismatch");
                }
                output.add(
                        m(
                                "from",
                                child,
                                "to",
                                parent,
                                "kind",
                                "source_parent",
                                "source_index",
                                index,
                                "witness",
                                nodeId(link)));
            } else {
                require(r, parent, "concept_leaf", "concept_branch");
                output.add(
                        m(
                                "from",
                                child,
                                "to",
                                parent,
                                "kind",
                                "composition",
                                "role",
                                text(link, "concept_role"),
                                "direction",
                                "up",
                                "witness",
                                nodeId(link)));
            }
        }
        if (family.equals("source_edge") && output.size() > 1)
            fail("INTEGRITY", "Multiple source parents: " + child);
        return output;
    }

    public static List<Map<String, Object>> sourcePath(
            BulkGraph.Reader r, String seed) {
        var nodes = new ArrayList<Map<String, Object>>();
        var hops = new ArrayList<Map<String, Object>>();
        var seen = new HashSet<String>();
        String id = seed;
        while (true) {
            if (!seen.add(id)) fail("INTEGRITY", "Source cycle");
            var n = require(r, id, "source_leaf", "source_branch", "source_root");
            SourceLifecycle.published(r, n);
            nodes.add(visible(n));
            var parents = parents(r, id, "source_edge");
            if (type(n).equals("source_root")) {
                if (!parents.isEmpty()) fail("INTEGRITY", "Source root has a parent");
                break;
            }
            if (parents.size() != 1) fail("INTEGRITY", "Orphan source node: " + id);
            var hop = parents.getFirst();
            hops.add(hop);
            id = text(hop, "to");
        }
        return List.of(m("nodes", nodes, "hops", hops));
    }

    public static List<Map<String, Object>> siblings(BulkGraph.Reader r, String seed) {
        var p = parents(r, seed, "source_edge");
        if (p.isEmpty()) return List.of();
        var up = p.getFirst();
        String parent = text(up, "to");
        var out = new ArrayList<Map<String, Object>>();
        var indices = new HashSet<Long>();
        for (var a : r.edges(parent, true)) {
            if (!"source_edge".equals(obj(a.get("properties")).get("edge_type"))) continue;
            var link = require(r, text(a, "in"), "source_edge");
            var down = r.edges(nodeId(link), true);
            if (down.size() != 1) fail("INTEGRITY", "Broken sibling link");
            String child = text(down.getFirst(), "in");
            var actual = parents(r, child, "source_edge");
            if (actual.size() != 1 || !parent.equals(actual.getFirst().get("to")))
                fail("INTEGRITY", "Broken sibling parent");
            long index = sourceIndex(link.get("source_index"));
            if (!indices.add(index)) fail("INTEGRITY", "Duplicate sibling order");
            if (!child.equals(seed))
                out.add(
                        m(
                                "from",
                                seed,
                                "to",
                                child,
                                "kind",
                                "source_sibling",
                                "parent",
                                parent,
                                "from_index",
                                up.get("source_index"),
                                "to_index",
                                index,
                                "witness",
                                nodeId(link)));
        }
        for (long i = 0; i < indices.size(); i++)
            if (!indices.contains(i)) fail("INTEGRITY", "Noncontiguous sibling order");
        out.sort(Comparator.comparingLong(h -> ((Number) h.get("to_index")).longValue()));
        return out;
    }

    public static List<Map<String, Object>> lexical(
            BulkGraph.Reader r, String id, List<Map<String, Object>> selection) {
        var output = new ArrayList<Map<String, Object>>();
        var seen = new HashSet<String>();
        for (var pick : selection) {
            String role = text(pick, "role"), direction = text(pick, "direction");
            for (boolean out : List.of(true, false)) {
                if (out && direction.equals("in") || !out && direction.equals("out")) continue;
                for (var e : r.edges(id, out)) {
                    if (!role.equals(e.get("label"))
                            || !role.equals(obj(e.get("properties")).get("edge_type"))) continue;
                    String other = text(e, out ? "in" : "out");
                    var n = r.node(other);
                    if (n == null || !Set.of("concept_leaf", "concept_branch").contains(type(n)))
                        continue;
                    String witness = text(e, "id") + ":" + out;
                    if (seen.add(witness))
                        output.add(
                                m(
                                        "from",
                                        id,
                                        "to",
                                        other,
                                        "kind",
                                        "lexical",
                                        "role",
                                        role,
                                        "direction",
                                        out ? "out" : "in",
                                        "witness",
                                        text(e, "id")));
                }
            }
        }
        return output;
    }
}
