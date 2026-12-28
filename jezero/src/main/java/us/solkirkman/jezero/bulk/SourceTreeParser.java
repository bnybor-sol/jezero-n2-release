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

final class SourceTreeParser {
    static Map<String, Object> prepare(Map<String, Object> request, long deadline) {
        fields(request, "operation_id", "trees", "language", "compact");
        String requestLanguage = LexicalLanguage.choose(request, null);
        boolean compact = Boolean.TRUE.equals(request.get("compact"));
        String operation = text(request, "operation_id");
        var structures = new ArrayList<Map<String, Object>>();
        var records = new ArrayList<Map<String, Object>>();
        var trees = new HashSet<String>();
        for (var tree : objects(request.get("trees"))) {
            deadline(deadline);
            fields(tree, "tree_ref", "root_ref", "content", "operations", "vocabulary", "language",
                    SourceMetadata.INSERT_FIELD, SourceIdentity.FIELD);
            SourceMetadata.validateInsert(tree);
            String treeLanguage = LexicalLanguage.choose(tree, requestLanguage);
            String ref = text(tree, "tree_ref");
            if (!trees.add(ref)) fail("INVALID_REQUEST", "Duplicate tree_ref: " + ref);
            String rootRef = tree.containsKey("root_ref") ? text(tree, "root_ref") : "root";
            if (rootRef.isBlank()) fail("INVALID_REQUEST", "Empty root_ref");
            var subjects = new ArrayList<Map<String, Object>>();
            var nodes = new ArrayList<Map<String, Object>>();
            var edges = new ArrayList<Map<String, Object>>();
            var stack = new ArrayList<Map<String, Object>>();
            var refs = new LinkedHashMap<String, Map<String, Object>>();
            var childCount = new HashMap<String, Integer>();
            var vocabs = new HashMap<String, Object>();
            var root = node("0", "source_root", text(tree, "content"), operation);
            nodes.add(root);
            stack.add(root);
            refs.put(rootRef, root);
            vocabs.put(rootRef, queries(tree, text(root, "node_content"), treeLanguage));
            int index = -1;
            int recordStart = records.size();
            try {
                for (var nav : objects(tree.get("operations"))) {
                    index++;
                    deadline(deadline);
                    fields(nav, "op", "node_ref", "content", "vocabulary", "language");
                    String op = text(nav, "op");
                    if (op.equals("pop")) {
                        fields(nav, "op");
                        if (stack.size() == 1) fail("INVALID_TREE", "Cannot pop above root");
                        stack.removeLast();
                        continue;
                    }
                    if (!Set.of("push", "sibling").contains(op))
                        fail("INVALID_TREE", "Unknown navigation operation");
                    if (op.equals("sibling")) {
                        if (stack.size() == 1) fail("INVALID_TREE", "Sibling at root");
                        stack.removeLast();
                    }
                    String local = compact && !nav.containsKey("node_ref")
                            ? Integer.toString(refs.size()) : text(nav, "node_ref");
                    if (refs.containsKey(local))
                        fail("INVALID_TREE", "Duplicate node_ref: " + local);
                    String content = trim(text(nav, "content"));
                    if (content.isEmpty()) fail("INVALID_TREE", "Empty trimmed node content");
                    var parent = stack.getLast();
                    int ordinal = childCount.getOrDefault(nodeId(parent), 0);
                    childCount.put(nodeId(parent), ordinal + 1);
                    var child = node(Integer.toString(nodes.size()), "source_leaf", content, operation);
                    var link = node(Integer.toString(nodes.size() + 1), "source_edge", "", operation);
                    link.remove("node_content");
                    link.put("source_index", ordinal);
                    nodes.add(child);
                    nodes.add(link);
                    refs.put(local, child);
                    stack.add(child);
                    edges.add(
                            m("out",
                                    nodeId(parent),
                                    "in", nodeId(link),
                                    "label", "source_edge",
                                    "properties", m("edge_type", "source_edge", "edge_direction", "out")));
                    edges.add(
                            m("out",
                                    nodeId(link),
                                    "in", nodeId(child),
                                    "label", "source_edge",
                                    "properties", m("edge_type", "source_edge", "edge_direction", "in")));
                    vocabs.put(local, queries(nav, content, LexicalLanguage.choose(nav, treeLanguage)));
                }
                if (stack.size() != 1) fail("INVALID_TREE", "Navigation must finish at its root");
                if (nodes.size() == 1)
                    fail("INVALID_TREE", "Root-only tree: push one source atom and pop");
                int position = 0;
                for (var entry : refs.entrySet()) {
                    var n = entry.getValue();
                    String local = entry.getKey();
                    if (!n.equals(root) && childCount.containsKey(nodeId(n)))
                        n.put("node_type", "source_branch");
                    if (type(n).equals("source_leaf") && punctuationOnly(text(n, "node_content")))
                        fail("INVALID_TREE", "Punctuation-only source leaf: " + local);
                    records.add(
                            m(
                                    "record_type",
                                    "mapping",
                                    "tree_ref",
                                    ref,
                                    "node_ref",
                                    local,
                                    "id",
                                    nodeId(n),
                                    "node_type",
                                    type(n),
                                    "prepared",
                                    true));
                    subjects.add(
                            m(
                                    "tree_ref",
                                    ref,
                                    "node_ref",
                                    local,
                                    "source_id",
                                    nodeId(n),
                                    "node_type",
                                    type(n),
                                    "ordinal", position++,
                                    "vocabulary",
                                    vocabs.getOrDefault(local, List.of())));
                }
            } catch (Failure e) {
                fail(e.code, "tree " + ref + ", operation " + index + ": " + e.getMessage());
            }
            var physical = m("nodes", nodes, "edges", edges, "subjects", subjects);
            if (tree.containsKey(SourceIdentity.FIELD))
                physical.put(SourceIdentity.FIELD, text(tree, SourceIdentity.FIELD));
            physical.put(
                    "result_records",
                    new ArrayList<>(records.subList(recordStart, records.size())));
            structures.add(physical);
        }
        if (trees.isEmpty()) fail("INVALID_REQUEST", "At least one source tree is required");
        return m("trees", structures);
    }

    private static List<Map<String, Object>> queries(Map<String, Object> input, String body, String language) {
        var terms = LexicalLanguage.inheritVocabulary(input.getOrDefault("vocabulary", List.of()), language);
        if (language != null) terms.add(m("term", body, "language", language, "relation", "synonym"));
        return vocabulary(terms);
    }
}
