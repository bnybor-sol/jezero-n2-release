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

/** Expand logical nodes once. Correlation closure uses recorded witnesses without graph I/O. */
final class PathTraversal {
    static String pathId(String domain, String origin, String endpoint,
                                 List<Map<String, Object>> hops) {
        var fields = new ArrayList<>(List.of(domain, origin, endpoint));
        for (var hop : hops) fields.add(text(hop, "id"));
        return TypedIds.hashFields(fields.toArray(String[]::new));
    }

    static String originId(String kind, String id) {
        return TypedIds.hashFields("n2-recall-origin-v1", kind, id);
    }

    static String hopId(String kind, String from, String to, String witness) {
        return TypedIds.hashFields("n2-recall-hop-v1", kind, from, to, witness);
    }

    static String frontierId(String at, String to, String witness, String reason) {
        return TypedIds.hashFields("n2-recall-frontier-v1", at, to, witness, reason);
    }

    static int pending(Map<String, Object> state) {
        return switch (text(state, "phase")) {
            case "walking" -> list(state.get("queue")).size();
            case "correlating" -> list(state.get("correlation_queue")).size();
            case "publishing" -> list(state.get("publish_queue")).size();
            default -> 0;
        };
    }

    static boolean hasWork(Map<String, Object> state) {
        return !"complete".equals(state.get("phase"));
    }

    static Map<String, Object> prepare(
            BulkGraph.Reader r, Map<String, Object> request, Set<String> allowedRoles) {
        fields(request, "concept_nodes", "source_nodes", "traversal");
        var selection = obj(request.getOrDefault("traversal", m()));
        fields(selection, "concept_roles", "lexical", "source_siblings");
        var roles = new ArrayList<String>();
        for (Object role :
                list(
                        selection.getOrDefault(
                                "concept_roles", new ArrayList<>(new TreeSet<>(allowedRoles))))) {
            if (!(role instanceof String) || !allowedRoles.contains(role))
                fail("INVALID_REQUEST", "Unknown concept role");
            roles.add((String) role);
        }
        var lexical =
                objects(
                        selection.getOrDefault(
                                "lexical", List.of(m("role", "synonym", "direction", "both"))));
        for (var pick : lexical) {
            fields(pick, "role", "direction");
            if (!LEXICAL.contains(text(pick, "role"))
                    || !Set.of("in", "out", "both").contains(text(pick, "direction")))
                fail("INVALID_REQUEST", "Unknown lexical selection");
        }
        if (selection.containsKey("source_siblings")
                && !(selection.get("source_siblings") instanceof Boolean))
            fail("INVALID_REQUEST", "source_siblings must be Boolean");
        var state =
                m(
                        "phase",
                        "walking",
                        "queue",
                        new ArrayList<>(),
                        "nodes",
                        m(),
                        "expanded",
                        m(),
                        "depths",
                        m(),
                        "hops",
                        m(),
                        "adj",
                        m(),
                        "up",
                        m(),
                        "primaries",
                        m(),
                        "origins",
                        m(),
                        "frontier_records",
                        new ArrayList<>(),
                        "frontiers",
                        0,
                        "records",
                        new ArrayList<>(),
                        "roles",
                        roles,
                        "lexical",
                        lexical,
                        "siblings",
                        selection.getOrDefault("source_siblings", false),
                        "skipped_revisits",
                        0,
                        "revision",
                        r.revision());
        for (String kind : List.of("concept", "source")) {
            String key = kind + "_nodes";
            var aliases = new HashMap<String, String>();
            for (var seed : objects(request.getOrDefault(key, List.of()))) {
                fields(seed, "id", "ref");
                String id = sourceId(seed, "id"), ref = text(seed, "ref");
                if (aliases.containsKey(ref) && !id.equals(aliases.get(ref)))
                    fail("INVALID_REQUEST", "A seed alias names two nodes");
                aliases.put(ref, id);
                var n =
                        kind.equals("source")
                                ? require(r, id, "source_root", "source_branch", "source_leaf")
                                : require(r, id, "concept_leaf", "concept_branch");
                if (Bindings.source(n)) SourceLifecycle.published(r, n);
                if (hasChildren(r, n)) fail("WRONG_TYPE", "Malformed leaf seed");
                String origin = originId(kind, id);
                var origins = obj(state.get("origins"));
                if (!origins.containsKey(origin))
                    origins.put(
                            origin,
                            m(
                                    "origin_id",
                                    origin,
                                    "kind",
                                    kind,
                                    "id",
                                    id,
                                    "refs",
                                    new ArrayList<>()));
                var refs = list(obj(origins.get(origin)).get("refs"));
                if (!refs.contains(ref)) refs.add(ref);
                if (!obj(state.get("depths")).containsKey(id)) {
                    obj(state.get("depths")).put(id, 0);
                    list(state.get("queue")).add(id);
                    obj(state.get("nodes")).put(id, visible(n));
                }
            }
        }
        if (obj(state.get("origins")).isEmpty())
            fail("INVALID_REQUEST", "At least one semantic source/concept seed is required");
        return state;
    }

    private static Map<String, Object> hop(
            String from, String to, String kind, String witness, Object... extras) {
        var h = m("from", from, "to", to, "kind", kind, "witness", witness);
        h.putAll(m(extras));
        h.put("id", hopId(kind, from, to, witness));
        return h;
    }

    private static void addHop(List<Map<String, Object>> hops, Map<String, Object> h) {
        if (hops.stream().noneMatch(x -> x.get("id").equals(h.get("id")))) hops.add(h);
    }

    private static Map<String, Object> load(
            BulkGraph.Reader r, Map<String, Object> state, String id) {
        var n =
                require(
                        r,
                        id,
                        "source_root",
                        "source_branch",
                        "source_leaf",
                        "concept_leaf",
                        "concept_branch");
        var nodes = m(id, visible(n));
        var hops = new ArrayList<Map<String, Object>>();
        var frontiers = new ArrayList<Map<String, Object>>();
        Map<String, Object> primary = null, up = null;
        if (Bindings.source(n)) {
            SourceLifecycle.published(r, n);
            if (hasChildren(r, n)) fail("WRONG_TYPE", "Source leaf has decomposition children");
            primary = Bindings.primary(r, id);
            var parents = BulkTopology.parents(r, id, "source_edge");
            if (type(n).equals("source_root")) {
                if (!parents.isEmpty()) fail("INTEGRITY", "Source root has a parent");
            } else {
                if (parents.size() != 1) fail("INTEGRITY", "Source node has no unique parent");
                var p = parents.getFirst();
                up =
                        hop(
                                id,
                                text(p, "to"),
                                "source_parent",
                                text(p, "witness"),
                                "source_index",
                                p.get("source_index"));
                addHop(hops, up);
            }
            for (var edge : objects(primary.get("edges")))
                addHop(
                        hops,
                        hop(
                                id,
                                text(edge, "in"),
                                "binding",
                                text(edge, "id"),
                                "relation",
                                edge.get("label"),
                                "assertions",
                                Bindings.assertions(edge),
                                "creation_operation_id",
                                obj(edge.get("properties")).get("n2_operation_id"),
                                "direction",
                                "out"));
            if (Boolean.TRUE.equals(state.get("siblings")))
                for (var h : BulkTopology.siblings(r, id))
                    addHop(
                            hops,
                            hop(
                                    id,
                                    text(h, "to"),
                                    "source_sibling",
                                    text(h, "witness"),
                                    "parent",
                                    h.get("parent"),
                                    "from_index",
                                    h.get("from_index"),
                                    "to_index",
                                    h.get("to_index")));
        } else {
            return loadConceptPage(r, state, n);
        }
        hops.removeIf(h -> !observeTarget(r, state, nodes, text(h, "to")));
        return m("nodes", nodes, "hops", hops, "frontiers", frontiers, "primary", primary, "up", up);
    }

    /** Keep a high-degree concept at the head of BFS until both adjacency streams finish. */
    private static Map<String, Object> loadConceptPage(
            BulkGraph.Reader r, Map<String, Object> state, Map<String, Object> anchor) {
        String id = nodeId(anchor);
        var saved = obj(state.getOrDefault("concept_scan", m()));
        if (saved.isEmpty()) {
            TypedConcepts.validateMetadata(anchor);
            if (hasChildren(r, anchor)) fail("WRONG_TYPE", "Concept leaf has composition children");
            saved = m("id", id, "outgoing", true, "after", "", "nodes", m(id, visible(anchor)),
                    "typed", new ArrayList<>(), "parents", new ArrayList<>(),
                    "lexical_out", new ArrayList<>(), "lexical_in", new ArrayList<>(),
                    "frontiers", new ArrayList<>());
        } else if (!id.equals(saved.get("id"))) {
            fail("INTEGRITY", "Paged concept expansion lost its anchor");
        }
        boolean outgoing = Boolean.TRUE.equals(saved.get("outgoing"));
        var page = r.recallPage(id, outgoing, (String) saved.get("after"), 64, false);
        if (!outgoing) {
            var addresses = new LinkedHashSet<String>();
            var links = new ArrayList<String>();
            for (var edge : page.edges()) {
                String other = text(edge, "out");
                if ("concept_edge".equals(edge.get("label"))) links.add(other);
                var source = r.node(other);
                if (Bindings.source(source)) addresses.add(SourceIds.marker(SourceLifecycle.root(r, source)));
            }
            r.prefetch(List.copyOf(addresses), List.of(), List.of());
            r.prefetchIncidence(links);
        }
        var typed = new ArrayList<Map<String, Object>>();
        var parents = new ArrayList<Map<String, Object>>();
        var lexicalHops = new ArrayList<Map<String, Object>>();
        var frontiers = new ArrayList<Map<String, Object>>();
        if (!outgoing) {
            for (var edge : page.edges()) {
                String kind = text(edge, "label");
                var properties = obj(edge.get("properties"));
                if (!SemanticMaintenance.typedEdge(edge) || "ordering".equals(kind)) continue;
                var role = properties.get("concept_role");
                if (!"composition".equals(kind) || list(state.get("roles")).contains(role))
                    addHop(typed, hop(id, text(edge, "out"), kind, text(edge, "id"),
                            "role", role, "direction", "in", "assertions", Bindings.assertions(edge)));
            }
            for (var parent : BulkTopology.parents(r, id, "concept_edge", page.edges())) {
                var h = hop(id, text(parent, "to"), "composition", text(parent, "witness"),
                        "role", parent.get("role"), "direction", "up");
                if (list(state.get("roles")).contains(parent.get("role"))) addHop(parents, h);
                else frontiers.add(m("at", id, "to", parent.get("to"),
                        "witness", parent.get("witness"), "reason", "role_filter"));
            }
        }
        for (var edge : page.edges()) {
            String role = text(edge, "label");
            if (!LEXICAL.contains(role) || !role.equals(obj(edge.get("properties")).get("edge_type")))
                continue;
            String other = text(edge, outgoing ? "in" : "out");
            var target = r.node(other);
            boolean sourceBinding = Bindings.source(target);
            if (sourceBinding) {
                if (outgoing || !us.solkirkman.jezero.config.Namespaces.owner(text(edge, "id"))
                        .equals(us.solkirkman.jezero.config.Namespaces.owner(other))) continue;
                if (!publishedTarget(r, state, target)) continue;
            } else {
                if (!Bindings.concept(target) || objects(state.get("lexical")).stream().noneMatch(pick ->
                        role.equals(pick.get("role")) && (role.equals("synonym")
                                || "both".equals(pick.get("direction"))
                                || (outgoing ? "out" : "in").equals(pick.get("direction"))))) continue;
                TypedIds.verifyConcept(target);
            }
            addHop(lexicalHops, hop(id, other, sourceBinding ? "binding" : role, text(edge, "id"),
                    "relation", role, "assertions", Bindings.assertions(edge),
                    "creation_operation_id", obj(edge.get("properties")).get("n2_operation_id"),
                    "direction", outgoing ? "out" : "in"));
        }
        var nodes = m();
        for (var handles : List.of(typed, parents, lexicalHops))
            handles.removeIf(h -> !observeTarget(r, state, nodes, text(h, "to")));
        // Commit a page to the cursor only after it has been validated completely.
        int examined = ((Number) state.getOrDefault("adjacency_edges_examined", 0)).intValue();
        state.put("adjacency_edges_examined", examined + page.edges().size());
        obj(saved.get("nodes")).putAll(nodes);
        list(saved.get("typed")).addAll(typed);
        list(saved.get("parents")).addAll(parents);
        list(saved.get(outgoing ? "lexical_out" : "lexical_in")).addAll(lexicalHops);
        list(saved.get("frontiers")).addAll(frontiers);
        if (page.after() != null || outgoing) {
            saved.put("outgoing", outgoing && page.after() != null);
            saved.put("after", page.after() == null ? "" : page.after());
            state.put("concept_scan", saved);
            return null;
        }
        state.remove("concept_scan");
        var hops = new LinkedHashMap<String, Map<String, Object>>();
        for (String group : List.of("typed", "parents", "lexical_out", "lexical_in"))
            for (var hop : objects(saved.get(group))) hops.putIfAbsent(text(hop, "id"), hop);
        return m("nodes", saved.get("nodes"), "hops", List.copyOf(hops.values()),
                "frontiers", saved.get("frontiers"), "primary", null, "up", null);
    }

    private static boolean observeTarget(BulkGraph.Reader reader, Map<String, Object> state,
                                         Map<String, Object> nodes, String id) {
        var target = reader.node(id);
        if (target == null) {
            state.put("incomplete_observation", true);
            return false;
        }
        if (!Bindings.source(target) && !Bindings.concept(target))
            fail("WRONG_TYPE", "Incorrect node type at a path endpoint");
        if (Bindings.source(target) && !publishedTarget(reader, state, target)) return false;
        nodes.put(id, visible(target));
        return true;
    }

    private static boolean publishedTarget(BulkGraph.Reader reader, Map<String, Object> state,
                                           Map<String, Object> source) {
        try {
            SourceLifecycle.published(reader, source);
            return true;
        } catch (Failure failure) {
            if (!"INCOMPLETE_TREE".equals(failure.code)) throw failure;
            state.put("incomplete_observation", true);
            return false;
        }
    }

    private static void frontier(Map<String, Object> s, Map<String, Object> f) {
        var list = (List<Map<String, Object>>) (List<?>) list(s.get("frontier_records"));
        String id = frontierId(text(f, "at"), text(f, "to"), text(f, "witness"), text(f, "reason"));
        if (list.stream().noneMatch(x -> id.equals(x.get("frontier_id")))) {
            f.put("frontier_id", id);
            list.add(f);
            s.put("frontiers", list.size());
        }
    }

    static void advance(
            BulkGraph.Reader r, Map<String, Object> s, int work, long deadline) {
        SearchReads.verifyVersion(r, s);
        int walks = 0, slices = 0;
        while (work > 0 && System.nanoTime() < deadline && hasWork(s)) {
            String phase = text(s, "phase");
            if (phase.equals("walking")) {
                var queue = list(s.get("queue"));
                if (queue.isEmpty()) {
                    startCorrelations(s);
                    continue;
                }
                String id = (String) queue.getFirst();
                Map<String, Object> loaded;
                try {
                    if (r.node(id) == null) {
                        queue.removeFirst();
                        s.remove("concept_scan");
                        s.put("incomplete_observation", true);
                        work--;
                        continue;
                    }
                    loaded = load(r, s, id);
                } catch (Failure e) {
                    if ("INCOMPLETE_TREE".equals(e.code)) {
                        queue.removeFirst();
                        s.remove("concept_scan");
                        s.put("incomplete_observation", true);
                        work--;
                        continue;
                    }
                    if (e.code.equals("WORK_LIMIT")) {
                        if (walks == 0 && slices == 0)
                            fail(
                                    "ATOMIC_READ_TOO_LARGE",
                                    "One logical node expansion exceeds hydration/runtime bounds");
                        return;
                    }
                    throw e;
                }
                if (loaded == null) {
                    slices++;
                    work--;
                    if (r.recallSliceFull()) return;
                    continue;
                }
                queue.removeFirst();
                if (obj(s.get("expanded")).put(id, true) != null)
                    fail("INTEGRITY", "Logical node was expanded twice");
                walks++;
                obj(s.get("nodes")).putAll(obj(loaded.get("nodes")));
                obj(s.get("primaries")).put(id, loaded.get("primary"));
                obj(s.get("up")).put(id, loaded.get("up"));
                for (var f : objects(loaded.get("frontiers"))) frontier(s, f);
                int depth = ((Number) obj(s.get("depths")).get(id)).intValue();
                var adj = new ArrayList<Object>();
                for (var h : objects(loaded.get("hops"))) {
                    String next = text(h, "to"), key = text(h, "id");
                    obj(s.get("hops")).put(key, h);
                    adj.add(key);
                    if (obj(s.get("depths")).containsKey(next)) {
                        s.put(
                                "skipped_revisits",
                                ((Number) s.get("skipped_revisits")).intValue() + 1);
                        continue;
                    }
                    obj(s.get("depths")).put(next, depth + 1);
                    queue.add(next);
                }
                obj(s.get("adj")).put(id, adj);
                work--;
            } else if (phase.equals("correlating")) {
                var q = list(s.get("correlation_queue"));
                if (q.isEmpty()) {
                    startPublishing(s);
                    continue;
                }
                var task = obj(q.removeFirst());
                String origin = text(task, "origin"), at = text(task, "node");
                var routes = obj(obj(s.get("routes")).get(origin));
                int depth = ((Number) obj(routes.get(at)).get("depth")).intValue();
                for (Object key : list(obj(s.get("adj")).getOrDefault(at, List.of()))) {
                    var h = obj(obj(s.get("hops")).get((String) key));
                    String next = text(h, "to");
                    if (!obj(s.get("expanded")).containsKey(next) || routes.containsKey(next))
                        continue;
                    routes.put(next, m("from", at, "hop", key, "depth", depth + 1));
                    q.add(m("origin", origin, "node", next));
                }
                work--;
            } else if (phase.equals("publishing")) {
                var tasks = list(s.get("publish_queue"));
                if (tasks.isEmpty()) {
                    s.put("phase", "complete");
                    continue;
                }
                publish(s, obj(tasks.removeFirst()));
                work--;
            } else fail("INTEGRITY", "Unknown recall phase");
        }
    }

    private static void startCorrelations(Map<String, Object> s) {
        // A later shorter seed route can make a previously depth-blocked target fully available.
        list(s.get("frontier_records"))
                .removeIf(
                        value -> {
                            var f = obj(value);
                            return "depth".equals(f.get("reason"))
                                    && !f.containsKey("origin_id")
                                    && obj(s.get("expanded")).containsKey(f.get("to"));
                        });
        s.put("frontiers", list(s.get("frontier_records")).size());
        var routes = m();
        var queue = new ArrayList<Object>();
        for (var e : obj(s.get("origins")).entrySet()) {
            String id = text(obj(e.getValue()), "id");
            routes.put(e.getKey(), m(id, m("from", null, "hop", null, "depth", 0)));
            queue.add(m("origin", e.getKey(), "node", id));
        }
        s.put("routes", routes);
        s.put("correlation_queue", queue);
        s.put("phase", "correlating");
    }

    private static void startPublishing(Map<String, Object> s) {
        var tasks = new ArrayList<Object>();
        for (String id : obj(s.get("expanded")).keySet())
            tasks.add(m("kind", "node", "id", id));
        for (String key : obj(s.get("hops")).keySet())
            tasks.add(m("kind", "relationship", "id", key));
        for (var origin : obj(s.get("routes")).entrySet())
            for (String id : obj(origin.getValue()).keySet())
                if (obj(s.get("expanded")).containsKey(id))
                    tasks.add(m("kind", "route", "id", id, "origin", origin.getKey()));
        for (var f : objects(s.get("frontier_records")))
            tasks.add(m("kind", "frontier", "frontier", f));
        s.put("publish_queue", tasks);
        s.put("phase", "publishing");
    }

    private static Map<String, Object> route(
            Map<String, Object> s, String origin, String endpoint) {
        var routes = obj(obj(s.get("routes")).get(origin));
        var nodes = new ArrayList<Map<String, Object>>();
        var hops = new ArrayList<Map<String, Object>>();
        var seen = new HashSet<String>();
        String at = endpoint;
        while (at != null) {
            if (!seen.add(at)) fail("INTEGRITY", "Correlation route contains a repeated node");
            nodes.addFirst(obj(obj(s.get("nodes")).get(at)));
            var prev = obj(routes.get(at));
            if (prev.get("hop") != null)
                hops.addFirst(obj(obj(s.get("hops")).get(prev.get("hop"))));
            at = (String) prev.get("from");
        }
        return m("nodes", nodes, "hops", hops);
    }

    private static Map<String, Object> sourcePath(
            Map<String, Object> s, String origin, String source) {
        var nodes = new ArrayList<Map<String, Object>>();
        var hops = new ArrayList<Map<String, Object>>();
        var seen = new HashSet<String>();
        String at = source, completion = "frontier", reason = "unexpanded_parent";
        while (true) {
            if (!seen.add(at)) fail("INTEGRITY", "Source ascent contains a cycle");
            if (!obj(s.get("expanded")).containsKey(at)) break;
            var n = obj(obj(s.get("nodes")).get(at));
            nodes.add(n);
            if ("source_root".equals(n.get("type"))) {
                completion = "root";
                reason = null;
                break;
            }
            var up = obj(s.get("up")).get(at);
            if (up == null) fail("INTEGRITY", "Nonroot source lacks its validated parent");
            var h = obj(up);
            String next = text(h, "to");
            if (!obj(s.get("expanded")).containsKey(next)) break;
            hops.add(h);
            at = next;
        }
        return m(
                "record_type",
                "source_path",
                "path_id",
                pathId("n2-source-path-v1", origin, source, hops),
                "origin",
                obj(s.get("origins")).get(origin),
                "source_node_id",
                source,
                "nodes",
                nodes,
                "hops",
                hops,
                "completion",
                completion,
                "root_kind",
                "source",
                "reason",
                reason);
    }

    private static String conceptPathId(Map<String, Object> s, String origin, String id) {
        return pathId("n2-concept-path-v1", origin, id, objects(route(s, origin, id).get("hops")));
    }

    private static void publish(Map<String, Object> s, Map<String, Object> task) {
        var out = list(s.get("records"));
        String kind = text(task, "kind");
        if (kind.equals("frontier")) {
            var f = new LinkedHashMap<>(obj(task.get("frontier")));
            f.put("record_type", "frontier");
            out.add(f);
            return;
        }
        String id = text(task, "id");
        if (kind.equals("node")) {
            var n = new LinkedHashMap<>(obj(obj(s.get("nodes")).get(id)));
            n.putAll(m("record_type", "node", "expanded", true));
            out.add(n);
            return;
        }
        if (kind.equals("relationship")) {
            var h = new LinkedHashMap<>(obj(obj(s.get("hops")).get(id)));
            h.putAll(
                    m(
                            "record_type",
                            "relationship",
                            "expanded_target",
                            obj(s.get("expanded")).containsKey(h.get("to"))));
            out.add(h);
            return;
        }
        String origin = text(task, "origin");
        var o = obj(obj(s.get("origins")).get(origin));
        var path = route(s, origin, id);
        String recallId = pathId("n2-recall-path-v1", origin, id, objects(path.get("hops")));
        var n = obj(obj(s.get("nodes")).get(id));
        out.add(
                m(
                        "record_type",
                        "recall_path",
                        "path_id",
                        recallId,
                        "origin",
                        o,
                        "nodes",
                        path.get("nodes"),
                        "hops",
                        path.get("hops"),
                        "completion",
                        "source_root".equals(n.get("type")) ? "root" : "reachable",
                        "root_kind",
                        "source"));
        // Every arriving witness remains available, even when another route first reached the node.
        for (Object key : list(obj(s.get("adj")).getOrDefault(id, List.of()))) {
            var h = obj(obj(s.get("hops")).get(key));
            if (obj(obj(s.get("routes")).get(origin)).containsKey(h.get("to")))
                out.add(
                        m(
                                "record_type",
                                "arrival",
                                "origin",
                                o,
                                "from",
                                id,
                                "to",
                                h.get("to"),
                                "kind",
                                h.get("kind"),
                                "witness",
                                h.get("witness"),
                                "relationship_id",
                                key));
        }
        if (String.valueOf(n.get("type")).startsWith("concept_")) {
            var ns = objects(path.get("nodes"));
            var hs = objects(path.get("hops"));
            int start = 0;
            for (int i = 0; i < ns.size(); i++)
                if (String.valueOf(ns.get(i).get("type")).startsWith("source_")) start = i + 1;
            var contextNodes = new ArrayList<>(ns.subList(start, ns.size()));
            var contextHops = new ArrayList<>(hs.subList(Math.min(start, hs.size()), hs.size()));
            boolean parent =
                    list(obj(s.get("adj")).getOrDefault(id, List.of())).stream()
                            .map(k -> obj(obj(s.get("hops")).get(k)))
                            .anyMatch(h -> "composition".equals(h.get("kind")));
            out.add(
                    m(
                            "record_type",
                            "concept_path",
                            "path_id",
                            conceptPathId(s, origin, id),
                            "origin",
                            o,
                            "nodes",
                            contextNodes,
                            "hops",
                            contextHops,
                            "entry",
                            start > 0 ? hs.get(start - 1) : null,
                            "completion",
                            parent ? "reachable" : "root",
                            "root_kind",
                            "concept_context"));
        } else {
            var sp = sourcePath(s, origin, id);
            out.add(sp);
            var primary = obj(obj(s.get("primaries")).get(id));
            out.add(
                    m(
                            "record_type",
                            "source_status",
                            "origin",
                            o,
                            "source_id",
                            id,
                            "source_type",
                            n.get("type"),
                            "binding_status",
                            Bindings.status(primary),
                            "primary_concept_id",
                            Boolean.TRUE.equals(primary.get("outside_view"))
                                    ? null
                                    : primary.get("concept_id")));
            for (var edge : objects(primary.get("edges"))) {
                String concept = text(edge, "in");
                var a =
                        m(
                                "record_type",
                                "association",
                                "origin",
                                o,
                                "source_node_id",
                                id,
                                "source_type",
                                n.get("type"),
                                "concept_id",
                                concept,
                                "relation",
                                edge.get("label"),
                                "binding_edge_id",
                                edge.get("id"),
                                "source_path_id",
                                sp.get("path_id"),
                                "recall_path_id",
                                recallId,
                                "concept_path_id",
                                obj(obj(s.get("routes")).get(origin)).containsKey(concept)
                                        ? conceptPathId(s, origin, concept)
                                        : null);
                if ("source_leaf".equals(n.get("type"))) a.put("source_leaf_id", id);
                out.add(a);
            }
        }
    }
}
