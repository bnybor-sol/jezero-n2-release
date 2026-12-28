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
import us.solkirkman.jezero.json.Json;

import java.time.Clock;
import java.util.*;
import java.util.function.Consumer;

/**
 * Durable per-element source materialization. Native root fencing precedes every semantic write.
 */
final class DeterministicSourceService {
    private final BulkGraph graph;
    private String scheme = TypedIds.SOURCE;
    private final BulkJournal journal;
    private final int response, visits;
    private final Consumer<String> fault;
    private final Clock clock;

    DeterministicSourceService(
            BulkGraph graph,
            BulkJournal journal,
            int response,
            int visits,
            Consumer<String> fault, Clock clock) {
        this.clock = clock;
        this.graph = graph;
        this.journal = journal;
        this.response = response;
        this.visits = visits;
        this.fault = fault;
    }

    private void save(Map<String, Object> state) {
        state.putIfAbsent("namespace_view", journal.viewGeneration());
        journal.write(text(state, "key"), state);
    }

    Map<String, Object> handle(Map<String, Object> request, String principal) {
        return handle(request, principal, true);
    }

    Map<String, Object> handle(Map<String, Object> request, String principal, boolean discover) {
        Map<String, Object> state = null;
        try {
            if (request.containsKey("cleanup"))
                fail(
                        "UNSUPPORTED_OPERATION",
                        "Normal N2 operations never remove or merge nodes; prototype resets are"
                                + " administrative operations");
            graph.ready();
            if (!graph.sourceIdentitiesSupported())
                fail(
                        "UNSUPPORTED_CONTRACT",
                        "Backend lacks native source identity/reservation support");
            if (request.containsKey("cursor")) {
                fields(request, "cursor");
                return continued(text(request, "cursor"), principal);
            }
            String operation = text(request, "operation_id"), key = graph instanceof ManagedGraph managed ? managed.engineKey() : "write:" + operation;
            state = journal.read(key);
            if (state != null) {
                scheme = text(state, "source_contract");
                if (!SourceIds.supported(scheme))
                    fail("UNSUPPORTED_CONTRACT", "Reset incompatible source operation state");
            }
            boolean control = request.containsKey("status") || request.containsKey("resume");
            var intent = SourceIdentity.callerIntent(request);
            if (control) {
                fields(request, "operation_id", "status", "resume");
                for (String f : List.of("status", "resume"))
                    if (request.containsKey(f) && !(request.get(f) instanceof Boolean))
                        fail("INVALID_REQUEST", f + " must be Boolean");
                if (state == null) fail("NOT_FOUND", "No operation at this target");
            }
            if (state != null) {
                if (!principal.equals(state.get("principal")))
                    fail("OPERATION_CONFLICT", "Operation belongs to another caller");
                if (!API_REVISION.equals(state.get("api_revision")))
                    fail(
                            "UNSUPPORTED_OPERATION_STATE",
                            "Only the current namespace operation format is accepted");
                if (!principal.equals(state.get("principal"))
                        || !scheme.equals(state.get("source_contract"))
                        || (!control && !hash(intent).equals(state.get("selection"))))
                    fail(
                            "OPERATION_CONFLICT",
                            "Operation ID is bound to another intent, caller or source contract");
                if (Boolean.TRUE.equals(request.get("status"))) return summary(state);
                if (!journal.viewGeneration().equals(state.get("namespace_view"))) {
                    ((List<Map<String, Object>>) state.get("records"))
                            .removeIf(x -> "candidate_group".equals(x.get("record_type")));
                    state.put("discovered", 0);
                    state.put("unbound_subjects", 0);
                    state.remove("discovery_revision");
                    if ("complete".equals(state.get("stage"))) state.put("stage", "discovering");
                    journal.bindView(state);
                    save(state);
                }
            } else {
                if (!(graph instanceof ManagedGraph) && !operation.startsWith(RootBatches.CHILD))
                    LexicalLanguage.validateWrite(RootBatches.INSERT, request);
                var frozen = new LinkedHashMap<>(request);
                if (!(graph instanceof ManagedGraph) && !operation.startsWith(RootBatches.CHILD))
                    SourceIdentity.freezeTrees(frozen, principal, clock.instant());
                var plan = SourcePlan.prepare(frozen, Long.MAX_VALUE);
                scheme = text(plan, "source_contract");
                String owner = Bindings.operationScope(
                        graph.target(), principal, "insert_source_trees", operation);
                state =
                        m(
                                "key",
                                key,
                                "tool",
                                "insert_source_trees",
                                "operation_id",
                                operation,
                                "principal",
                                principal,
                                "writer_principal",
                                TypedIds.securityPrincipal(Namespaces.current().primary, principal),
                                "selection",
                                hash(intent),
                                "source_contract",
                                scheme,
                                "owner",
                                owner,
                                "root_index",
                                0,
                                "element_index",
                                0,
                                "stage",
                                "building",
                                "completed_elements",
                                0,
                                "completed_roots",
                                0,
                                "discovered",
                                0,
                                "records",
                                new ArrayList<>(),
                                "plan_key",
                                "source-plan:" + owner);
                if (graph instanceof ManagedGraph managed)
                    state.put("managed_operation", managed.operationId());
                if (CompactBindings.requested(request)) state.put("compact", true);
                validateConstruction(state, plan);
                if (graph instanceof ManagedGraph)
                    for (var root : objects(plan.get("roots")))
                        root.put("construction_order", postorder(root));
                state.put("api_revision", API_REVISION);
                journal.write(text(state, "plan_key"), plan);
                save(state);
                fault.accept("plan_persisted");
            }
            long deadline = Long.MAX_VALUE;
            advance(state, deadline, discover);
            return page(state, 0, null);
        } catch (Failure e) {
            if (state != null) {
                state.put("error", e.problem());
                if (Set.of("SOURCE_CONFLICT", "INTEGRITY").contains(e.code))
                    state.put("stage", "conflict");
                save(state);
            }
            var out =
                    state == null
                            ? m("contract", CONTRACT, "source_contract", scheme, "effects", "none")
                            : summary(state);
            out.putAll(e.problem());
            if (state == null) out.put("status", "error");
            return out;
        } catch (IllegalArgumentException e) {
            return m(
                    "contract",
                    CONTRACT,
                    "source_contract",
                    scheme,
                    "status",
                    "error",
                    "code",
                    "INVALID_REQUEST",
                    "message",
                    e.getMessage(),
                    "effects",
                    "none");
        }
    }

    static Map<String, Object> nestedConstructionRequest(String operation, Map<String, Object> tree) {
        return m("operation_id", operation, "trees", List.of(tree),
                "source_contract", SourceIds.SCHEME, "compact", true);
    }

    private void validateConstruction(Map<String, Object> state, Map<String, Object> plan) {
        for (var root : objects(plan.get("roots"))) {
            var marker = marker(state, root, "building");
            for (var node : objects(root.get("nodes"))) {
                var owned = ownedNode(state, root, node);
                var delta = delta(state, root, "node", nodeId(node), owned);
                SourceDelta.check(delta, marker);
                add(delta, "nodes", owned);
                validate(delta);
            }
            for (var edge : objects(root.get("edges"))) {
                var owned = ownedEdge(state, root, edge);
                var delta = delta(state, root, "edge", text(edge, "id"), owned);
                SourceDelta.check(delta, marker);
                add(delta, "nodes", claim(state, root, edge));
                add(delta, "edges", owned);
                validate(delta);
            }
        }
    }

    private Map<String, Object> plan(Map<String, Object> s) {
        var p = journal.read(text(s, "plan_key"));
        if (p == null) fail("RECOVERY_NEEDED", "Durable source manifest missing");
        return p;
    }

    private Map<String, Object> acknowledgedConstruction() {
        var managed = (ManagedGraph) graph;
        var state = journal.read(managed.engineKey());
        if (state == null || !"complete".equals(state.get("stage"))
                || !managed.operationId().equals(state.get("managed_operation")))
            fail("RECOVERY_NEEDED", "Missing acknowledged nested source construction");
        return state;
    }

    boolean constructedHere() {
        return Boolean.FALSE.equals(acknowledgedConstruction().get("shared_complete"));
    }

    List<Map<String, Object>> acknowledgedSources(String root) {
        var roots = objects(plan(acknowledgedConstruction()).get("roots"));
        if (roots.size() != 1 || !root.equals(roots.getFirst().get("root_id")))
            fail("RECOVERY_NEEDED", "Nested bindings do not match the acknowledged source manifest");
        return objects(roots.getFirst().get("nodes")).stream().filter(Bindings::source).toList();
    }

    private Map<String, Object> marker(
            Map<String, Object> s, Map<String, Object> root, String lifecycle) {
        return SourceIds.markerImage(
                text(root, "root_id"),
                text(root, "manifest_hash"),
                text(s, "owner"),
                lifecycle,
                scheme);
    }

    private Map<String, Object> ownedNode(
            Map<String, Object> s, Map<String, Object> root, Map<String, Object> n) {
        var out = new LinkedHashMap<>(n);
        out.putAll(
                m(
                        "n2_source_root",
                        root.get("root_id"),
                        "n2_creation_owner",
                        s.get("owner"),
                        "n2_operation_id",
                        s.get("operation_id"),
                        "n2_namespace",
                        scheme));
        WriteProvenance.stamp(out, (String) s.get("writer_principal"));
        return out;
    }

    private Map<String, Object> ownedEdge(
            Map<String, Object> s, Map<String, Object> root, Map<String, Object> e) {
        var out = new LinkedHashMap<>(e);
        var p = new LinkedHashMap<>(obj(e.get("properties")));
        p.putAll(
                m(
                        "n2_source_root",
                        root.get("root_id"),
                        "n2_creation_owner",
                        s.get("owner"),
                        "n2_operation_id",
                        s.get("operation_id"),
                        "n2_namespace",
                        scheme));
        WriteProvenance.stamp(p, (String) s.get("writer_principal"));
        out.put("properties", p);
        return out;
    }

    private Map<String, Object> claim(
            Map<String, Object> s, Map<String, Object> root, Map<String, Object> e) {
        return m(
                "node_id",
                SourceIds.claim(text(e, "id")),
                "node_type",
                "_n2_edge_identity",
                "canonical_edge_id",
                e.get("id"),
                "out_id",
                e.get("out"),
                "in_id",
                e.get("in"),
                "edge_role",
                obj(e.get("properties")).get("edge_direction"),
                "root_id",
                root.get("root_id"),
                "owner",
                s.get("owner"));
    }

    private Map<String, Object> delta(
            Map<String, Object> s, Map<String, Object> root, String action,
            String subject, Object after) {
        return SourceDelta.empty(text(s, "owner"), text(root, "root_id"), action, subject, after);
    }

    private static void add(Map<String, Object> d, String field, Object v) {
        ((List<Object>) d.get(field)).add(v);
    }

    private void validate(Map<String, Object> d) {
        SourceDelta.seal(d);
        graph.validateSource(d);
    }

    private boolean reconcile(Map<String, Object> s) {
        if (!s.containsKey("pending")) return true;
        var d = obj(s.get("pending"));
        boolean committed =
                graph.read(
                        r -> {
                            var receipt = r.node(text(d, "receipt"));
                            if (receipt == null) return false;
                            if (!hash(SourceDelta.receipt(d)).equals(hash(receipt)))
                                fail(
                                        "SOURCE_CONFLICT",
                                        "Native source receipt binds another change");
                            r.verifySource(d);
                            return true;
                        });
        if (!committed
                && Boolean.TRUE.equals(s.get("submitting"))
                && !graph.absentReceiptProvesAbort()) {
            s.put("stage", "outcome_unknown");
            save(s);
            return false;
        }
        if (committed) s.put("native_effects_observed", true);
        clearSubmission(s);
        save(s);
        return true;
    }

    private void submit(Map<String, Object> s, Map<String, Object> d, String revision) {
        validate(d);
        s.put("pending", d);
        s.put("pending_revision", revision);
        s.put("submitting", false);
        save(s);
        fault.accept("before_submission");
        s.put("submitting", true);
        save(s);
        try {
            if (graph instanceof ManagedGraph managed)
                managed.commitSource(d, revision, write -> finishSubmission(s, write));
            else finishSubmission(s, () -> graph.commitSource(d, revision));
        } catch (BulkService.KnownAbort e) {
            clearRejectedSubmission(s);
            throw e;
        }
    }

    private void finishSubmission(Map<String, Object> s, Runnable write) {
        try {
            write.run();
        } catch (BulkService.KnownAbort e) {
            clearRejectedSubmission(s);
            throw e;
        }
        fault.accept("after_native_commit");
        s.put("native_effects_observed", true);
        clearSubmission(s);
        s.put("completed_elements", ((Number) s.get("completed_elements")).intValue() + 1);
        save(s);
        fault.accept("after_unit_recorded");
    }

    private void clearRejectedSubmission(Map<String, Object> s) {
        if (!s.containsKey("pending")) return;
        clearSubmission(s);
        save(s);
    }

    private static void clearSubmission(Map<String, Object> state) {
        state.remove("pending");
        state.remove("pending_revision");
        state.remove("submitting");
    }

    private Map<String, Object> reservation(
            BulkGraph.Reader r, Map<String, Object> s, Map<String, Object> root) {
        var n = r.node(SourceIds.marker(text(root, "root_id")));
        if (n == null) return null;
        if (!"_n2_source_tree".equals(n.get("node_type"))
                || !root.get("root_id").equals(n.get("root_id"))
                || !root.get("manifest_hash").equals(n.get("manifest_hash"))
                || !scheme.equals(n.get("hash_scheme")))
            fail("SOURCE_CONFLICT", "Root identity is reserved for an incompatible manifest");
        return n;
    }

    private boolean acquire(Map<String, Object> s, Map<String, Object> root) {
        return graph.planSourceChange(
                r -> {
                    var n = reservation(r, s, root);
                    if (n != null) {
                        String life = text(n, "lifecycle");
                        if (life.equals("complete")) {
                            s.put("shared_complete", true);
                            return true;
                        }
                        if (!life.equals("building"))
                            fail("SOURCE_CONFLICT", "Unsupported source lifecycle state");
                        if (!s.get("owner").equals(n.get("owner"))) {
                            s.put("stage", "in_progress");
                            return false;
                        }
                        if (life.equals("building")) {
                            s.put("shared_complete", false);
                            return true;
                        }
                    }
                    var desired = marker(s, root, "building");
                    var d = delta(s, root, "reserve", text(root, "root_id"), desired);
                    if (n == null) add(d, "nodes", desired);
                    else {
                        SourceDelta.check(d, n);
                        add(
                                d,
                                "updates",
                                m(
                                        "id",
                                        nodeId(n),
                                        "before_hash",
                                        hash(n),
                                        "set",
                                        desired,
                                        "after",
                                        desired));
                    }
                    submit(s, d, r.revision());
                    s.put("shared_complete", false);
                    return true;
                });
    }

    private Map<String, Object> ownedReservation(
            BulkGraph.Reader r, Map<String, Object> s, Map<String, Object> root, String phase) {
        var n = reservation(r, s, root);
        if (n == null
                || !s.get("owner").equals(n.get("owner"))
                || !phase.equals(n.get("lifecycle")))
            fail("SOURCE_CONFLICT", "Source writer no longer owns the native reservation");
        return n;
    }

    private void ensureNode(
            Map<String, Object> s, Map<String, Object> root, Map<String, Object> expected) {
        graph.planSourceChange(
                r -> {
                    var fence = ownedReservation(r, s, root, "building");
                    var actual = r.node(nodeId(expected));
                    var desired = ownedNode(s, root, expected);
                    var d = delta(s, root, "node", nodeId(expected), desired);
                    SourceDelta.check(d, fence);
                    if (actual == null) add(d, "nodes", desired);
                    else if (!hash(SourceIds.semanticNode(actual)).equals(hash(expected))) {
                        if (!s.get("owner").equals(actual.get("n2_creation_owner"))
                                || !root.get("root_id").equals(actual.get("n2_source_root")))
                            fail(
                                    "SOURCE_CONFLICT",
                                    "Foreign partial or incompatible source vertex");
                        var missing = new LinkedHashMap<String, Object>();
                        for (var e : desired.entrySet()) {
                            if (actual.containsKey(e.getKey())) {
                                if (!SourceIds.compatibleNode(actual, m(e.getKey(), e.getValue())))
                                    fail(
                                            "SOURCE_CONFLICT",
                                            "Occupied source address has incompatible content");
                            } else missing.put(e.getKey(), e.getValue());
                        }
                        if (actual.containsKey("source_index")
                                        && !desired.containsKey("source_index")
                                || actual.containsKey("node_content")
                                        && !desired.containsKey("node_content"))
                            fail(
                                    "SOURCE_CONFLICT",
                                    "Occupied source vertex has incompatible type fields");
                        var after = new LinkedHashMap<>(actual);
                        after.putAll(missing);
                        d =
                                delta(
                                        s,
                                        root,
                                        "fill-node", nodeId(expected),
                                        after);
                        SourceDelta.check(d, fence);
                        add(
                                d,
                                "updates",
                                m(
                                        "id",
                                        nodeId(expected),
                                        "before_hash",
                                        hash(actual),
                                        "set",
                                        missing,
                                        "after",
                                        after));
                    } else {
                        if (!root.get("root_id").equals(actual.get("n2_source_root"))
                                || !s.get("owner").equals(actual.get("n2_creation_owner"))
                                || !scheme.equals(actual.get("n2_namespace")))
                            fail(
                                    "SOURCE_CONFLICT",
                                    "Current source ownership and contract metadata are required");
                        return null;
                    }
                    submit(s, d, r.revision());
                    return null;
                });
    }

    private void ensureEdge(
            Map<String, Object> s, Map<String, Object> root, Map<String, Object> expected) {
        graph.planSourceChange(
                r -> {
                    var fence = ownedReservation(r, s, root, "building");
                    var actual = r.edge(text(expected, "id"));
                    var desired = ownedEdge(s, root, expected);
                    var identity = claim(s, root, expected);
                    var guard = r.node(nodeId(identity));
                    var core = new LinkedHashMap<>(identity);
                    core.remove("owner");
                    if (guard != null && !SourceIds.compatibleNode(guard, core))
                        fail(
                                "SOURCE_CONFLICT",
                                "Canonical edge identity guard has incompatible endpoints");
                    var d = delta(s, root, "edge", text(expected, "id"), desired);
                    SourceDelta.check(d, fence);
                    if (actual == null) {
                        if (guard != null && !s.get("owner").equals(guard.get("owner")))
                            fail("SOURCE_CONFLICT", "Foreign partial canonical edge reservation");
                        add(d, "edges", desired);
                    } else {
                        if (!Objects.equals(expected.get("out"), actual.get("out"))
                                || !Objects.equals(expected.get("in"), actual.get("in"))
                                || !Objects.equals(expected.get("label"), actual.get("label")))
                            fail(
                                    "SOURCE_CONFLICT",
                                    "Canonical edge ID has incompatible endpoints or role");
                        var props = obj(actual.get("properties"));
                        if (!hash(SourceIds.semanticEdge(actual)).equals(hash(expected))) {
                            if (!s.get("owner").equals(props.get("n2_creation_owner"))
                                    || !root.get("root_id").equals(props.get("n2_source_root")))
                                fail("SOURCE_CONFLICT", "Foreign partial source edge");
                            var missing = new LinkedHashMap<String, Object>();
                            for (var e : obj(desired.get("properties")).entrySet()) {
                                if (props.containsKey(e.getKey())) {
                                    if (!Objects.equals(props.get(e.getKey()), e.getValue()))
                                        fail("SOURCE_CONFLICT", "Incompatible source edge fields");
                                } else missing.put(e.getKey(), e.getValue());
                            }
                            var afterProps = new LinkedHashMap<>(props);
                            afterProps.putAll(missing);
                            var after = new LinkedHashMap<>(actual);
                            after.put("properties", afterProps);
                            d = delta(s, root, "fill-edge", text(expected, "id"), after);
                            SourceDelta.check(d, fence);
                            add(
                                    d,
                                    "edge_updates",
                                    m(
                                            "id",
                                            expected.get("id"),
                                            "before_hash",
                                            hash(actual),
                                            "set",
                                            missing,
                                            "after",
                                            after));
                        } else if (props.containsKey("n2_creation_owner")
                                && !s.get("owner").equals(props.get("n2_creation_owner")))
                            fail("SOURCE_CONFLICT", "Foreign partial source edge ownership");
                    }
                    if (guard == null) add(d, "nodes", identity);
                    else SourceDelta.check(d, guard);
                    if (list(d.get("nodes")).isEmpty()
                            && list(d.get("edges")).isEmpty()
                            && list(d.get("edge_updates")).isEmpty()) return null;
                    // A reused edge's newly allocated guard is separately attributable; never claim
                    // edge creation.
                    if (actual != null && list(d.get("edge_updates")).isEmpty()) {
                        d.put(
                                "receipt",
                                SourceIds.receipt(
                                        text(s, "owner"), "claim", text(expected, "id")));
                        d.put(
                                "proof",
                                m(
                                        "owner",
                                        s.get("owner"),
                                        "root_id",
                                        root.get("root_id"),
                                        "action_id",
                                        "claim:" + text(expected, "id"),
                                        "after_hash",
                                        hash(identity)));
                    }
                    submit(s, d, r.revision());
                    return null;
                });
    }

    private record Arc(int vertex, int edge) {}
    private record Visit(int vertex, int parentEdge, Iterator<Arc> children) {}

    private static List<Integer> postorder(Map<String, Object> root) {
        var nodes = objects(root.get("nodes"));
        var edges = objects(root.get("edges"));
        var positions = new HashMap<String, Integer>();
        var adjacent = new ArrayList<List<Arc>>(nodes.size());
        for (int i = 0; i < nodes.size(); i++) {
            positions.put(nodeId(nodes.get(i)), i);
            adjacent.add(new ArrayList<>());
        }
        for (int i = 0; i < edges.size(); i++) {
            var edge = edges.get(i);
            Integer out = positions.get(text(edge, "out")), in = positions.get(text(edge, "in"));
            if (out == null || in == null) fail("INTEGRITY", "Source edge has an unknown endpoint");
            adjacent.get(out).add(new Arc(in, i));
            adjacent.get(in).add(new Arc(out, i));
        }
        Integer start = positions.get(text(root, "root_id"));
        if (start == null) fail("INTEGRITY", "Source manifest has no root vertex");
        var stack = new ArrayDeque<Visit>();
        var visited = new BitSet(nodes.size());
        var result = new ArrayList<Integer>(nodes.size() + edges.size());
        stack.push(new Visit(start, -1, adjacent.get(start).iterator()));
        visited.set(start);
        while (!stack.isEmpty()) {
            var visit = stack.peek();
            if (visit.children().hasNext()) {
                var child = visit.children().next();
                if (child.edge() == visit.parentEdge()) continue;
                if (visited.get(child.vertex())) fail("INTEGRITY", "Source manifest contains a cycle");
                visited.set(child.vertex());
                stack.push(new Visit(child.vertex(), child.edge(), adjacent.get(child.vertex()).iterator()));
            } else {
                result.add(visit.vertex());
                // Emit connections only after both this vertex and the subtrees below it.
                for (var child : adjacent.get(visit.vertex()))
                    if (child.edge() != visit.parentEdge()) result.add(nodes.size() + child.edge());
                stack.pop();
            }
        }
        if (result.size() != nodes.size() + edges.size())
            fail("INTEGRITY", "Source manifest contains disconnected elements");
        return List.copyOf(result);
    }

    private static int constructionElement(Map<String, Object> root, int position) {
        // Resume using the order frozen in the operation's construction plan.
        return root.get("construction_order") instanceof List<?> order
                ? ((Number) order.get(position)).intValue() : position;
    }

    // A new source has deterministic unoccupied addresses. Freeze many in one
    // managed unit; recovery of existing or partial addresses retains the single-element path.
    private int packNewElements(Map<String,Object> state, Map<String,Object> root,
            List<Map<String,Object>> nodes, List<Map<String,Object>> edges, int start, int limit, boolean reserve) {
        if (limit < 2) return 0;
        return graph.planSourceChange(reader -> {
            var fence = reserve ? reservation(reader, state, root)
                    : ownedReservation(reader, state, root, "building");
            if (reserve && fence != null) return 0;
            var nodeImages = new ArrayList<Map<String,Object>>();
            var edgeImages = new ArrayList<Map<String,Object>>();
            if (reserve) {
                var marker = marker(state, root, "building");
                nodeImages.add(marker);
            }
            int end = start;
            while (end < start + limit) {
                Map<String,Object> node;
                Map<String,Object> edge = null;
                int element = constructionElement(root, end);
                if (element < nodes.size()) node = ownedNode(state, root, nodes.get(element));
                else {
                    var expected = edges.get(element - nodes.size());
                    node = claim(state,root,expected);
                    edge = ownedEdge(state,root,expected);
                }
                nodeImages.add(node);
                if (edge != null) edgeImages.add(edge);
                end++;
            }
            if (end-start < 2 || (reserve && end-start != limit)) return 0;
            var nodeIds = nodeImages.stream().map(Bulk::nodeId).toList();
            var edgeIds = edgeImages.stream().map(edge -> text(edge,"id")).toList();
            reader.prefetch(nodeIds,edgeIds,List.of());
            if (nodeIds.stream().anyMatch(id -> reader.node(id) != null)
                    || edgeIds.stream().anyMatch(id -> reader.edge(id) != null)) return 0;
            String action = reserve ? "reserve-source-window" : "source-window";
            var unit = delta(state,root,action,text(root,"root_id")+":"+start+"-"+end, List.of(nodeImages,edgeImages));
            unit.put("nodes",nodeImages);
            unit.put("edges",edgeImages);
            if (!reserve) SourceDelta.check(unit,fence);
            submit(state,unit,reader.revision());
            return end-start;
        });
    }

    private record VerificationPlan(String rootId, List<Map<String,Object>> nodes,
                                    List<Map<String,Object>> edges,
                                    Map<String,List<String>> outgoing, Map<String,List<String>> incoming) {
        static VerificationPlan from(Map<String,Object> root) {
            var edges = objects(root.get("edges"));
            var outgoing = new HashMap<String,List<String>>();
            var incoming = new HashMap<String,List<String>>();
            for (var edge : edges) {
                String id = text(edge, "id");
                outgoing.computeIfAbsent(text(edge, "out"), unused -> new ArrayList<>()).add(id);
                incoming.computeIfAbsent(text(edge, "in"), unused -> new ArrayList<>()).add(id);
            }
            outgoing.values().forEach(Collections::sort);
            incoming.values().forEach(Collections::sort);
            return new VerificationPlan(text(root, "root_id"), objects(root.get("nodes")), edges,
                    outgoing, incoming);
        }
    }

    private void verifyElement(BulkGraph.Reader r, VerificationPlan plan, int index) {
        var nodes = plan.nodes();
        var edges = plan.edges();
        if (index < nodes.size()) {
            var expected = nodes.get(index);
            String id = nodeId(expected);
            var actual = r.node(id);
            if (actual == null || !hash(SourceIds.semanticNode(actual)).equals(hash(expected)))
                fail("SOURCE_CONFLICT", "Source manifest vertex mismatch");
            if (actual.containsKey("n2_source_root")
                    && !plan.rootId().equals(actual.get("n2_source_root")))
                fail("SOURCE_CONFLICT", "Manifest vertex root membership mismatch");
            for (boolean outgoing : List.of(true, false)) {
                var want = (outgoing ? plan.outgoing() : plan.incoming()).getOrDefault(id, List.of());
                var got = new ArrayList<>(r.edgeIds(id, outgoing, "source_edge"));
                if (got.contains(null))
                    fail("SOURCE_CONFLICT", "Managed source edge lacks canonical identity");
                Collections.sort(got);
                if (!want.equals(got))
                    fail("SOURCE_CONFLICT", "Unexpected managed source parent/child set");
            }
        } else {
            var expected = edges.get(index - nodes.size());
            var actual = r.edge(text(expected, "id"));
            if (actual == null || !hash(SourceIds.semanticEdge(actual)).equals(hash(expected)))
                fail("SOURCE_CONFLICT", "Source manifest edge identity/endpoints mismatch");
        }
    }

    private record VerifiedSlice(String revision, int position, int count,
                                 Map<String,Object> fingerprints) {}

    private String manifestObservation(BulkGraph.Reader reader, Map<String, Object> state,
                                       Map<String, Object> root) {
        if (!(graph instanceof ManagedGraph)) return reader.sourceObservationRevision();
        var marker = reservation(reader, state, root);
        if (marker == null) fail("SOURCE_CONFLICT", "Missing source reservation during verification");
        return hash(marker);
    }

    private boolean verifyRoot(
            Map<String, Object> s, Map<String, Object> root, long deadline, int[] budget) {
        var manifest = VerificationPlan.from(root);
        int size = manifest.nodes().size() + manifest.edges().size();
        while (((Number) s.getOrDefault("verified", 0)).intValue() < size
                && budget[0] > 0
                && System.nanoTime() < deadline) {
            var slice = graph.readSourceManifest(r -> {
                String revision = manifestObservation(r, s, root);
                int start = revision.equals(s.get("verify_revision"))
                        ? ((Number)s.getOrDefault("verified",0)).intValue() : 0;
                int end = Math.min(size,start+Math.min(budget[0],graph.sourceConstructionWindow()));
                var nodes = manifest.nodes();
                var edges = manifest.edges();
                var sourceIds = new ArrayList<String>();
                var ids = new LinkedHashSet<String>();
                var edgeIds = new ArrayList<String>();
                for (int position=start; position<end; position++) {
                    if (position<nodes.size()) {
                        String id = nodeId(nodes.get(position));
                        sourceIds.add(id);
                        ids.add(id);
                    } else {
                        var edge = edges.get(position-nodes.size());
                        edgeIds.add(text(edge, "id"));
                        ids.add(text(edge, "out"));
                        ids.add(text(edge, "in"));
                    }
                }
                r.prefetch(List.copyOf(ids),edgeIds,List.of());
                r.prefetchIncidence(sourceIds);
                var fingerprints = new LinkedHashMap<String,Object>();
                int position = start;
                do {
                    verifyElement(r,manifest,position);
                    if (position<nodes.size()) {
                        String id = nodeId(nodes.get(position));
                        fingerprints.put(id,hash(r.node(id)));
                    }
                    position++;
                } while (position<end && System.nanoTime()<deadline);
                return new VerifiedSlice(revision, position, position-start, fingerprints);
            });
            obj(s.computeIfAbsent("source_fingerprints", ignored -> m())).putAll(slice.fingerprints());
            s.put("verify_revision",slice.revision());
            s.put("verified",slice.position());
            budget[0]-=slice.count();
        }
        save(s);
        return ((Number) s.getOrDefault("verified", 0)).intValue() >= size;
    }

    private boolean publishRoot(Map<String, Object> s, Map<String, Object> root, boolean checkManifest) {
        return graph.planSourceChange(
                r -> {
                    if (checkManifest && !manifestObservation(r, s, root).equals(s.get("verify_revision"))) {
                        s.put("verified", 0);
                        s.remove("verify_revision");
                        save(s);
                        return false;
                    }
                    var n = reservation(r, s, root);
                    if (n != null && "complete".equals(n.get("lifecycle"))) return true;
                    n = ownedReservation(r, s, root, "building");
                    var after = new LinkedHashMap<>(n);
                    after.put("lifecycle", "complete");
                    var d = delta(s, root, "publish", text(root, "root_id"), after);
                    SourceDelta.check(d, n);
                    add(
                            d,
                            "updates",
                            m(
                                    "id",
                                    nodeId(n),
                                    "before_hash",
                                    hash(n),
                                    "set",
                                    m("lifecycle", "complete"),
                                    "after",
                                    after));
                    submit(s, d, r.revision());
                    fault.accept("after_publication");
                    return true;
                });
    }

    private void advance(Map<String, Object> s, long deadline, boolean discover) {
        if ("complete".equals(s.get("stage"))) return;
        if (!reconcile(s)) return;
        var p = plan(s);
        var roots = objects(p.get("roots"));
        boolean managed = graph instanceof ManagedGraph;
        int[] budget = {managed ? Math.min(visits, graph.sourceConstructionWindow()) : visits};
        while (((Number) s.get("root_index")).intValue() < roots.size()
                && budget[0] > 0
                && System.nanoTime() < deadline) {
            int rootIndex = ((Number) s.get("root_index")).intValue();
            var root = roots.get(rootIndex);
            var nodes = objects(root.get("nodes"));
            var edges = objects(root.get("edges"));
            int total = nodes.size() + edges.size();
            int packed = ((Number)s.get("element_index")).intValue() == 0
                    && total <= Math.min(graph.sourceConstructionWindow(), budget[0])
                    ? packNewElements(s,root,nodes,edges,0,total,true) : 0;
            if (packed > 0) {
                s.put("shared_complete",false);
                s.put("element_index",packed);
                s.put("completed_elements", ((Number)s.get("completed_elements")).intValue()+packed);
                budget[0]-=packed;
                save(s);
            } else if (!acquire(s, root)) {
                save(s);
                return;
            }
            s.put("stage", "building");
            if (Boolean.TRUE.equals(s.get("shared_complete"))) s.put("element_index", total);
            while (((Number) s.get("element_index")).intValue() < total
                    && budget[0] > 0
                    && System.nanoTime() < deadline) {
                int i = ((Number) s.get("element_index")).intValue();
                int available = Math.min(total-i, Math.min(budget[0],graph.sourceConstructionWindow()));
                int count = packNewElements(s,root,nodes,edges,i,available,false);
                if (count == 0) {
                    int element = constructionElement(root, i);
                    if (element < nodes.size()) ensureNode(s, root, nodes.get(element));
                    else ensureEdge(s, root, edges.get(element - nodes.size()));
                    count = 1;
                } else {
                    s.put("completed_elements", ((Number)s.get("completed_elements")).intValue()+count-1);
                }
                s.put("element_index", i+count);
                save(s);
                budget[0]-=count;
                if (managed && i + count < total) return;
            }
            if (((Number) s.get("element_index")).intValue() < total) return;
            // A new managed compact tree is built from guarded, acknowledged units.
            // Reused trees still need a manifest comparison; detailed results need observed fingerprints.
            boolean checkManifest = !managed || !Boolean.TRUE.equals(s.get("compact"))
                    || Boolean.TRUE.equals(s.get("shared_complete"));
            if (checkManifest) {
                s.put("stage", "verifying");
                if (!verifyRoot(s, root, deadline, budget)) return;
            }
            if (!publishRoot(s, root, checkManifest)) return;
            s.put("root_index", rootIndex + 1);
            s.put("completed_roots", rootIndex + 1);
            s.put("element_index", 0);
            s.remove("verified");
            s.remove("verify_revision");
            save(s);
        }
        if (((Number) s.get("root_index")).intValue() < roots.size()) return;
        if (!Boolean.TRUE.equals(s.get("mappings_added"))) {
            var mappings = objects(p.get("mappings"));
            boolean compact = Boolean.TRUE.equals(s.get("compact"));
            var byTree = new HashMap<String, Integer>();
            if (compact) for (var mapping : mappings) byTree.merge(text(mapping, "tree_ref"), 1, Integer::sum);
            for (var mapping : mappings) {
                if (compact) {
                    if ("source_root".equals(mapping.get("node_type")))
                        list(s.get("records")).add(m("record_type", "source_tree", "tree_ref", mapping.get("tree_ref"),
                                "source_id", mapping.get("id"), "source_nodes", byTree.get(mapping.get("tree_ref"))));
                } else {
                    var copy = new LinkedHashMap<>(mapping);
                    copy.put("fingerprint", obj(s.get("source_fingerprints")).get(text(mapping, "id")));
                    list(s.get("records")).add(copy);
                }
            }
            s.put("mappings_added", true);
            save(s);
        }
        if (!discover) {
            s.put("stage", "complete");
            s.remove("error");
            save(s);
            return;
        }
        s.put("stage", "discovering");
        var leaves = objects(p.get("subjects"));
        while (((Number) s.get("discovered")).intValue() < leaves.size()
                && budget[0] > 0
                && System.nanoTime() < deadline) {
            int i = ((Number) s.get("discovered")).intValue();
            int window = Math.min(Math.min(budget[0], graph.sourceWindow()), leaves.size()-i);
            var subjects = leaves.subList(i, i+window);
            var groups = candidateRead(r -> discoverCandidates(r, subjects, deadline));
            for (int position = 0; position < groups.size(); position++) {
                var group = groups.get(position);
                if (group == null) {
                    // Candidate evidence is advisory. The verified source remains published.
                    s.put("candidate_discovery_incomplete", true);
                    continue;
                }
                if ("unbound".equals(group.get("binding_status")))
                    s.put("unbound_subjects", ((Number) s.getOrDefault("unbound_subjects", 0)).intValue()+1);
                if (Boolean.TRUE.equals(s.get("compact"))) {
                    var candidates = objects(group.get("candidates")).stream()
                            .map(c -> m("id", obj(c.get("concept")).get("id"))).toList();
                    if (!candidates.isEmpty()) {
                        var compact = m("record_type", "candidate_group", "tree_ref", group.get("tree_ref"),
                                "ordinal", subjects.get(position).get("ordinal"), "candidates", candidates, "candidate_evidence", List.of());
                        list(s.get("records")).addAll(CandidateLookup.split(compact, response - 2048));
                    }
                } else list(s.get("records")).addAll(CandidateLookup.split(group, response - 2048));
            }
            if (groups.isEmpty()) break;
            s.put("discovered", i+groups.size());
            budget[0]-=groups.size();
        }
        save(s);
        if (((Number) s.get("discovered")).intValue() == leaves.size()) {
            s.put("stage", "complete");
            s.remove("error");
            save(s);
            fault.accept("before_reply");
        }
    }

    private List<Map<String,Object>> discoverCandidates(BulkGraph.Reader reader,
            List<Map<String,Object>> subjects, long deadline) {
        if (graph.sourceWindow() > 1) {
            var nodes = new ArrayList<String>();
            var lookups = new LinkedHashSet<String>();
            var sources = new ArrayList<String>();
            for (var subject : subjects) {
                String id = text(subject, "source_id");
                sources.add(id);
                nodes.add(id);
                nodes.add(Bindings.primaryMarker(id));
                for (var term : objects(subject.get("vocabulary"))) {
                    lookups.add(text(term, "key"));
                    if ("und".equals(normalize(text(term, "language"))))
                        lookups.add(termKey(text(term, "term"), ""));
                }
            }
            reader.prefetch(nodes, List.of(), List.copyOf(lookups));
            reader.prefetchIncidence(sources);
        }
        var groups = new ArrayList<Map<String,Object>>();
        for (var subject : subjects) {
            if (System.nanoTime() >= deadline) break;
            try {
                groups.add(CandidateLookup.group(reader, subject, deadline));
            } catch (Failure unavailable) {
                if (!Set.of("GRAPH_CHANGED", "VIEW_CHANGED", "GRAPH_UNAVAILABLE", "GRAPH_BUSY",
                        "WORK_LIMIT", "RESULT_TOO_LARGE").contains(unavailable.code))
                    throw unavailable;
                groups.add(null);
            }
        }
        return groups;
    }

    private <T> T candidateRead(java.util.function.Function<BulkGraph.Reader, T> work) {
        return graph instanceof ManagedGraph managed ? managed.candidateRead(work) : graph.read(work);
    }

    private Map<String, Object> summary(Map<String, Object> s) {
        String stage = text(s, "stage");
        boolean complete = stage.equals("complete"),
                unknown = s.containsKey("pending") && Boolean.TRUE.equals(s.get("submitting"));
        return m(
                "contract",
                CONTRACT,
                "source_contract",
                scheme,
                "api_revision",
                API_REVISION,
                "construction_complete",
                complete,
                "ingestion_complete",
                complete && ((Number) s.getOrDefault("unbound_subjects", 0)).intValue() == 0,
                "operation_id",
                s.get("operation_id"),
                "status",
                unknown
                        ? "outcome_unknown"
                        : Set.of("conflict", "in_progress").contains(stage)
                                ? stage
                                : complete ? "complete" : "partial",
                "stage",
                stage,
                "effects",
                unknown
                        ? "unknown"
                        : complete
                                ? "complete"
                                : Boolean.TRUE.equals(s.get("native_effects_observed"))
                                        ? "partial"
                                        : "none",
                "completed_elements",
                s.get("completed_elements"),
                "completed_roots",
                s.get("completed_roots"),
                "safe_continuation",
                !unknown && !complete && !stage.contains("conflict"),
                "error",
                s.get("error"));
    }

    private Map<String, Object> page(Map<String, Object> s, int offset, String snapshot) {
        journal.verifyView(s);
        var records = list(s.get("records"));
        var items = new ArrayList<Object>();
        int bytes = 2;
        int next = offset;
        while (next < records.size()) {
            Object item = records.get(next);
            int size = Json.bytes(item);
            if (size > response - 2050)
                fail("RESULT_TOO_LARGE", "One source result exceeds response budget");
            int extra = size + (items.isEmpty() ? 0 : 1);
            if (bytes + extra > response - 2048) break;
            items.add(item);
            bytes += extra;
            next++;
        }
        var out = summary(s);
        if (Boolean.TRUE.equals(s.get("compact"))) out.put("compact", true);
        if (Boolean.TRUE.equals(s.get("candidate_discovery_incomplete"))) {
            out.put("candidate_discovery_incomplete", true);
            out.put("ingestion_complete", false);
        }
        out.putAll(
                m(
                        "records",
                        items,
                        "offset",
                        offset,
                        "results_complete",
                        next == records.size() && out.get("status").equals("complete"),
                        "next_cursor",
                        null));
        if (next < records.size()) {
            if (snapshot == null) {
                snapshot = "source-page:" + uuid();
                var frozen = new LinkedHashMap<>(s);
                frozen.remove("pending");
                frozen.put("key", snapshot);
                journal.write(snapshot, frozen);
            }
            out.put(
                    "next_cursor",
                    journal.cursor(
                            snapshot,
                            next,
                            0,
                            text(s, "principal"),
                            "insert_source_trees",
                            text(s, "selection"),
                            System.currentTimeMillis() + 3600000L));
            out.put("safe_continuation", true);
        }
        return out;
    }

    private Map<String, Object> continued(String cursor, String principal) {
        var c = journal.decode(cursor, principal, "insert_source_trees");
        var s = journal.read(text(c, "key"));
        if (s != null) {
            scheme = text(s, "source_contract");
            if (!SourceIds.supported(scheme))
                fail("INVALID_CURSOR", "Source ID contract is no longer supported");
        }
        if (s == null
                || !API_REVISION.equals(s.get("api_revision"))
                || !c.get("selection").equals(s.get("selection"))
                || !scheme.equals(s.get("source_contract")))
            fail("INVALID_CURSOR", "Frozen source result is unavailable");
        int offset = ((Number) c.get("offset")).intValue();
        if (offset < 0 || offset > list(s.get("records")).size())
            fail("INVALID_CURSOR", "Invalid result offset");
        var page = page(s, offset, text(c, "key"));
        return graph instanceof ManagedGraph managed ? managed.releasedSourcePage(s, page) : page;
    }
}
