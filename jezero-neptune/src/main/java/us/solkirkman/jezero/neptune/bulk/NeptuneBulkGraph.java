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

package us.solkirkman.jezero.neptune.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.bulk.*;
import us.solkirkman.jezero.config.*;
import us.solkirkman.jezero.json.Json;

import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.BiFunction;
import us.solkirkman.jezero.api.NeptuneBackend.NativeCapacityExceeded;
import us.solkirkman.jezero.api.NeptuneBackend.NativeResponseTooLarge;

/** Generated, owner-qualified Neptune transactions. No caller source is evaluated here. */
public final class NeptuneBulkGraph implements BulkGraph {
    private final Function<String, List<Object>> query;
    private final Function<Supplier<List<Object>>, List<Object>> submitWrite;
    private final BiFunction<String,Map<String,Object>,List<Object>> cypher;
    private final Namespaces ns;
    private final String target;
    private final boolean endpointReferences, unconstrainedLocalResources;
    private final java.util.concurrent.ConcurrentMap<String, String> publications;

    public NeptuneBulkGraph(Function<String, List<Object>> query, String backend, Properties c) {
        this(query, null, backend, c);
    }

    public NeptuneBulkGraph(Function<String,List<Object>> query,
            BiFunction<String,Map<String,Object>,List<Object>> cypher, String backend, Properties c) {
        this(query, cypher, backend, c, new java.util.concurrent.ConcurrentHashMap<>());
    }

    public NeptuneBulkGraph(Function<String,List<Object>> query,
            BiFunction<String,Map<String,Object>,List<Object>> cypher, String backend, Properties c,
            java.util.concurrent.ConcurrentMap<String, String> publications) {
        this(query, cypher, backend, c, publications, Supplier::get);
    }

    public NeptuneBulkGraph(Function<String,List<Object>> query,
            BiFunction<String,Map<String,Object>,List<Object>> cypher, String backend, Properties c,
            java.util.concurrent.ConcurrentMap<String, String> publications,
            Function<Supplier<List<Object>>, List<Object>> submitWrite) {
        this.query = query;
        this.cypher = cypher;
        this.submitWrite = submitWrite;
        this.publications = publications;
        endpointReferences = c.containsKey("overlay.coordinator-port");
        ns = Namespaces.from(c);
        target = ns.target(backend);
        unconstrainedLocalResources = Configuration.flag(c, "bulk.unconstrained-local-resources", false);

    }

    @Override
    public void scanRoots(java.util.function.Consumer<List<String>> sink) {
        scanRoots(ns.primary, sink);
    }

    @Override
    public void scanRecallRoots(java.util.function.Consumer<List<String>> sink) {
        for (String owner : ns.reads) scanRoots(owner, sink);
    }

    private static final int RECALL_ROOT_WINDOW = 32;
    private record RecallEffects(Map<String,List<Map<String,Object>>> byTarget, Set<String> backedSources) {}

    @Override
    public boolean scanRecallSnapshots(java.util.function.Consumer<RecallSnapshot> sink) {
        return scanRecallSnapshots(null, sink);
    }

    @Override
    public boolean scanRecallSnapshots(List<String> selectedRoots, java.util.function.Consumer<RecallSnapshot> sink) {
        return scanRecallSnapshots(selectedRoots, sink, (before, after) -> null);
    }

    @Override
    public boolean scanRecallSnapshots(List<String> selectedRoots, java.util.function.Consumer<RecallSnapshot> sink,
            java.util.function.BiFunction<String, String, Set<String>> changes) {
        if (ns.reads.size() != 1) return false;
        return ns.run(() -> {
            var before = vector();
            String revision = revision(before, managedPublication());
            var roots = new ArrayList<String>();
            sink.accept(new RecallSnapshot(revision));
            if (selectedRoots == null) {
                String after = ns.primary;
                while (true) {
                    if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
                    var page = recallIdsAfter("source_root", after, 512);
                    for (String id : page) {
                        ns.requireOwned(id);
                        if (id.compareTo(after) <= 0) fail("INTEGRITY", "Unordered recall root inventory");
                        roots.add(id);
                        after = id;
                    }
                    if (page.size() < 512) break;
                }
            } else {
                selectedRoots.forEach(ns::requireOwned);
                roots.addAll(selectedRoots);
            }
            // Limit projection fan-out while foreground calls and queued writes use the same Lambda.
            int lanes = 2;
            try (var workers = java.util.concurrent.Executors.newFixedThreadPool(lanes)) {
                for (int index = 0; index < roots.size();) {
                    var pending = new ArrayList<java.util.concurrent.Future<List<RecallSnapshot>>>();
                    for (int lane = 0; lane < lanes && index < roots.size(); lane++) {
                        int end = Math.min(index + RECALL_ROOT_WINDOW, roots.size());
                        var range = List.copyOf(roots.subList(index, end));
                        pending.add(workers.submit(() -> ns.run(() -> fencedRecallProjections(range, revision, changes))));
                        index = end;
                    }
                    for (var task : pending)
                        try {
                            task.get().forEach(sink);
                        } catch (InterruptedException e) {
                            pending.forEach(future -> future.cancel(true));
                            Thread.currentThread().interrupt();
                            throw new java.util.concurrent.CancellationException();
                        } catch (java.util.concurrent.ExecutionException e) {
                            pending.forEach(future -> future.cancel(true));
                            if (e.getCause() instanceof RuntimeException failure) throw failure;
                            throw new IllegalStateException("Reading local recall projections", e.getCause());
                        }
                }
            }
            return true;
        });
    }

    private List<RecallSnapshot> fencedRecallProjections(List<String> roots, String origin,
            java.util.function.BiFunction<String, String, Set<String>> changes) {
        for (int attempt = 0; attempt < 3; attempt++) {
            var before = vector();
            String revision = revision(before, managedPublication());
            List<RecallSnapshot> part;
            try {
                part = recallProjections(roots, revision);
            } catch (Bulk.Failure conflict) {
                if (!"GRAPH_CHANGED".equals(conflict.code)) throw conflict;
                continue;
            }
            String after = revision(vector(), managedPublication());
            if (after.equals(revision)) return part;
            Set<String> changed = changes.apply(revision, after);
            if (changed != null) {
                for (var snapshot : part)
                    for (String root : roots)
                        if (changed.contains(root) && snapshot.node(root) != null) snapshot.deferRoot(root);
                return part;
            }
        }
        var deferred = new RecallSnapshot(origin);
        roots.forEach(deferred::deferRoot);
        return List.of(deferred);
    }

    private List<RecallSnapshot> recallProjections(List<String> roots, String revision) {
        if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
        try {
            return List.of(recallProjection(roots, revision));
        } catch (us.solkirkman.jezero.api.NeptuneBackend.NativeCapacityExceeded
                 | us.solkirkman.jezero.api.NeptuneBackend.NativeResponseTooLarge e) {
            // Reduce the size of the indexed window before falling back to the exact root reader.
        } catch (Bulk.Failure e) {
            if (!"WORK_LIMIT".equals(e.code)) throw e;
        }
        if (roots.size() == 1) {
            var deferred = new RecallSnapshot(revision);
            deferred.deferRoot(roots.getFirst());
            return List.of(deferred);
        }
        int mid = roots.size() / 2;
        var parts = new ArrayList<>(recallProjections(roots.subList(0, mid), revision));
        parts.addAll(recallProjections(roots.subList(mid, roots.size()), revision));
        return parts;
    }

    private String recallValues(String... keys) {
        return ".valueMap(true," + Arrays.stream(keys).map(this::k)
                .collect(java.util.stream.Collectors.joining(",")) + ")";
    }

    private List<Object> recallRows(String q, String projection) {
        if (Thread.currentThread().isInterrupted()) throw new java.util.concurrent.CancellationException();
        return readQuery(q + projection);
    }

    private Map<String,Object> recallVertex(Object value) {
        var raw = obj(value);
        if (!ns.primary.equals(owner(raw))) fail("INTEGRITY", "Recall projection owner mismatch");
        var image = properties(raw, ns.primary, false);
        String id = nodeId(image);
        ns.requireOwned(id);
        if (!id.equals(raw.get("id")) || !ns.name(type(image)).equals(raw.get("label")))
            fail("INTEGRITY", "Recall projection native vertex identity mismatch");
        return image;
    }

    private List<Map<String,Object>> recallVertices(Collection<String> ids, String projection) {
        var selected = new ArrayList<>(ids);
        var result = new ArrayList<Map<String,Object>>();
        for (int i = 0; i < selected.size(); i += 512)
            recallVertexWindow(selected.subList(i, Math.min(i + 512, selected.size())), projection, result);
        return result;
    }

    private void recallVertexWindow(List<String> ids, String projection, List<Map<String,Object>> result) {
        List<Object> rows;
        try {
            rows = recallRows("g.V(" + quoted(ids) + ")", projection);
        } catch (us.solkirkman.jezero.api.NeptuneBackend.NativeCapacityExceeded
                 | us.solkirkman.jezero.api.NeptuneBackend.NativeResponseTooLarge error) {
            if (ids.size() == 1) fail("WORK_LIMIT", "One recall vertex exceeds the native read budget");
            int middle = ids.size() / 2;
            recallVertexWindow(ids.subList(0, middle), projection, result);
            recallVertexWindow(ids.subList(middle, ids.size()), projection, result);
            return;
        }
        for (Object value : rows) result.add(recallVertex(value));
    }

    private static String quoted(Collection<String> ids) {
        return ids.stream().map(NeptuneBulkGraph::q).collect(java.util.stream.Collectors.joining(","));
    }

    /** Read the first addresses in lexical order without sorting an entire native index range. */
    private void addressRange(String selection, String key, String prefix, String after,
                              int suffixDigits, int limit, List<String> addresses) {
        String upper = prefix + "g";
        if (addresses.size() == limit || after.compareTo(upper) >= 0) return;
        int remaining = limit - addresses.size();
        String range = selection + ".has(" + key + ",between(" + q(prefix) + "," + q(upper) + "))";
        if (after.compareTo(prefix) >= 0) range += ".has(" + key + ",gt(" + q(after) + "))";
        List<String> selected;
        try {
            selected = readQuery(range + ".limit(" + (remaining + 1) + ").id()")
                    .stream().map(String.class::cast).toList();
        } catch (NativeCapacityExceeded | NativeResponseTooLarge tooWide) {
            selected = null;
        }
        if (selected != null && selected.size() <= remaining) {
            addresses.addAll(selected.stream().sorted().toList());
            return;
        }
        if (suffixDigits == 0)
            fail("WORK_LIMIT", "One indexed address exceeds the native read budget");
        for (char digit : "0123456789abcdef".toCharArray())
            addressRange(selection, key, prefix + digit, after, suffixDigits - 1, limit, addresses);
    }

    private List<String> recallIdsAfter(String label, String after, int limit) {
        if (cypher != null) {
            String key = "n.`" + ns.name("node_id") + "`";
            return cypher.apply("MATCH (n:`" + ns.name(label) + "`) WHERE n.`" + ns.name("namespace")
                    + "` = $owner AND " + key + " > $after RETURN id(n) AS id ORDER BY " + key
                    + " LIMIT " + limit, Map.of("owner", ns.primary, "after", after))
                    .stream().map(row -> text(obj(row), "id")).toList();
        }
        String key = k("node_id");
        return readQuery("g.V().hasLabel(" + k(label) + ").has(" + k("namespace") + ","
                + q(ns.primary) + ").has(" + key + ",gt(" + q(after)
                + ")).order().by(" + key + ").limit(" + limit + ").id()")
                .stream().map(String.class::cast).toList();
    }

    private String recallEffectValues() {
        return recallValues("node_id", "node_type", "namespace", "write_target", "write_edge",
                "write_payload", "write_owner", "write_sequence", "lookup_key", "node_content");
    }

    private void addRecallEffects(RecallEffects effects, List<Map<String, Object>> rows) {
        for (var effect : rows) {
            if (effect.get("write_target") instanceof String target) {
                var projected = RecallSnapshot.projectEffect(effect);
                if (projected != null)
                    effects.byTarget().computeIfAbsent(target, ignored -> new ArrayList<>()).add(projected);
            } else if (endpointReferences && Boolean.TRUE.equals(effect.get("write_edge"))
                    && effect.get("node_content") instanceof String body) {
                effects.backedSources().add(text(Json.object(body), "out"));
            }
        }
    }

    private void lookupRecallEffects(RecallEffects effects, String field, List<String> keys) {
        for (int start = 0; start < keys.size(); start += 64) {
            var window = keys.subList(start, Math.min(start + 64, keys.size()));
            String selection = "g.V().has(" + k(field) + ",within(" + quoted(window) + "))"
                    + ".hasLabel(" + k("write_effect") + ")";
            var ids = recallRows(selection, ".id()").stream().map(String.class::cast).toList();
            var rows = recallVertices(ids, recallEffectValues());
            if (rows.size() != ids.size())
                fail("GRAPH_CHANGED", "Selected recall effects changed during projection");
            addRecallEffects(effects, rows);
        }
    }

    private RecallSnapshot recallProjection(List<String> roots, String revision) {
        var snapshot = new RecallSnapshot(revision);
        String rootSelection = "g.V().has(" + k("n2_source_root") + ",within(" + quoted(roots) + "))"
                + ".hasLabel(" + k("source_root") + "," + k("source_branch") + ","
                + k("source_leaf") + "," + k("source_edge") + ")";
        var sourceIds = new LinkedHashSet<String>();
        var presentRoots = new HashSet<String>();
        var nodeTargets = new LinkedHashSet<String>();
        var effectTargets = new LinkedHashSet<String>();
        var owners = new LinkedHashSet<String>();
        for (Object raw : recallRows(rootSelection, recallValues("node_id", "node_type", "namespace",
                "n2_namespace", "n2_source_root", "source_index", "write_owner"))) {
            var node = recallVertex(raw);
            String id = nodeId(node);
            snapshot.addNode(id, node);
            sourceIds.add(id);
            if ("source_root".equals(type(node))) {
                if (!roots.contains(id)) fail("INTEGRITY", "Unexpected root in recall projection");
                presentRoots.add(id);
                nodeTargets.add(SourceIds.marker(id));
            }
            if (Bindings.source(node)) nodeTargets.add(Bindings.primaryMarker(id));
            effectTargets.add(id);
            recallOwner(node, owners);
        }
        for (String root : roots) if (!presentRoots.contains(root)) snapshot.deferRoot(root);
        String edgeProjection = ".project('out','in','label','properties').by(outV().id()).by(inV().id()).by(label())"
                + ".by(valueMap(true," + k("namespace") + "," + k("edge_id") + "," + k("edge_type") + ","
                + k("edge_direction") + "," + k("write_owner") + "))";
        var sourceAddresses = new ArrayList<>(sourceIds);
        var projectedEdges = new ArrayList<Object>();
        for (int i = 0; i < sourceAddresses.size(); i += 512) {
            var part = sourceAddresses.subList(i, Math.min(i + 512, sourceAddresses.size()));
            projectedEdges.addAll(recallRows("g.V(" + quoted(part) + ").outE(" + k("source_edge") + ","
                    + k("category") + "," + k("synonym") + "," + k("antonym") + ")", edgeProjection));
        }
        for (Object raw : projectedEdges) {
            var row = obj(raw);
            var attrs = obj(row.get("properties"));
            String out = text(row, "out"), in = text(row, "in");
            if (!sourceIds.contains(out) || !ns.primary.equals(owner(attrs)))
                fail("INTEGRITY", "Recall projection edge is outside the selected scope");
            String id = (String) scalar(attrs.get(ns.name("edge_id")));
            ns.requireOwned(id);
            if (!id.equals(attrs.get("id"))) fail("INTEGRITY", "Native recall edge identity mismatch");
            String role = Namespaces.logicalType(ns.primary, text(row, "label"));
            if ("category".equals(role)) {
                snapshot.sourceAnnotation(out, id);
                continue;
            }
            var p = properties(attrs, ns.primary, true);
            if (!"source_edge".equals(role) && ns.owned(in)) nodeTargets.add(in);
            String writer = (String) p.get("write_owner");
            if (writer != null) owners.add(writer);
            snapshot.addEdge(out, id, in, role, text(p, "edge_type"), (String) p.get("edge_direction"), writer);
            effectTargets.add(id);
        }
        nodeTargets.removeAll(sourceIds);
        for (var node : recallVertices(nodeTargets, recallValues("node_id", "node_type", "namespace",
                "n2_namespace", "n2_concept_contract", "concept_language", "node_content", "root_id",
                "hash_scheme", "lifecycle", "source_id", "concept_id", "relation", "write_owner"))) {
            if (!Bindings.concept(node) && !"_n2_source_tree".equals(type(node))
                    && !"_n2_primary_binding".equals(type(node))) continue;
            String id = nodeId(node);
            snapshot.addNode(id, node);
            effectTargets.add(id);
            recallOwner(node, owners);
        }
        var relevant = new RecallEffects(new HashMap<>(), new HashSet<>());
        lookupRecallEffects(relevant, "write_target", List.copyOf(effectTargets));
        if (endpointReferences)
            lookupRecallEffects(relevant, "lookup_key",
                    sourceIds.stream().map(id -> adjacencyKey(id, true)).toList());
        for (String target : effectTargets)
            for (var effect : relevant.byTarget().getOrDefault(target, List.of())) {
                snapshot.addEffect(effect);
                recallOwner(effect, owners);
            }
        sourceIds.stream().filter(relevant.backedSources()::contains).forEach(snapshot::externalSource);
        for (var owner : recallVertices(owners, recallValues("node_id", "node_type", "namespace",
                "write_phase", "write_sequence")))
            snapshot.addNode(nodeId(owner), owner);
        snapshot.skipForeignReservations(ns.primary);
        return snapshot;
    }

    private static void recallOwner(Map<String,Object> row, Set<String> owners) {
        if (row.get("write_owner") instanceof String owner) owners.add(owner);
    }

    private void scanRoots(String owner, java.util.function.Consumer<List<String>> sink) {
        // Legacy bootstrap only. Disjoint content-hash ranges allow unordered bounded
        // projections on Neptune's indexed node_id predicate. New roots go to the outbox.
        var ranges = new ArrayDeque<String>();
        ranges.push(owner);
        while (!ranges.isEmpty()) {
            String prefix = ranges.pop();
            var rows = readQuery("g.V().has(" + k(owner, "node_id") + ",between(" + q(prefix) + "," + q(prefix + "g")
                    + ")).hasLabel(" + k(owner, "source_root")
                                    + ").has("
                                    + k(owner, "namespace")
                                    + ","
                                    + q(owner)
                                    + ").limit(257).values("
                                    + k(owner, "node_id") + ")");
            if (rows.size() <= 256) {
                if (!rows.isEmpty()) sink.accept(rows.stream().map(String.class::cast).toList());
            } else {
                if (prefix.length() >= owner.length() + 64) fail("INTEGRITY","Duplicate root IDs");
                for (char digit : "0123456789abcdef".toCharArray()) ranges.push(prefix + digit);
            }
        }
    }

    @Override public int sourceWindow() { return 64; }
    @Override public int rootInsertConcurrency() { return 4; }
    @Override public int rootWriteConcurrency() { return 4; }
    @Override public int asyncRootInsertConcurrency() { return 4; }

    public String target() {
        return target;
    }

    public boolean absentReceiptProvesAbort() {
        return false;
    }

    public boolean sourceIdentitiesSupported() {
        return true;
    }

    public void ready() {
        ns.run(this::validateCatalog);
        read(
                r -> {
                    r.revision();
                    return null;
                });
    }

    private static String q(String s) {
        return Json.string(s);
    }

    private String k(String p, String logical) {
        return q(Namespaces.name(p, logical));
    }

    private String k(String logical) {
        return k(ns.primary, logical);
    }

    private String vertex(String id) {
        return "__.V().has(" + k(Namespaces.owner(id), "node_id") + "," + q(id) + ")";
    }

    private String edge(String id) {
        return "__.E().has(" + k(Namespaces.owner(id), "edge_id") + "," + q(id) + ")";
    }

    private List<Object> run(String s) {
        return query.apply(s).stream().map(NeptuneBulkGraph::decode).toList();
    }

    private List<Object> readQuery(String gremlin) {
        try {
            return run(gremlin);
        } catch (us.solkirkman.jezero.api.NeptuneBackend.TransportUnavailable unavailable) {
            if (Thread.currentThread().isInterrupted()) throw unavailable;
            // This helper receives only provider-generated observations. The caller
            // still checks the live revision after using the repeated observation.
            return run(gremlin);
        }
    }

    public static Object decode(Object v) {
        if (v instanceof Map<?, ?> m && m.containsKey("@type")) {
            Object x = m.get("@value");
            if ("g:Map".equals(m.get("@type"))) {
                var o = new LinkedHashMap<String, Object>();
                var a = (List<?>) x;
                for (int i = 0; i < a.size(); i += 2)
                    o.put(String.valueOf(decode(a.get(i))), decode(a.get(i + 1)));
                return o;
            }
            return decode(x);
        }
        if (v instanceof Map<?, ?> m) {
            var o = new LinkedHashMap<String, Object>();
            m.forEach((k, x) -> o.put(String.valueOf(k), decode(x)));
            return o;
        }
        if (v instanceof List<?> l) return l.stream().map(NeptuneBulkGraph::decode).toList();
        return v;
    }

    private void validateCatalog() {
        var candidates = new TreeSet<String>();
        for (String p : ns.reads)
            for (String b : Namespaces.BASENAMES) {
                String physical = Namespaces.name(p, b);
                for (String suffix : Namespaces.BASENAMES)
                    if (physical.endsWith(suffix)) {
                        String owner = physical.substring(0, physical.length() - suffix.length());
                        try {
                            Namespaces.validPrefix(owner);
                        } catch (IllegalArgumentException e) {
                            continue;
                        }
                        if (!ns.reads.contains(owner)) candidates.add(owner);
                    }
            }
        if (candidates.isEmpty()) return;
        var known = new TreeSet<String>(ns.reads);
        for (String owner : candidates) {
            // Neptune can use its property index for a top-level lookup. A V() step
            // inside union() can scan the populated graph once for each missing owner.
            String lookup =
                    "g.V().has(" + k(owner, "node_id") + "," + q(Namespaces.control(owner))
                            + ").has(" + k(owner, "namespace") + "," + q(owner) + ").limit(1).id()";
            if (!readQuery(lookup).isEmpty()) known.add(owner);
        }
        new Namespaces(
                ns.primary, known); // reject actual cross-owner physical mappings before effects
    }

    private Object scalar(Object v) {
        return v instanceof List<?> l && l.size() == 1 ? l.getFirst() : v;
    }

    private String owner(Map<String, Object> raw) {
        String found = null;
        for (var e : raw.entrySet())
            if (e.getKey().endsWith("namespace")) {
                Object x = scalar(e.getValue());
                if (x instanceof String p && e.getKey().equals(Namespaces.name(p, "namespace"))) {
                    if (found != null) fail("INTEGRITY", "Conflicting native owner metadata");
                    found = p;
                }
            }
        if (found == null) fail("INTEGRITY", "Missing exact owner metadata");
        return found;
    }

    private Map<String, Object> properties(Map<String, Object> raw, String owner, boolean isEdge) {
        var out = new TreeMap<String, Object>();
        for (var e : raw.entrySet()) {
            String key = e.getKey();
            if (Set.of("id", "label").contains(key)
                    || key.equals(Namespaces.name(owner, "namespace"))) continue;
            String logical = Namespaces.logical(owner, key);
            Object value = scalar(e.getValue());
            value = Namespaces.logicalValue(owner, logical, value);
            if (logical.equals("lookup_key")) {
                var list =
                        e.getValue() instanceof List<?> l
                                ? new ArrayList<>(l)
                                : new ArrayList<>(List.of(value));
                list.sort(Comparator.comparing(Object::toString));
                value = list;
            }
            if (isEdge && logical.equals("edge_id")) continue;
            out.put(logical, value);
        }
        return out;
    }

    private Map<String, Object> vector() {
        var vector = new TreeMap<String, Object>();
        for (String p : ns.reads) {
            String id = Namespaces.control(p);
            var found =
                    readQuery("g.V().has(" + k(p, "node_id") + "," + q(id) + ").limit(2).valueMap(true)");
            if (found.size() > 1) fail("INTEGRITY", "Duplicate namespace control");
            if (found.isEmpty()) {
                if (p.equals(ns.primary))
                    fail("INDEX_NOT_READY", "Primary namespace control is unavailable");
                if (!readQuery("g.V().has(" + k(p, "namespace") + "," + q(p) + ").limit(1).id()")
                        .isEmpty())
                    fail("INDEX_NOT_READY", "Namespace records without a compatible control");
                vector.put(p, null);
                continue;
            }
            var raw = obj(found.getFirst());
            if (!p.equals(owner(raw))) fail("INTEGRITY", "Control owner mismatch");
            var n = properties(raw, p, false);
            if (!CONTRACT.equals(n.get("n2_namespace")))
                fail("UNSUPPORTED_CONTRACT", "Incompatible readable namespace");
            vector.put(p, text(n, "bulk_revision"));
        }
        return vector;
    }

    private String revision(Map<String, Object> vector, String publication) {
        return revision(vector, publication, peerPublications());
    }

    private Map<String, String> peerPublications() {
        var peers = new TreeMap<String, String>();
        for (String owner : ns.reads) {
            String token = publications.get(owner);
            if (!owner.equals(ns.primary) && token != null) peers.put(owner, token);
        }
        return peers;
    }

    private String revision(Map<String, Object> vector, String publication, Map<String, String> peers) {
        if (peers.isEmpty() && publication == null) return ns.hash(Json.string(vector));
        var managed = new TreeMap<>(peers);
        if (publication != null) managed.put(ns.primary, publication);
        return ns.hash(Json.string(List.of(vector, managed)));
    }

    public <T> T read(Function<Reader, T> work) {
        return read(work, false);
    }

    @Override public boolean independentManagedWrites() { return true; }

    @Override public boolean unconstrainedLocalResources() { return unconstrainedLocalResources; }

    @Override public String managedPublication() { return publications.get(ns.primary); }

    @Override public void restoreManagedPublication(String publication) {
        if (publication == null) publications.remove(ns.primary);
        else publications.put(ns.primary, publication);
    }

    @Override
    public <T> T readReviewProjection(Function<Reader,T> work) {
        // This derived candidate is rechecked by inspection and review. Unrelated
        // namespace writes must not force a complete root observation to start over.
        return ns.run(() -> work.apply(new Read("maintenance-projection", true)));
    }

    @Override
    public <T> T readSourceTopology(Function<Reader, T> work) {
        return read(work, true);
    }

    @Override public <T> T readBooleanTopology(Function<Reader, T> work) {
        return read(work, true, true);
    }

    private <T> T read(Function<Reader, T> work, boolean omitRootText) {
        return read(work, omitRootText, false);
    }

    private <T> T read(Function<Reader, T> work, boolean omitRootText, boolean booleanRecall) {
        return ns.run(() -> work.apply(new Read(vector(), omitRootText, booleanRecall)));
    }

    public <T> T planSourceChange(Function<Reader, T> work) {
        return ns.run(() -> work.apply(new Read(vector(), false)));
    }

    private String guard(Map<String, Object> vector) {
        StringBuilder s =
                new StringBuilder(
                        "g.V().has("
                                + k("node_id")
                                + ","
                                + q(ns.control())
                                + ").has("
                                + k("bulk_revision")
                                + ","
                                + Json.string(vector.get(ns.primary))
                                + ")");
        for (var e : vector.entrySet())
            if (!e.getKey().equals(ns.primary)) {
                String p = e.getKey(), id = Namespaces.control(p);
                s.append(e.getValue() == null ? ".not(" : ".filter(").append(vertex(id));
                if (e.getValue() != null)
                    s.append(".has(")
                            .append(k(p, "bulk_revision"))
                            .append(',')
                            .append(Json.string(e.getValue()))
                            .append(')');
                s.append(')');
            }
        return s.toString();
    }

    private String props(String start, Map<String, Object> data, boolean node) {
        return props(start, data, node, true);
    }

    private String props(String start, Map<String, Object> data, boolean node, boolean replaceSets) {
        var s = new StringBuilder(start);
        for (var e : data.entrySet()) {
            String key = e.getKey();
            Object value = e.getValue();
            value = ns.storedValue(key, value);
            String physical = k(key);
            if (value instanceof List<?> l) {
                if (replaceSets) s.append(".sideEffect(__.properties(").append(physical).append(").drop())");
                for (Object x : l)
                    s.append(".property(set,")
                            .append(physical)
                            .append(',')
                            .append(Json.string(x))
                            .append(')');
            } else
                s.append(node ? ".property(single," : ".property(")
                        .append(physical)
                        .append(',')
                        .append(Json.string(value))
                        .append(')');
        }
        return s.toString();
    }

    private String addNode(Map<String, Object> n) {
        ns.requireOwned(nodeId(n));
        return props(
                "__.addV("
                        + q(ns.name(type(n)))
                        + ").property(T.id,"
                        + q(nodeId(n))
                        + ").property("
                        + k("namespace")
                        + ","
                        + q(ns.primary)
                        + ")",
                n,
                true, false);
    }

    private void own(Map<String, Object> u) {
        ns.requireOwned(text(u, "receipt"));
        for (var n : objects(u.get("nodes"))) ns.requireOwned(nodeId(n));
        for (String key : List.of("updates", "edge_updates"))
            for (var x : objects(u.getOrDefault(key, List.of()))) ns.requireOwned(text(x, "id"));
        for (var e : objects(u.get("edges")))
            if (!Boolean.TRUE.equals(e.get("_existing"))) {
                ns.requireOwned(text(e, "id"));
                if (!ns.readable(text(e, "out")) || !ns.readable(text(e, "in")))
                    throw new BulkService.KnownAbort(
                            "NAMESPACE_EXCLUDED", "Pending endpoint is outside view");
            }
    }

    private String compile(Map<String, Object> u, Map<String, Object> vector, boolean source) {
        own(u);
        var s = new StringBuilder(guard(vector));
        for (var n : objects(u.get("nodes")))
            s.append(".not(").append(vertex(nodeId(n))).append(')');
        s.append(".not(").append(vertex(text(u, "receipt"))).append(')');
        for (var e : objects(u.get("edges")))
            if (!Boolean.TRUE.equals(e.get("_existing")))
                s.append(".not(").append(edge(text(e, "id"))).append(')');
        s.append(".property(single,")
                .append(k("bulk_revision"))
                .append(',')
                .append(q(uuid()))
                .append(')');
        for (var n : objects(u.get("nodes")))
            s.append(".sideEffect(").append(addNode(n)).append(')');
        for (var x : objects(u.getOrDefault("updates", List.of())))
            s.append(".sideEffect(")
                    .append(props(vertex(text(x, "id")), obj(x.get("set")), true))
                    .append(')');
        for (var e : objects(u.get("edges")))
            if (!Boolean.TRUE.equals(e.get("_existing"))) {
                String start =
                        vertex(text(e, "out"))
                                + ".addE("
                                + q(ns.name(text(e, "label")))
                                + ").to("
                                + vertex(text(e, "in"))
                                + ").property(T.id,"
                                + q(text(e, "id"))
                                + ").property("
                                + k("edge_id")
                                + ","
                                + q(text(e, "id"))
                                + ").property("
                                + k("namespace")
                                + ","
                                + q(ns.primary)
                                + ")";
                s.append(".sideEffect(")
                        .append(props(start, obj(e.get("properties")), false))
                        .append(')');
            }
        for (var x : objects(u.getOrDefault("edge_updates", List.of())))
            s.append(".sideEffect(")
                    .append(props(edge(text(x, "id")), obj(x.get("set")), false))
                    .append(')');
        var receipt =
                source
                        ? SourceDelta.receipt(u)
                        : m(
                                "node_id",
                                text(u, "receipt"),
                                "node_type",
                                "_n2_receipt",
                                "unit_hash",
                                text(u, "hash"));
        s.append(".sideEffect(").append(addNode(receipt)).append(").count()");
        return s.toString();
    }

    public void commit(Map<String, Object> u, String revision) {
        commitNative(u, revision, false);
    }

    public void commitSource(Map<String, Object> u, String revision) {
        commitNative(u, revision, true);
    }

    private void commitNative(Map<String, Object> u, String expected, boolean source) {
        ns.run(
                () -> {
                    var v = vector();
                    if (!expected.equals(revision(v, managedPublication())))
                        throw new BulkService.KnownAbort(
                                "CONFLICT", "Readable namespace revision changed");
                    var r = new Read(expected);
                    if (source) SourceDelta.checkPreimages(r, u);
                    else {
                        for (var c : objects(u.get("checks"))) {
                            var n = r.node(text(c, "id"));
                            if (n == null || !hash(n).equals(c.get("hash")))
                                throw new BulkService.KnownAbort(
                                        "CONFLICT", "Frozen observation changed");
                        }
                        TypedConcepts.validatePreimages(r, u);
                    }
                    // Check the complete vector again; the same guards are also submitted in the
                    // native transaction.
                    if (!v.equals(vector()))
                        throw new BulkService.KnownAbort(
                                "CONFLICT", "Observation changed before submission");
                    String script = compile(u, v, source);

                    var result = submitWrite.apply(() -> run(script));
                    if (result.size() != 1 || !(result.getFirst() instanceof Number))
                        throw new IllegalStateException(
                                "Mutation acknowledgement unknown; reconcile the same operation");
                    if (((Number) result.getFirst()).longValue() != 1)
                        throw new BulkService.KnownAbort(
                                "CONFLICT", "Native namespace guard rejected transaction");
                });
    }

    private String referenceId(String id) {
        return us.solkirkman.jezero.bulk.TypedIds.hashFieldsFor(ns.primary, "n2-endpoint-edge-storage-v1", id);
    }

    private String adjacencyKey(String id, boolean outgoing) {
        return (outgoing ? "n2-endpoint-edge-out:" : "n2-endpoint-edge-in:") + id;
    }

    @Override
    public void writeManaged(String revision, List<Map<String, Object>> changes) {
        writeManaged(revision, changes, false);
    }

    @Override
    public void writeManaged(String revision, List<Map<String, Object>> changes, boolean sourceAppend) {
        writeManagedObserved(revision, changes, sourceAppend);
    }

    @Override
    public ManagedRevisions writeManagedObserved(
            String observedRevision, List<Map<String, Object>> changes, boolean sourceAppend) {
        return ns.run(() -> {
            var scalar = cypher != null && sourceAppend ? OpenCypherSourceWrite.compile(ns, changes) : null;
            if (scalar != null) {
                executeOpenCypher(scalar, changes.size());
                return new ManagedRevisions(observedRevision, null);
            }
            var statements = new ArrayList<String>();
            var absentNodes = new ArrayList<String>();
            var absentEdges = new ArrayList<String>();
            var requiredNodes = new LinkedHashSet<String>();
            var stagingOwners = new TreeSet<String>();
            var phaseChecks = new ArrayList<String>();
            boolean publishing = false;
            for (var change : changes) {
                String kind = text(change, "kind");
                var image = obj(change.get("image"));
                String id = text(image, kind.endsWith("edge") ? "id" : "node_id");
                ns.requireOwned(id);
                switch (kind) {
                    case "node" -> {
                        if (image.get("write_owner") instanceof String owner) stagingOwners.add(owner);
                        absentNodes.add(id);
                        statements.add(addNode(image));
                    }
                    case "complete_concept" -> {
                        us.solkirkman.jezero.bulk.TypedIds.verifyConcept(image);
                        var guard = new StringBuilder(vertex(id)).append(".hasLabel(")
                                .append(q(ns.name(type(image)))).append(')');
                        for (var expected : obj(change.get("expected")).entrySet()) {
                            String key = k(expected.getKey());
                            Object value = expected.getValue();
                            if (value == null) guard.append(".not(__.has(").append(key).append("))");
                            else if (value instanceof List<?> values) {
                                guard.append(".where(__.properties(").append(key)
                                        .append(").count().is(").append(values.size()).append("))");
                                for (Object member : values)
                                    guard.append(".has(").append(key).append(',').append(Json.string(member)).append(')');
                            } else guard.append(".has(").append(key).append(',')
                                    .append(Json.string(ns.storedValue(expected.getKey(), value))).append(')');
                        }
                        phaseChecks.add("g" + guard.substring(2)
                                + ".count().is(neq(1)).fail('N2_NATIVE_GUARD').iterate();");
                        statements.add(props(vertex(id), obj(change.get("set")), true)
                                + ".sideEffect(__.properties(" + k("write_owner") + ").drop())");
                    }
                    case "edge" -> {
                        if (obj(image.get("properties")).get("write_owner") instanceof String owner)
                            stagingOwners.add(owner);
                        absentEdges.add(id);
                        if (image.containsKey("foreign_generation")) {
                            String key=referenceId(id);
                            absentNodes.add(key);
                            statements.add(addNode(m("node_id",key,"node_type","_n2_write_effect","write_edge",true,
                                    "lookup_key",List.of(adjacencyKey(text(image,"out"),true),adjacencyKey(text(image,"in"),false)),
                                    "write_owner",obj(image.get("properties")).get("write_owner"),"node_content",Json.string(image))));
                            break;
                        }
                        String out = text(image, "out"), in = text(image, "in");
                        requiredNodes.add(out);
                        requiredNodes.add(in);
                        statements.add(props(vertex(out)
                                + ".addE(" + q(ns.name(text(image, "label"))) + ").to("
                                + vertex(in) + ").property(T.id," + q(id)
                                + ").property(" + k("edge_id") + "," + q(id)
                                + ").property(" + k("namespace") + "," + q(ns.primary) + ")",
                                obj(image.get("properties")), false));
                    }
                    case "phase" -> {
                        String previousPayload = change.containsKey("prior_payload")
                                ? ".has(" + k("write_payload") + "," + q(text(change, "prior_payload")) + ")" : "";
                        phaseChecks.add("g" + vertex(id).substring(2)
                                + ".has(" + k("write_phase") + "," + q(text(change, "prior_phase")) + ")"
                                + ".has(" + k("write_intent") + "," + q(text(image, "write_intent"))
                                + ")" + previousPayload + ".count().is(neq(1)).fail('N2_NATIVE_GUARD').iterate();");
                        publishing |= "committed".equals(image.get("write_phase"));
                        var phase = m("write_phase", image.get("write_phase"));
                        if (image.containsKey("write_payload")) phase.put("write_payload", image.get("write_payload"));
                        statements.add(props(vertex(id), phase, true));
                    }
                    case "drop_edge" -> statements.add((image.containsKey("foreign_generation") ? vertex(referenceId(id)) : edge(id)) + ".has(" + k("write_owner") + ","
                            + q(text(obj(image.get("properties")), "write_owner")) + ").drop()");
                    case "drop_node" -> statements.add(vertex(id) + ".has(" + k("write_owner") + ","
                            + q(text(image, "write_owner")) + ").not(__.bothE()).drop()");
                    default -> throw new IllegalArgumentException("Unknown managed effect");
                }
            }
            // These transactions compare only the addresses and lifecycle transition they use.
            // The mutable namespace control is reserved for management and legacy writes.
            var script = new StringBuilder();
            for (var owner : stagingOwners) {
                ns.requireOwned(owner);
                script.append("g").append(vertex(owner).substring(2))
                        .append(".hasLabel(").append(k("_n2_write_operation"))
                        .append(").has(").append(k("write_phase")).append(",'in_progress')")
                        .append(".count().is(neq(1)).fail('N2_NATIVE_GUARD').iterate();");
            }
            appendIdentityGuard(script, "V", absentNodes, 0, k("node_id"));
            appendIdentityGuard(script, "E", absentEdges, 0, k("edge_id"));
            requiredNodes.removeAll(absentNodes);
            for (var endpoint : requiredNodes)
                script.append("g").append(vertex(endpoint).substring(2))
                        .append(".count().is(neq(1)).fail('N2_NATIVE_GUARD').iterate();");
            phaseChecks.forEach(script::append);
            for (String statement : statements) {
                if (!statement.startsWith("__."))
                    throw new IllegalStateException("Invalid internally compiled mutation");
                script.append("g.").append(statement, 3, statement.length()).append(".iterate();");
            }
            script.append("g.inject(1)");
            String transaction = script.toString();

            var nativeRevisions = publishing ? vector() : null;
            List<Object> result;
            try {
                result = submitManaged(() -> submitWrite.apply(() -> run(transaction)), changes.size());
            } catch (BulkService.KnownAbort rejected) {
                throw rejected;
            } catch (RuntimeException uncertain) {
                if (publishing) publications.put(ns.primary, uuid());
                throw uncertain;
            }
            if (result.size() != 1 || !(result.getFirst() instanceof Number n) || n.longValue() != 1) {
                if (publishing) publications.put(ns.primary, uuid());
                throw new IllegalStateException("Managed mutation acknowledgment unknown");
            }
            if (!publishing) return new ManagedRevisions(observedRevision, null);
            String next = uuid();
            var peers = peerPublications();
            String previous = publications.put(ns.primary, next);
            return new ManagedRevisions(revision(nativeRevisions, previous, peers),
                    revision(nativeRevisions, next, peers));
        });
    }

    private void executeOpenCypher(OpenCypherSourceWrite write, int changes) {
        List<Object> results = submitManaged(
                () -> submitWrite.apply(() -> cypher.apply(write.query(), write.parameters())), changes);
        if (results.isEmpty())
            throw new BulkService.KnownAbort("GRAPH_CHANGED", "openCypher identity guard rejected the operation");
        if (results.size() != 1 || !(results.getFirst() instanceof Map<?,?> row)
                || !(row.get("written") instanceof Number count) || count.longValue() != write.count())
            throw new IllegalStateException("openCypher mutation acknowledgment unknown");
    }

    private static List<Object> submitManaged(java.util.function.Supplier<List<Object>> submit, int changes) {
        for (int attempt = 0; ; attempt++) {
            try {
                return submit.get();
            } catch (NativeCapacityExceeded aborted) {
                // The native response proves rollback. Larger transactions can be
                // split by the managed journal. An individual effect can only wait.
                if (changes != 1 || attempt == 2 || Thread.currentThread().isInterrupted())
                    throw new BulkService.KnownAbort("ATOMIC_UNIT_TOO_LARGE", aborted.getMessage()
                            + " (" + changes + " managed effects)");
                java.util.concurrent.locks.LockSupport.parkNanos((attempt + 1) * 100_000_000L);
                if (Thread.currentThread().isInterrupted())
                    throw new BulkService.KnownAbort("ATOMIC_UNIT_TOO_LARGE", aborted.getMessage());
            }
        }
    }

    private static void appendIdentityGuard(StringBuilder script, String step, List<String> ids, int count, String physicalKey) {
        if (ids.isEmpty()) return;
        String arguments = String.join(",", ids.stream().distinct().map(NeptuneBulkGraph::q).toList());
        String expected = ".count().is(neq(" + count + ")).fail('N2_NATIVE_GUARD').iterate();";
        script.append("g.").append(step).append('(').append(arguments).append(')').append(expected);
        // Guard the logical property too. A malformed or externally inserted occupant
        // must not gain a duplicate qualified identity under a different native ID.
        script.append("g.").append(step).append("().has(").append(physicalKey).append(",within(")
                .append(arguments).append("))").append(expected);
    }

    public List<Object> executeRaw(us.solkirkman.jezero.query.NamespaceGremlin.Plan plan) {
        return ns.run(
                () -> {
                    var before = vector();
                    if (!plan.mutation()) {
                        var result = query.apply(plan.query());
                        if (!before.equals(vector()))
                            fail("GRAPH_CHANGED", "Readable namespace changed during raw query");
                        return result;
                    }
                    var parsed = us.solkirkman.jezero.query.SafeGremlin.parse(plan.query());
                    var q = parsed.query().getFirst();
                    var root = q.rootTraversal();
                    String inner = plan.query().substring(
                            us.solkirkman.jezero.query.NamespaceGremlin.charOffset(
                                    plan.query(), root.getStart().getStartIndex()),
                            us.solkirkman.jezero.query.NamespaceGremlin.charOffset(
                                    plan.query(), root.getStop().getStopIndex() + 1));
                    String absence = plan.creationId() == null
                            ? "" : ".not(__.V(" + q(plan.creationId()) + "))";
                    String script =
                            guard(before) + absence
                                    + ".property(single,"
                                    + k("bulk_revision")
                                    + ","
                                    + Json.string(uuid())
                                    + ").project('namespace_guard','results').by(constant(true)).by(__.flatMap(__"
                                    + inner.substring(1)
                                    + ").fold())";
                    var result = submitWrite.apply(() -> query.apply(script));
                    if (result.size() != 1)
                        throw new BulkService.KnownAbort(
                                "CONFLICT", "Raw namespace revision guard rejected before effects");
                    var payload = obj(decode(result.getFirst()));
                    if (!Boolean.TRUE.equals(payload.get("namespace_guard")))
                        throw new IllegalStateException("Raw write acknowledgement unknown");
                    var values = list(payload.get("results"));
                    String terminal =
                            q.traversalTerminalMethod() == null
                                    ? ""
                                    : q.traversalTerminalMethod().getText();
                    if (terminal.equals("iterate()")) return List.of();
                    if (terminal.equals("hasNext()")) return List.of(!values.isEmpty());
                    return new ArrayList<Object>(values);
                });
    }

    private final class Read implements Reader {
        @Override public boolean readsCurrentImages() { return true; }
        private final String revision;
        private final String sourceRevision;
        private final boolean omitRootText;
        private final boolean booleanRecall;
        private long hydrated;
        private final Map<String, Map<String, Object>> nodes = new HashMap<>();

        Read(String revision) {
            this(revision, false);
        }

        Read(Map<String,Object> vector, boolean omitRootText) {
            this(vector, omitRootText, false);
        }

        Read(Map<String,Object> vector, boolean omitRootText, boolean booleanRecall) {
            this.revision = NeptuneBulkGraph.this.revision(vector, managedPublication());
            var projected = new TreeMap<>(vector);
            projected.put(ns.primary, sourceObservationBase(text(vector, ns.primary)));
            this.sourceRevision = ns.hash(Json.string(projected));
            this.omitRootText = omitRootText;
            this.booleanRecall = booleanRecall;
        }

        @Override public String sourceObservationRevision() { return sourceRevision; }

        Read(String revision, boolean omitRootText) {
            this.sourceRevision = revision;
            this.revision = revision;
            this.omitRootText = omitRootText;
            this.booleanRecall = false;
        }

        private Read(Read parent) {
            revision = parent.revision;
            sourceRevision = parent.sourceRevision;
            omitRootText = parent.omitRootText;
            booleanRecall = parent.booleanRecall;
        }

        @Override
        public <T> T reviewDetailWindow(Function<Reader, T> work) {
            return work.apply(new Read(this));
        }

        public String revision() {
            return revision;
        }


        private void measure(Object v) {
            hydrated += Json.bytes(v);
        }

        @Override public Map<String, Object> recallMetrics() { return m("hydrated_bytes", hydrated); }

        private final Map<String,List<Object>> incidentRows = new HashMap<>();
        private final Map<String,Map<String,Object>> checkedEdges = new HashMap<>();
        private final Map<String, List<Object>> edgeRows = new HashMap<>();
        private final Map<String, List<Map<String,Object>>> lookupRows = new HashMap<>();

        private record PrefetchWindow(String field, List<String> keys, String query, int limit) {}

        @Override public void prefetch(List<String> ids, List<String> edges, List<String> lookups) {
            if (ns.reads.size() != 1) return;
            var vertices = new LinkedHashSet<>(ids);
            if (endpointReferences)
                for (String id : edges) if (ns.owned(id)) vertices.add(referenceId(id));
            var windows = new ArrayList<PrefetchWindow>();
            addWindows(windows, "node_id", vertices.stream().filter(ns::owned)
                    .filter(id -> !nodes.containsKey(id)).toList());
            addWindows(windows, "edge_id", edges.stream().distinct().filter(ns::owned)
                    .filter(id -> !edgeRows.containsKey(id)).toList());
            addWindows(windows, "lookup_key", lookups.stream().distinct()
                    .filter(key -> !lookupRows.containsKey(key)).toList());
            if (!unconstrainedLocalResources || windows.size() < 2) {
                for (var window : windows) cacheWindow(window, readWindow(window));
                return;
            }
            // These native reads are independent. Install their results in order
            // on the caller's reader so cache and revision checks stay thread-confined.
            try (var readers = Executors.newVirtualThreadPerTaskExecutor()) {
                var results = windows.stream()
                        .map(window -> CompletableFuture.supplyAsync(() -> ns.run(() -> readWindow(window)), readers))
                        .toList();
                for (int i = 0; i < windows.size(); i++) cacheWindow(windows.get(i), results.get(i).join());
            }
        }

        private void addWindows(List<PrefetchWindow> windows, String field, List<String> keys) {
            boolean edge = field.equals("edge_id");
            boolean lookup = field.equals("lookup_key");
            // A popular concept can have thousands of managed effect rows.
            // Prefetch one window. A larger match set falls back to the indexed page walk.
            int limit = 128;
            for (int offset = 0; offset < keys.size(); offset += 64) {
                var window = keys.subList(offset, Math.min(keys.size(), offset + 64));
                String query = (edge ? "g.E()" : "g.V()") + ".has(" + k(field)
                        + ",within(" + quoted(window) + ")).limit(" + (limit + 1) + ")"
                        + (edge ? projection() : nodeProjection(ns.primary, lookup));
                windows.add(new PrefetchWindow(field, window, query, limit));
            }
        }

        private List<Object> readWindow(PrefetchWindow window) {
            try {
                return readQuery(window.query());
            } catch (RuntimeException unavailable) {
                // A failed speculative read never establishes absence.
                return null;
            }
        }

        private void cacheWindow(PrefetchWindow request, List<Object> rows) {
            if (rows == null || rows.size() > request.limit()) return;
            var window = request.keys();
            String field = request.field();
            boolean edge = field.equals("edge_id");
            if (edge) {
                var grouped = new HashMap<String,List<Object>>();
                for (Object row : rows) {
                    var attrs = obj(obj(row).get("properties"));
                    String id = (String)scalar(attrs.get(ns.name(field)));
                    grouped.computeIfAbsent(id,unused -> new ArrayList<>()).add(row);
                }
                for (String key : window) edgeRows.put(key,grouped.getOrDefault(key,List.of()));
                return;
            }
            var grouped = new HashMap<String,List<Map<String,Object>>>();
            for (Object row : rows) {
                var raw = obj(row);
                if (!ns.primary.equals(owner(raw))) fail("INTEGRITY","Prefetched vertex owner mismatch");
                var n = properties(raw, ns.primary, false);
                String id = nodeId(n);
                if (!ns.owned(id)) fail("INTEGRITY","Prefetched vertex ID mismatch");
                if (!id.equals(raw.get("id"))) fail("INTEGRITY", "Native prefetched vertex address mismatch");
                if (field.equals("node_id")) {
                    if (grouped.containsKey(id)) fail("INTEGRITY","Duplicate logical ID");
                    grouped.put(id,List.of(n));
                } else {
                    for (Object key : list(n.get("lookup_key")))
                        if (window.contains(key)) grouped.computeIfAbsent((String)key,unused -> new ArrayList<>()).add(n);
                }
            }
            for (String key : window) {
                var found = grouped.getOrDefault(key,List.of());
                if (field.equals("node_id")) {
                    if (!found.isEmpty()) measure(found.getFirst());
                    nodes.put(key,found.isEmpty() ? null : found.getFirst());
                } else {
                    measure(found);
                    lookupRows.put(key,found);
                }
            }
        }


        @Override public Incidence prefetchIncidence(List<String> ids) {
            if (omitRootText || ns.reads.size() != 1 || ids.isEmpty()) return Incidence.EMPTY;
            var local = ids.stream().distinct().filter(ns::owned)
                    .filter(id -> !incidentRows.containsKey(adjacencyKey(id, true))).toList();
            var endpoints = new LinkedHashSet<String>();
            var edgeIds = new LinkedHashSet<String>();
            var effects = new ArrayList<String>();
            for (int start = 0; start < local.size() && !recallSliceFull(); start += 64) {
                var window = local.subList(start, Math.min(start + 64, local.size()));
                int limit = 512;
                List<Object> rows;
                try {
                    // Limit compact addresses before deduplicating in Java. Only a
                    // complete address window can establish an empty adjacency.
                    var addresses = readQuery("g.V(" + quoted(window) + ").bothE().limit("
                            + (limit + 1) + ").id()");
                    if (addresses.size() > limit) continue;
                    rows = new ArrayList<>();
                    var distinct = addresses.stream().map(String.class::cast).distinct().toList();
                    for (int offset = 0; offset < distinct.size(); offset += 64) {
                        var part = recallImages(distinct.subList(offset, Math.min(offset + 64, distinct.size())),
                                "g.E(", projection());
                        rows.addAll(part);
                    }
                } catch (RuntimeException unavailable) {
                    // Point reads remain authoritative after failed or oversized speculation.
                    continue;
                }
                cacheIncidence(window, rows, endpoints, edgeIds, effects);
            }
            if (endpoints.isEmpty() && effects.isEmpty()) return Incidence.EMPTY;
            prefetch(List.copyOf(endpoints), List.of(), effects);
            return new Incidence(List.copyOf(endpoints), List.copyOf(edgeIds));
        }

        private void cacheIncidence(List<String> local, List<Object> rows, Set<String> endpoints,
                                    Set<String> edgeIds, List<String> effects) {
            var grouped = new HashMap<String,List<Object>>();
            for (Object row : rows) {
                var map = obj(row);
                String out = text(map,"out"), in = text(map,"in");
                grouped.computeIfAbsent(adjacencyKey(out,true),unused->new ArrayList<>()).add(row);
                grouped.computeIfAbsent(adjacencyKey(in,false),unused->new ArrayList<>()).add(row);
                endpoints.add(out);
                endpoints.add(in);
                var attrs = obj(map.get("properties"));
                if (scalar(attrs.get(ns.name("edge_id"))) instanceof String id) edgeIds.add(id);
            }
            for (String id : local) for (boolean outgoing : List.of(true,false)) {
                String key = adjacencyKey(id,outgoing);
                incidentRows.put(key,grouped.getOrDefault(key,List.of()));
                if (endpointReferences) effects.add(key);
            }
        }

        private String nodeProjection(String p, boolean includeLookupKey) {
            if (!omitRootText) return ".valueMap(true)";
            var topology = List.of("node_id", "namespace", "node_type", "n2_namespace",
                    "n2_source_root", "n2_source_identity", "write_owner");
            String keys = topology.stream().map(key -> k(p, key))
                    .collect(java.util.stream.Collectors.joining(","));
            String labels = k(p, "source_root");
            if (booleanRecall) {
                labels += "," + k(p, "source_leaf") + "," + k(p, "source_branch") + "," + k(p, "source_edge");
                keys += "," + k(p, "source_index");
            }
            if (includeLookupKey) keys += "," + k(p, "lookup_key");
            String bodies = ".choose(__.hasLabel(" + labels + "),__.valueMap(true," + keys + "),__.valueMap(true))";
            if (!booleanRecall || includeLookupKey) return bodies;
            String ownerKeys = List.of("node_id", "namespace", "node_type", "write_phase", "write_sequence")
                    .stream().map(key -> k(p, key)).collect(java.util.stream.Collectors.joining(","));
            return ".choose(__.hasLabel(" + k(p, "write_operation") + "),__.valueMap(true,"
                    + ownerKeys + "),__" + bodies + ")";
        }

        public Map<String, Object> node(String id) {
            if (!ns.readable(id)) return null;
            if (nodes.containsKey(id)) return nodes.get(id);
            var found = readQuery("g" + vertex(id).substring(2) + ".limit(2)"
                    + nodeProjection(Namespaces.owner(id), false));
            if (found.size() > 1) fail("INTEGRITY", "Duplicate logical ID");
            Map<String, Object> n = null;
            if (!found.isEmpty()) {
                var raw = obj(found.getFirst());
                String p = owner(raw);
                if (!p.equals(Namespaces.owner(id))) fail("INTEGRITY", "ID owner mismatch");
                if (!id.equals(raw.get("id"))) fail("INTEGRITY", "Native vertex address mismatch");
                n = properties(raw, p, false);
                measure(n);
            }
            nodes.put(id, n);
            return n;
        }

        @Override
        public Map<String, Object> publicationRecord(String id) {
            if (!booleanRecall) return node(id);
            if (!ns.readable(id)) return null;
            String p = Namespaces.owner(id);
            String keys = List.of("node_id", "namespace", "node_type", "write_phase", "write_payload")
                    .stream().map(key -> k(p, key)).collect(java.util.stream.Collectors.joining(","));
            var found = readQuery("g" + vertex(id).substring(2) + ".hasLabel(" + k(p, "write_operation")
                    + ").limit(2).valueMap(true," + keys + ")");
            if (found.isEmpty()) return null;
            var raw = obj(found.getFirst());
            if (found.size() != 1 || !p.equals(owner(raw)) || !id.equals(raw.get("id")))
                fail("INTEGRITY", "Invalid publication receipt address");
            var record = properties(raw, p, false);
            measure(record);
            return record;
        }

        @Override
        public List<String> rootIdsAfter(String after, int limit) {
            String key = k("node_id");
            return readQuery("g.V().hasLabel(" + k("source_root") + ").has(" + k("namespace") + ","
                    + q(ns.primary) + ").has(" + key + ",gt(" + q(after) + "))"
                    + ".order().by(" + key + ").limit(" + limit + ").values(" + key + ")")
                    .stream().map(String.class::cast).toList();
        }

        public List<Map<String, Object>> find(String property, String value) {
            if (!Set.of("node_id", "lookup_key").contains(property))
                throw new IllegalArgumentException("Unindexed lookup");
            if (property.equals("lookup_key") && lookupRows.containsKey(value)) return lookupRows.get(value);
            var out = new ArrayList<Map<String, Object>>();
            for (String p : ns.reads) {
                String selection = "g.V().has(" + k(p, property) + "," + q(value) + ")";
                if (property.equals("lookup_key") && (booleanRecall || value.startsWith("n2-write-effect:"))) {
                    collectLookupImages(p, selection, out);
                } else {
                    List<Object> rows;
                    try {
                        rows = readQuery(selection + ".valueMap(true)");
                    } catch (NativeCapacityExceeded | NativeResponseTooLarge tooWide) {
                        collectLookupImages(p, selection, out);
                        continue;
                    }
                    collectLookupRows(p, rows, out);
                }
            }
            if (property.equals("lookup_key")) lookupRows.put(value, List.copyOf(out));
            return out;
        }

        private void collectLookupRows(String owner, List<Object> rows, List<Map<String, Object>> out) {
            for (Object raw : rows) {
                var image = obj(raw);
                if (!owner.equals(owner(image))) fail("INTEGRITY", "Lookup owner mismatch");
                var properties = properties(image, owner, false);
                measure(properties);
                out.add(properties);
            }
        }

        private void collectLookupImages(String owner, String selection, List<Map<String, Object>> out) {
            String after = "";
            while (true) {
                var addresses = new ArrayList<String>();
                addressRange(selection, k(owner, "node_id"), owner, after, 64, 128, addresses);
                if (addresses.isEmpty()) return;
                collectLookupRows(owner, recallImages(addresses, "g.V(", ".valueMap(true)"), out);
                if (addresses.size() < 128) return;
                after = addresses.getLast();
            }
        }

        private Map<String, Object> record(Object data, boolean candidateLookup) {
            var raw = obj(data);
            var attrs = obj(raw.get("properties"));
            String p = owner(attrs);
            if (!ns.reads.contains(p)) return null;
            String out = (String) raw.get("out"), in = (String) raw.get("in");
            if (!ns.readable(out) || !ns.readable(in)) return null;
            var n = properties(attrs, p, true);
            String id = (String) scalar(attrs.get(Namespaces.name(p, "edge_id")));
            if (!p.equals(Namespaces.owner(id))) fail("INTEGRITY", "Visible edge owner mismatch");
            String label = Namespaces.logicalType(p, (String) raw.get("label"));
            if (edgeEndpoint(out) == null || edgeEndpoint(in) == null) {
                if (candidateLookup && "synonym".equals(label)) return null;
                fail("INTEGRITY", "Visible edge endpoint missing");
            }
            var result =
                    m(
                            "id",
                            id,
                            "out",
                            out,
                            "in",
                            in,
                            "label",
                            label,
                            "properties",
                            n);
            measure(result);
            return result;
        }

        private Map<String, Object> edgeEndpoint(String id) {
            // A batched lookup may have observed absence before this native edge
            // became visible. Verify the point observation rather than using that miss.
            if (nodes.containsKey(id) && nodes.get(id) == null) nodes.remove(id);
            return node(id);
        }

        private String projection() {
            return ".project('out','in','label','properties').by(outV().id()).by(inV().id()).by(label()).by(valueMap(true))";
        }

        public Map<String, Object> edge(String id) {
            if (!ns.readable(id)) return null;
            if (checkedEdges.containsKey(id)) return checkedEdges.get(id);
            var result = readEdge(id);
            checkedEdges.put(id,result);
            return result;
        }

        private Map<String,Object> readEdge(String id) {
            var found = edgeRows.containsKey(id) ? edgeRows.get(id) :
                    readQuery(
                            "g"
                                    + NeptuneBulkGraph.this.edge(id).substring(2)
                                    + ".limit(2)"
                                    + projection());
            if (found.size() > 1) fail("INTEGRITY", "Duplicate qualified edge");
            if (!found.isEmpty()) return record(found.getFirst(), false);
            if (!endpointReferences || !ns.owned(id)) return null;
            var backing=node(referenceId(id));
            if (backing==null) return null;
            var row=Json.object(text(backing,"node_content"));
            if (!id.equals(row.get("id"))) fail("INTEGRITY","Relationship backing address mismatch");
            return row;
        }

        @Override public boolean containsEdge(String endpoint, boolean outgoing, String id) {
            var row = edge(id);
            if (row == null || !endpoint.equals(row.get(outgoing ? "out" : "in"))) return false;
            // Native outV/inV were projected from this exact physical edge. Foreign
            // reference records additionally require the corresponding adjacency index.
            if (!row.containsKey("foreign_generation")) return true;
            String key = adjacencyKey(endpoint,outgoing);
            return find("lookup_key",key).stream().anyMatch(n -> referenceId(id).equals(nodeId(n)));
        }

        public List<Map<String, Object>> edges(String id, boolean outgoing) {
            return adjacency(id, outgoing, Adjacency.ALL);
        }

        @Override
        public List<Map<String, Object>> edgesByFamily(String id, boolean outgoing, String family) {
            var result = new ArrayList<Map<String, Object>>();
            String incidence = adjacencyKey(id, outgoing);
            if (endpointReferences)
                for (var backing : find("lookup_key", incidence)) {
                    var row = Json.object(text(backing, "node_content"));
                    if (!id.equals(row.get(outgoing ? "out" : "in")))
                        fail("INTEGRITY", "Relationship adjacency mismatch");
                    if (Reader.matchesFamily(row, family)) result.add(row);
                }
            if (node(id) == null) return result;

            String[] filters = ns.reads.stream().flatMap(p -> java.util.stream.Stream.of(
                    "__.hasLabel(" + k(p, family) + ")",
                    "__.has(" + k(p, "edge_type") + "," + k(p, family) + ")")).toArray(String[]::new);
            String selection = "g" + vertex(id).substring(2) + (outgoing ? ".outE()" : ".inE()")
                    + ".or(" + String.join(",", filters) + ")";
            var rows = incidentRows.containsKey(incidence) ? incidentRows.get(incidence)
                    : readQuery(selection + projection());
            for (Object row : rows) {
                var image = obj(row);
                var attributes = obj(image.get("properties"));
                String owner = owner(attributes);
                String nativeFamily = Namespaces.name(owner, family);
                if (!nativeFamily.equals(image.get("label"))
                        && !nativeFamily.equals(scalar(attributes.get(Namespaces.name(owner, "edge_type"))))) continue;
                var edge = record(row, false);
                if (edge != null) result.add(edge);
            }
            return result;
        }

        @Override
        public List<Map<String, Object>> localSynonymPair(String a, String b) {
            if (!ns.readable(a) || !ns.readable(b)) return List.of();
            // Foreign endpoint references are represented by owner-local adjacency records.
            if (!ns.owned(a) || !ns.owned(b)) return Reader.super.localSynonymPair(a, b);
            var result = new ArrayList<Map<String, Object>>();
            String selection = "g" + vertex(a).substring(2) + ".bothE(" + k(ns.primary, "synonym")
                    + ").where(otherV().hasId(" + q(b) + "))";
            for (Object row : readQuery(selection + projection())) {
                var edge = record(row, false);
                if (edge != null) {
                    result.add(edge);
                    checkedEdges.put(text(edge, "id"), edge);
                }
            }
            return result;
        }

        @Override
        public List<Map<String, Object>> localTypedEdges(String id, boolean outgoing) {
            return adjacency(id, outgoing, Adjacency.MAINTENANCE);
        }

        @Override public RecallPage recallPage(String id, boolean outgoing, String after, int limit) {
            return recallPage(id, outgoing, after, limit, false);
        }

        @Override
        public RecallPage recallPage(
                String id, boolean outgoing, String after, int limit, boolean conceptsOnly) {
            return recallPage(id, outgoing, after, limit, conceptsOnly, false);
        }

        @Override public RecallPage recallStructurePage(String id, String after, int limit) {
            return recallPage(id, false, after, limit, false, true);
        }

        private RecallPage recallPage(String id, boolean outgoing, String after, int limit,
                                      boolean conceptsOnly, boolean structureOnly) {
            int pageSize = limit;
            var roles = outgoing ? List.of("synonym", "antonym", "category")
                            : List.of("category", "composition", "concept_edge", "synonym", "antonym");
            var ordered = new TreeMap<String, Object>();
            if (node(id) != null) {
                for (String p : ns.reads) {
                    String labels = roles.stream().map(role -> k(p, role))
                            .collect(java.util.stream.Collectors.joining(","));
                    String edgeId = k(p, "edge_id");
                    // Order compact native addresses first. Hydrate only the selected edge page.
                    String selection = "g.V(" + q(id) + ")" + (outgoing ? ".outE(" : ".inE(") + labels + ")"
                            + (conceptsOnly && !outgoing ? ".not(has(" + k(p, "n2_relation_kind")
                                    + ",within(" + k(p, "primary_binding") + "," + k(p, "source_annotation")
                                    + ")))" : "")
                            + (structureOnly ? ".not(has(" + k(p, "n2_relation_kind") + ","
                                    + k(p, "concept_synonym") + "))" : "");
                    var candidates = new ArrayList<String>();
                    addressRange(selection, edgeId, p, after, 64, pageSize + 1, candidates);
                    for (Object row : recallImages(candidates, "g.E(", projection())) {
                        var attrs = obj(obj(row).get("properties"));
                        String key = (String) scalar(attrs.get(Namespaces.name(p, "edge_id")));
                        if (!key.equals(attrs.get("id")))
                            fail("INTEGRITY", "Native recall edge address mismatch");
                        if (ordered.putIfAbsent(key, row) != null) fail("INTEGRITY", "Duplicate recall edge ID");
                    }
                }
            }
            if (endpointReferences) {
                for (var backing : find("lookup_key", adjacencyKey(id, outgoing))) {
                    var row = Json.object(text(backing, "node_content"));
                    if (!id.equals(row.get(outgoing ? "out" : "in")))
                        fail("INTEGRITY", "Relationship adjacency mismatch");
                    String key = text(row, "id");
                    if (roles.contains(row.get("label")) && (!structureOnly || !BulkGraph.lateralSynonym(row))
                            && (!conceptsOnly
                                    || !"primary_binding"
                                            .equals(
                                                    obj(row.get("properties"))
                                                            .get("n2_relation_kind"))) && key.compareTo(after) > 0
                            && ordered.putIfAbsent(key, row) != null)
                        fail("INTEGRITY", "Duplicate recall edge ID");
                }
            }
            boolean more = ordered.size() > pageSize;
            while (ordered.size() > pageSize) ordered.pollLastEntry();
            var rows = new ArrayList<Map<String, Object>>();
            var endpoints = new LinkedHashSet<String>();
            for (Object value : ordered.values()) {
                var row = obj(value);
                endpoints.add(text(row, "out"));
                endpoints.add(text(row, "in"));
            }
            prefetch(List.copyOf(endpoints), List.of(), List.of());
            for (Object value : ordered.values()) {
                var row = obj(value);
                // Old source bindings can lack the typed role used by the native filter.
                if (conceptsOnly && !outgoing && Bindings.source(node(text(row, "out")))) continue;
                var edge = row.containsKey("id") ? row : record(value, false);
                if (edge != null) rows.add(edge);
            }
            return new RecallPage(rows, more ? ordered.lastKey() : null);
        }

        private List<Object> recallImages(List<String> ids, String start, String projection) {
            if (ids.isEmpty()) return List.of();
            try {
                var rows = readQuery(start + quoted(ids) + ")" + projection);
                if (rows.size() != ids.size())
                    fail("INTEGRITY", "A selected native recall element disappeared");
                return rows;
            } catch (NativeCapacityExceeded | NativeResponseTooLarge tooWide) {
                if (ids.size() == 1) fail("WORK_LIMIT", "One recall element exceeds the native read budget");
                int middle = ids.size() / 2;
                var rows = new ArrayList<>(recallImages(ids.subList(0, middle), start, projection));
                rows.addAll(recallImages(ids.subList(middle, ids.size()), start, projection));
                return rows;
            }
        }

        @Override
        public List<Map<String, Object>> candidateEdges(String id, boolean outgoing) {
            return adjacency(id, outgoing, Adjacency.CANDIDATES);
        }

        private enum Adjacency { ALL, CANDIDATES, MAINTENANCE }

        private List<Map<String, Object>> adjacency(String id, boolean outgoing, Adjacency mode) {
            boolean candidates = mode == Adjacency.CANDIDATES;
            boolean maintenance = mode == Adjacency.MAINTENANCE;
            var references=new ArrayList<Map<String,Object>>();
            if (endpointReferences)
                for (var backing:find("lookup_key",adjacencyKey(id,outgoing))) {
                    var row=Json.object(text(backing,"node_content"));
                    if (!id.equals(row.get(outgoing?"out":"in"))) fail("INTEGRITY","Relationship adjacency mismatch");
                    if ((!candidates || BulkGraph.candidateEdge(row))
                            && (!maintenance || SemanticMaintenance.typedEdge(row))) references.add(row);
                }
            if (node(id) == null) return references;
            String selection = "";
            String labels = "";
            if (candidates) {
                labels = ns.reads.stream().flatMap(p -> java.util.stream.Stream.of(k(p, "concept_edge"), k(p, "synonym")))
                        .collect(java.util.stream.Collectors.joining(","));
                for (String p : ns.reads)
                    selection += ".not(__.has(" + k(p, "n2_relation_kind") + "," + k(p, "primary_binding") + "))";
            }
            if (maintenance) {
                var roles = SemanticMaintenance.TYPED_EDGE_ROLES;
                labels = ns.reads.stream().flatMap(p -> roles.stream().map(role -> k(p, role)))
                        .collect(java.util.stream.Collectors.joining(","));
                selection = ".or(" + ns.reads.stream().map(p -> "__.has(" + k(p, "n2_relation_kind")
                        + "," + k(p, "semantic_assertion") + ")")
                        .collect(java.util.stream.Collectors.joining(",")) + ")";
            }
            String incidence = adjacencyKey(id,outgoing);
            String traversal = "g" + vertex(id).substring(2)
                    + (outgoing ? ".outE(" : ".inE(") + labels + ")" + selection;
            List<Object> found;
            if (mode == Adjacency.ALL && incidentRows.containsKey(incidence)) {
                found = incidentRows.get(incidence);
            } else {
                try {
                    found = readQuery(traversal + projection());
                } catch (NativeCapacityExceeded | NativeResponseTooLarge tooWide) {
                    found = new ArrayList<>();
                    for (String owner : ns.reads) {
                        String after = "";
                        while (true) {
                            var addresses = new ArrayList<String>();
                            addressRange(traversal, k(owner, "edge_id"), owner, after, 64, 128, addresses);
                            if (addresses.isEmpty()) break;
                            found.addAll(recallImages(addresses, "g.E(", projection()));
                            if (addresses.size() < 128) break;
                            after = addresses.getLast();
                        }
                    }
                }
            }
            var out = references;
            for (Object x : found) {
                var e = record(x, candidates);
                if (e != null && (!maintenance || SemanticMaintenance.typedEdge(e))) out.add(e);
            }
            out.sort(Comparator.comparing(e -> text(e, "id")));
            return out;
        }
    }
}
