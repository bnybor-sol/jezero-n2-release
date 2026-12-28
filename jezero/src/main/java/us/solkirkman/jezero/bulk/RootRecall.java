/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.bulk.RecallScoring.*;

import java.util.*;

/** A maximum-product walk per operand. Checkpoints retain the frontier and best predecessor. */
final class RootRecall {
    // Positions in the compact, journaled predecessor tuple for a single concept.
    private static final int STRENGTH = 0,
            DEPTH = 1,
            PARENT = 2,
            KIND = 3,
            FACTOR = 4,
            WITNESS = 5,
            SETTLED = 6;

    private static final Set<String> OPTIONS =
            Set.of("threshold", "max_roots", "max_bytes", "explain_root", "include_witnesses");

    static Map<String, Object> selection(Map<String, Object> request) {
        var selection = new LinkedHashMap<>(request);
        OPTIONS.forEach(selection::remove);
        return selection;
    }

    static Map<String, Object> seeds(
            BulkGraph.Reader r, Map<String, Object> request, Set<String> roles) {
        var selection = PathTraversal.prepare(r, selection(request), roles);
        var seeds = new TreeSet<String>();
        var direct = new TreeSet<String>();
        for (Object item : list(selection.get("queue"))) {
            String id = (String) item;
            var node = r.node(id);
            if (Bindings.concept(node)) seeds.add(id);
            else {
                var sources = new TreeSet<String>();
                sources.add(id);
                if (Boolean.TRUE.equals(selection.get("siblings")))
                    for (var hop : BulkTopology.siblings(r, id)) sources.add(text(hop, "to"));
                r.prefetchIncidence(List.copyOf(sources));
                var markers = new LinkedHashSet<String>();
                for (String source : sources) {
                    String root = SourceLifecycle.root(r, r.node(source));
                    direct.add(root);
                    markers.add(SourceIds.marker(root));
                    markers.add(Bindings.primaryMarker(source));
                }
                r.prefetch(List.copyOf(markers), List.of(), List.of());
                for (String source : sources) {
                    for (var e : objects(Bindings.primary(r, source, false, false).get("edges")))
                        seeds.add(text(e, "in"));
                }
            }
        }
        var state =
                start(
                        List.copyOf(seeds),
                        list(selection.get("roles")),
                        objects(selection.get("lexical")),
                        r.revision());
        state.put("direct", List.copyOf(direct));
        return state;
    }

    private static Map<String, Object> start(
            List<String> seeds,
            List<?> roles,
            List<Map<String, Object>> lexical,
            String revision) {
        return m(
                "search_mode",
                "roots",
                "revision",
                revision,
                "seeds",
                seeds,
                "roles",
                roles,
                "lexical",
                lexical,
                "operand",
                0,
                "activations",
                new ArrayList<>(),
                "position",
                0,
                "records",
                new ArrayList<>(),
                "direct",
                List.of());
    }

    static void options(Map<String, Object> state, Map<String, Object> request, Policy p) {
        Object t = request.getOrDefault("threshold", p.threshold());
        if (!(t instanceof Number n) || !(n.doubleValue() > 0 && n.doubleValue() <= 1))
            fail("INVALID_REQUEST", "threshold must be in (0,1]");
        state.put("threshold", ((Number) t).doubleValue());
        state.put("scoring", p.describe());
        state.put("scoring_fingerprint", hash(p.describe()));
        if (request.containsKey("include_witnesses")) {
            if (!(request.get("include_witnesses") instanceof Boolean))
                fail("INVALID_REQUEST", "include_witnesses must be boolean");
            state.put("include_witnesses", request.get("include_witnesses"));
        }
        for (String name : List.of("max_roots", "max_bytes")) {
            if (!request.containsKey(name)) continue;
            Object value = request.get(name);
            if (!(value instanceof Integer || value instanceof Long)
                    || ((Number) value).longValue() < 0)
                fail("INVALID_REQUEST", name + " must be a nonnegative integer");
            state.put(name, value);
        }
        if (request.containsKey("explain_root"))
            state.put("explain_root", sourceId(request, "explain_root"));
    }

    private record Arrival(String id, double strength, int depth) {}

    private static final Comparator<Arrival> ORDER =
            Comparator.comparingDouble(Arrival::strength)
                    .reversed()
                    .thenComparingInt(Arrival::depth)
                    .thenComparing(Arrival::id);

    // Entry = strength, depth, predecessor, relationship type, local factor, witness, settled.
    private static List<Object> record(
            double strength, int depth, String from, String kind, double factor, String witness) {
        return new ArrayList<>(List.of(strength, depth, from, kind, factor, witness, false));
    }

    private static double number(Object n) {
        return ((Number) n).doubleValue();
    }

    private static int integer(Object n) {
        return ((Number) n).intValue();
    }

    static Corpus advance(
            BulkGraph graph,
            RecallCatalog catalog,
            Map<String, Object> state,
            Policy p,
            int work,
            long deadline) {
        if (!hash(p.describe()).equals(state.get("scoring_fingerprint")))
            fail("INVALID_CURSOR", "Scoring policy changed; restart search");
        // A cold catalog is shared across independent requests, and retains completed roots across
        // restart.
        var corpus =
                catalog.prepareForSearch(state, Math.min(deadline, System.nanoTime() + 4_000_000_000L));
        if (corpus == null) {
            state.put("recall_progress", catalog.progress());
            return null;
        }
        state.remove("recall_progress");
        graph.readBooleanTopology(
                reader -> {
                    SearchReads.verifyVersion(reader, state);
                    walk(
                            reader,
                            catalog,
                            state,
                            corpus,
                            p,
                            work,
                            Math.min(deadline, System.nanoTime() + 4_000_000_000L));
                    if (!state.containsKey("result_ids")) {
                        int completed = integer(state.get("operand"));
                        var activations = list(state.get("activations"));
                        var active = completed < activations.size() ? obj(activations.get(completed)) : m();
                        long settled = active.values().stream()
                                .filter(row -> Boolean.TRUE.equals(list(row).get(SETTLED))).count();
                        state.put("recall_progress", m("phase", "scoring", "completed_operands", completed,
                                "total_operands", list(state.get("seeds")).size(),
                                "discovered_activations", active.size(), "settled_activations", settled));
                    }
                    return null;
                });
        return corpus;
    }

    private static void walk(
            BulkGraph.Reader r,
            RecallCatalog catalog,
            Map<String, Object> state,
            Corpus corpus,
            Policy p,
            int work,
            long deadline) {
        int index = integer(state.get("operand"));
        var seeds = list(state.get("seeds"));
        var all = list(state.get("activations"));
        while (index < seeds.size()
                && work > 0
                && System.nanoTime() < deadline
                && !r.recallSliceFull()) {
            String seed = (String) seeds.get(index);
            String key =
                    hash(
                            List.of(
                                    "scored-paths-v3",
                                    text(state, "revision"),
                                    state.get("key"),
                                    seed,
                                    state.get("scoring"),
                                    state.get("roles"),
                                    state.get("lexical")));
            if (all.size() == index) {
                var cached = catalog.operands.read(text(state, "revision"), key);
                if (cached != null) {
                    all.add(key);
                    state.put("operand", ++index);
                    continue;
                }
                all.add(m(seed, record(1, 0, "", "seed", 1, "")));
            }
            var found = obj(all.get(index));
            var queue = new PriorityQueue<>(ORDER);
            found.forEach(
                    (id, v) -> {
                        var row = list(v);
                        if (!Boolean.TRUE.equals(row.get(SETTLED)))
                            queue.add(
                                    new Arrival(
                                            id,
                                            number(row.get(STRENGTH)),
                                            integer(row.get(DEPTH))));
                    });
            while (!queue.isEmpty()
                    && work > 0
                    && System.nanoTime() < deadline
                    && !r.recallSliceFull()) {
                Arrival next;
                if (state.get("active_concept") instanceof String active) {
                    var saved = list(found.get(active));
                    next =
                            new Arrival(
                                    active, number(saved.get(STRENGTH)), integer(saved.get(DEPTH)));
                } else next = queue.remove();
                var row = list(found.get(next.id));
                if (next.strength != number(row.get(STRENGTH))
                        || Boolean.TRUE.equals(row.get(SETTLED))) continue;
                boolean inferred = next.id.startsWith("~");
                String concept = conceptOf(next.id);
                List<Step> edges = new ArrayList<>();
                if (!corpus.provenance.containsKey(concept)
                        && next.strength
                                        * Math.max(
                                                Math.max(p.synonym(), p.category()),
                                                p.composition())
                                >= p.epsilon()) {
                    boolean out = !Boolean.FALSE.equals(state.get("outgoing"));
                    String after = (String) state.getOrDefault("after", "");
                    var page = r.recallPage(concept, out, after, 128, true);
                    for (var edge : page.edges()) {
                        String role = text(edge, "label"), other = text(edge, out ? "in" : "out");
                        if (!out && SemanticMaintenance.typedEdge(edge) && "category".equals(role))
                            edges.add(new Step(other, role, p.category(), text(edge, "id")));
                        else if (!out
                                && SemanticMaintenance.typedEdge(edge)
                                && "composition".equals(role)
                                && list(state.get("roles"))
                                        .contains(obj(edge.get("properties")).get("concept_role")))
                            edges.add(
                                    new Step(
                                            other,
                                            role,
                                            corpus.compositionFactor(other, p),
                                            text(edge, "id")));
                        else if (LEXICAL.contains(role)
                                && role.equals(obj(edge.get("properties")).get("edge_type"))
                                && lexical(state, role, out)
                                && Bindings.concept(r.node(other)))
                            edges.add(new Step(other, role, p.synonym(), text(edge, "id")));
                    }
                    if (!out)
                        for (var hop :
                                BulkTopology.parents(r, concept, "concept_edge", page.edges()))
                            if (list(state.get("roles")).contains(hop.get("role")))
                                edges.add(
                                        new Step(
                                                text(hop, "to"),
                                                "composition",
                                                corpus.compositionFactor(text(hop, "to"), p),
                                                text(hop, "witness")));
                    work -= Math.max(1, page.edges().size());
                    if (page.after() != null || out) {
                        state.put("after", page.after() == null ? "" : page.after());
                        state.put("outgoing", page.after() != null && out);
                        state.put("active_concept", next.id);
                    } else {
                        state.remove("after");
                        state.remove("outgoing");
                        state.remove("active_concept");
                    }
                } else work--;
                boolean more = state.containsKey("active_concept");
                if (!more) {
                    if (!inferred) edges.addAll(corpus.cooccurring(concept, p, next.strength));
                    row.set(SETTLED, true);
                }
                edges.sort(
                        Comparator.comparing(Step::to)
                                .thenComparing(Step::kind)
                                .thenComparing(Step::witness));
                for (var step : edges) {
                    if (corpus.provenance.containsKey(step.to())) continue;
                    double strength = next.strength * step.factor();
                    String arrival =
                            (inferred || step.kind().equals("cooccurrence") ? "~" : "") + step.to();
                    var old = found.get(arrival);
                    if (strength < p.epsilon()
                            || old != null && number(list(old).getFirst()) >= strength) continue;
                    found.put(
                            arrival,
                            record(
                                    strength,
                                    next.depth + 1,
                                    next.id,
                                    step.kind(),
                                    step.factor(),
                                    step.witness()));
                    queue.add(new Arrival(arrival, strength, next.depth + 1));
                }
                if (more && queue.isEmpty()) queue.add(next);
            }
            if (!queue.isEmpty()) return;
            catalog.operands.save(text(state, "revision"), key, found);
            all.set(index, key);
            state.put("operand", ++index);
        }
        if (index == seeds.size()) finish(state, corpus, catalog.operands);
    }

    private static boolean lexical(Map<String, Object> state, String role, boolean out) {
        return objects(state.get("lexical")).stream()
                .anyMatch(
                        p ->
                                role.equals(p.get("role"))
                                        && ("synonym".equals(role)
                                                || "both".equals(p.get("direction"))
                                                || (out ? "out" : "in")
                                                        .equals(p.get("direction"))));
    }

    private static String conceptOf(String arrival) {
        return arrival.startsWith("~") ? arrival.substring(1) : arrival;
    }

    /**
     * Explicit and inferred arrivals keep different remaining moves; count one best path per
     * concept.
     */
    private record Routes(Map<String, Object> arrivals, NavigableMap<String, String> winners) {
        static Routes of(Map<String, Object> arrivals) {
            var winners = new TreeMap<String, String>();
            for (String id : new TreeSet<>(arrivals.keySet())) {
                String concept = conceptOf(id), old = winners.get(concept);
                if (old == null
                        || number(list(arrivals.get(id)).get(STRENGTH))
                                > number(list(arrivals.get(old)).get(STRENGTH)))
                    winners.put(concept, id);
            }
            return new Routes(arrivals, winners);
        }

        static Routes forBindings(Map<String, Object> arrivals, Collection<String> bindings) {
            var winners = new TreeMap<String, String>();
            for (String concept : bindings) {
                var explicit = arrivals.get(concept);
                var inferred = arrivals.get("~" + concept);
                if (explicit != null
                        && (inferred == null
                                || number(list(explicit).get(STRENGTH))
                                        >= number(list(inferred).get(STRENGTH))))
                    winners.put(concept, concept);
                else if (inferred != null) winners.put(concept, "~" + concept);
            }
            return new Routes(arrivals, winners);
        }

        double strength(String concept) {
            return number(list(arrivals.get(winners.get(concept))).get(STRENGTH));
        }
    }

    private static void finish(Map<String, Object> state, Corpus corpus, RecallOperands saved) {
        var operands = new ArrayList<Map<String, Double>>();
        String target = (String) state.get("explain_root");
        var details = new ArrayList<Object>();
        double threshold = number(state.get("threshold"));
        boolean filtered = false;
        var seeds = list(state.get("seeds"));
        for (Object key : list(state.get("activations"))) {
            var raw = saved.read(text(state, "revision"), (String) key);
            if (raw == null) fail("INVALID_CURSOR", "Saved operand expired; restart the selection");
            var paths =
                    target == null
                            ? Routes.of(raw)
                            : Routes.forBindings(raw, corpus.bindings(target).keySet());
            var totals = new HashMap<String, Hit>();
            for (String bound : paths.winners.keySet()) {
                double a = paths.strength(bound);
                var posting = corpus.roots(bound);
                Collection<String> selected =
                        target == null
                                ? posting.keySet()
                                : (posting.containsKey(target) ? List.of(target) : List.of());
                for (String root : selected) {
                    var previous = totals.getOrDefault(root, new Hit(0, 0));
                    totals.put(root, previous.add(a));
                }
            }
            var scores = new HashMap<String, Double>();
            for (var e : totals.entrySet()) {
                if (e.getValue().strongest() >= threshold)
                    scores.put(e.getKey(), e.getValue().score());
                else filtered = true;
            }
            if (target != null) {
                var hit = totals.getOrDefault(target, new Hit(0, 0));
                String seed = (String) seeds.get(operands.size());
                details.add(
                        m(
                                "record_type",
                                "operand",
                                "concept_id",
                                seed,
                                "source_id",
                                target,
                                "score",
                                hit.score(),
                                "strongest",
                                hit.strongest(),
                                "member",
                                scores.containsKey(target)));
                var bindings = corpus.bindings(target);
                for (String bound : new TreeSet<>(bindings.keySet()))
                    if (paths.winners.containsKey(bound)) {
                        details.add(
                                m(
                                        "record_type",
                                        "contribution",
                                        "operand",
                                        seed,
                                        "concept_id",
                                        bound,
                                        "source_node",
                                        bindings.get(bound),
                                        "annotations",
                                        corpus.annotations(target, bound),
                                        "activation",
                                        paths.strength(bound)));
                        String at = paths.winners.get(bound);
                        while (!at.equals(seed)) {
                            var hop = list(paths.arrivals.get(at));
                            details.add(
                                    m(
                                            "record_type",
                                            "scoring_edge",
                                            "operand",
                                            seed,
                                            "binding",
                                            bound,
                                            "from",
                                            conceptOf((String) hop.get(PARENT)),
                                            "to",
                                            conceptOf(at),
                                            "type",
                                            hop.get(KIND),
                                            "factor",
                                            hop.get(FACTOR),
                                            "witness",
                                            hop.get(WITNESS)));
                            at = (String) hop.get(PARENT);
                        }
                    }
            }
            operands.add(scores);
        }
        var scores = new HashMap<String, Double>();
        for (var operand : operands)
            operand.forEach((id, score) -> scores.merge(id, score, Math::max));
        for (Object direct : list(state.get("direct"))) scores.put((String) direct, 1.0);
        var ranking = Comparator.<String>comparingDouble(scores::get)
                .reversed().thenComparing(Comparator.naturalOrder());
        state.put("stop_reason", filtered ? "threshold" : "none");
        state.put("more_available", false);
        long limit = ((Number) state.getOrDefault("max_roots", Long.MAX_VALUE)).longValue();
        List<String> ordered;
        if (scores.size() > limit) {
            var top = new PriorityQueue<String>(ranking.reversed());
            for (String root : scores.keySet()) {
                if (top.size() < limit) top.add(root);
                else if (!top.isEmpty() && ranking.compare(root, top.element()) < 0) {
                    top.remove();
                    top.add(root);
                }
            }
            ordered = new ArrayList<>(top);
            state.put("stop_reason", "max_roots");
            state.put("more_available", true);
        } else ordered = new ArrayList<>(scores.keySet());
        ordered.sort(ranking);
        state.put("result_ids", ordered);
        state.put("result_scores", ordered.stream().map(scores::get).toList());
        if (target != null) {
            details.addFirst(
                    m(
                            "record_type",
                            "root_score",
                            "source_id",
                            target,
                            "member",
                            scores.containsKey(target),
                            "score",
                            scores.getOrDefault(target, 0.0)));
            for (Object row : details) obj(row).putIfAbsent("source_id", target);
            state.put("explanation", details);
        }
        if (target == null && Boolean.TRUE.equals(state.get("include_witnesses")))
            state.put("witness_operands", state.get("activations"));
        state.remove("activations");
    }

    /** Only expand paths for roots a response is about to deliver. */
    record Witnesses(Corpus corpus, List<Object> seeds, List<Map<String, Object>> arrivals,
                     double threshold) {
        List<Object> forRoot(String root) {
            var matches = new ArrayList<Object>();
            var bindings = corpus.bindings(root);
            for (int i = 0; i < arrivals.size(); i++) {
                var paths = Routes.forBindings(arrivals.get(i), bindings.keySet());
                String best = null;
                double strongest = 0;
                // Winners iterate in concept order, so the first maximum wins ties.
                for (String bound : paths.winners.keySet()) {
                    double strength = paths.strength(bound);
                    if (strength > strongest) {
                        best = bound;
                        strongest = strength;
                    }
                }
                if (best == null || strongest < threshold) continue;
                var route = new ArrayList<String>();
                for (String at = paths.winners.get(best); !at.isEmpty();
                        at = (String) list(paths.arrivals.get(at)).get(PARENT))
                    route.add(conceptOf(at));
                Collections.reverse(route);
                matches.add(m("operand", seeds.get(i), "activation", strongest,
                        "source_node", bindings.get(best), "annotations", corpus.annotations(root, best),
                        "concept_ids", route));
            }
            return matches;
        }
    }

    static Witnesses witnesses(RecallCatalog catalog, Map<String, Object> state, long deadline, Corpus corpus) {
        String revision = text(state, "revision");
        if (corpus == null) corpus = catalog.prepareForSearch(state, deadline);
        if (corpus == null) return null;
        var arrivals = new ArrayList<Map<String, Object>>();
        for (Object key : list(state.get("witness_operands"))) {
            var operand = catalog.operands.read(revision, (String) key);
            if (operand == null) fail("INVALID_CURSOR", "Saved operand expired; restart the selection");
            arrivals.add(operand);
        }
        return new Witnesses(corpus, list(state.get("seeds")), arrivals, number(state.get("threshold")));
    }
}
