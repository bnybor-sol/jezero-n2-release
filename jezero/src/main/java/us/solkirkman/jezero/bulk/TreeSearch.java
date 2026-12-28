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
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

/** Evaluates a finite query tree from its anchors using the ordinary graph read view. */
final class TreeSearch {
    private static final List<String> RELATIONS = List.of("self", "descendant", "binding", "source_child",
            "source_descendant", "composition", "category", "ordering", "source_annotation", PhraseParents.RELATION);
    private static final List<String> TYPES = List.of("concept", "source", "concept_leaf",
            "concept_branch", "source_root", "source_branch", "source_leaf");
    private static final int MATCHER_VERSION = 8;
    static final int PRIORITY_MATCHER_VERSION = 9;
    private static final Set<Integer> READY_MATCHER_VERSIONS = Set.of(5, 6, 7, MATCHER_VERSION, PRIORITY_MATCHER_VERSION);
    private static final int SETTLED_PLAN_VERSION = 4;
    private static final int PREVIOUS_MATCHER_VERSION = 3;
    private static final int EDGE_WINDOW = 128;
    private static final long READ_SLICE_NANOS = 4_000_000_000L;

    private enum SynonymRoute {
        EXACT("exact_origins"), USED("used_origins"), AVAILABLE("available_origins");

        private final String visits;
        SynonymRoute(String visits) { this.visits = visits; }

        SynonymRoute afterStructure() {
            return this == EXACT ? EXACT : AVAILABLE;
        }

        SynonymRoute combine(SynonymRoute other, boolean all) {
            return (all ? ordinal() <= other.ordinal() : ordinal() >= other.ordinal()) ? this : other;
        }

        static SynonymRoute read(Map<String, Object> match) {
            if (Boolean.FALSE.equals(match.get("follow_synonyms"))) return EXACT;
            return Boolean.TRUE.equals(match.get("synonym_available")) ? AVAILABLE : USED;
        }
    }

    private TreeSearch() {}

    static boolean active(Map<String, Object> state) {
        return "tree".equals(state.get("search_mode"));
    }

    static boolean staleCursor(Map<String, Object> state) {
        Object version = state.get("tree_matcher_version");
        return active(state) && (version == null || !READY_MATCHER_VERSIONS.contains(version))
                && !Integer.valueOf(SETTLED_PLAN_VERSION).equals(version)
                && !Integer.valueOf(PREVIOUS_MATCHER_VERSION).equals(version);
    }

    static boolean readyResults(Map<String, Object> state) {
        Object version = state.get("tree_matcher_version");
        return active(state) && version != null && READY_MATCHER_VERSIONS.contains(version);
    }

    static Map<String, Object> definitions() {
        var priority = m("type", "integer", "minimum", 1);
        var leaf = m("type", "object", "properties", m("concept_id", m("type", "string"),
                        "follow_synonyms", m("type", "boolean", "default", true), "priority", priority),
                "required", List.of("concept_id"), "additionalProperties", false);
        var arm = m("type", "object", "properties", m(
                "via", m("enum", RELATIONS), "direction", m("enum", List.of("out", "in")),
                "role", m("type", "string"), "exclude", m("type", "boolean"), "priority", priority,
                "tree", m("$ref", "#/$defs/searchTree")),
                "required", List.of("via", "tree"), "additionalProperties", false);
        var group = m("type", "object", "properties", m(
                "match", m("enum", List.of("all", "any")), "priority", priority,
                "node_type", m("enum", TYPES),
                "children", m("type", "array", "minItems", 1, "items", m("$ref", "#/$defs/searchTree")),
                "branches", m("type", "array", "minItems", 1, "items", arm)),
                "anyOf", List.of(m("required", List.of("children")), m("required", List.of("branches"))),
                "additionalProperties", false);
        return m("searchTree", m("oneOf", List.of(leaf, group)));
    }

    static Map<String, Object> filterSchema() {
        return m("type", "object", "properties", m("min_depth", m("type", "integer", "minimum", 0),
                        SourceTimeRange.FIELD, SourceTimeRange.schema()),
                "additionalProperties", false);
    }

    static Map<String, Object> prepare(
            BulkGraph.Reader reader, Map<String, Object> request, Set<String> roles,
            OfflineThesaurus thesaurus, boolean mayWrite) {
        var priorities = TreePriorities.parse(obj(request.get("search_tree")));
        if (priorities != null) return TreePriorities.prepare(reader, request, roles, thesaurus, mayWrite, priorities);
        return prepareUnranked(reader, request, roles, thesaurus, mayWrite, null);
    }

    static Map<String, Object> prepareUnranked(
            BulkGraph.Reader reader, Map<String, Object> request, Set<String> roles,
            OfflineThesaurus thesaurus, boolean mayWrite, Map<String, Object> alternativesOut) {
        fields(request, "search_tree", "source_filter", "max_roots", "max_bytes", "antonym_search", "thesaurus",
                PhraseParents.OPTION);
        boolean antonyms = booleanOption(request, "antonym_search", true);
        boolean useThesaurus = booleanOption(request, "thesaurus", false);
        boolean compareParents = booleanOption(request, PhraseParents.OPTION, true) && mayWrite;
        var filter = request.containsKey("source_filter") ? obj(request.get("source_filter")) : m();
        fields(filter, "min_depth", SourceTimeRange.FIELD);
        if (filter.containsKey(SourceTimeRange.FIELD)) {
            obj(filter.get(SourceTimeRange.FIELD));
            SourceTimeRange.parse(filter.get(SourceTimeRange.FIELD));
        }
        var steps = new ArrayList<Map<String, Object>>();
        var anchors = new LinkedHashSet<String>();
        int result = compile(obj(request.get("search_tree")), steps, anchors, roles, true, "", compareParents);
        reader.prefetch(List.copyOf(anchors), List.of(), List.of());
        for (String anchor : anchors) {
            var concept = require(reader, anchor, "concept_leaf", "concept_branch");
            TypedConcepts.validateMetadata(concept);
            if (hasChildren(reader, concept)) fail("WRONG_TYPE", "Malformed concept anchor");
        }
        var alternatives = TreeAlternatives.prepare(reader, steps, result, antonyms,
                useThesaurus ? thesaurus.index() : null, alternativesOut != null);
        if (alternativesOut != null) {
            alternativesOut.put("variants", alternatives.variants());
            var dictionary = m();
            for (var step : alternatives.normal())
                if (step.containsKey("dictionary_synonyms"))
                    dictionary.put(text(step, "anchor"), step.get("dictionary_synonyms"));
            alternativesOut.put("dictionary", dictionary);
        }
        var state = m("search_mode", "tree", "tree_matcher_version", MATCHER_VERSION,
                "tree_plan", TreeSearchPlan.prepare(alternatives, steps, result),
                "records", new ArrayList<>(), "position", 0, "traversal_complete", false,
                "result_ids", new ArrayList<>(), "roots", m(), "origins", m(),
                "min_depth", integer(filter, "min_depth", 0),
                "source_version_revision", reader.sourceVersionRevision(),
                SourceTimeRange.FIELD, filter.get(SourceTimeRange.FIELD),
                "max_roots", integer(request, "max_roots", Long.MAX_VALUE),
                "max_bytes", integer(request, "max_bytes", Long.MAX_VALUE));
        if (alternatives.resource() != null) state.put("thesaurus_resource", alternatives.resource());
        if (steps.stream().anyMatch(step -> Boolean.TRUE.equals(step.get("observe_phrase"))))
            state.put("phrase_matches", m());
        return state;
    }

    static Map<String, Object> priorityPlan(Map<String, Object> state, Map<String, Object> tree,
                                             Set<String> roles, Map<String, Object> dictionary,
                                             boolean compareParents) {
        var steps = new ArrayList<Map<String, Object>>();
        int result = compile(tree, steps, new LinkedHashSet<>(), roles, true, "", compareParents);
        for (var step : steps) {
            if (!Boolean.FALSE.equals(step.get("follow_synonyms")) && step.get("anchor") instanceof String anchor
                    && dictionary.containsKey(anchor)) step.put("dictionary_synonyms", dictionary.get(anchor));
        }
        var plan = TreeSearchPlan.prepare(new TreeAlternatives.Plan(steps, List.of(), null), steps, result);
        var out = m("search_mode", "tree", "tree_matcher_version", MATCHER_VERSION, "tree_plan", plan,
                "priority_candidate_rows", true, "position", 0, "records", new ArrayList<>(),
                "result_ids", new ArrayList<>(), "roots", m(), "origins", m(),
                "max_roots", Long.MAX_VALUE, "max_bytes", Long.MAX_VALUE,
                "min_depth", state.get("min_depth"), SourceTimeRange.FIELD, state.get(SourceTimeRange.FIELD),
                "source_version_revision", state.get("source_version_revision"), "read_version", state.get("read_version"));
        if (steps.stream().anyMatch(step -> Boolean.TRUE.equals(step.get("observe_phrase"))))
            out.put("phrase_matches", m());
        return out;
    }

    private static Map<String, Object> evaluation(List<Map<String, Object>> steps, int result) {
        return m("steps", steps, "result_step", result, "step", 0, "matches", m(), "roots", m());
    }

    private static long integer(Map<String, Object> fields, String key, long fallback) {
        if (!fields.containsKey(key)) return fallback;
        Object value = fields.get(key);
        if (!(value instanceof Integer || value instanceof Long) || ((Number) value).longValue() < 0)
            fail("INVALID_REQUEST", "Nonnegative integer required: " + key);
        return ((Number) value).longValue();
    }

    private static int compile(Map<String, Object> tree, List<Map<String, Object>> steps,
                               Set<String> anchors, Set<String> roles, boolean eligible, String path,
                               boolean compareParents) {
        if (tree.containsKey("concept_id")) {
            fields(tree, "concept_id", "follow_synonyms");
            String anchor = sourceId(tree, "concept_id");
            anchors.add(anchor);
            var step = m("kind", "synonyms", "anchor", anchor, "eligible", eligible, "path", path);
            if (!booleanOption(tree, "follow_synonyms", true)) step.put("follow_synonyms", false);
            return add(steps, step);
        }
        fields(tree, "match", "node_type", "children", "branches");
        String mode = choice(tree, "match", "all", List.of("all", "any"));
        String type = choice(tree, "node_type", "", TYPES);
        var children = branchesOf(tree, "children");
        if (phraseBranch(tree, children))
            return compilePhrase(children, mode, steps, anchors, roles, eligible, path, compareParents, false);
        if (path.isEmpty() && "source_root".equals(type) && !tree.containsKey("branches") && children.size() == 1) {
            var phrase = children.getFirst();
            var slots = branchesOf(phrase, "children");
            if (phraseBranch(phrase, slots)) {
                fields(phrase, "match", "node_type", "children");
                String phraseMode = choice(phrase, "match", "all", List.of("all", "any"));
                return compilePhrase(slots, phraseMode, steps, anchors, roles, eligible, "/children/0", compareParents, true);
            }
        }
        var branches = new ArrayList<Map<String, Object>>();
        var typedBranches = branchesOf(tree, "branches");
        boolean phrase = "source_branch".equals(type) && children.stream().allMatch(child -> child.containsKey("concept_id"));
        boolean positive = false;
        int childIndex = 0;
        for (var child : children) {
            int match = compile(child, steps, anchors, roles, eligible, path + "/children/" + childIndex++,
                    compareParents && path.isEmpty() && "source_root".equals(type));
            int edge = add(steps, m("kind", "arm", "child", match, "via", "descendant", "out", false,
                    "root_only", "source_root".equals(type)));
            branches.add(m("step", edge, "exclude", false, "contextual", false));
            positive = true;
        }
        int branchIndex = 0;
        for (var arm : typedBranches) {
            fields(arm, "via", "direction", "role", "exclude", "tree");
            String via = choice(arm, "via", "", RELATIONS);
            if (via.isEmpty()) fail("INVALID_REQUEST", "A branch requires a relationship");
            String direction = choice(arm, "direction", "out", List.of("out", "in"));
            if (Set.of("self", "descendant", "source_descendant", PhraseParents.RELATION).contains(via)
                    && !direction.equals("out"))
                fail("INVALID_REQUEST", "Direction must be out for " + via);
            String role = arm.containsKey("role") ? text(arm, "role") : "";
            if ("source_annotation".equals(via) && !Set.of("subject", "genre").contains(role))
                fail("INVALID_REQUEST", "A source annotation branch requires subject or genre");
            if (!role.isEmpty() && !"source_annotation".equals(via)
                    && !("composition".equals(via) && roles.contains(role)))
                fail("INVALID_REQUEST", "Invalid role for " + via);
            Object exclusion = arm.getOrDefault("exclude", false);
            if (!(exclusion instanceof Boolean))
                fail("INVALID_REQUEST", "exclude must be boolean");
            boolean exclude = (Boolean) exclusion;
            var subtree = obj(arm.get("tree"));
            phrase &= !exclude && "descendant".equals(via) && subtree.containsKey("concept_id");
            positive |= !exclude;
            int child = compile(subtree, steps, anchors, roles, eligible && !exclude,
                    path + "/branches/" + branchIndex++ + "/tree", compareParents && path.isEmpty()
                            && "source_root".equals(type) && !exclude && "descendant".equals(via));
            int relation = add(steps, m("kind", "arm", "child", child, "via", via,
                    "out", direction.equals("in"), "role", role, "root_only", "source_root".equals(type)));
            branches.add(m("step", relation, "exclude", exclude,
                    "contextual", "composition".equals(via) && Set.of("cause", "effect").contains(role)));
        }
        if (!positive) fail("INVALID_REQUEST", "An internal node requires a positive branch");
        var compiled = m("kind", "group", "branches", branches, "mode", mode, "type", type);
        if (compareParents && phrase) compiled.put("observe_phrase", true);
        int group = add(steps, compiled);
        if (type.equals("source") || type.startsWith("source_")) return group;
        return add(steps, m("kind", "synonyms", "child", group));
    }

    private static int compilePhrase(List<Map<String, Object>> children, String mode,
                                     List<Map<String, Object>> steps, Set<String> anchors,
                                     Set<String> roles, boolean eligible, String path, boolean compareParents,
                                     boolean projectRoots) {
        var seedArms = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < children.size(); i++) {
            int match = compilePhraseSlot(children.get(i), steps, anchors, roles, eligible, path + "/children/" + i);
            int seeds = add(steps, m("kind", "arm", "child", match, "via", "descendant", "source_seeds", true));
            seedArms.add(m("step", seeds, "exclude", false, "contextual", false));
        }
        if (projectRoots) {
            var projection = m("kind", "phrase_roots", "branches", seedArms, "mode", mode, "type", "source_root");
            if (compareParents) projection.put("observe_phrase", true);
            return add(steps, projection);
        }
        // A phrase cannot straddle source roots. Join the enclosing roots before
        // climbing source edges, then still require a shared branch landing.
        int roots = add(steps, m("kind", "group", "branches", seedArms, "mode", mode, "type", "source_root"));
        var branches = new ArrayList<Map<String, Object>>();
        for (var arm : seedArms) {
            int ancestor = add(steps, m("kind", "arm", "child", arm.get("step"), "via", "descendant",
                    "source_seed_roots", roots));
            branches.add(m("step", ancestor, "exclude", false, "contextual", false));
        }
        var phrase = m("kind", "group", "branches", branches, "mode", mode, "type", "source_branch");
        if (compareParents) phrase.put("observe_phrase", true);
        return add(steps, phrase);
    }

    private static boolean phraseBranch(Map<String, Object> tree, List<Map<String, Object>> children) {
        return "source_branch".equals(tree.get("node_type")) && !tree.containsKey("branches") && !children.isEmpty()
                && (children.size() > 1 || !children.getFirst().containsKey("concept_id"))
                && children.stream().allMatch(TreeSearch::phraseSlot);
    }

    private static boolean phraseSlot(Map<String, Object> tree) {
        return tree.containsKey("concept_id") || ("any".equals(tree.get("match"))
                && tree.keySet().equals(Set.of("match", "children"))
                && branchesOf(tree, "children").stream().allMatch(TreeSearch::phraseSlot));
    }

    private static int compilePhraseSlot(Map<String, Object> tree, List<Map<String, Object>> steps,
                                          Set<String> anchors, Set<String> roles, boolean eligible, String path) {
        if (tree.containsKey("concept_id")) return compile(tree, steps, anchors, roles, eligible, path, false);
        var choices = branchesOf(tree, "children");
        var alternatives = new ArrayList<Map<String, Object>>();
        for (int i = 0; i < choices.size(); i++) {
            int match = compilePhraseSlot(choices.get(i), steps, anchors, roles, eligible, path + "/children/" + i);
            alternatives.add(m("step", match, "exclude", false, "contextual", false));
        }
        // Alternatives satisfy one descendant slot at the phrase landing. Union
        // the anchored concepts first, then resolve their source hits together.
        return add(steps, m("kind", "group", "branches", alternatives, "mode", "any", "type", "concept"));
    }

    private static List<Map<String, Object>> branchesOf(Map<String, Object> tree, String field) {
        if (!tree.containsKey(field)) return List.of();
        var values = objects(tree.get(field));
        if (values.isEmpty()) fail("INVALID_REQUEST", field + " must not be empty");
        return values;
    }

    private static int add(List<Map<String, Object>> steps, Map<String, Object> step) {
        int id = steps.size();
        steps.add(step);
        return id;
    }

    private static String choice(Map<String, Object> value, String key, String fallback,
                                 List<String> allowed) {
        if (!value.containsKey(key)) return fallback;
        String selected = text(value, key);
        if (!allowed.contains(selected)) fail("INVALID_REQUEST", "Invalid " + key + ": " + selected);
        return selected;
    }

    static void advance(BulkGraph graph, Map<String, Object> state, int work, int pageBytes,
                        long deadline, int parallelism) {
        // A transport slice can yield a cursor. It does not limit the complete query.
        long sliceDeadline = Math.min(deadline, System.nanoTime() + READ_SLICE_NANOS);
        if (state.get("priorities") instanceof Map<?, ?>) {
            TreePriorities.advance(graph, state, work, pageBytes, sliceDeadline, parallelism);
            return;
        }
        advanceUnranked(graph, state, work, pageBytes, deadline, sliceDeadline, parallelism);
    }

    static void advanceUnranked(BulkGraph graph, Map<String, Object> state, int work, int pageBytes,
                                long deadline, long sliceDeadline, int parallelism) {
        if (readyResults(state)) {
            var ready = new TreeReadyResults(state);
            if (state.containsKey("tree_plan") && !ready.hasDeliverable() && ready.needsMatches())
                advancePlan(graph, state, new AtomicInteger(work), sliceDeadline, parallelism, ready);
            long deliveryDeadline = Math.min(deadline, System.nanoTime() + READ_SLICE_NANOS);
            var delivery = (java.util.function.Function<BulkGraph.Reader, Void>) reader -> {
                SearchReads.verifyVersion(reader, state);
                ready.deliver(reader, work, pageBytes, deliveryDeadline);
                return null;
            };
            if (Boolean.TRUE.equals(state.get("priority_candidate_rows"))) graph.readBooleanTopology(delivery);
            else graph.read(delivery);
            return;
        }
        if (!state.containsKey("result_ids")) {
            var budget = new AtomicInteger(work);
            if (state.containsKey("tree_plan")) advancePlan(graph, state, budget, sliceDeadline, parallelism, null);
            else graph.readBooleanTopology(reader -> {
                SearchReads.verifyVersion(reader, state);
                evaluateSelection(new Slice(reader, state, budget, sliceDeadline), state);
                return null;
            });
        }
        if (state.containsKey("result_ids"))
            graph.read(reader -> {
                SearchReads.verifyVersion(reader, state);
                hydrate(reader, state, work, pageBytes, sliceDeadline);
                return null;
            });
    }

    private static void advancePlan(BulkGraph graph, Map<String, Object> state,
                                    AtomicInteger budget, long deadline, int parallelism, TreeReadyResults ready) {
        var plan = obj(state.get("tree_plan"));
        var scheduler = new TreeSearchPlan(plan, obj(state.getOrDefault("phrase_matches", m())));
        int workers = Math.min(Math.min(parallelism, scheduler.readyCount()), budget.get());
        if (workers == 1) runWorker(graph, scheduler, state, budget, deadline, ready);
        else if (workers > 1) {
            var namespace = Namespaces.current();
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var futures = new ArrayList<Future<?>>();
                for (int i = 0; i < workers; i++)
                    futures.add(executor.submit(() -> namespace.run(
                            () -> runWorker(graph, scheduler, state, budget, deadline, ready))));
                for (var future : futures) future.get();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                fail("WORK_LIMIT", "Tree search was interrupted");
            } catch (ExecutionException failure) {
                if (failure.getCause() instanceof RuntimeException runtime) throw runtime;
                if (failure.getCause() instanceof Error error) throw error;
                throw new IllegalStateException("Tree search worker failed", failure.getCause());
            }
        }
        if (!scheduler.complete()) return;
        if (ready != null) {
            state.put("traversal_complete", true);
            state.remove("tree_plan");
            return;
        }

        var projected = obj(plan.get("projected"));
        var normal = obj(projected.get(text(plan, "ordinary")));
        var contrast = m("roots", m(), "witnesses", m());
        for (var variant : objects(plan.get("variants")))
            mergeContrast(contrast, obj(projected.get(text(variant, "projection"))), variant.get("evidence"));
        finishSelection(state, normal, contrast);
        state.remove("tree_plan");
    }

    private static void runWorker(BulkGraph graph, TreeSearchPlan scheduler, Map<String, Object> state,
                                  AtomicInteger budget, long deadline, TreeReadyResults ready) {
        graph.readBooleanTopology(reader -> {
            SearchReads.verifyVersion(reader, state);
            var slice = new Slice(reader, state, budget, deadline);
            while (slice.available() && (ready == null || ready.needsMatches())) {
                var work = scheduler.next();
                if (work == null) break;
                boolean finished = advanceStep(slice, scheduler, work, ready);
                if (!finished) break;
            }
            return null;
        });
    }

    private static boolean advanceStep(Slice slice, TreeSearchPlan scheduler, TreeSearchPlan.Work work,
                                       TreeReadyResults ready) {
        var step = work.step();
        String kind = text(step, "kind");
        if ("phrase_roots".equals(kind)) {
            var scan = obj(work.task().computeIfAbsent("scan", ignored -> start(step, work.inputs())));
            boolean finished = projectPhraseRoots(slice, scheduler, work, scan, Objects.requireNonNull(ready));
            scheduler.release(work, null, finished);
            if (finished) ready.finishProjection(work.id());
            return finished;
        }
        if ("project".equals(kind)) {
            var state = obj(work.task().computeIfAbsent("projection", ignored -> m("roots", m(),
                    "project", m("ids", new ArrayList<>(keys(work.inputs(), step.get("child"))), "pos", 0))));
            if (ready != null) {
                boolean finished = projectReady(slice, state, work.id(), ready);
                scheduler.release(work, null, finished);
                if (finished) ready.finishProjection(work.id());
                return finished;
            }
            project(slice, state);
            boolean finished = state.containsKey("result_ids");
            scheduler.release(work, state, finished);
            return finished;
        }
        var scan = obj(work.task().computeIfAbsent("scan", ignored -> start(step, work.inputs())));
        runStep(slice, scan, step, work.inputs());
        boolean finished = !hasNext(scan);
        scheduler.release(work, obj(scan.get("output")), finished);
        return finished;
    }

    /** Join the slots by source root, then stream each root whose branch matches have been verified. */
    private static boolean projectPhraseRoots(Slice slice, TreeSearchPlan scheduler, TreeSearchPlan.Work work,
                                              Map<String, Object> scan, TreeReadyResults ready) {
        var step = work.step();
        var arms = objects(step.get("branches")).stream().map(arm -> text(arm, "step")).distinct().toList();
        boolean all = "all".equals(step.get("mode"));
        while (hasNext(scan) && slice.available() && ready.needsMatches()) {
            String root = current(scan);
            var at = obj(scan.computeIfAbsent("phrase_root", ignored -> startPhraseRoot(root, arms, work.inputs(), all)));
            walkPhraseRoot(slice, at, root, all ? arms.size() : 1);
            if (!obj(at.get("pending")).isEmpty()) return false;
            var hits = obj(at.get("hits"));
            if (!hits.isEmpty()) {
                var depth = obj(at.computeIfAbsent("depth_check", ignored -> m()));
                Boolean deepEnough = depthSatisfied(slice, root, depth);
                if (deepEnough == null) return false;
                if (deepEnough) {
                    if (Boolean.TRUE.equals(step.get("observe_phrase")))
                        hits.forEach((branch, slots) -> scheduler.observePhrase(root, branch,
                                all ? List.of(work.id()) : obj(slots).keySet()));
                    ready.offer(work.id(), root, Set.of(root));
                }
            }
            scan.remove("phrase_root");
            next(scan);
            slice.spent(1);
        }
        return !hasNext(scan);
    }

    private static Map<String, Object> startPhraseRoot(String root, List<String> arms,
                                                       Map<String, Object> inputs, boolean all) {
        var pending = m();
        for (String arm : arms) {
            var roots = obj(inputs.get(arm));
            if (!roots.containsKey(root)) {
                if (all) {
                    pending.clear();
                    break;
                }
            } else {
                for (String source : obj(roots.get(root)).keySet())
                    obj(pending.computeIfAbsent(source, ignored -> m())).put(arm, true);
            }
        }
        return m("pending", pending, "visits", m(), "parents", m(), "hits", m());
    }

    private static void walkPhraseRoot(Slice slice, Map<String, Object> at, String root, int requiredSlots) {
        var pending = obj(at.get("pending"));
        var visits = obj(at.get("visits"));
        var parents = obj(at.get("parents"));
        var hits = obj(at.get("hits"));
        while (!pending.isEmpty() && slice.available()) {
            String id = pending.keySet().iterator().next();
            var incoming = obj(pending.remove(id));
            var seen = obj(visits.computeIfAbsent(id, ignored -> m()));
            incoming.keySet().removeAll(seen.keySet());
            if (incoming.isEmpty()) continue;
            seen.putAll(incoming);
            var node = slice.reader.node(id);
            if (!root.equals(id) && slice.source(node)) {
                if (!root.equals(SourceLifecycle.root(slice.reader, node)))
                    fail("INTEGRITY", "Phrase ancestry crossed a source root");
                if ("source_branch".equals(type(node)) && seen.size() >= requiredSlots) hits.put(id, seen);
                for (Object parent : list(parents.computeIfAbsent(id, key -> sourceNeighbors(slice.reader, key, false)))) {
                    String ancestor = (String) parent;
                    if (!ancestor.equals(root)) obj(pending.computeIfAbsent(ancestor, key -> m())).putAll(incoming);
                }
            }
            slice.spent(1);
        }
    }

    private static void runStep(Slice slice, Map<String, Object> scan, Map<String, Object> step,
                                Map<String, Object> matches) {
        switch (text(step, "kind")) {
            case "synonyms" -> synonyms(slice, scan);
            case "arm" -> arm(slice, scan, step, matches);
            case "group" -> group(slice, scan, step, matches);
            default -> throw new IllegalStateException("Invalid search step");
        }
    }

    private static final class Slice {
        private final BulkGraph.Reader reader;
        private final long deadline;
        private final SourceTimeRange range;
        private final long minimumDepth;
        private final Map<String, Boolean> eligible = new HashMap<>();
        private final AtomicInteger work;

        private Slice(BulkGraph.Reader reader, Map<String, Object> state, AtomicInteger work, long deadline) {
            this.reader = reader;
            range = SourceTimeRange.parse(state.get(SourceTimeRange.FIELD));
            minimumDepth = ((Number) state.get("min_depth")).longValue();
            this.work = work;
            this.deadline = deadline;
        }

        boolean available() {
            return work.get() > 0 && !deadlineReached(deadline) && !reader.recallSliceFull();
        }

        void spent(int items) {
            work.addAndGet(-Math.max(1, items));
        }

        boolean source(Map<String, Object> node) {
            if (!published(reader, node)) return false;
            String root = SourceLifecycle.root(reader, node);
            return eligible.computeIfAbsent(root, id -> selectable(reader, id, range));
        }
    }

    private static boolean selectable(BulkGraph.Reader reader, String root, SourceTimeRange range) {
        if (!SourceVersions.current(reader, root)) return false;
        if (range == null) return true;
        var source = reader.node(root);
        return source != null && range.includes(SourceMetadata.searchTimestamp(reader, source, range.clock()));
    }

    private static void evaluateSelection(Slice slice, Map<String, Object> state) {
        var normal = obj(state.get("normal"));
        if (!normal.containsKey("result_ids")) evaluate(slice, normal);
        if (!normal.containsKey("result_ids")) return;
        var contrast = obj(state.getOrDefault("contrast", m()));
        if (!contrast.isEmpty()) {
            var variants = objects(contrast.get("variants"));
            int position = index(contrast, "position");
            while (position < variants.size() && slice.available()) {
                var variant = variants.get(position);
                var next = obj(contrast.computeIfAbsent("evaluation", ignored -> evaluation(
                        TreeAlternatives.substitute(objects(contrast.get("program")), variant),
                        index(contrast, "result_step"))));
                evaluate(slice, next);
                if (!next.containsKey("result_ids")) return;
                mergeContrast(contrast, next, variant.get("evidence"));
                contrast.remove("evaluation");
                contrast.put("position", ++position);
            }
            if (position < variants.size()) return;
        }
        finishSelection(state, normal, contrast);
    }

    private static void mergeContrast(Map<String, Object> contrast, Map<String, Object> projection,
                                      Object evidence) {
        var witnesses = obj(contrast.get("witnesses"));
        var roots = obj(contrast.get("roots"));
        obj(projection.get("roots")).forEach((id, matches) -> {
            obj(roots.computeIfAbsent(id, ignored -> m())).putAll(obj(matches));
            list(witnesses.computeIfAbsent(id, ignored -> new ArrayList<>())).add(evidence);
        });
    }

    private static void finishSelection(Map<String, Object> state, Map<String, Object> normal,
                                        Map<String, Object> contrast) {
        var ordinary = obj(normal.get("roots"));
        var opposite = obj(contrast.getOrDefault("roots", m()));
        var ordinaryIds = list(normal.get("result_ids")).iterator();
        var oppositeIds = new TreeSet<>(opposite.keySet()).iterator();
        var emitted = new LinkedHashMap<String, Object>();
        long maximum = ((Number) state.get("max_roots")).longValue();
        boolean ordinaryTurn = true;
        while (emitted.size() < maximum && (ordinaryIds.hasNext() || oppositeIds.hasNext())) {
            boolean takeOrdinary = ordinaryIds.hasNext() && (ordinaryTurn || !oppositeIds.hasNext());
            String id = takeOrdinary ? (String) ordinaryIds.next() : oppositeIds.next();
            if (emitted.putIfAbsent(id, takeOrdinary ? "normal" : "contrast") == null)
                ordinaryTurn = !takeOrdinary;
        }
        boolean limited = false;
        while (ordinaryIds.hasNext() && !limited) limited = !emitted.containsKey(ordinaryIds.next());
        while (oppositeIds.hasNext() && !limited) limited = !emitted.containsKey(oppositeIds.next());
        var matches = m();
        var origins = m();
        var witnesses = obj(contrast.getOrDefault("witnesses", m()));
        emitted.forEach((id, stream) -> {
            var landings = m();
            landings.putAll(obj(ordinary.getOrDefault(id, m())));
            landings.putAll(obj(opposite.getOrDefault(id, m())));
            matches.put(id, landings);
            var streams = new ArrayList<String>(2);
            if (ordinary.containsKey(id)) streams.add("normal");
            if (opposite.containsKey(id)) streams.add("contrast");
            var origin = m("stream", stream, "streams", streams);
            if (witnesses.containsKey(id)) origin.put("antonym_substitutions", witnesses.get(id));
            origins.put(id, origin);
        });
        state.put("result_ids", new ArrayList<>(emitted.keySet()));
        state.put("roots", matches);
        state.put("origins", origins);
        state.put("stop_reason", limited ? "max_roots" : "none");
        state.put("more_available", limited);
        state.remove("normal");
        state.remove("contrast");
    }

    private static void evaluate(Slice slice, Map<String, Object> state) {
        if (state.containsKey("project")) {
            project(slice, state);
            return;
        }
        var steps = objects(state.get("steps"));
        var matches = obj(state.get("matches"));
        int index = index(state, "step");
        while (index < steps.size() && slice.available()) {
            var step = steps.get(index);
            var scan = obj(state.computeIfAbsent("scan", ignored -> start(step, matches)));
            runStep(slice, scan, step, matches);
            if (index(scan, "pos") < list(scan.get("ids")).size()) return;
            matches.put(Integer.toString(index), scan.get("output"));
            if (step.containsKey("child")) matches.remove(key(step.get("child")));
            for (var branch : objects(step.getOrDefault("branches", List.of())))
                matches.remove(key(branch.get("step")));
            state.remove("scan");
            state.put("step", ++index);
        }
        if (index == steps.size()) {
            var ids = keys(matches, state.get("result_step"));
            state.put("project", m("ids", new ArrayList<>(ids), "pos", 0));
            state.remove("matches");
            state.remove("steps");
            project(slice, state);
        }
    }

    private static Map<String, Object> start(Map<String, Object> step, Map<String, Object> matches) {
        if (step.containsKey("source_seed_roots")) return startSourceAncestors(step, matches);
        Collection<String> keys;
        if (step.containsKey("anchor")) keys = List.of(text(step, "anchor"));
        else if (step.containsKey("child")) keys = keys(matches, step.get("child"));
        else {
            var positives = objects(step.get("branches")).stream()
                    .filter(b -> !Boolean.TRUE.equals(b.get("exclude"))).toList();
            if ("any".equals(step.get("mode"))) {
                var union = new LinkedHashSet<String>();
                for (var branch : positives) union.addAll(keys(matches, branch.get("step")));
                keys = union;
            } else keys = positives.stream().map(b -> keys(matches, b.get("step")))
                    .min(Comparator.comparingInt(Set::size)).orElseThrow();
        }
        var output = m();
        var scanIds = new ArrayList<String>();
        boolean expandSynonyms = "synonyms".equals(step.get("kind"));
        boolean inheritsMatch = step.containsKey("child");
        var input = inheritsMatch ? obj(matches.get(key(step.get("child")))) : m();
        for (String id : keys) {
            SynonymRoute route = !inheritsMatch
                    ? (Boolean.FALSE.equals(step.get("follow_synonyms")) ? SynonymRoute.EXACT : SynonymRoute.AVAILABLE)
                    : SynonymRoute.read(obj(input.get(id)));
            if (expandSynonyms) candidate(output, id, route, List.of());
            if (!expandSynonyms || route == SynonymRoute.AVAILABLE) scanIds.add(id);
        }
        for (Object alternate : list(step.getOrDefault("dictionary_synonyms", List.of())))
            candidate(output, (String) alternate, SynonymRoute.USED, List.of());
        var scan = m("ids", scanIds, "pos", 0, "output", output);
        if ("descendant".equals(step.get("via"))) initializeAncestors(scan, scanIds, input);
        return scan;
    }

    private static Map<String, Object> startSourceAncestors(Map<String, Object> step, Map<String, Object> matches) {
        var byRoot = obj(matches.get(key(step.get("child"))));
        var seeds = m();
        for (String root : keys(matches, step.get("source_seed_roots"))) {
            if (byRoot.containsKey(root)) seeds.putAll(obj(byRoot.get(root)));
        }
        var ids = new ArrayList<>(seeds.keySet());
        // The concept-to-source step has already made each seed a proper ancestor.
        var output = m();
        seeds.forEach((id, match) -> candidate(output, id, SynonymRoute.read(obj(match)), List.of()));
        var scan = m("ids", ids, "pos", 0, "output", output);
        initializeAncestors(scan, ids, seeds);
        return scan;
    }

    private static void initializeAncestors(Map<String, Object> scan, List<String> ids, Map<String, Object> input) {
        var available = m();
        var exact = m();
        var initialHops = new ArrayList<Boolean>();
        for (String id : ids) {
            boolean follow = SynonymRoute.read(obj(input.get(id))) != SynonymRoute.EXACT;
            (follow ? available : exact).put(id, new ArrayList<>(List.of(id)));
            initialHops.add(follow);
        }
        scan.put("origins", new ArrayList<>(ids));
        scan.put("available_origins", available);
        scan.put("used_origins", m());
        scan.put("exact_origins", exact);
        if (!exact.isEmpty()) scan.put("exact_seeds", new ArrayList<>(exact.keySet()));
        scan.put("synonym_available", initialHops);
    }

    private static Set<String> keys(Map<String, Object> matches, Object step) {
        return obj(matches.get(key(step))).keySet();
    }

    private static String key(Object step) {
        return step.toString();
    }

    private static int index(Map<String, Object> state, String key) {
        return ((Number) state.get(key)).intValue();
    }

    private static void next(Map<String, Object> scan) {
        scan.put("pos", index(scan, "pos") + 1);
        scan.remove("after");
        scan.remove("out");
    }

    private static String current(Map<String, Object> scan) {
        return (String) list(scan.get("ids")).get(index(scan, "pos"));
    }

    private static boolean hasNext(Map<String, Object> scan) {
        return index(scan, "pos") < list(scan.get("ids")).size();
    }

    private static void synonyms(Slice slice, Map<String, Object> scan) {
        var output = obj(scan.get("output"));
        while (hasNext(scan) && slice.available()) {
            String id = current(scan);
            var reader = slice.reader;
            if (!Bindings.concept(reader.node(id))) {
                next(scan);
                slice.spent(1);
                continue;
            }
            boolean out = !Boolean.FALSE.equals(scan.get("out"));
            var page = reader.recallPage(id, out, (String) scan.getOrDefault("after", ""), EDGE_WINDOW, true);
            for (var edge : page.edges()) {
                if (!synonym(edge)) continue;
                String other = text(edge, out ? "in" : "out");
                if (output.containsKey(other)) continue;
                var node = reader.node(other);
                if (!Bindings.concept(node)) continue;
                TypedIds.verifyConcept(node);
                candidate(output, other, SynonymRoute.USED, List.of());
            }
            slice.spent(page.edges().size());
            if (page.after() != null) scan.put("after", page.after());
            else if (out) {
                scan.put("out", false);
                scan.remove("after");
            } else next(scan);
        }
    }

    private static void group(Slice slice, Map<String, Object> scan, Map<String, Object> step,
                              Map<String, Object> matches) {
        var output = obj(scan.get("output"));
        var branches = objects(step.get("branches"));
        boolean all = "all".equals(step.get("mode"));
        String type = textOrEmpty(step, "type");
        int prefetchedThrough = index(scan, "pos");
        while (hasNext(scan) && slice.available()) {
            if (index(scan, "pos") == prefetchedThrough) prefetchedThrough = prefetchSources(slice, scan);
            String id = current(scan);
            var node = slice.reader.node(id);
            if (allowedType(type, node) && (!Bindings.source(node) || slice.source(node))) {
                SynonymRoute route = groupMatch(id, branches, matches, all);
                if (route != null) {
                    candidate(output, id, route, List.of());
                    if (Boolean.TRUE.equals(step.get("observe_phrase"))) {
                        var observed = obj(output.get(id));
                        observed.put("phrase_source_root", SourceLifecycle.root(slice.reader, node));
                        if (!all) observed.put("phrase_matched_arms", branches.stream()
                                .map(b -> key(b.get("step")))
                                .filter(arm -> obj(matches.get(arm)).containsKey(id)).toList());
                    }
                }
            }
            next(scan);
            slice.spent(1);
        }
    }

    /** Grouping keeps exact required branches exact and retains alternatives for any. */
    private static SynonymRoute groupMatch(String id, List<Map<String, Object>> branches,
                                      Map<String, Object> matches, boolean all) {
        Set<String> common = null;
        boolean positive = false;
        SynonymRoute route = all ? SynonymRoute.AVAILABLE : SynonymRoute.EXACT;
        for (var branch : branches) {
            var arms = obj(matches.get(key(branch.get("step"))));
            boolean found = arms.containsKey(id);
            if (Boolean.TRUE.equals(branch.get("exclude"))) {
                if (found) return null;
                continue;
            }
            if (all && !found) return null;
            if (!found) continue;
            positive = true;
            route = route.combine(SynonymRoute.read(obj(arms.get(id))), all);
            if (all && Boolean.TRUE.equals(branch.get("contextual"))) {
                var scopes = obj(obj(arms.get(id)).get("scopes")).keySet();
                if (common == null) common = new HashSet<>(scopes);
                else {
                    common.retainAll(scopes);
                    if (common.isEmpty()) return null;
                }
            }
        }
        return positive ? route : null;
    }

    private static boolean allowedType(String expected, Map<String, Object> node) {
        return switch (expected) {
            case "" -> Bindings.source(node) || Bindings.concept(node);
            case "concept" -> Bindings.concept(node);
            case "source" -> Bindings.source(node);
            default -> node != null && expected.equals(type(node));
        };
    }

    private static String textOrEmpty(Map<String, Object> row, String key) {
        return (String) row.getOrDefault(key, "");
    }

    private static void arm(Slice slice, Map<String, Object> scan, Map<String, Object> step,
                            Map<String, Object> matches) {
        var output = obj(scan.get("output"));
        String via = text(step, "via"), role = textOrEmpty(step, "role");
        boolean out = Boolean.TRUE.equals(step.get("out"));
        if ("descendant".equals(via)) {
            descendants(slice, scan, Boolean.TRUE.equals(step.get("root_only")),
                    Boolean.TRUE.equals(step.get("source_seeds")));
            return;
        }
        var reader = slice.reader;
        var child = obj(matches.get(key(step.get("child"))));
        while (hasNext(scan) && slice.available()) {
            String id = current(scan);
            SynonymRoute route = SynonymRoute.read(obj(child.get(id)));
            var node = reader.node(id);
            if (!Bindings.concept(node) && !slice.source(node)) {
                next(scan);
                slice.spent(1);
                continue;
            }
            switch (via) {
                case "self" -> candidate(output, id, route, List.of());
                case "source_child" -> {
                    if (Bindings.source(node))
                        for (String related : sourceNeighbors(reader, id, out))
                            candidate(output, related, route.afterStructure(), List.of());
                }
                case "source_descendant" -> {
                    if (Bindings.source(node)) {
                        String at = (String) scan.getOrDefault("ancestor", id);
                        candidate(output, at, route.afterStructure(), List.of());
                        var parents = BulkTopology.parents(reader, at, "source_edge");
                        if (!parents.isEmpty()) {
                            scan.put("ancestor", text(parents.getFirst(), "to"));
                            slice.spent(1);
                            continue;
                        }
                        scan.remove("ancestor");
                    }
                }
                case "ordering" -> {
                    for (var edge : reader.edgesByFamily(id, out, "ordering"))
                        typedNeighbor(slice, output, edge, via, role, out, route.afterStructure());
                }
                case PhraseParents.RELATION -> {
                    for (boolean outgoing : List.of(false, true))
                        for (var edge : reader.edgesByFamily(id, outgoing, via)) {
                            if (!PhraseParents.edge(edge) || PhraseParents.visibleWitnesses(reader, edge).isEmpty())
                                continue;
                            String other = text(edge, outgoing ? "in" : "out");
                            if (Bindings.concept(reader.node(other)))
                                candidate(output, other, route.afterStructure(), List.of());
                        }
                }
                default -> {
                    if (out && "composition".equals(via)) {
                        for (var edge : reader.edgesByFamily(id, true, "composition"))
                            typedNeighbor(slice, output, edge, via, role, true, route.afterStructure());
                        compositionLinks(reader, output, id, role, true, reader.edgesByFamily(id, true, "concept_edge"),
                                route.afterStructure());
                        next(scan);
                        slice.spent(1);
                        continue;
                    }
                    var page = reader.recallPage(id, out, (String) scan.getOrDefault("after", ""),
                            EDGE_WINDOW, "composition".equals(via) || "category".equals(via));
                    if ("binding".equals(via)) prefetchBindings(reader, page.edges());
                    for (var edge : page.edges())
                        typedNeighbor(slice, output, edge, via, role, out, route.afterStructure());
                    if ("composition".equals(via))
                        compositionLinks(reader, output, id, role, out, page.edges(), route.afterStructure());
                    slice.spent(page.edges().size());
                    if (page.after() != null) {
                        scan.put("after", page.after());
                        continue;
                    }
                }
            }
            next(scan);
            slice.spent(1);
        }
    }

    private static void descendants(Slice slice, Map<String, Object> scan, boolean rootOnly, boolean sourceSeeds) {
        var reader = slice.reader;
        var output = obj(scan.get("output"));
        var conceptMatches = sourceSeeds ? m() : output;
        var origins = list(scan.get("origins"));
        var available = list(scan.get("synonym_available"));
        var exactSeeds = new HashSet<>(list(scan.getOrDefault("exact_seeds", List.of())));
        while (hasNext(scan) && slice.available()) {
            int position = index(scan, "pos");
            String id = current(scan), origin = (String) origins.get(position);
            SynonymRoute route = exactSeeds.contains(origin) ? SynonymRoute.EXACT
                    : Boolean.TRUE.equals(available.get(position)) ? SynonymRoute.AVAILABLE : SynonymRoute.USED;
            boolean mayFollowSynonym = route == SynonymRoute.AVAILABLE && !id.equals(origin);
            var node = reader.node(id);
            if (Bindings.concept(node)) {
                boolean out = Boolean.TRUE.equals(scan.get("out"));
                String after = (String) scan.getOrDefault("after", "");
                var page = route == SynonymRoute.EXACT ? reader.recallStructurePage(id, after, EDGE_WINDOW)
                        : reader.recallPage(id, out, after, EDGE_WINDOW, false);
                var composition = m();
                if (!out) {
                    prefetchBindings(reader, page.edges());
                    compositionLinks(reader, composition, id, "", false, page.edges(), route.afterStructure());
                }
                for (String parent : composition.keySet())
                    enqueueAncestor(scan, conceptMatches, parent, origin, route.afterStructure());
                for (var edge : page.edges()) {
                    String label = text(edge, "label");
                    var props = obj(edge.get("properties"));
                    if (!label.equals(props.get("edge_type"))) continue;
                    String other = text(edge, out ? "in" : "out");
                    if (!out && ("composition".equals(label) && SemanticMaintenance.typedEdge(edge)
                            && Bindings.concept(reader.node(other))
                            || positiveBinding(slice, edge)
                            || categorySource(slice, edge)
                            || SourceAnnotations.edge(edge) && Set.of("subject", "genre").contains(props.get("concept_role"))
                            && slice.source(reader.node(other)))) {
                        var target = reader.node(other);
                        if (sourceSeeds && Bindings.source(target)) {
                            if (!"source_root".equals(type(target))) {
                                String root = SourceLifecycle.root(reader, target);
                                var seeds = obj(output.computeIfAbsent(root, ignored -> m()));
                                candidate(seeds, other, route.afterStructure(), List.of());
                            }
                        } else if (rootOnly && Bindings.source(target))
                            rootAncestor(reader, output, target, origin, route.afterStructure());
                        else enqueueAncestor(scan, conceptMatches, other, origin, route.afterStructure());
                    } else if (mayFollowSynonym && synonym(edge) && Bindings.concept(reader.node(other))) {
                        enqueueAncestor(scan, conceptMatches, other, origin, SynonymRoute.USED);
                    }
                }
                slice.spent(page.edges().size());
                if (page.after() != null) {
                    scan.put("after", page.after());
                    continue;
                }
                if (!out && mayFollowSynonym) {
                    scan.put("out", true);
                    scan.remove("after");
                    continue;
                }
            } else if (slice.source(node)) {
                if (rootOnly) rootAncestor(reader, output, node, origin, route.afterStructure());
                else for (String parent : sourceNeighbors(reader, id, false))
                    enqueueAncestor(scan, output, parent, origin, route.afterStructure());
            }
            next(scan);
            slice.spent(1);
        }
    }

    private static void rootAncestor(BulkGraph.Reader reader, Map<String, Object> output,
                                     Map<String, Object> source, String origin, SynonymRoute route) {
        // Published source identities already carry their canonical enclosing root.
        // A root-scoped query has no use for intermediate source candidates.
        String root = SourceLifecycle.root(reader, source);
        if (!root.equals(origin)) candidate(output, root, route, List.of());
    }

    /** Two distinct origins per hop state suffice to recognize a proper ancestor. */
    private static void enqueueAncestor(Map<String, Object> scan, Map<String, Object> output,
                                        String target, String origin, SynonymRoute route) {
        if (target.equals(origin)) return;
        candidate(output, target, route, List.of());
        var visited = obj(scan.get(route.visits));
        var seen = list(visited.computeIfAbsent(target, ignored -> new ArrayList<>()));
        if (seen.size() >= 2 || seen.contains(origin)) return;
        seen.add(origin);
        list(scan.get("ids")).add(target);
        list(scan.get("origins")).add(origin);
        list(scan.get("synonym_available")).add(route == SynonymRoute.AVAILABLE);
    }

    private static boolean synonym(Map<String, Object> edge) {
        var props = obj(edge.get("properties"));
        return "synonym".equals(edge.get("label")) && "synonym".equals(props.get("edge_type"))
                && !Boolean.TRUE.equals(props.get("historical"));
    }

    private static void typedNeighbor(Slice slice, Map<String, Object> output,
                                      Map<String, Object> edge, String via, String role, boolean out, SynonymRoute route) {
        var reader = slice.reader;
        var props = obj(edge.get("properties"));
        String label = text(edge, "label");
        if (!label.equals(props.get("edge_type"))) return;
        if ("binding".equals(via)) {
            if (positiveBinding(slice, edge)) candidate(output, text(edge, out ? "in" : "out"), route, List.of());
            return;
        }
        if ("source_annotation".equals(via)) {
            if (!SourceAnnotations.edge(edge) || !role.equals(props.get("concept_role"))) return;
        } else if (!via.equals(label) || !SemanticMaintenance.typedEdge(edge)
                || !role.isEmpty() && !role.equals(props.get("concept_role"))) return;
        String target = text(edge, out ? "in" : "out");
        var node = reader.node(target);
        if (!Bindings.concept(node) && !slice.source(node)) return;
        var scopes = new ArrayList<String>();
        if (Set.of("cause", "effect").contains(role)) {
            for (var assertion : Bindings.assertions(edge)) {
                if (!(assertion.get("operation_scope") instanceof String scope)) continue;
                for (Object evidence : list(assertion.getOrDefault("evidence", List.of())))
                    if (evidence instanceof String source && Namespaces.current().readable(source)
                            && published(reader, reader.node(source)))
                        scopes.add(scope + ":" + source);
            }
            if (scopes.isEmpty()) scopes.add(text(edge, "id"));
        }
        candidate(output, target, route, scopes);
    }

    private static void compositionLinks(BulkGraph.Reader reader, Map<String, Object> output, String id,
                                         String role, boolean out, List<Map<String, Object>> edges, SynonymRoute route) {
        if (!out) {
            for (var link : BulkTopology.parents(reader, id, "concept_edge", edges))
                if (role.isEmpty() || role.equals(link.get("role")))
                    candidate(output, text(link, "to"), route, List.of(text(link, "witness")));
            return;
        }
        for (var link : edges) {
            if (!"concept_edge".equals(link.get("label"))) continue;
            String witness = text(link, "in");
            for (var edge : reader.edgesByFamily(witness, true, "concept_edge")) {
                String target = text(edge, "in");
                for (var parent : BulkTopology.parents(reader, target, "concept_edge", List.of(edge)))
                    if (id.equals(parent.get("to")) && (role.isEmpty() || role.equals(parent.get("role"))))
                        candidate(output, target, route, List.of(witness));
            }
        }
    }

    private static boolean categorySource(Slice slice, Map<String, Object> edge) {
        if (!"category".equals(edge.get("label")) || !SemanticMaintenance.typedEdge(edge)) return false;
        return slice.source(slice.reader.node(text(edge, "out")));
    }

    private static boolean positiveBinding(Slice slice, Map<String, Object> edge) {
        var reader = slice.reader;
        if (!synonym(edge)) return false;
        String source = text(edge, "out"), concept = text(edge, "in");
        if (!Bindings.concept(reader.node(concept)) || !slice.source(reader.node(source))) return false;
        return objects(Bindings.primary(reader, source, false, false, List.of(edge)).get("edges")).stream()
                .anyMatch(e -> e.get("id").equals(edge.get("id")));
    }

    private static void prefetchBindings(BulkGraph.Reader reader, List<Map<String, Object>> edges) {
        var markers = new LinkedHashSet<String>();
        var roots = new LinkedHashSet<String>();
        for (var edge : edges) {
            if (!synonym(edge) && !SourceAnnotations.edge(edge)) continue;
            String source = text(edge, "out");
            var node = reader.node(source);
            if (Bindings.source(node)) {
                roots.add(SourceLifecycle.root(reader, node));
                if (synonym(edge)) markers.add(Bindings.primaryMarker(source));
            }
        }
        prefetchSourceChecks(reader, roots, markers);
    }

    private static int prefetchSources(Slice slice, Map<String, Object> scan) {
        var ids = list(scan.get("ids"));
        int from = index(scan, "pos");
        int to = Math.min(ids.size(), from + Math.min(Math.max(1, slice.work.get()), EDGE_WINDOW));
        var window = ids.subList(from, to).stream().map(String.class::cast).toList();
        var reader = slice.reader;
        reader.prefetch(window, List.of(), List.of());
        var roots = new LinkedHashSet<String>();
        for (String id : window) {
            var node = reader.node(id);
            if (Bindings.source(node) && node.get("n2_source_root") instanceof String root
                    && SourceIds.canonical(root)) roots.add(root);
        }
        prefetchSourceChecks(reader, roots, Set.of());
        return to;
    }

    private static void prefetchSourceChecks(BulkGraph.Reader reader, Set<String> roots, Set<String> markers) {
        if (roots.isEmpty() && markers.isEmpty()) return;
        var ids = new LinkedHashSet<>(markers);
        var versions = new ArrayList<String>();
        boolean hasLocalVersions = !reader.sourceVersionRevision().isEmpty();
        for (String root : roots) {
            ids.add(root);
            ids.add(SourceIds.marker(root));
            if (hasLocalVersions || reader.remoteSource(root)) versions.add(SourceVersions.edgeId(root));
        }
        // Batch both the publication evidence and successor-edge lookups. Most
        // roots have no successor, and each individual miss would be a native read.
        reader.prefetch(List.copyOf(ids), versions, List.of());
    }

    private static boolean published(BulkGraph.Reader reader, Map<String, Object> node) {
        if (!Bindings.source(node)) return false;
        try {
            SourceLifecycle.published(reader, node, false);
            return true;
        } catch (Failure fail) {
            if ("INCOMPLETE_TREE".equals(fail.code)) return false;
            throw fail;
        }
    }

    static List<String> sourceNeighbors(BulkGraph.Reader reader, String id, boolean out) {
        if (!out) return BulkTopology.parents(reader, id, "source_edge").stream()
                .map(parent -> text(parent, "to")).toList();
        var children = new ArrayList<String>();
        for (var link : reader.edgesByFamily(id, true, "source_edge"))
            for (var edge : reader.edgesByFamily(text(link, "in"), true, "source_edge")) {
                String child = text(edge, "in");
                if (BulkTopology.parents(reader, child, "source_edge", List.of(edge)).stream()
                        .anyMatch(parent -> id.equals(parent.get("to")))) children.add(child);
            }
        return children;
    }

    static boolean prioritySourceEdge(BulkGraph.Reader reader, Map<String, Object> state,
                                      Map<String, Object> edge) {
        var slice = new Slice(reader, state, new AtomicInteger(1), Long.MAX_VALUE);
        var properties = obj(edge.get("properties"));
        return positiveBinding(slice, edge) || categorySource(slice, edge)
                || SourceAnnotations.edge(edge) && Set.of("subject", "genre").contains(properties.get("concept_role"))
                && slice.source(reader.node(text(edge, "out")));
    }

    static Set<String> priorityComponents(BulkGraph.Reader reader, Map<String, Object> state, String concept) {
        var output = m();
        var slice = new Slice(reader, state, new AtomicInteger(1), Long.MAX_VALUE);
        for (var edge : reader.edgesByFamily(concept, true, "composition"))
            if (Bindings.concept(reader.node(text(edge, "in"))))
                typedNeighbor(slice, output, edge, "composition", "", true, SynonymRoute.AVAILABLE);
        compositionLinks(reader, output, concept, "", true, reader.edgesByFamily(concept, true, "concept_edge"),
                SynonymRoute.AVAILABLE);
        return output.keySet();
    }

    static boolean priorityConceptSynonym(BulkGraph.Reader reader, Map<String, Object> edge, String other) {
        return synonym(edge) && Bindings.concept(reader.node(other));
    }

    private static void candidate(Map<String, Object> output, String id, SynonymRoute route,
                                  Collection<String> scopes) {
        var match = obj(output.computeIfAbsent(id, ignored -> m("synonym_available", false,
                "follow_synonyms", false, "scopes", m())));
        if (route != SynonymRoute.EXACT) match.remove("follow_synonyms");
        if (route == SynonymRoute.AVAILABLE) match.put("synonym_available", true);
        var values = obj(match.get("scopes"));
        scopes.forEach(scope -> values.put(scope, true));
    }

    private static void project(Slice slice, Map<String, Object> state) {
        var scan = obj(state.get("project"));
        var roots = obj(state.get("roots"));
        int prefetchedThrough = index(scan, "pos");
        while (hasNext(scan) && slice.available()) {
            if (index(scan, "pos") == prefetchedThrough) prefetchedThrough = prefetchSources(slice, scan);
            projectNext(slice, scan, roots);
        }
        if (hasNext(scan)) return;
        if (!state.containsKey("filter")) state.put("filter", m("ids", new ArrayList<>(new TreeSet<>(roots.keySet())),
                "pos", 0, "depth", 0, "included", new ArrayList<>()));
        filter(slice, state, roots);
    }

    private static boolean projectReady(Slice slice, Map<String, Object> state, String projection,
                                        TreeReadyResults ready) {
        var scan = obj(state.get("project"));
        var pending = obj(state.get("roots"));
        int prefetchedThrough = index(scan, "pos");
        while (slice.available() && ready.needsMatches()) {
            if (pending.isEmpty()) {
                if (!hasNext(scan)) return true;
                if (index(scan, "pos") == prefetchedThrough) prefetchedThrough = prefetchSources(slice, scan);
                projectNext(slice, scan, pending);
                continue;
            }
            String root = pending.keySet().iterator().next();
            Boolean deepEnough = true;
            if (slice.minimumDepth > 0) {
                var checked = obj(state.computeIfAbsent("checked_depths", ignored -> m()));
                var progress = obj(state.computeIfAbsent("depth_check", ignored -> m()));
                deepEnough = (Boolean) checked.computeIfAbsent(root, id -> depthSatisfied(slice, id, progress));
                if (deepEnough == null) return false;
                state.remove("depth_check");
            }
            if (deepEnough) ready.offer(projection, root, obj(pending.get(root)).keySet());
            pending.remove(root);
            slice.spent(1);
        }
        return !hasNext(scan) && pending.isEmpty();
    }

    private static void projectNext(Slice slice, Map<String, Object> scan, Map<String, Object> roots) {
        var reader = slice.reader;
        String landing = current(scan);
        var node = reader.node(landing);
        if (Bindings.concept(node)) {
            var page = reader.recallStructurePage(landing, (String) scan.getOrDefault("after", ""), EDGE_WINDOW);
            prefetchBindings(reader, page.edges());
            for (var edge : page.edges())
                if (positiveBinding(slice, edge) || categorySource(slice, edge))
                    recordSource(reader, roots, text(edge, "out"), landing);
            slice.spent(page.edges().size());
            if (page.after() != null) {
                scan.put("after", page.after());
                return;
            }
        } else if (slice.source(node)) recordSource(reader, roots, landing, landing);
        next(scan);
        slice.spent(1);
    }

    private static void recordSource(BulkGraph.Reader reader, Map<String, Object> roots,
                                     String source, String landing) {
        String root = SourceLifecycle.root(reader, reader.node(source));
        var rootNode = reader.node(root);
        if (published(reader, rootNode) && "source_root".equals(type(rootNode)))
            obj(roots.computeIfAbsent(root, ignored -> m())).put(landing, true);
    }

    private static void filter(Slice slice, Map<String, Object> state, Map<String, Object> roots) {
        var filter = obj(state.get("filter"));
        var included = list(filter.get("included"));
        while (hasNext(filter) && slice.available()) {
            String root = current(filter);
            Boolean deepEnough = depthSatisfied(slice, root, filter);
            if (deepEnough == null) return;
            if (deepEnough) included.add(root);
            else roots.remove(root);
            resetFilter(filter);
            slice.spent(1);
        }
        if (hasNext(filter)) return;
        state.put("result_ids", included);
        state.remove("filter");
        state.remove("project");
    }

    private static Boolean depthSatisfied(Slice slice, String root, Map<String, Object> progress) {
        if (slice.minimumDepth == 0) return true;
        if (!progress.containsKey("level")) progress.put("level", new ArrayList<>(List.of(root)));
        while (slice.available()) {
            long depth = ((Number) progress.getOrDefault("depth", 0)).longValue();
            var level = list(progress.get("level"));
            if (depth >= slice.minimumDepth || level.isEmpty()) return !level.isEmpty();
            var following = list(progress.computeIfAbsent("following", ignored -> new ArrayList<>()));
            int offset = ((Number) progress.getOrDefault("level_pos", 0)).intValue();
            following.addAll(sourceNeighbors(slice.reader, (String) level.get(offset), true));
            slice.spent(1);
            if (++offset == level.size()) {
                progress.put("level", following);
                progress.remove("following");
                progress.remove("level_pos");
                progress.put("depth", depth + 1);
            } else progress.put("level_pos", offset);
        }
        return null;
    }

    private static void resetFilter(Map<String, Object> filter) {
        next(filter);
        filter.put("depth", 0);
        filter.remove("level");
        filter.remove("level_pos");
        filter.remove("following");
    }

    private static void hydrate(BulkGraph.Reader reader, Map<String, Object> state, int work,
                                int pageBytes, long deadline) {
        var ids = list(state.get("result_ids"));
        var rows = list(state.get("records"));
        int position = index(state, "position"), bytes = 2;
        long total = ((Number) state.getOrDefault("delivered_bytes", 0)).longValue();
        long maximum = ((Number) state.get("max_bytes")).longValue();
        for (; position < ids.size() && work > 0 && !deadlineReached(deadline)
                        && !reader.recallSliceFull(); position++, work--) {
            var row = row(reader, state, (String) ids.get(position));
            long textBytes = row == null ? 0 : Json.utf8Length(text(row, "text"));
            if (textBytes > maximum - total) {
                state.put("stop_reason", "max_bytes");
                state.put("more_available", true);
                state.put("search_complete", true);
                break;
            }
            int size = Json.bytes(row);
            if (size + 2 > pageBytes)
                fail("RESULT_TOO_LARGE", "One source and its matched root IDs exceed the response budget");
            int extra = size + (rows.isEmpty() ? 0 : 1);
            if (bytes + extra > pageBytes) break;
            rows.add(row);
            bytes += extra;
            total += textBytes;
        }
        state.put("position", position);
        state.put("delivered_bytes", total);
        if (position == ids.size()) state.put("search_complete", true);
    }

    private static Map<String, Object> row(BulkGraph.Reader reader, Map<String, Object> state, String id) {
        return row(reader, state, id, obj(obj(state.get("roots")).get(id)), obj(obj(state.get("origins")).get(id)));
    }

    static Map<String, Object> row(BulkGraph.Reader reader, Map<String, Object> state, String id,
                                   Map<String, Object> matches, Map<String, Object> origins) {
        var root = reader.node(id);
        if (!published(reader, root) || !"source_root".equals(type(root))
                || !selectable(reader, id, SourceTimeRange.parse(state.get(SourceTimeRange.FIELD)))) {
            state.put("incomplete_observation", true);
            return null;
        }
        boolean candidate = Boolean.TRUE.equals(state.get("priority_candidate_rows"));
        if (!candidate) SourceLifecycle.published(reader, root);
        var output = candidate ? m("source_id", id) : new LinkedHashMap<>(WriteProvenance.sourceResult(id, root));
        var visible = new TreeSet<String>();
        reader.prefetch(List.copyOf(matches.keySet()), List.of(), List.of());
        for (String match : matches.keySet()) {
            var node = reader.node(match);
            if (Bindings.concept(node) || published(reader, node)) visible.add(match);
            else state.put("incomplete_observation", true);
        }
        if (visible.isEmpty()) return null;
        output.put("matched_root_ids", new ArrayList<>(visible));
        output.putAll(origins);
        return output;
    }

    static List<Map<String, Object>> replay(BulkGraph graph, Map<String, Object> state, int offset, int count) {
        if (count == 0) return List.of();
        return graph.read(reader -> {
            SearchReads.verifyVersion(reader, state);
            var ids = list(state.get("result_ids"));
            var output = new ArrayList<Map<String, Object>>();
            for (int i = offset; i < offset + count; i++) {
                var row = row(reader, state, (String) ids.get(i));
                if (row != null) output.add(row);
            }
            return output;
        });
    }
}
