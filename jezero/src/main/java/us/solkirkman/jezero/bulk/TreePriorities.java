/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;

/** Tier discovery and candidate-scoped verification for a prioritized tree search. */
final class TreePriorities {
    private static final long UNMARKED = -1;
    private static final int MATCH_PAGE_BYTES = 256 * 1024;

    private TreePriorities() {}

    record Selection(Map<String, Object> tree, List<Map<String, Object>> parts, List<Long> tiers) {}

    static Selection parse(Map<String, Object> tree) {
        if (!hasPriority(tree)) return null;
        var parts = new ArrayList<Map<String, Object>>();
        var explicit = new TreeSet<Long>();
        var clean = strip(tree, "", "", false, false, null, parts, explicit);
        if (explicit.isEmpty()) return null;
        var tiers = new ArrayList<>(explicit);
        if (parts.stream().anyMatch(part -> tier(part) == UNMARKED)) tiers.add(UNMARKED);
        return new Selection(clean, parts, tiers);
    }

    private static boolean hasPriority(Map<String, Object> tree) {
        if (tree.containsKey("priority")) return true;
        for (var child : objects(tree.getOrDefault("children", List.of())))
            if (hasPriority(child)) return true;
        for (var branch : objects(tree.getOrDefault("branches", List.of())))
            if (branch.containsKey("priority") || branch.get("tree") instanceof Map<?, ?>
                    && hasPriority(obj(branch.get("tree")))) return true;
        return false;
    }

    private static Map<String, Object> strip(
            Map<String, Object> tree, String path, String display, boolean optional, boolean blocked,
            Object branchPriority, List<Map<String, Object>> parts, Set<Long> explicit) {
        var clean = new LinkedHashMap<>(tree);
        long tier = UNMARKED;
        boolean marked = tree.containsKey("priority") || branchPriority != null;
        if (marked) {
            if (!optional || blocked) fail("INVALID_REQUEST",
                    "priority requires a positive child of match:any outside marked or excluded branches: " + display);
            if (tree.containsKey("priority") && branchPriority != null)
                fail("INVALID_REQUEST", "Use one priority per branch: " + display);
            Object value = branchPriority == null ? clean.remove("priority") : branchPriority;
            if (!(value instanceof Integer || value instanceof Long) || ((Number) value).longValue() < 1)
                fail("INVALID_REQUEST", "priority must be a positive integer: " + display);
            tier = ((Number) value).longValue();
            explicit.add(tier);
        }
        if (optional && !blocked) parts.add(m("path", path, "display", display, "tier", tier));
        boolean any = "any".equals(clean.get("match"));
        if (clean.containsKey("children")) {
            var children = new ArrayList<Map<String, Object>>();
            for (var child : objects(clean.get("children"))) {
                String at = path + "/children/" + children.size();
                children.add(strip(child, at, at, any, blocked || marked, null, parts, explicit));
            }
            clean.put("children", children);
        }
        if (clean.containsKey("branches")) {
            var branches = new ArrayList<Map<String, Object>>();
            for (var original : objects(clean.get("branches"))) {
                var branch = new LinkedHashMap<>(original);
                String at = path + "/branches/" + branches.size();
                boolean excluded = Boolean.TRUE.equals(branch.get("exclude"));
                if (branch.containsKey("priority") && branch.get("priority") == null)
                    fail("INVALID_REQUEST", "priority must be a positive integer: " + at);
                Object priority = branch.remove("priority");
                String displayPath = priority == null ? at + "/tree" : at;
                branch.put("tree", strip(obj(branch.get("tree")), at + "/tree", displayPath, any,
                        blocked || marked || excluded, priority, parts, explicit));
                branches.add(branch);
            }
            clean.put("branches", branches);
        }
        return clean;
    }

    static Map<String, Object> prepare(BulkGraph.Reader reader, Map<String, Object> request, Set<String> roles,
                                         OfflineThesaurus thesaurus, boolean mayWrite, Selection selection) {
        var input = new LinkedHashMap<>(request);
        input.put("search_tree", selection.tree());
        var alternatives = m();
        var state = TreeSearch.prepareUnranked(reader, input, roles, thesaurus, mayWrite, alternatives);
        state.put("tree_matcher_version", TreeSearch.PRIORITY_MATCHER_VERSION);
        state.remove("tree_plan");
        state.remove("phrase_matches");
        boolean compare = mayWrite && booleanOption(request, PhraseParents.OPTION, true);
        if (compare) state.put("phrase_matches", m());
        var programs = new ArrayList<Map<String, Object>>();
        // A contrast program inherits the priority at the substituted occurrence.
        programs.add(m("tree", selection.tree()));
        for (var variant : objects(alternatives.get("variants"))) {
            var evidence = obj(variant.get("evidence"));
            programs.add(m("tree", substitute(selection.tree(), "", text(evidence, "path"),
                    text(evidence, "to_concept_id")), "contrast", evidence));
        }
        state.put("priorities", m("parts", selection.parts(), "tiers", selection.tiers(),
                "roles", List.copyOf(roles), "programs", programs, "dictionary", alternatives.get("dictionary"),
                "tier_index", 0, "compare", compare));
        return state;
    }

    private static long tier(Map<String, Object> part) { return ((Number) part.get("tier")).longValue(); }

    private static int position(Map<String, Object> state, String key) {
        return ((Number) state.getOrDefault(key, 0)).intValue();
    }

    private static boolean atOrBelow(String ancestor, String target) {
        return ancestor.equals(target) || target.startsWith(ancestor + "/");
    }

    private static Map<String, Object> substitute(Map<String, Object> tree, String path,
                                                  String target, String concept) {
        var copy = new LinkedHashMap<>(tree);
        if (path.equals(target)) copy.put("concept_id", concept);
        else rewriteArms(copy, path, List.of(target), false, false,
                (arm, child) -> substitute(arm, child, target, concept));
        return copy;
    }

    private static Map<String, Object> focus(Map<String, Object> tree, String path, List<String> targets,
                                             boolean spine) {
        var copy = new LinkedHashMap<>(tree);
        if (targets.stream().anyMatch(t -> !t.equals(path) && atOrBelow(path, t)))
            rewriteArms(copy, path, targets, spine, (arm, child) -> focus(arm, child, targets, spine));
        return copy;
    }

    @FunctionalInterface
    private interface Rewrite { Map<String, Object> arm(Map<String, Object> tree, String path); }

    private static void rewriteArms(Map<String, Object> group, String path, List<String> targets, boolean spine,
                                    Rewrite rewrite) {
        // A substitution alone keeps the complete Boolean program. A focus makes
        // the selected optional occurrences necessary at their original landing.
        rewriteArms(group, path, targets, spine, true, rewrite);
    }

    private static void rewriteArms(Map<String, Object> group, String path, List<String> targets, boolean spine,
                                    boolean select, Rewrite rewrite) {
        boolean any = "any".equals(group.get("match"));
        int positives = 0;
        for (String key : List.of("children", "branches")) {
            boolean typed = "branches".equals(key);
            if (!group.containsKey(key)) continue;
            var kept = new ArrayList<Map<String, Object>>();
            int index = 0;
            for (var arm : objects(group.get(key))) {
                String at = path + "/" + key + "/" + index++ + (typed ? "/tree" : "");
                boolean needed = targets.stream().anyMatch(t -> atOrBelow(at, t));
                boolean excluded = typed && Boolean.TRUE.equals(arm.get("exclude"));
                if (select && !needed && (spine || any && !excluded)) continue;
                Map<String, Object> child = typed ? obj(arm.get("tree")) : arm;
                if (needed) child = rewrite.arm(child, at);
                if (typed) {
                    var wrapper = new LinkedHashMap<>(arm);
                    wrapper.put("tree", child);
                    kept.add(wrapper);
                } else kept.add(child);
                if (!excluded) positives++;
            }
            if (kept.isEmpty()) group.remove(key);
            else group.put(key, kept);
        }
        if (select && any && positives > 1) group.put("match", "all");
    }

    static void advance(BulkGraph graph, Map<String, Object> state, int work, int pageBytes,
                        long deadline, int parallelism) {
        var priorities = obj(state.get("priorities"));
        if (((Number) state.get("max_roots")).longValue() == 0) {
            state.remove("priorities");
            state.put("stop_reason", "max_roots");
            state.put("search_complete", true);
            return;
        }
        while (!deadlineReached(deadline)) {
            var tiers = list(priorities.get("tiers"));
            long chosen = ((Number) tiers.get(position(priorities, "tier_index"))).longValue();
            if (!priorities.containsKey("candidates"))
                discover(graph, state, priorities, chosen, work, deadline, parallelism);
            if (!priorities.containsKey("candidates")) return;
            verify(graph, state, priorities, chosen, work, deadline);
            if (position(priorities, "candidate_index") < list(priorities.get("candidates")).size()) return;
            var results = obj(priorities.getOrDefault("verified", m()));
            if (!results.isEmpty() || position(priorities, "tier_index") + 1 == tiers.size()
                    || Boolean.TRUE.equals(state.get("incomplete_observation"))) {
                finish(state, results);
                TreeSearch.advanceUnranked(graph, state, work, pageBytes, deadline, deadline, parallelism);
                return;
            }
            priorities.put("tier_index", position(priorities, "tier_index") + 1);
            for (String key : List.of("candidates", "candidate_index", "discovery", "discovered", "discovery_index"))
                priorities.remove(key);
        }
    }

    private static void discover(BulkGraph graph, Map<String, Object> state, Map<String, Object> progress,
                                  long chosen, int work, long deadline, int parallelism) {
        var jobs = objects(progress.computeIfAbsent("discovery", ignored -> {
            var unique = new LinkedHashMap<String, Object>();
            var parts = objects(progress.get("parts")).stream().filter(p -> tier(p) == chosen).toList();
            for (var program : objects(progress.get("programs"))) {
                var tree = obj(program.get("tree"));
                for (var part : parts) {
                    var focused = focus(tree, "", List.of(text(part, "path")), true);
                    boolean normal = !program.containsKey("contrast");
                    unique.putIfAbsent(hash(List.of(focused, normal)), m("tree", focused, "normal", normal));
                }
            }
            return new ArrayList<>(unique.values());
        }));
        var discovered = obj(progress.computeIfAbsent("discovered", ignored -> m()));
        while (position(progress, "discovery_index") < jobs.size() && !deadlineReached(deadline)) {
            var job = jobs.get(position(progress, "discovery_index"));
            var task = task(state, progress, obj(job.get("tree")), Boolean.TRUE.equals(job.get("normal")), false);
            TreeSearch.advanceUnranked(graph, task, work, MATCH_PAGE_BYTES, deadline, deadline, parallelism);
            for (var row : objects(task.get("records"))) discovered.put(text(row, "source_id"), true);
            if (!settled(state, progress, task)) return;
            progress.put("discovery_index", position(progress, "discovery_index") + 1);
        }
        if (position(progress, "discovery_index") == jobs.size()) {
            progress.put("candidates", new ArrayList<>(new TreeSet<>(discovered.keySet())));
            progress.remove("discovery");
            progress.remove("discovered");
        }
    }

    private static Map<String, Object> task(Map<String, Object> state, Map<String, Object> progress,
                                            Map<String, Object> query, boolean normal, boolean compare) {
        return obj(progress.computeIfAbsent("task", ignored -> TreeSearch.priorityPlan(state, query,
                new LinkedHashSet<>(list(progress.get("roles")).stream().map(String.class::cast).toList()),
                normal ? obj(progress.get("dictionary")) : m(), compare)));
    }

    private static boolean settled(Map<String, Object> state, Map<String, Object> progress,
                                    Map<String, Object> task) {
        task.put("records", new ArrayList<>());
        if (Boolean.TRUE.equals(task.get("incomplete_observation"))) state.put("incomplete_observation", true);
        if (!Boolean.TRUE.equals(task.get("search_complete"))) return false;
        progress.remove("task");
        return true;
    }

    private static void verify(BulkGraph graph, Map<String, Object> state, Map<String, Object> progress,
                               long chosen, int work, long deadline) {
        graph.readBooleanTopology(reader -> {
            SearchReads.verifyVersion(reader, state);
            var candidates = list(progress.get("candidates"));
            int at = position(progress, "candidate_index");
            int remaining = work;
            while (at < candidates.size() && remaining > 0 && !deadlineReached(deadline)
                    && !reader.recallSliceFull()) {
                String root = (String) candidates.get(at);
                var candidate = obj(progress.computeIfAbsent("candidate", ignored -> m()));
                var scope = TreeCandidateScope.prepare(reader, candidate, root, remaining, deadline);
                if (scope == null) return null;
                if (!score(state, progress, candidate, scope, root, chosen, work, deadline)) return null;
                if (candidate.containsKey("normal") || candidate.containsKey("contrast")) {
                    var results = obj(progress.computeIfAbsent("verified", ignored -> m()));
                    candidate.remove("scope");
                    results.put(root, candidate);
                }
                progress.remove("candidate");
                progress.put("candidate_index", ++at);
                remaining--;
            }
            return null;
        });
    }

    private static boolean score(Map<String, Object> state, Map<String, Object> progress,
                                  Map<String, Object> candidate, TreeCandidateScope scope, String root,
                                  long chosen, int work, long deadline) {
        var tiers = list(progress.get("tiers"));
        var parts = objects(progress.get("parts"));
        var programs = objects(progress.get("programs"));
        int programIndex = position(candidate, "program_index");
        while (programIndex < programs.size() && !deadlineReached(deadline) && !scope.full()) {
            var program = programs.get(programIndex);
            boolean normal = !program.containsKey("contrast");
            var tree = obj(program.get("tree"));
            var hits = obj(candidate.computeIfAbsent("part_hits", ignored -> m()));
            int partIndex = position(candidate, "part_index");
            while (partIndex < parts.size() && !deadlineReached(deadline) && !scope.full()) {
                var part = parts.get(partIndex);
                var focus = new ArrayList<>(List.of(text(part, "path")));
                if (!normal) focus.add(text(obj(program.get("contrast")), "path"));
                var focused = focus(tree, "", focus, false);
                if (TreeCandidateScope.simpleRootTerm(focused)) {
                    var probe = obj(candidate.computeIfAbsent("term_probe", ignored -> m()));
                    var anchor = objects(focused.get("children")).getFirst();
                    Boolean matched = scope.matchesTerm(state, probe, anchor,
                            normal ? obj(progress.get("dictionary")) : m(), work, deadline);
                    if (matched == null) return false;
                    if (matched) hits.put(Integer.toString(partIndex), m("witnesses", m(root, true), "phrases", m()));
                    candidate.remove("term_probe");
                } else {
                    var sub = task(state, progress, focused, normal, normal && Boolean.TRUE.equals(progress.get("compare")));
                    TreeSearch.advanceUnranked(scope, sub, work, MATCH_PAGE_BYTES, deadline, deadline, 1);
                    if (!settled(state, progress, sub)) return false;
                    if (obj(sub.get("roots")).containsKey(root))
                        hits.put(Integer.toString(partIndex), m("witnesses", obj(sub.get("roots")).get(root),
                                "phrases", obj(sub.getOrDefault("phrase_matches", m())).getOrDefault(root, m())));
                }
                candidate.put("part_index", ++partIndex);
            }
            if (partIndex < parts.size()) return false;
            var vector = new ArrayList<>(Collections.nCopies(tiers.size(), 0));
            var explanation = new ArrayList<Map<String, Object>>();
            var matches = m();
            var phrases = obj(candidate.computeIfAbsent("phrases", ignored -> m()));
            for (int i = 0; i < parts.size(); i++) {
                if (!hits.containsKey(Integer.toString(i))) continue;
                var part = parts.get(i);
                var hit = obj(hits.get(Integer.toString(i)));
                int level = indexOfTier(tiers, tier(part));
                vector.set(level, vector.get(level) + 1);
                if (tier(part) != UNMARKED)
                    explanation.add(m("path", text(part, "display"), "priority", tier(part)));
                matches.putAll(obj(hit.get("witnesses")));
            }
            if (vector.get(indexOfTier(tiers, chosen)) > 0) {
                String stream = normal ? "normal" : "contrast";
                var best = obj(candidate.getOrDefault(stream, m()));
                if (best.isEmpty() || compare(vector, list(best.get("score"))) < 0)
                    candidate.put(stream, m("score", vector, "explanation", explanation));
                obj(candidate.computeIfAbsent("matches", ignored -> m())).putAll(matches);
                if (normal) mergePhrases(phrases, hits.values());
                else {
                    var edge = obj(program.get("contrast"));
                    obj(candidate.computeIfAbsent("evidence", ignored -> m())).put(hash(edge), edge);
                }
            }
            candidate.remove("part_hits");
            candidate.remove("part_index");
            candidate.put("program_index", ++programIndex);
        }
        return programIndex == programs.size();
    }

    private static int indexOfTier(List<Object> tiers, long tier) {
        for (int i = 0; i < tiers.size(); i++)
            if (((Number) tiers.get(i)).longValue() == tier) return i;
        throw new IllegalStateException("Priority tier missing");
    }

    private static void mergePhrases(Map<String, Object> phrases, Collection<Object> hits) {
        for (Object value : hits)
            obj(obj(value).get("phrases")).forEach((group, nodes) -> {
                var collected = list(phrases.computeIfAbsent(group, ignored -> new ArrayList<>()));
                for (Object node : list(nodes)) if (!collected.contains(node)) collected.add(node);
            });
    }

    private static int compare(List<?> left, List<?> right) {
        for (int i = 0; i < left.size(); i++) {
            int order = Integer.compare(((Number) right.get(i)).intValue(), ((Number) left.get(i)).intValue());
            if (order != 0) return order;
        }
        return 0;
    }

    private static void finish(Map<String, Object> state, Map<String, Object> results) {
        var entries = m();
        var normal = new ArrayList<String>();
        var contrast = new ArrayList<String>();
        results.forEach((id, value) -> {
            var row = obj(value);
            var entry = m("matches", row.get("matches"), "evidence", row.getOrDefault("evidence", m()));
            for (var stream : List.of("normal", "contrast")) {
                if (!row.containsKey(stream)) continue;
                entry.put(stream, true);
                entry.put(stream + "_priorities", obj(row.get(stream)).get("explanation"));
                ("normal".equals(stream) ? normal : contrast).add(id);
            }
            if (row.containsKey("normal") && state.containsKey("phrase_matches")) {
                obj(state.get("phrase_matches")).put(id, row.get("phrases"));
                obj(state.computeIfAbsent("phrase_normal_roots", ignored -> m())).put(id, true);
            }
            entries.put(id, entry);
        });
        sort(normal, results, "normal");
        sort(contrast, results, "contrast");
        state.put("ready_results", m("entries", entries, "normal", normal, "contrast", contrast,
                "pending", entries.size()));
        state.put("traversal_complete", true);
        state.remove("priorities");
    }

    private static void sort(List<String> ids, Map<String, Object> results, String stream) {
        ids.sort((left, right) -> {
            int order = compare(list(obj(obj(results.get(left)).get(stream)).get("score")),
                    list(obj(obj(results.get(right)).get(stream)).get("score")));
            return order == 0 ? left.compareTo(right) : order;
        });
    }
}
