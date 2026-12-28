/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;

/** Shared tree steps and durable progress for one authorized search. */
final class TreeSearchPlan {
    record Work(String id, Map<String, Object> task, Map<String, Object> step, Map<String, Object> inputs) {}

    private final Map<String, Object> tasks;
    private final Map<String, Object> matches;
    private final Map<String, Object> projected;
    private final Map<String, Object> consumers;
    private final Map<String, Object> phraseMatches;
    private final Map<String, Integer> missing = new HashMap<>();
    private final Map<String, List<String>> dependents = new HashMap<>();
    private final ArrayDeque<String> ready = new ArrayDeque<>();

    static Map<String, Object> prepare(TreeAlternatives.Plan alternatives,
                                        List<Map<String, Object>> graphOnly, int result) {
        var tasks = m();
        String ordinary = compile(tasks, alternatives.normal(), result, true);
        var variants = new ArrayList<Map<String, Object>>();
        for (var variant : alternatives.variants()) {
            String projection = compile(tasks, TreeAlternatives.substitute(graphOnly, variant), result, false);
            variants.add(m("projection", projection, "evidence", variant.get("evidence")));
        }

        var counts = m();
        for (Object task : tasks.values())
            for (String dependency : dependencies(definition(obj(task))))
                counts.merge(dependency, 1, (a, b) -> ((Number) a).intValue() + 1);
        return m("tasks", tasks, "consumers", counts, "matches", m(), "projected", m(),
                "ordinary", ordinary, "variants", variants);
    }

    private static String compile(Map<String, Object> tasks, List<Map<String, Object>> program, int result,
                                  boolean ordinary) {
        var addresses = new ArrayList<String>(program.size());
        for (var original : program) {
            var step = new LinkedHashMap<>(original);
            // Occurrence paths are used to report a substitution, not to match a concept.
            step.remove("path");
            step.remove("eligible");
            if (!ordinary) step.remove("observe_phrase");
            if (step.get("child") instanceof Number n) step.put("child", addresses.get(n.intValue()));
            if (step.get("source_seed_roots") instanceof Number n)
                step.put("source_seed_roots", addresses.get(n.intValue()));
            if (step.containsKey("branches")) {
                var branches = new ArrayList<Map<String, Object>>();
                for (var originalBranch : objects(step.get("branches"))) {
                    var branch = new LinkedHashMap<>(originalBranch);
                    branch.put("step", addresses.get(((Number) branch.get("step")).intValue()));
                    branches.add(branch);
                }
                step.put("branches", branches);
            }
            addresses.add(add(tasks, step));
        }
        return "phrase_roots".equals(program.get(result).get("kind")) ? addresses.get(result)
                : add(tasks, m("kind", "project", "child", addresses.get(result)));
    }

    private static String add(Map<String, Object> tasks, Map<String, Object> definition) {
        String id = hash(definition);
        tasks.putIfAbsent(id, m("definition", definition));
        return id;
    }

    TreeSearchPlan(Map<String, Object> state, Map<String, Object> phraseMatches) {
        tasks = obj(state.get("tasks"));
        matches = obj(state.get("matches"));
        projected = obj(state.get("projected"));
        consumers = obj(state.get("consumers"));
        this.phraseMatches = phraseMatches;
        tasks.forEach((id, task) -> {
            int outstanding = 0;
            for (String dependency : dependencies(definition(obj(task)))) {
                if (!matches.containsKey(dependency)) {
                    dependents.computeIfAbsent(dependency, ignored -> new ArrayList<>()).add(id);
                    outstanding++;
                }
            }
            missing.put(id, outstanding);
            if (outstanding == 0) ready.addLast(id);
        });
    }

    private static Map<String, Object> definition(Map<String, Object> task) {
        return obj(task.get("definition"));
    }

    private static Set<String> dependencies(Map<String, Object> step) {
        var inputs = new LinkedHashSet<String>();
        if (step.get("child") instanceof String child) inputs.add(child);
        if (step.get("source_seed_roots") instanceof String roots) inputs.add(roots);
        for (var branch : objects(step.getOrDefault("branches", List.of())))
            inputs.add(text(branch, "step"));
        return inputs;
    }

    int readyCount() {
        return ready.size();
    }

    boolean complete() {
        return tasks.isEmpty();
    }

    synchronized Work next() {
        String id = ready.pollFirst();
        if (id == null) return null;
        var task = obj(tasks.get(id));
        var step = definition(task);
        var inputs = m();
        for (String dependency : dependencies(step)) inputs.put(dependency, matches.get(dependency));
        return new Work(id, task, step, inputs);
    }

    synchronized void release(Work work, Map<String, Object> result, boolean finished) {
        if (!finished) {
            ready.addLast(work.id());
            return;
        }
        if (Set.of("project", "phrase_roots").contains(work.step().get("kind"))) {
            if (result != null) projected.put(work.id(), result);
        } else {
            matches.put(work.id(), result);
            if (Boolean.TRUE.equals(work.step().get("observe_phrase")))
                result.forEach((branch, match) -> {
                    var source = obj(match);
                    String root = text(source, "phrase_source_root");
                    // A disjunction can corroborate another hit only through a child they both matched.
                    observePhrase(root, branch, list(source.getOrDefault("phrase_matched_arms", List.of(work.id()))));
                });
        }
        tasks.remove(work.id());
        for (String dependency : dependencies(work.step())) {
            int left = ((Number) consumers.get(dependency)).intValue() - 1;
            if (left == 0) {
                consumers.remove(dependency);
                matches.remove(dependency);
            } else consumers.put(dependency, left);
        }
        for (String dependent : dependents.getOrDefault(work.id(), List.of()))
            if (missing.compute(dependent, (id, previous) -> previous - 1) == 0) ready.addLast(dependent);
    }

    synchronized void observePhrase(String root, String branch, Collection<?> groups) {
        var byGroup = obj(phraseMatches.computeIfAbsent(root, ignored -> m()));
        for (Object group : groups)
            list(byGroup.computeIfAbsent(group.toString(), ignored -> new ArrayList<>())).add(branch);
    }
}
