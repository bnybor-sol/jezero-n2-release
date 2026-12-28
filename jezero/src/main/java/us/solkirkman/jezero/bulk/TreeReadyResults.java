/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.*;
import us.solkirkman.jezero.json.Json;

/** Queues verified matches and freezes each emitted result's provenance for cursor replay. */
final class TreeReadyResults {
    private record Hit(String id, boolean ordinary) {}

    private final Map<String, Object> state;
    private final Map<String, Object> progress;
    private final Map<String, Object> entries;
    private final Deque<String> normal;
    private final Deque<String> contrast;
    private final Set<String> updates;
    private final Map<String, List<Map<String, Object>>> variants = new HashMap<>();
    private final Set<String> pendingContrastProjections;
    private final String normalProjection;
    private final long maximumRoots;
    private int pending;
    private boolean preferNormal;
    private boolean normalProjectionPending;

    TreeReadyResults(Map<String, Object> state) {
        this.state = state;
        var plan = obj(state.getOrDefault("tree_plan", m()));
        normalProjection = (String) plan.getOrDefault("ordinary", "");
        for (var variant : objects(plan.getOrDefault("variants", List.of())))
            variants.computeIfAbsent(text(variant, "projection"), ignored -> new ArrayList<>())
                    .add(obj(variant.get("evidence")));
        var tasks = obj(plan.getOrDefault("tasks", m()));
        normalProjectionPending = tasks.containsKey(normalProjection);
        pendingContrastProjections = new HashSet<>(variants.keySet());
        pendingContrastProjections.retainAll(tasks.keySet());
        progress = obj(state.computeIfAbsent("ready_results", ignored -> m("entries", m(), "pending", 0)));
        entries = obj(progress.get("entries"));
        normal = new ArrayDeque<>(ids("normal"));
        contrast = new ArrayDeque<>(ids("contrast"));
        updates = new LinkedHashSet<>(ids("updates"));
        pending = ((Number) progress.get("pending")).intValue();
        preferNormal = !Boolean.FALSE.equals(progress.get("prefer_normal"));
        maximumRoots = ((Number) state.get("max_roots")).longValue();
    }

    private List<String> ids(String field) {
        return list(progress.getOrDefault(field, List.of())).stream().map(String.class::cast).toList();
    }

    synchronized boolean needsMatches() {
        return position() < maximumRoots
                && ((long) position() + pending < maximumRoots || next() == null);
    }

    boolean hasDeliverable() {
        return next() != null || !updates.isEmpty();
    }

    synchronized void finishProjection(String id) {
        if (normalProjection.equals(id)) normalProjectionPending = false;
        pendingContrastProjections.remove(id);
    }

    synchronized void offer(String projection, String id, Set<String> witnesses) {
        if (!entries.containsKey(id)) {
            entries.put(id, m("matches", m(), "evidence", m()));
            pending++;
        }
        var entry = obj(entries.get(id));
        if (Boolean.TRUE.equals(entry.get("discarded"))) return;

        boolean changed = false;
        var matches = obj(entry.get("matches"));
        for (String witness : witnesses) changed |= matches.putIfAbsent(witness, true) == null;
        if (normalProjection.equals(projection) && entry.putIfAbsent("normal", true) == null) {
            if (state.containsKey("phrase_matches"))
                obj(state.computeIfAbsent("phrase_normal_roots", ignored -> m())).put(id, true);
            if (!emitted(id)) normal.addLast(id);
            changed = true;
        }
        var origins = variants.get(projection);
        if (origins != null) {
            if (entry.putIfAbsent("contrast", true) == null) {
                if (!emitted(id)) contrast.addLast(id);
                changed = true;
            }
            var evidence = obj(entry.get("evidence"));
            for (var substitution : origins)
                changed |= evidence.putIfAbsent(hash(substitution), substitution) == null;
        }
        if (changed && emitted(id)) updates.add(id);
    }

    private int position() {
        return ((Number) state.get("position")).intValue();
    }

    private boolean emitted(String id) {
        return obj(state.get("origins")).containsKey(id);
    }

    private String peek(Deque<String> queue) {
        while (!queue.isEmpty()) {
            String id = queue.getFirst();
            var entry = obj(entries.get(id));
            if (!emitted(id) && !Boolean.TRUE.equals(entry.get("discarded"))) return id;
            queue.removeFirst();
        }
        return null;
    }

    private Hit next() {
        String id = peek(preferNormal ? normal : contrast);
        if (id != null) return new Hit(id, preferNormal);
        boolean waiting = preferNormal ? normalProjectionPending : !pendingContrastProjections.isEmpty();
        if (waiting) return null;
        id = peek(preferNormal ? contrast : normal);
        return id == null ? null : new Hit(id, !preferNormal);
    }

    private void consume(Hit hit) {
        (hit.ordinary() ? normal : contrast).removeFirst();
        pending--;
    }

    private static Map<String, Object> provenance(Map<String, Object> entry) {
        var streams = new ArrayList<String>(2);
        if (Boolean.TRUE.equals(entry.get("normal"))) streams.add("normal");
        if (Boolean.TRUE.equals(entry.get("contrast"))) streams.add("contrast");
        var origin = m("streams", streams);
        var evidence = obj(entry.get("evidence"));
        if (!evidence.isEmpty()) origin.put("antonym_substitutions", new ArrayList<>(evidence.values()));
        return origin;
    }

    void deliver(BulkGraph.Reader reader, int work, int pageBytes, long deadline) {
        var ids = list(state.get("result_ids"));
        var rows = list(state.get("records"));
        var changes = new ArrayList<Map<String, Object>>();
        state.put("page_provenance_updates", changes);
        int bytes = 4; // Both arrays have brackets.
        long delivered = ((Number) state.getOrDefault("delivered_bytes", 0)).longValue();
        long maximumBytes = ((Number) state.get("max_bytes")).longValue();
        while (position() < maximumRoots && work > 0 && !deadlineReached(deadline)
                && !reader.recallSliceFull()) {
            var hit = next();
            if (hit == null) break;

            var entry = obj(entries.get(hit.id()));
            var matches = obj(entry.get("matches"));
            var origins = provenance(entry);
            origins.put("stream", hit.ordinary() ? "normal" : "contrast");
            String priorities = hit.ordinary() ? "normal_priorities" : "contrast_priorities";
            if (entry.containsKey(priorities)) origins.put("matched_priority_parts", entry.get(priorities));
            var row = TreeSearch.row(reader, state, hit.id(), matches, origins);
            work--;
            if (row == null) {
                consume(hit);
                entry.put("discarded", true);
                continue;
            }
            long textBytes = Boolean.TRUE.equals(state.get("priority_candidate_rows"))
                    ? 0 : Json.utf8Length(text(row, "text"));
            if (textBytes > maximumBytes - delivered) {
                stop("max_bytes", true);
                break;
            }
            int size = Json.bytes(row);
            if (size + 4 > pageBytes)
                fail("RESULT_TOO_LARGE", "One source and its matched root IDs exceed the response budget");
            int extra = size + (rows.isEmpty() ? 0 : 1);
            if (bytes + extra > pageBytes) break;

            consume(hit);
            obj(state.get("roots")).put(hit.id(), new LinkedHashMap<>(matches));
            obj(state.get("origins")).put(hit.id(), origins);
            ids.add(hit.id());
            state.put("position", ids.size());
            preferNormal = !hit.ordinary();
            rows.add(row);
            delivered += textBytes;
            bytes += extra;
        }
        state.put("delivered_bytes", delivered);

        boolean knownMore = pending > 0 || Boolean.TRUE.equals(progress.get("additional_matches"));
        if (position() >= maximumRoots && (knownMore || state.containsKey("tree_plan")))
            stop("max_roots", knownMore ? Boolean.TRUE : null);

        var iterator = updates.iterator();
        while (iterator.hasNext()) {
            String id = iterator.next();
            var entry = obj(entries.get(id));
            var change = provenance(entry);
            change.put("source_id", id);
            change.put("matched_root_ids", new ArrayList<>(new TreeSet<>(obj(entry.get("matches")).keySet())));
            int size = Json.bytes(change);
            if (size + 4 > pageBytes)
                fail("RESULT_TOO_LARGE", "One source provenance update exceeds the response budget");
            int extra = size + (changes.isEmpty() ? 0 : 1);
            if (bytes + extra > pageBytes) break;
            changes.add(change);
            bytes += extra;
            iterator.remove();
        }

        boolean complete = !state.containsKey("tree_plan") && pending == 0 && updates.isEmpty();
        state.put("search_complete", complete);
        if (complete) {
            if ("none".equals(state.getOrDefault("stop_reason", "none"))) state.put("more_available", false);
            state.remove("ready_results");
        } else {
            progress.put("normal", new ArrayList<>(normal));
            progress.put("contrast", new ArrayList<>(contrast));
            progress.put("updates", new ArrayList<>(updates));
            progress.put("pending", pending);
            progress.put("prefer_normal", preferNormal);
        }
    }

    private void stop(String reason, Boolean moreAvailable) {
        state.remove("tree_plan");
        state.put("stop_reason", reason);
        state.put("more_available", moreAvailable);
        pending = 0;
        normal.clear();
        contrast.clear();
    }
}
