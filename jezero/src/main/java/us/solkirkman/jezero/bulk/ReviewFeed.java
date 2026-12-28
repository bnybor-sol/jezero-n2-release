/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Origin projection and receiving work queue. Each owner exports its own changes; only the
 * receiving graph's review witnesses can retire its work.
 */
final class ReviewFeed implements AutoCloseable {
    private final ReviewIndex index;
    private final ManagedGraph graph;
    private final BulkJournal journal;
    private final SemanticMaintenance maintenance;
    private final Namespaces ns;
    private final int pageSize, responseBytes;
    private final ExecutorService workers =
            Executors.newSingleThreadExecutor(
                    Thread.ofPlatform().daemon().name("n2-review-index").factory());
    private volatile boolean closed;
    private boolean running;
    private String error;

    ReviewFeed(
            Path directory,
            ManagedGraph graph,
            BulkJournal journal,
            Namespaces ns,
            SemanticMaintenance maintenance,
            int visits,
            int responseBytes) {
        index = new ReviewIndex(directory);
        this.graph = graph;
        this.journal = journal;
        this.ns = ns;
        this.maintenance = maintenance;
        this.pageSize = Math.min(visits, 512);
        this.responseBytes = responseBytes;
    }

    // Mark dirtiness before publishing graph facts.
    void beforeCommit(ManagedGraph.Write write, Set<String> affectedRoots) {
        var request = obj(write.state.get("request"));
        String tool = text(write.state, "tool");
        var roots = new HashSet<String>();
        if (tool.equals("insert_source_trees")) {
            for (var tree : objects(request.get("trees")))
                roots.add(SourceIdentity.root(tree));
        } else if (INGEST.equals(tool)) {
            var outcome = obj(write.state.get("outcome"));
            if (!Boolean.TRUE.equals(outcome.get("reused"))) roots.add(text(outcome, "source_id"));
        } else if (tool.equals("bind_source_concepts") && !affectedRoots.isEmpty()) {
            roots.addAll(affectedRoots);
        } else if (tool.equals("bind_source_concepts")) {
            // Recovery of units staged before publication recorded affected roots.
            var assignments = objects(request.get("assignments"));
            for (int i = 0; i < assignments.size(); i += 32) {
                var chunk = assignments.subList(i, Math.min(assignments.size(), i + 32));
                graph.readLocal(
                        true,
                        r -> {
                            for (var a : chunk) {
                                var node =
                                        require(
                                                r,
                                                text(a, "source_id"),
                                                "source_root",
                                                "source_branch",
                                                "source_leaf");
                                roots.add(SourceLifecycle.root(r, node));
                            }
                            return null;
                        });
            }
        } else if (tool.equals(SemanticMaintenance.REVIEW)) {
            boolean annotated =
                    objects(request.get("assertions")).stream()
                            .anyMatch(SourceAnnotations::assertion);
            write.recallRoots = annotated ? Set.of(text(request, "source_id")) : Set.of();
            if (SourceAnnotations.contentReview(request)) return;
            index.dirty(
                    List.of(text(request, "source_id")), text(request, "expected_review_revision"));
            return;
        }
        write.recallRoots = Set.copyOf(roots);
        if (!roots.isEmpty()) index.dirty(roots, "");
    }

    void afterCommit(ManagedGraph.Write write) {
        if (SemanticMaintenance.REVIEW.equals(write.state.get("tool"))) {
            var request = obj(write.state.get("request"));
            if (SourceAnnotations.contentReview(request)) return;
            index.completed(text(request, "source_id"), text(request, "expected_review_revision"));
        }
    }

    boolean scanSeededRoots(java.util.function.Consumer<List<String>> sink) {
        return index.scanSeededRoots(sink);
    }

    List<String> rootCandidates(String after, int limit) {
        var roots = index.rootCandidates(after, limit);
        if (roots == null) {
            start(true);
            fail("GRAPH_BUSY", "The exporting root inventory is being prepared");
        }
        return roots;
    }

    void invalidate() {
        index.invalidate();
    }

    private void start() {
        start(false);
    }

    private synchronized void start(boolean seedOnly) {
        if (error != null) {
            String last = error;
            error = null;
            fail("INDEX_UNAVAILABLE", last);
        }
        if (closed || running || (seedOnly ? index.seeded() : index.ready())) return;
        running = true;
        workers.submit(
                () ->
                        ns.run(
                                () -> {
                                    try {
                                        build(seedOnly);
                                    } catch (RuntimeException e) {
                                        synchronized (this) {
                                            if (!closed)
                                                error =
                                                        "Review projection failed: "
                                                                + e.getMessage();
                                        }
                                    } finally {
                                        synchronized (this) {
                                            running = false;
                                        }
                                    }
                                }));
    }

    private void build(boolean seedOnly) {
        String epoch = index.epoch();
        if (!index.seeded()) {
            graph.scanLocalRoots(
                    ids -> {
                        if (closed) throw new IllegalStateException("Closing");
                        index.seed(epoch, ids);
                    });
            index.seeded(epoch);
        }
        if (seedOnly) return;
        while (!closed && epoch.equals(index.epoch())) {
            var batch = index.dirtyBatch(32);
            if (batch.isEmpty()) break;
            for (var item : batch) {
                if (closed) return;
                var observed =
                        graph.readReviewProjection(
                                r -> {
                                    if (!item.review().isEmpty())
                                        return m(
                                                "rev",
                                                item.review(),
                                                "blocked",
                                                "",
                                                "done",
                                                r.node(
                                                                SemanticMaintenance.reviewId(
                                                                        item.root(), item.review()))
                                                        != null);
                                    try {
                                        var root =
                                                maintenance.tree(
                                                        r, item.root(), Long.MAX_VALUE, false);
                                        String rev = root == null ? "" : root.revision();
                                        return m(
                                                "rev",
                                                rev,
                                                "blocked",
                                                "",
                                                "done",
                                                root != null
                                                        && r.node(
                                                                        SemanticMaintenance
                                                                                .reviewId(
                                                                                        item.root(),
                                                                                        rev))
                                                                != null);
                                    } catch (Failure e) {
                                        if (!e.code.equals("WORK_LIMIT")
                                                && !e.code.equals("DEPTH_LIMIT")) throw e;
                                        return m("rev", "", "blocked", e.code, "done", false);
                                    }
                                });
                index.observed(
                        epoch,
                        item,
                        (String) observed.get("rev"),
                        (String) observed.get("blocked"),
                        Boolean.TRUE.equals(observed.get("done")));
            }
        }
    }

    Map<String, Object> export(long after, int limit) {
        start();
        return index.changes(after, limit);
    }

    Map<String, Object> list(Map<String, Object> request, String principal) {
        fields(request, "cursor");
        long after = 0;
        String expected = null;
        if (request.containsKey("cursor")) {
            var proof =
                    journal.decode(text(request, "cursor"), principal, SemanticMaintenance.LIST);
            var key = text(proof, "key");
            if (!key.startsWith("review-feed:"))
                fail("INVALID_CURSOR", "Restart the review listing");
            after = Long.parseLong(key.substring("review-feed:".length()));
            expected = text(proof, "selection");
        }
        start();
        final var view = graph.openEndpoint();
        var scopes = new ArrayList<String>();
        String selection;
        boolean ready;
        {
            String localEpoch = index.epoch();
            ready = index.ready();
            for (String origin : view == null ? Set.<String>of() : new TreeSet<>(view.origins().keySet())) {
                var header = view.reviewChanges(origin, 0, 0);
                String scope = origin + ":" + view.origins().get(origin) + ":" + text(header, "epoch");
                scopes.add(scope);
                long pos = index.position(scope);
                if (pos < ((Number) header.get("head")).longValue()) {
                    var page = view.reviewChanges(origin, pos, 128);
                    if (!Objects.equals(header.get("epoch"), page.get("epoch")))
                        fail("GRAPH_CHANGED", "Origin changed");
                    var changes = objects(page.get("changes"));
                    view.verify();
                    var reviewed =
                            graph.readLocal(
                                    true,
                                    r -> {
                                        var ids = new HashSet<String>();
                                        for (var row : changes) {
                                            String id = text(row, "source_id"),
                                                    rev = (String) row.get("review_revision");
                                            if (!Namespaces.owner(id).equals(origin))
                                                fail("INTEGRITY", "Invalid feed owner");
                                            if (!rev.isEmpty()
                                                    && r.node(
                                                                    SemanticMaintenance
                                                                            .reviewId(id, rev))
                                                            != null) ids.add(id);
                                        }
                                        return ids;
                                    });
                    index.consume(localEpoch, scope, pos, changes, reviewed);
                    pos = index.position(scope);
                }
                ready &=
                        Boolean.TRUE.equals(header.get("complete"))
                                && pos >= ((Number) header.get("head")).longValue();
            }
            selection =
                    hash(
                            m(
                                    "index",
                                    index.epoch(),
                                    "remote",
                                    view == null ? null : view.policyVersion(),
                                    "scope",
                                    scopes.isEmpty() ? null : scopes.size() == 1 ? scopes.getFirst() : scopes));
            if (expected != null && !expected.equals(selection))
                fail("GRAPH_CHANGED", "Restart the review listing");
            var rows = new ArrayList<Map<String, Object>>();
            var blocked = new ArrayList<Map<String, Object>>();
            boolean more = !ready;
            {
                var ordered = new TreeMap<Long, Map<String, Object>>();
                var lanes = new ArrayList<>(scopes);
                lanes.addFirst("local");
                for (String lane : lanes)
                    for (var row : index.pending(lane, after, pageSize + 1))
                        ordered.put(((Number) row.remove("ticket")).longValue(), row);
                int bytes = 0;
                for (var entry : ordered.entrySet()) {
                    var row = entry.getValue();
                    int size = us.solkirkman.jezero.json.Json.bytes(row) + 32;
                    if (rows.size() + blocked.size() >= pageSize
                            || bytes + size > responseBytes - 1024) {
                        more = true;
                        break;
                    }
                    bytes += size;
                    after = entry.getKey();
                    String reason = (String) row.remove("blocked");
                    if (reason.isEmpty()) rows.add(row);
                    else
                        blocked.add(
                                m(
                                        "source_id",
                                        row.get("source_id"),
                                        "code",
                                        reason,
                                        "message",
                                        "Root exceeds review inspection budget"));
                }
            }
            if (view != null) view.verify();
            var cursor =
                    more
                            ? journal.cursor(
                                    "review-feed:" + after,
                                    0,
                                    0,
                                    principal,
                                    SemanticMaintenance.LIST,
                                    selection,
                                    System.currentTimeMillis() + 3_600_000)
                            : null;
            var result =
                    m(
                            "contract",
                            CONTRACT,
                            "status",
                            "complete",
                            "records",
                            rows,
                            "cursor",
                            cursor);
            if (!blocked.isEmpty()) result.put("blocked_sources", blocked);
            return result;
        }
    }

    @Override
    public void close() {
        closed = true;
        workers.shutdown();
        workers.close();
        index.close();
    }
}
