/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Rebuildable, view-fenced index of published roots and their distinct visible primary concepts.
 */
final class RecallCatalog implements AutoCloseable {
    private static final int PROJECTION_WINDOW = 128;
    private static final int WALK_WINDOW = 64;
    private final BulkGraph graph;
    private final Connection db;
    private final String view;
    private volatile String boundary;
    private final ReentrantLock catalogUpdate = new ReentrantLock();
    private volatile PublishedCorpus loaded;
    private final Set<String> dirtyCorpusRoots = new HashSet<>();
    final RecallOperands operands;
    private Walk walk;
    private final ExecutorService builder =
            Executors.newSingleThreadExecutor(
                    Thread.ofPlatform().daemon().name("n2-recall-bootstrap").factory());
    private ScheduledExecutorService maintenance;
    private volatile boolean closing;
    private Future<ManagedGraph.ColdFacts> bootstrap;
    private String projectedThrough = "";
    private String projectingThrough = "";
    private boolean fullProjectionWindow;

    private record PublishedCorpus(RecallScoring.Corpus corpus, String readVersion) {}

    private record Boundary(String revision, String local, String scope) {}
    private record Inventory(
            Boundary boundary,
            boolean peerOnly,
            List<String> roots,
            ManagedGraph.ColdFacts facts) {}

    private Future<Inventory> enumerating;
    private Future<Integer> filling;
    private record CompletedRoot(String id, boolean published, Map<String, String> bindings,
                                 List<Map<String, Object>> annotations) {}
    private ConcurrentLinkedQueue<CompletedRoot> completedWalks;
    private Boundary fillingBoundary;
    private boolean attemptedBootstrap;
    private volatile int projectedRoots;

    private boolean importColdFacts(String revision, long deadline) throws SQLException {
        if (!(graph instanceof ManagedGraph managed) || attemptedBootstrap) return true;
        // The embedded provider's native cold snapshot is one long storage read.
        // A long-lived worker uses bounded root walks so shutdown can finish normally.
        if (maintenance != null && graph.sourceWindow() == 1) return true;
        if (bootstrap == null) {
            var ns = Namespaces.current();
            List<String> selected = null;
            if (graph.sourceWindow() > 1) {
                var local = new ArrayList<String>();
                try (var scan = db.prepareStatement("SELECT root FROM roots WHERE facts IS NULL"
                        + " AND root>=? AND root<? AND length(root)=? AND root>? ORDER BY root LIMIT "
                        + PROJECTION_WINDOW)) {
                    scan.setString(1, ns.primary);
                    scan.setString(2, ns.primary + "g");
                    scan.setInt(3, ns.primary.length() + 64);
                    scan.setString(4, projectedThrough);
                    try (var rows = scan.executeQuery()) {
                        while (rows.next()) {
                            String root = rows.getString(1);
                            if (ns.owned(root)) local.add(root);
                        }
                    }
                }
                if (local.isEmpty()) {
                    projectedThrough = "";
                    attemptedBootstrap = true;
                    return true;
                }
                selected = List.copyOf(local);
                projectingThrough = selected.getLast();
                fullProjectionWindow = selected.size() == PROJECTION_WINDOW;
            }
            var targetRoots = selected;
            projectedRoots = 0;
            bootstrap = builder.submit(() -> ns.run(() -> managed.coldFacts(targetRoots,
                    count -> projectedRoots = count)));
        }

        ManagedGraph.ColdFacts cold;
        try {
            // A caller with time left in its work slice can wait for this projection.
            // Returning earlier would require a new request and another revision check.
            cold = bootstrap.get(Math.max(0, deadline - System.nanoTime()),
                    java.util.concurrent.TimeUnit.NANOSECONDS);
        } catch (java.util.concurrent.TimeoutException pending) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Cold index interrupted", e);
        } catch (java.util.concurrent.ExecutionException e) {
            bootstrap = null;
            if (e.getCause() instanceof Failure moved && "GRAPH_CHANGED".equals(moved.code))
                return false;
            attemptedBootstrap = true;
            System.getLogger(RecallCatalog.class.getName())
                    .log(
                            System.Logger.Level.WARNING,
                            "Cold projection unavailable; continuing bounded graph reads",
                            e.getCause());
            return true;
        }
        bootstrap = null;
        attemptedBootstrap = true;
        if (cold == null) return true;
        String local =
                graph.readBooleanTopology(
                        r -> {
                            fence(revision, r.revision());
                            return r.recallLocalRevision();
                        });
        var changed = managed.recallChanges(cold.revision(), local);
        if (changed == null) {
            attemptedBootstrap = false;
            return false;
        }
        try (var save =
                db.prepareStatement("UPDATE roots SET facts=? WHERE root=? AND facts IS NULL")) {
            int pending = 0;
            for (var entry : cold.roots().entrySet()) {
                if (changed.contains(entry.getKey())) continue;
                save.setString(1, Json.string(cold.data(entry.getKey())));
                save.setString(2, entry.getKey());
                save.addBatch();
                if (++pending == 256) {
                    save.executeBatch();
                    pending = 0;
                }
            }
            if (pending > 0) save.executeBatch();
            db.commit();
        }
        if (fullProjectionWindow) {
            // Defer individual wide or contested roots to the exact walker. Keep using
            // the cheaper native projection for subsequent independent root windows.
            projectedThrough = projectingThrough;
            attemptedBootstrap = false;
            return false;
        }
        projectedThrough = "";
        return true;
    }

    RecallCatalog(BulkGraph graph, Path directory, String view) {
        this.graph = graph;
        this.view = view;
        operands = new RecallOperands(directory, view);
        try {
            db =
                    DriverManager.getConnection(
                            "jdbc:sqlite:" + directory.resolve("recall-index-v3.sqlite"));
            try (var s = db.createStatement()) {
                s.execute("PRAGMA journal_mode=WAL");
                s.execute(
                        "CREATE TABLE IF NOT EXISTS fence(view TEXT NOT NULL,revision TEXT NOT NULL, local_revision TEXT NOT NULL,scope TEXT NOT NULL)");
                s.execute(
                        "CREATE TABLE IF NOT EXISTS roots(root TEXT PRIMARY KEY,facts TEXT) WITHOUT ROWID");
                s.execute("CREATE INDEX IF NOT EXISTS missing ON roots(root) WHERE facts IS NULL");
            }
            db.setAutoCommit(false);
        } catch (SQLException e) {
            throw new IllegalStateException("Opening recall index", e);
        }
    }

    private String current() {
        return graph.readBooleanTopology(BulkGraph.Reader::revision);
    }

    private Boundary observe(String revision) {
        return graph.readBooleanTopology(r -> {
            fence(revision, r.revision());
            return new Boundary(revision, r.recallLocalRevision(), r.recallScope());
        });
    }

    void startMaintenance(Namespaces ns) {
        maintenance = Executors.newSingleThreadScheduledExecutor(
                Thread.ofPlatform().daemon().name("n2-recall-maintenance").factory());
        maintenance.scheduleWithFixedDelay(() -> ns.run(this::maintain), 1, 1, TimeUnit.SECONDS);
    }

    private void maintain() {
        if (closing) return;
        try {
            if (graph instanceof ManagedGraph store) store.saveRecallHistory(false);
            String revision = current();
            if (!catalogUpdate.tryLock()) return;
            try {
                if (!closing && (loaded == null || !revision.equals(boundary) || !dirtyCorpusRoots.isEmpty()))
                    prepare(revision, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(150));
            } finally {
                catalogUpdate.unlock();
            }
        } catch (RuntimeException failure) {
            if (!closing && (!(failure instanceof Failure f)
                    || !Set.of("GRAPH_CHANGED", "GRAPH_BUSY", "GRAPH_UNAVAILABLE").contains(f.code)))
                System.getLogger(RecallCatalog.class.getName()).log(System.Logger.Level.DEBUG,
                        "Recall maintenance will retry", failure);
        }
    }

    private static void fence(String expected, String observed) {
        if (!expected.equals(observed))
            fail("GRAPH_CHANGED", "Visible graph changed during scored recall");
    }

    private boolean inventory(String revision, long deadline) throws SQLException {
        if (revision.equals(boundary)) return true;
        var coordinates = observe(revision);
        var managed = graph instanceof ManagedGraph store ? store : null;
        Set<String> dirty = null;
        boolean sameScope = false;
        try (var s =
                db.prepareStatement(
                        "SELECT revision,local_revision,scope FROM fence WHERE view=?")) {
            s.setString(1, view);
            try (var rows = s.executeQuery()) {
                if (rows.next()) {
                    sameScope = coordinates.scope().equals(rows.getString(3));
                    if (sameScope && revision.equals(rows.getString(1))) {
                        db.commit();
                        boundary = revision;
                        return true;
                    }
                    if (managed != null)
                        dirty = managed.recallChanges(rows.getString(2), coordinates.local());
                }
            }
        }
        if (dirty != null && sameScope) {
            markDirty(dirty);
            publishBoundary(coordinates);
            if (!dirty.isEmpty()) {
                if (loaded != null) {
                    dirtyCorpusRoots.addAll(dirty);
                    if (graph.sourceWindow() > 1) attemptedBootstrap = false;
                }
            }
            if (walk != null && dirty.contains(walk.root)) walk = null;
            boundary = revision;
            return true;
        }
        boolean peerOnly = dirty != null && managed.canRefreshPeerInventory();
        if (enumerating == null) {
            var ns = Namespaces.current();
            projectedRoots = 0;
            enumerating =
                    builder.submit(
                            () ->
                                    ns.run(
                                            () -> {
                                                var roots = new ArrayList<String>();
                                                ManagedGraph.ColdFacts facts = null;
                                                java.util.function.Consumer<List<String>> add = ids -> {
                                                    if (closing) throw new CancellationException();
                                                    roots.addAll(ids);
                                                };
                                                if (peerOnly) managed.scanPeerRoots(add);
                                                else if (managed != null)
                                                    facts =
                                                            managed.initialRecallRoots(
                                                                    add, count -> projectedRoots = count,
                                                                    maintenance == null);
                                                else graph.scanRecallRoots(add);
                                                return new Inventory(coordinates, peerOnly, roots, facts);
                                            }));
        }
        Inventory found;
        try {
            found = enumerating.get(waitNanos(deadline), TimeUnit.NANOSECONDS);
        } catch (TimeoutException pending) {
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted root inventory", e);
        } catch (ExecutionException e) {
            enumerating = null;
            if (e.getCause() instanceof Failure error) throw error;
            throw new IllegalStateException("Root inventory unavailable", e.getCause());
        }
        Set<String> changed =
                found.boundary().revision().equals(revision)
                        ? Set.of()
                        : managed != null
                                ? managed.recallChanges(found.boundary().local(), coordinates.local())
                                : null;
        if (!found.boundary().scope().equals(coordinates.scope()) || changed == null
                || found.peerOnly() && !peerOnly) {
            enumerating = null;
            return false;
        }
        loaded = null;
        dirtyCorpusRoots.clear();
        walk = null;
        attemptedBootstrap = false;
        if (found.peerOnly()) {
            retainLocalInventory(Namespaces.current().primary);
            markDirty(dirty);
        } else {
            try (var statement = db.createStatement()) {
                statement.executeUpdate("DELETE FROM roots");
            }
            if (bootstrap != null && graph.sourceWindow() > 1) bootstrap.cancel(true);
            bootstrap = null;
            projectedThrough = "";
        }
        markDirty(found.roots());
        markDirty(changed);
        fence(revision, current());
        publishBoundary(coordinates);
        boundary = revision;
        enumerating = null;
        if (found.facts() != null) bootstrap = CompletableFuture.completedFuture(found.facts());
        return true;
    }

    private void retainLocalInventory(String primary) throws SQLException {
        try (var remove = db.prepareStatement("DELETE FROM roots WHERE root NOT GLOB ? OR length(root)<>?");
                var clear = db.createStatement()) {
            remove.setString(1, primary + "*");
            remove.setInt(2, primary.length() + 64);
            remove.executeUpdate();
            clear.executeUpdate("UPDATE roots SET facts=NULL WHERE facts IS NOT NULL"
                    + " AND coalesce(json_extract(facts,'$.peer_independent'),0)=0");
        }
    }

    private void markDirty(Collection<String> roots) throws SQLException {
        try (var mark = db.prepareStatement("INSERT OR REPLACE INTO roots VALUES(?,NULL)")) {
            int batched = 0;
            for (String root : roots) {
                mark.setString(1, root);
                mark.addBatch();
                if (++batched % 256 == 0) mark.executeBatch();
            }
            if (batched % 256 != 0) mark.executeBatch();
        }
    }

    private void publishBoundary(Boundary coordinates) throws SQLException {
        try (var clear = db.createStatement();
                var tag = db.prepareStatement("INSERT INTO fence VALUES(?,?,?,?)")) {
            clear.executeUpdate("DELETE FROM fence");
            tag.setString(1, view);
            tag.setString(2, coordinates.revision());
            tag.setString(3, coordinates.local());
            tag.setString(4, coordinates.scope());
            tag.executeUpdate();
            db.commit();
        }
    }

    private static long waitNanos(long deadline) {
        return Math.clamp(deadline - System.nanoTime(), 0, TimeUnit.SECONDS.toNanos(1));
    }

    Map<String, Object> progress() {
        var result = m("phase", boundary == null ? "enumerating_roots" : "indexing_bindings",
                "projected_roots", projectedRoots);
        if (!catalogUpdate.tryLock()) return result;
        try {
            if (boundary != null) {
                try (var s = db.createStatement();
                     var counts = s.executeQuery("SELECT count(*),count(facts) FROM roots")) {
                    if (counts.next()) {
                        result.put("candidate_roots", counts.getInt(1));
                        result.put("indexed_roots", counts.getInt(2));
                        result.put("projected_roots", Math.min(counts.getInt(1),
                                Math.max(projectedRoots, counts.getInt(2)
                                        + (completedWalks == null ? 0 : completedWalks.size()))));
                    }
                } catch (SQLException e) {
                    throw new IllegalStateException("Reading recall catalog progress", e);
                }
            }
        } finally {
            catalogUpdate.unlock();
        }
        return result;
    }

    private boolean advanceMissingInBackground(String revision, long deadline) throws SQLException {
        if (filling != null && !revision.equals(fillingBoundary.revision())) {
            var now = observe(revision);
            var localChanges = graph instanceof ManagedGraph managed
                    ? managed.recallChanges(fillingBoundary.local(), now.local()) : null;
            filling.cancel(true);
            if (localChanges != null && fillingBoundary.scope().equals(now.scope())) {
                for (CompletedRoot root; (root = completedWalks.poll()) != null;)
                    if (!localChanges.contains(root.id())) saveRoot(root);
                db.commit();
            }
            clearFill();
        }
        if (filling == null) {
            var roots = new ArrayList<String>();
            try (var s = db.createStatement();
                 var rs = s.executeQuery("SELECT root FROM roots WHERE facts IS NULL ORDER BY root LIMIT " + WALK_WINDOW)) {
                while (rs.next()) roots.add(rs.getString(1));
            }
            if (roots.isEmpty() || walk != null) return true;
            var ns = Namespaces.current();
            var completed = new ConcurrentLinkedQueue<CompletedRoot>();
            var changed = new java.util.concurrent.atomic.AtomicBoolean();
            fillingBoundary = observe(revision);
            completedWalks = completed;
            filling = builder.submit(() -> {
                try (var workers = Executors.newFixedThreadPool(4)) {
                    var tasks = new ArrayList<Callable<Void>>();
                    for (String root : roots) tasks.add(() -> ns.run(() -> {
                        if (changed.get()) return null;
                        var current = new Walk(root);
                        try {
                            while (!current.complete()) {
                                if (changed.get() || Thread.currentThread().isInterrupted()) return null;
                                graph.readBooleanTopology(r -> {
                                    fence(revision, r.revision());
                                    current.advance(r, System.nanoTime() + 4_000_000_000L);
                                    return null;
                                });
                            }
                            completed.add(result(current));
                        } catch (Failure failure) {
                            if (!"GRAPH_CHANGED".equals(failure.code)) throw failure;
                            changed.set(true);
                        }
                        return null;
                    }));
                    for (var future : workers.invokeAll(tasks)) future.get();
                    return changed.get() ? WALK_WINDOW : roots.size();
                }
            });
        }
        Integer finished = null;
        try {
            finished = filling.get(waitNanos(deadline), TimeUnit.NANOSECONDS);
        } catch (TimeoutException pending) {
            // Publish finished roots while the rest of this slice is still running.
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Recall catalog fill interrupted", e);
        } catch (ExecutionException e) {
            clearFill();
            Throwable cause = e.getCause();
            if (cause instanceof ExecutionException nested) cause = nested.getCause();
            if (cause instanceof RuntimeException failure) throw failure;
            throw new IllegalStateException("Reading outstanding recall roots", cause);
        }
        if (!completedWalks.isEmpty()) {
            fence(revision, current());
            for (CompletedRoot root; (root = completedWalks.poll()) != null;) saveRoot(root);
            db.commit();
        }
        if (finished == null) return false;
        clearFill();
        return finished < WALK_WINDOW;
    }

    private void clearFill() {
        filling = null;
        completedWalks = null;
        fillingBoundary = null;
    }

    private static CompletedRoot result(Walk completed) {
        return new CompletedRoot(completed.root, completed.published, completed.bindings, completed.annotations);
    }

    private void saveRoot(CompletedRoot completed) throws SQLException {
        try (var save = db.prepareStatement(completed.published()
                ? "UPDATE roots SET facts=? WHERE root=?" : "DELETE FROM roots WHERE root=?")) {
            if (completed.published()) save.setString(1,
                    Json.string(m("bindings", completed.bindings(), "annotations", completed.annotations())));
            save.setString(completed.published() ? 2 : 1, completed.id());
            save.executeUpdate();
        }
    }

    static final class Walk {
        final String root;
        String wideParent;
        int siblingIndex;
        final ArrayDeque<String> queue = new ArrayDeque<>();
        final HashSet<String> visited = new HashSet<>();
        final List<Map<String, Object>> annotations = new ArrayList<>();
        final TreeMap<String, String> bindings = new TreeMap<>();
        boolean published = true;

        Walk(String root) {
            this.root = root;
            queue.add(root);
        }

        void advance(BulkGraph.Reader r, long deadline) {
            do {
                if (wideParent != null) {
                    String link = SourceIds.child("source_edge", wideParent, siblingIndex);
                    var stored = r.node(link);
                    if (stored == null) {
                        wideParent = null;
                        continue;
                    }
                    var up = r.edge(SourceIds.edge("out", wideParent, link));
                    if (up == null
                            || !wideParent.equals(up.get("out"))
                            || !link.equals(up.get("in"))
                            || sourceIndex(stored.get("source_index")) != siblingIndex)
                        fail("INTEGRITY", "Invalid source child position");
                    visitLink(r, wideParent, stored);
                    siblingIndex++;
                    continue;
                }
                String id = queue.removeFirst();
                if (!visited.add(id)) fail("INTEGRITY", "Repeated source node in recall inventory");
                var node = r.node(id);
                if (id.equals(root)) {
                    var marker = r.node(SourceIds.marker(root));
                    if (node == null
                            || marker == null
                            || !"complete".equals(marker.get("lifecycle"))
                            || !SourceIds.SCHEME.equals(node.get("n2_namespace"))
                            || !SourceIds.supported(marker.get("hash_scheme"))) {
                        published = false;
                        return;
                    }
                }
                if (Bindings.source(node) && !SourceIds.SCHEME.equals(node.get("n2_namespace"))) {
                    published = false;
                    return;
                }
                if (!Bindings.source(node) || !root.equals(SourceLifecycle.root(r, node)))
                    fail("INTEGRITY", "Source inventory crossed its published root");
                List<Map<String, Object>> outgoing;
                try {
                    outgoing = r.edges(id, true);
                } catch (Failure failure) {
                    if (!"WORK_LIMIT".equals(failure.code)) throw failure;
                    outgoing = new ArrayList<>();
                    String after = "";
                    do {
                        var page = r.recallPage(id, true, after, 8);
                        outgoing.addAll(page.edges());
                        after = page.after();
                    } while (after != null);
                    wideParent = id;
                    siblingIndex = 0;
                }
                if (id.equals(root))
                    for (var edge : outgoing)
                        if (SourceAnnotations.edge(edge)) {
                            var proof = SourceAnnotations.proof(r, root, edge);
                            if (proof != null) annotations.add(proof);
                        }
                var primary = Bindings.primary(r, id, true, false, outgoing);
                for (var edge : objects(primary.get("edges")))
                    bindings.merge(text(edge, "in"), id, (a, b) -> a.compareTo(b) <= 0 ? a : b);
                for (var edge : outgoing) {
                    if (!"source_edge".equals(edge.get("label"))) continue;
                    var link = require(r, text(edge, "in"), "source_edge");
                    if (!SourceIds.edge("out", id, nodeId(link)).equals(edge.get("id"))
                            || !SourceIds.child(
                                            "source_edge",
                                            id,
                                            sourceIndex(link.get("source_index")))
                                    .equals(nodeId(link)))
                        fail("INTEGRITY", "Malformed source parent relationship");
                    visitLink(r, id, link);
                }
            } while ((!queue.isEmpty() || wideParent != null)
                    && System.nanoTime() < deadline
                    && !r.recallSliceFull());
        }

        boolean complete() {
            return queue.isEmpty() && wideParent == null;
        }

        private void visitLink(BulkGraph.Reader r, String parent, Map<String, Object> link) {
            var children = r.edges(nodeId(link), true);
            if (children.size() != 1 || !"source_edge".equals(children.getFirst().get("label")))
                fail("INTEGRITY", "Malformed source decomposition");
            var edge = children.getFirst();
            String child = text(edge, "in");
            var node = require(r, child, "source_leaf", "source_branch");
            if (!SourceIds.edge("in", nodeId(link), child).equals(edge.get("id"))
                    || !SourceIds.child(type(node), nodeId(link), 0).equals(child))
                fail("INTEGRITY", "Invalid source child below " + parent);
            queue.addLast(child);
        }
    }

    /** Use the last complete projection for this view while maintenance catches up. */
    RecallScoring.Corpus prepareForSearch(Map<String, Object> state, long deadline) {
        var published = loaded;
        if (maintenance != null && Namespaces.current().reads.size() == 1 && published != null
                && Objects.equals(published.readVersion(), state.get("read_version"))) return published.corpus();
        // A cold search can continue while another request advances the derived index.
        if (!catalogUpdate.tryLock()) return null;
        try {
            String revision = graph.readBooleanTopology(reader -> {
                SearchReads.verifyVersion(reader, state);
                return reader.revision();
            });
            long refreshUntil = maintenance == null ? deadline
                    : Math.min(deadline, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(150));
            var corpus = prepare(revision, refreshUntil);
            if (corpus != null) return corpus;
            if (revision.equals(boundary) && maintenance != null) {
                var available = availableFacts(deadline);
                if (available != null) state.put("incomplete_observation", true);
                return available;
            }
            return null;
        } catch (Failure moved) {
            if (!"GRAPH_CHANGED".equals(moved.code)) throw moved;
            return null;
        } finally {
            catalogUpdate.unlock();
        }
    }

    private RecallScoring.Corpus availableFacts(long deadline) {
        var corpus = new RecallScoring.Corpus();
        int observed = 0;
        try (var query = db.prepareStatement("SELECT root,facts FROM roots WHERE facts IS NOT NULL ORDER BY root");
             var rows = query.executeQuery()) {
            while (System.nanoTime() < deadline && rows.next()) {
                loadFacts(corpus, rows.getString(1), rows.getString(2));
                observed++;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Reading available recall facts", failure);
        }
        return observed == 0 ? null : corpus;
    }

    /** Null means the index has more bounded work; never serve a partial corpus. */
    private RecallScoring.Corpus prepare(String revision, long deadline) {
        try {
            fence(revision, current());
            if (!inventory(revision, deadline)) return null;
            if (loaded != null && dirtyCorpusRoots.isEmpty()) return loaded.corpus();
            if (!importColdFacts(revision, deadline)) return null;
            if (graph.sourceWindow() > 1 && !advanceMissingInBackground(revision, deadline)) return null;
            do {
                if (walk == null) {
                    String root = null;
                    try (var s = db.createStatement();
                            var rs =
                                    s.executeQuery(
                                            "SELECT root FROM roots WHERE facts IS NULL ORDER BY root LIMIT 1")) {
                        if (rs.next()) root = rs.getString(1);
                    }
                    if (root == null) break;
                    walk = new Walk(root);
                }
                var active = walk;
                graph.readBooleanTopology(
                        r -> {
                            fence(revision, r.revision());
                            active.advance(r, deadline);
                            return null;
                        });
                if (active.complete()) {
                    saveRoot(result(active));
                    walk = null;
                }
                if (System.nanoTime() >= deadline) {
                    db.commit();
                    return null;
                }
            } while (true);
            var corpus = loaded == null ? null : loaded.corpus();
            if (corpus == null) {
                corpus = new RecallScoring.Corpus();
                try (var s = db.createStatement();
                        var rs = s.executeQuery("SELECT root,facts FROM roots ORDER BY root")) {
                    while (rs.next()) loadFacts(corpus, rs.getString(1), rs.getString(2));
                }
            } else {
                corpus = corpus.forUpdate();
                try (var select = db.prepareStatement("SELECT facts FROM roots WHERE root=?")) {
                    for (String root : dirtyCorpusRoots) {
                        corpus.remove(root);
                        select.setString(1, root);
                        try (var row = select.executeQuery()) {
                            if (row.next()) loadFacts(corpus, root, row.getString(1));
                        }
                    }
                }
            }
            String readVersion = graph.readBooleanTopology(reader -> {
                fence(revision, reader.revision());
                return reader.readVersion();
            });
            db.commit();
            loaded = new PublishedCorpus(corpus, readVersion);
            dirtyCorpusRoots.clear();
            return corpus;
        } catch (RuntimeException | SQLException e) {
            try {
                db.rollback();
            } catch (SQLException cleanup) {
                e.addSuppressed(cleanup);
            }
            walk = null;
            boundary = null;
            loaded = null;
            dirtyCorpusRoots.clear();
            // Completed roots remain eligible for the next fence if the intervening
            // local revisions prove they were unaffected.
            if (!(e instanceof Failure f) || !"GRAPH_CHANGED".equals(f.code)) {
                if (filling != null) filling.cancel(true);
                clearFill();
            }
            if (e instanceof RuntimeException runtime) throw runtime;
            throw new IllegalStateException("Building scored recall index", e);
        }
    }

    private static void loadFacts(RecallScoring.Corpus corpus, String root, String encoded) {
        var facts = Json.object(encoded);
        var bindings = new TreeMap<String, String>();
        obj(facts.get("bindings")).forEach((concept, source) -> bindings.put(concept, (String) source));
        corpus.add(root, bindings, objects(facts.get("annotations")));
    }

    @Override
    public void close() {
        closing = true;
        if (maintenance != null) {
            if (graph.sourceWindow() > 1) maintenance.shutdownNow();
            else maintenance.shutdown();
            maintenance.close();
        }
        catalogUpdate.lock();
        try {
            closeResources();
        } finally {
            catalogUpdate.unlock();
        }
    }

    private void closeResources() {
        operands.close();
        // Interrupting a native BerkeleyDB read can invalidate the environment.
        if (graph.sourceWindow() > 1) builder.shutdownNow();
        else builder.shutdown();
        builder.close();
        try {
            db.close();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
