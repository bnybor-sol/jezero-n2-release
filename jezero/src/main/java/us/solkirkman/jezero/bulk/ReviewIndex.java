/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.nio.file.Path;
import java.sql.*;
import java.util.*;

/**
 * Rebuildable B-tree projection colocated with the active writer's durable journal. Only graph
 * commits establish binding or review facts. The outbox retains the latest change per root,
 * including withdrawals, so a slow consumer can seek directly by sequence.
 */
final class ReviewIndex implements AutoCloseable {
    record Dirty(String root, long stamp, String review) {}

    private final Connection db;

    ReviewIndex(Path directory) {
        try {
            db =
                    DriverManager.getConnection(
                            "jdbc:sqlite:" + directory.resolve("review-index-v1.sqlite"));
            try (var s = db.createStatement()) {
                s.execute("PRAGMA journal_mode=WAL");
                s.execute("PRAGMA synchronous=FULL");
                s.execute("CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT NOT NULL)");
                s.execute(
                        "CREATE TABLE IF NOT EXISTS dirty(root TEXT NOT NULL, review TEXT NOT NULL,"
                            + " stamp INTEGER NOT NULL, PRIMARY KEY(root,review)) WITHOUT ROWID");
                s.execute(
                        "CREATE TABLE IF NOT EXISTS changes(seq INTEGER PRIMARY KEY AUTOINCREMENT,"
                                + " root TEXT UNIQUE NOT NULL, rev TEXT NOT NULL, blocked TEXT NOT"
                                + " NULL)");
                s.execute(
                        "CREATE TABLE IF NOT EXISTS pending(ticket INTEGER PRIMARY KEY"
                            + " AUTOINCREMENT,scope TEXT NOT NULL,root TEXT NOT NULL,rev TEXT NOT"
                            + " NULL,blocked TEXT NOT NULL,UNIQUE(scope,root))");
                s.execute("CREATE INDEX IF NOT EXISTS pending_page ON pending(scope,ticket)");
                s.execute(
                        "CREATE TABLE IF NOT EXISTS peers(scope TEXT PRIMARY KEY, position INTEGER"
                                + " NOT NULL)");
            }
            db.setAutoCommit(false);
            if (meta("epoch") == null) putMeta("epoch", UUID.randomUUID().toString());
            db.commit();
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot open the review work index", e);
        }
    }

    private PreparedStatement statement(String sql, Object... args) throws SQLException {
        var s = db.prepareStatement(sql);
        for (int i = 0; i < args.length; i++) s.setObject(i + 1, args[i]);
        return s;
    }

    private void update(String sql, Object... args) throws SQLException {
        try (var s = statement(sql, args)) {
            s.executeUpdate();
        }
    }

    private String scalar(String sql, Object... args) throws SQLException {
        try (var s = statement(sql, args);
                var rows = s.executeQuery()) {
            return rows.next() ? rows.getString(1) : null;
        }
    }

    private String meta(String key) throws SQLException {
        return scalar("SELECT v FROM meta WHERE k=?", key);
    }

    private void putMeta(String key, String value) throws SQLException {
        update("INSERT OR REPLACE INTO meta VALUES(?,?)", key, value);
    }

    @FunctionalInterface
    private interface Transaction<T> {
        T run() throws SQLException;
    }

    private synchronized <T> T transaction(Transaction<T> action) {
        try {
            var result = action.run();
            db.commit();
            return result;
        } catch (RuntimeException | SQLException e) {
            try {
                db.rollback();
            } catch (SQLException failed) {
                e.addSuppressed(failed);
            }
            throw new IllegalStateException("Review work index transaction failed", e);
        }
    }

    String epoch() {
        return transaction(() -> meta("epoch"));
    }

    boolean seeded() {
        return transaction(() -> meta("seeded") != null);
    }

    /**
     * Complete candidate inventory, including unbound and blocked roots. Verify publication on use.
     */
    boolean scanSeededRoots(java.util.function.Consumer<List<String>> sink) {
        return transaction(
                () -> {
                    if (meta("seeded") == null) return false;
                    try (var s = db.createStatement();
                            var rows =
                                    s.executeQuery(
                                            "SELECT root FROM changes UNION SELECT root FROM dirty")) {
                        var page = new ArrayList<String>(256);
                        while (rows.next()) {
                            page.add(rows.getString(1));
                            if (page.size() == 256) {
                                sink.accept(page);
                                page.clear();
                            }
                        }
                        if (!page.isEmpty()) sink.accept(page);
                    }
                    return true;
                });
    }

    /**
     * Ordered candidate IDs for the exporter's namespace. The caller verifies publication and
     * visibility.
     */
    List<String> rootCandidates(String after, int limit) {
        return transaction(
                () -> {
                    if (meta("seeded") == null) return null;
                    var ids = new ArrayList<String>();
                    try (var q =
                                    statement(
                                            "SELECT root FROM changes WHERE root>? UNION SELECT root FROM dirty WHERE root>? ORDER BY root LIMIT ?",
                                            after,
                                            after,
                                            limit);
                            var rows = q.executeQuery()) {
                        while (rows.next()) ids.add(rows.getString(1));
                    }
                    return ids;
                });
    }

    boolean ready() {
        return transaction(
                () -> meta("seeded") != null && scalar("SELECT 1 FROM dirty LIMIT 1") == null);
    }

    void seeded(String epoch) {
        transaction(
                () -> {
                    if (epoch.equals(meta("epoch"))) putMeta("seeded", "yes");
                    return null;
                });
    }

    void invalidate() {
        transaction(
                () -> {
                    for (var table : List.of("changes", "dirty", "pending", "peers", "meta"))
                        update("DELETE FROM " + table);
                    putMeta("epoch", UUID.randomUUID().toString());
                    return null;
                });
    }

    void seed(String epoch, List<String> roots) {
        transaction(
                () -> {
                    if (epoch.equals(meta("epoch")))
                        try (var s =
                                db.prepareStatement(
                                        """
INSERT OR IGNORE INTO dirty SELECT ?, '', 1 WHERE NOT EXISTS (SELECT 1 FROM changes WHERE root=?)
""")) {
                            for (String id : roots) {
                                s.setString(1, id);
                                s.setString(2, id);
                                s.addBatch();
                            }
                            s.executeBatch();
                        }
                    return null;
                });
    }

    void dirty(Collection<String> roots, String review) {
        transaction(
                () -> {
                    try (var s =
                            db.prepareStatement(
                                    """
INSERT INTO dirty VALUES(?,?,1) ON CONFLICT(root,review) DO UPDATE SET stamp=stamp+1
""")) {
                        for (String id : roots) {
                            s.setString(1, id);
                            s.setString(2, review);
                            s.addBatch();
                        }
                        s.executeBatch();
                    }
                    return null;
                });
    }

    List<Dirty> dirtyBatch(int limit) {
        return transaction(
                () -> {
                    var result = new ArrayList<Dirty>();
                    try (var s =
                                    statement(
                                            "SELECT root,stamp,review FROM dirty ORDER BY"
                                                    + " root,review LIMIT ?",
                                            limit);
                            var rows = s.executeQuery()) {
                        while (rows.next())
                            result.add(
                                    new Dirty(
                                            rows.getString(1), rows.getLong(2), rows.getString(3)));
                    }
                    return result;
                });
    }

    void observed(String epoch, Dirty item, String revision, String blocked, boolean reviewed) {
        transaction(
                () -> {
                    if (!epoch.equals(meta("epoch"))) return null;
                    try (var s =
                            statement(
                                    "DELETE FROM dirty WHERE root=? AND review=? AND stamp=?",
                                    item.root,
                                    item.review,
                                    item.stamp)) {
                        if (s.executeUpdate() == 0) return null;
                    }
                    if (item.review.isEmpty()) {
                        if (scalar(
                                        "SELECT 1 FROM changes WHERE root=? AND rev=? AND"
                                                + " blocked=?",
                                        item.root,
                                        revision,
                                        blocked)
                                == null)
                            update(
                                    "INSERT OR REPLACE INTO changes(root,rev,blocked)"
                                            + " VALUES(?,?,?)",
                                    item.root,
                                    revision,
                                    blocked);
                        queue("local", item.root, revision, blocked, reviewed);
                    } else if (reviewed) {
                        removeReviewed(item.root, item.review);
                    }
                    return null;
                });
    }

    private void removeReviewed(String root, String revision) throws SQLException {
        update(
                "DELETE FROM pending WHERE scope IN (SELECT scope FROM peers UNION ALL SELECT"
                    + " 'local') AND root=? AND rev=?",
                root,
                revision);
    }

    void completed(String root, String revision) {
        transaction(
                () -> {
                    removeReviewed(root, revision);
                    return null;
                });
    }

    private void queue(String scope, String root, String revision, String blocked, boolean reviewed)
            throws SQLException {
        if (reviewed || (revision.isEmpty() && blocked.isEmpty()))
            update("DELETE FROM pending WHERE scope=? AND root=?", scope, root);
        else if (scalar(
                        "SELECT 1 FROM pending WHERE scope=? AND root=? AND rev=? AND blocked=?",
                        scope,
                        root,
                        revision,
                        blocked)
                == null)
            update(
                    "INSERT OR REPLACE INTO pending(scope,root,rev,blocked) VALUES(?,?,?,?)",
                    scope,
                    root,
                    revision,
                    blocked);
    }

    Map<String, Object> changes(long after, int limit) {
        return transaction(
                () -> {
                    var batch = new ArrayList<Map<String, Object>>();
                    try (var s =
                                    statement(
                                            "SELECT seq,root,rev,blocked FROM changes WHERE seq>?"
                                                    + " ORDER BY seq LIMIT ?",
                                            after,
                                            limit);
                            var rows = s.executeQuery()) {
                        while (rows.next())
                            batch.add(
                                    m(
                                            "sequence",
                                            rows.getLong(1),
                                            "source_id",
                                            rows.getString(2),
                                            "review_revision",
                                            rows.getString(3),
                                            "blocked",
                                            rows.getString(4)));
                    }
                    String head = scalar("SELECT MAX(seq) FROM changes");
                    return m(
                            "epoch",
                            meta("epoch"),
                            "head",
                            head == null ? 0 : Long.parseLong(head),
                            "changes",
                            batch,
                            "complete",
                            meta("seeded") != null
                                    && scalar("SELECT 1 FROM dirty LIMIT 1") == null);
                });
    }

    long position(String scope) {
        return transaction(
                () -> {
                    String value = scalar("SELECT position FROM peers WHERE scope=?", scope);
                    return value == null ? 0 : Long.parseLong(value);
                });
    }

    void consume(
            String epoch, String scope, long expected, List<Map<String, Object>> changes, Set<String> reviewed) {
        transaction(
                () -> {
                    if (!epoch.equals(meta("epoch"))) return null;
                    update("INSERT OR IGNORE INTO peers VALUES(?,0)", scope);
                    if (!Long.toString(expected)
                            .equals(scalar("SELECT position FROM peers WHERE scope=?", scope)))
                        return null;
                    long last = expected;
                    for (var row : changes) {
                        long seq = ((Number) row.get("sequence")).longValue();
                        if (seq <= last)
                            throw new IllegalArgumentException("Unordered review feed");
                        last = seq;
                        String root = text(row, "source_id");
                        queue(
                                scope,
                                root,
                                (String) row.get("review_revision"),
                                (String) row.get("blocked"),
                                reviewed.contains(root));
                    }
                    update("UPDATE peers SET position=? WHERE scope=?", last, scope);
                    return null;
                });
    }

    List<Map<String, Object>> pending(String scope, long after, int limit) {
        return transaction(
                () -> {
                    var result = new ArrayList<Map<String, Object>>();
                    try (var s =
                                    statement(
                                            "SELECT root,rev,blocked,ticket FROM pending WHERE"
                                                    + " scope=? AND ticket>?"
                                                    + " ORDER"
                                                    + " BY ticket LIMIT ?",
                                            scope,
                                            after,
                                            limit);
                            var rows = s.executeQuery()) {
                        while (rows.next())
                            result.add(
                                    m(
                                            "source_id",
                                            rows.getString(1),
                                            "review_revision",
                                            rows.getString(2),
                                            "blocked",
                                            rows.getString(3),
                                            "ticket",
                                            rows.getLong(4)));
                    }
                    return result;
                });
    }

    @Override
    public synchronized void close() {
        try {
            db.close();
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }
}
