/* SPDX-License-Identifier: MIT */
package us.solkirkman.jezero.bulk;

import us.solkirkman.jezero.json.Json;

import java.io.*;
import java.nio.file.Path;
import java.sql.*;
import java.util.*;
import java.util.zip.*;

/** Store each finished operand once. A Boolean cursor never duplicates prior search frontiers. */
final class RecallOperands implements AutoCloseable {
    private static final long RETENTION_MS = 2 * 60 * 60 * 1000L;
    private final Connection db;
    private final String view;
    private final LinkedHashMap<String, Map<String, Object>> recent =
            new LinkedHashMap<>(16, .75f, true);
    private int retainedConcepts;

    RecallOperands(Path directory, String view) {
        this.view = view;
        try {
            db =
                    DriverManager.getConnection(
                            "jdbc:sqlite:" + directory.resolve("recall-operands-v1.sqlite"));
            try (var s = db.createStatement()) {
                s.execute("PRAGMA journal_mode=WAL");
                s.execute(
                        "CREATE TABLE IF NOT EXISTS operands(k TEXT PRIMARY KEY,view TEXT NOT NULL,revision TEXT NOT NULL,expires INTEGER NOT NULL,paths BLOB NOT NULL) WITHOUT ROWID");
                s.execute("CREATE INDEX IF NOT EXISTS expiry ON operands(expires)");
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Opening recall operand store", e);
        }
    }

    synchronized Map<String, Object> read(String revision, String key) {
        // The key includes revision, view constraints, seed and traversal/scoring options.
        var known = recent.get(key);
        try (var touch =
                db.prepareStatement("UPDATE operands SET expires=? WHERE k=? AND expires<?")) {
            long now = System.currentTimeMillis();
            touch.setLong(1, now + RETENTION_MS);
            touch.setString(2, key);
            touch.setLong(3, now + RETENTION_MS / 2);
            touch.executeUpdate();
            if (known != null) return known;
            try (var q =
                    db.prepareStatement(
                            "SELECT paths FROM operands WHERE k=? AND view=? AND revision=?")) {
                q.setString(1, key);
                q.setString(2, view);
                q.setString(3, revision);
                try (var rows = q.executeQuery()) {
                    if (!rows.next()) return null;
                    try (var gzip = new GZIPInputStream(rows.getBinaryStream(1))) {
                        return remember(key, Json.object(gzip));
                    }
                }
            }
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("Reading saved operand", e);
        }
    }

    synchronized void save(String revision, String key, Map<String, Object> paths) {
        try (var put = db.prepareStatement("INSERT OR REPLACE INTO operands VALUES(?,?,?,?,?)");
                var expire = db.prepareStatement("DELETE FROM operands WHERE expires<?")) {
            long now = System.currentTimeMillis();
            expire.setLong(1, now);
            expire.executeUpdate();
            var bytes = new ByteArrayOutputStream();
            try (var gzip = new GZIPOutputStream(bytes)) {
                Json.write(gzip, paths);
            }
            put.setString(1, key);
            put.setString(2, view);
            put.setString(3, revision);
            put.setLong(4, now + RETENTION_MS);
            put.setBytes(5, bytes.toByteArray());
            put.executeUpdate();
            remember(key, paths);
        } catch (IOException | SQLException e) {
            throw new IllegalStateException("Saving scored operand", e);
        }
    }

    private Map<String, Object> remember(String key, Map<String, Object> paths) {
        if (!recent.containsKey(key) && paths.size() <= 75000) {
            while (!recent.isEmpty()
                    && (retainedConcepts + paths.size() > 100000 || recent.size() >= 32))
                retainedConcepts -= recent.pollFirstEntry().getValue().size();
            recent.put(key, paths);
            retainedConcepts += paths.size();
        }
        return paths;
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
