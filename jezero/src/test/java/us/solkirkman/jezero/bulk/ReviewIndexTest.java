// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.bulk;

import static org.junit.jupiter.api.Assertions.*;

import static us.solkirkman.jezero.bulk.Bulk.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.*;

class ReviewIndexTest {
    @TempDir Path directory;

    @Test
    void largeReceivingQueueSeeksAndResumesWithoutRescanningCompletedWork() {
        String peer = "test-origin";
        final int total = Integer.getInteger("n2.scale.roots", 100_000);
        try (var db = new ReviewIndex(directory)) {
            String epoch = db.epoch();
            for (int i = 0; i < total; i += 128) {
                var changes = new ArrayList<Map<String, Object>>();
                for (int j = i; j < Math.min(total, i + 128); j++)
                    changes.add(
                            m(
                                    "sequence",
                                    j + 1,
                                    "source_id",
                                    "root-" + j,
                                    "review_revision",
                                    "r1",
                                    "blocked",
                                    ""));
                db.consume(epoch, peer, i, changes, Set.of());
            }
            assertEquals(total, db.position(peer));
            long after = 0;
            var seen = new BitSet(total);
            for (; ; ) {
                var page = db.pending(peer, after, 137);
                for (var row : page) {
                    int number = Integer.parseInt(text(row, "source_id").substring(5));
                    assertFalse(seen.get(number));
                    seen.set(number);
                }
                if (page.size() < 137) break;
                after = ((Number) page.getLast().get("ticket")).longValue();
            }
            assertEquals(total, seen.cardinality());
        }
        try (var db = new ReviewIndex(directory)) {
            String epoch = db.epoch();
            assertEquals(total, db.position(peer));
            var revision =
                    m(
                            "sequence",
                            total + 1,
                            "source_id",
                            "root-42",
                            "review_revision",
                            "r2",
                            "blocked",
                            "");
            db.consume(epoch, peer, total, List.of(revision), Set.of("root-42"));
            assertEquals(total + 1, db.position(peer));
            db.consume(epoch, peer, total, List.of(revision), Set.of()); // stale delivery
            assertTrue(
                    db.pending(peer, 42, 1).stream()
                            .noneMatch(r -> "root-42".equals(r.get("source_id"))));
            db.consume(
                    epoch,
                    peer,
                    total + 1,
                    List.of(
                            m(
                                    "sequence",
                                    total + 2,
                                    "source_id",
                                    "root-42",
                                    "review_revision",
                                    "r3",
                                    "blocked",
                                    "")),
                    Set.of());
            assertEquals("r3", db.pending(peer, total, 1).getFirst().get("review_revision"));
        }
    }

    @Test
    void staleObservationAndEarlierReviewCannotEraseARebind() {
        try (var db = new ReviewIndex(directory)) {
            String epoch = db.epoch(), root = "root";
            db.seed(epoch, List.of(root));
            var stale = db.dirtyBatch(1).getFirst();
            db.dirty(List.of(root), "");
            db.observed(epoch, stale, "obsolete", "", false);
            assertTrue(objects(db.changes(0, 10).get("changes")).isEmpty());
            db.observed(epoch, db.dirtyBatch(1).getFirst(), "v2", "", false);
            db.dirty(List.of(root), "v1");
            db.observed(epoch, db.dirtyBatch(1).getFirst(), "v1", "", true);
            assertEquals("v2", db.pending("local", 0, 1).getFirst().get("review_revision"));
            db.seeded(epoch);
            assertTrue(db.ready());
            db.invalidate();
            db.seeded(epoch);
            assertFalse(db.ready());
            var page = List.of(m("sequence", 1, "source_id", root, "review_revision", "v2", "blocked", ""));
            db.consume(epoch, "peer", 0, page, Set.of());
            assertEquals(0, db.position("peer"));
            db.consume(db.epoch(), "peer", 0, page, Set.of());
            assertEquals(1, db.position("peer"));
        }
    }
}
