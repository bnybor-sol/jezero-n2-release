// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.m;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

final class SourceIdentityFixture {
    static final Clock CLOCK = Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC);

    private SourceIdentityFixture() {}

    static String root(String text, String principal) {
        return SourceIdentity.root(text, SourceIdentity.freeze(m(), principal, CLOCK.instant()));
    }
}
