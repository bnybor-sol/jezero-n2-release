// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;

/** An inclusive start and exclusive end over one recorded source clock. */
record SourceTimeRange(String clock, Instant from, Instant before) {
    static final String FIELD = "time_range";
    private static final List<String> CLOCKS = List.of("source", "publication");

    static Map<String, Object> schema() {
        var timestamp = m("type", "string", "minLength", 1, "maxLength", 40);
        return m("type", "object", "additionalProperties", false,
                "properties", m("clock", m("enum", CLOCKS), "from", timestamp, "before", timestamp),
                "anyOf", List.of(m("required", List.of("from")), m("required", List.of("before"))));
    }

    static SourceTimeRange parse(Object value) {
        if (value == null) return null;
        var fields = obj(value);
        fields(fields, "clock", "from", "before");
        String clock = fields.containsKey("clock") ? text(fields, "clock") : "source";
        if (!CLOCKS.contains(clock)) fail("INVALID_REQUEST", "Unknown source time clock");
        Instant from = bound(fields, "from"), before = bound(fields, "before");
        if (from == null && before == null) fail("INVALID_REQUEST", "Specify from or before for a time range");
        if (from != null && before != null && !from.isBefore(before))
            fail("INVALID_REQUEST", "Source time range must have from earlier than before");
        return new SourceTimeRange(clock, from, before);
    }

    private static Instant bound(Map<String, Object> value, String key) {
        if (!value.containsKey(key)) return null;
        String date = text(value, key);
        try {
            if (date.length() == 10) return day(LocalDate.parse(date));
            if (date.endsWith("Z")) return Instant.parse(date);
        } catch (DateTimeParseException ignored) {
            // Use one error for an invalid date or instant.
        }
        fail("INVALID_REQUEST", key + " must be an ISO date or UTC timestamp ending in Z");
        return null;
    }

    private static Instant day(LocalDate value) {
        return value.atStartOfDay().toInstant(ZoneOffset.UTC);
    }

    boolean includes(String value) {
        if (value == null) return false;
        try {
            if (value.length() == 10) {
                var date = LocalDate.parse(value);
                return (before == null || day(date).isBefore(before))
                        && (from == null || from.isBefore(day(date.plusDays(1))));
            }
            var time = Instant.parse(value);
            return (from == null || !time.isBefore(from)) && (before == null || time.isBefore(before));
        } catch (DateTimeParseException invalid) {
            fail("INTEGRITY", "Stored source timestamp is invalid");
            return false;
        }
    }
}
