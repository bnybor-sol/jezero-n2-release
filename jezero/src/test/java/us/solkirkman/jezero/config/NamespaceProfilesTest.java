// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Robyn Kirkman
package us.solkirkman.jezero.config;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.m;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import us.solkirkman.jezero.json.Json;

class NamespaceProfilesTest {
    @TempDir Path state;

    private Properties policy(Map<String, Object> profiles, Map<String, Object> principals) {
        var c = new Properties();
        c.setProperty("namespace.primary-prefix", "main_");
        c.setProperty("namespace.policy", Json.string(m("profiles", profiles, "principals", principals)));
        return c;
    }

    @Test
    void invalidGrantsAndCrossProfileNameCollisionsFailAtConfigurationLoad() {
        var profiles = m("main_", m(), "puppis_", m());
        assertThrows(IllegalArgumentException.class, () -> NamespaceProfiles.from(policy(profiles,
                m("user", m("default", "main_", "read", List.of("main_"), "write", List.of("puppis_"))))));
        assertThrows(IllegalArgumentException.class, () -> NamespaceProfiles.from(policy(profiles,
                m("user", m("default", "puppis_", "read", List.of("main_"))))));
        assertThrows(IllegalArgumentException.class, () -> NamespaceProfiles.from(policy(
                m("main_", m(), "main_creation_", m()),
                m("user", m("default", "main_", "read", List.of("main_"))))));
    }

    @Test
    void opaqueScopesAndDurablePolicyGenerationDoNotSurviveRevokeAndReadd() {
        var p = m("main_", m(), "puppis_", m());
        var active = policy(p, m("user", m("default", "main_", "read", List.of("main_", "puppis_"))));
        var policy = NamespaceProfiles.from(active);
        assertEquals("main_", policy.select(m(), "user", false).prefix());
        assertEquals(m("cursor", "opaque"), policy.select(m("namespace", "puppis_", "cursor", "opaque"),
                "user", false).request());
        assertEquals("NAMESPACE_DENIED", assertThrows(NamespaceProfiles.Rejected.class,
                () -> policy.select(m("namespace", "Puppis_"), "user", false)).code);
        assertEquals("INVALID_REQUEST", assertThrows(NamespaceProfiles.Rejected.class,
                () -> policy.select(m("namespace", 3), "user", false)).code);
        assertEquals("NAMESPACE_DENIED", assertThrows(NamespaceProfiles.Rejected.class,
                () -> policy.select(m("namespace", "puppis_"), "user", true)).code);
        assertFalse(policy.canWrite("puppis_", "user"));
        var writable = NamespaceProfiles.from(policy(p, m("user", m("default", "main_",
                "read", List.of("main_", "puppis_"), "write", List.of("main_")))));
        assertTrue(writable.canWrite("main_", "user"));
        assertFalse(writable.canWrite("puppis_", "user"));
        assertFalse(writable.canWrite("main_", "unlisted"));
        var generation = policy.generation(state);
        assertEquals(generation, NamespaceProfiles.from(active).generation(state));
        var changed = policy(p, m("user", m("default", "main_", "read", List.of("main_"))));
        assertNotEquals(generation, NamespaceProfiles.from(changed).generation(state));
        assertNotEquals(generation, NamespaceProfiles.from(active).generation(state));
    }
}
