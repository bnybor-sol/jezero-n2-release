// SPDX-License-Identifier: MIT
package us.solkirkman.jezero.neptune.bulk;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import us.solkirkman.jezero.config.Namespaces;

class OpenCypherSourceWriteTest {
    private final Namespaces scope = new Namespaces("sol_n2_", List.of());
    private final String root = "sol_n2_" + "a".repeat(64);
    private final String old = "sol_n2_" + "b".repeat(64);
    private final String edge = "sol_n2_" + "c".repeat(64);

    @Test
    void parameterizesDataAndFencesNativeAndLogicalIdsBeforeWriting() {
        String exact = "  λ; 'quoted'\r\ntext  ";
        var write = OpenCypherSourceWrite.compile(scope, List.of(
                m("kind", "node", "image", m("node_id", root, "node_type", "source_root", "node_content", exact)),
                m("kind", "edge", "image", m("id", edge, "out", root, "in", old, "label", "source_edge",
                        "properties", m("edge_type", "source_edge", "edge_direction", "down")))));
        assertNotNull(write);
        assertEquals(2, write.count());
        assertEquals(List.of(old), write.parameters().get("endpoints"));
        assertEquals(List.of(root), write.parameters().get("newNodes"));
        assertEquals(List.of(edge), write.parameters().get("newEdges"));
        var nodeRows = objects(write.parameters().get("v0"));
        assertEquals(exact, obj(nodeRows.getFirst().get("props")).get("sol_n2_node_content"));
        assertFalse(write.query().contains(exact));
        int mutation = write.query().indexOf("CREATE (");
        assertTrue(mutation > write.query().indexOf("found = size"));
        assertTrue(mutation > write.query().lastIndexOf("logicalCount = 0"));
        assertTrue(write.query().contains("RETURN written"));
        assertFalse(write.query().contains("bulk_revision"));
    }

    @Test
    void keepsSetsCrossNamespaceAndLifecycleEffectsOnGremlin() {
        var withSet = List.of(m("kind", "node", "image",
                m("node_id", root, "node_type", "source_root", "lookup_key", List.of("x", "y"))));
        assertNull(OpenCypherSourceWrite.compile(scope, withSet));
        var foreign = List.of(m("kind", "edge", "image", m("id", edge, "out", root,
                "in", "puppis_" + "d".repeat(64), "label", "source_edge", "properties", Map.of())));
        assertNull(OpenCypherSourceWrite.compile(scope, foreign));
        assertNull(OpenCypherSourceWrite.compile(scope,
                List.of(m("kind", "phase", "image", m("node_id", root)))));
        assertNull(OpenCypherSourceWrite.compile(new Namespaces("sol_n2_", List.of("puppis_")),
                List.of(m("kind", "node", "image", m("node_id", root, "node_type", "source_root")))));
    }
}
