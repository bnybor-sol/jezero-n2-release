/*
 * MIT License
 *
 * Copyright (c) 2026 Robyn Kirkman
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */

package us.solkirkman.jezero.config;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import us.solkirkman.jezero.bulk.*;
import us.solkirkman.jezero.query.NamespaceGremlin;

import java.util.*;

class NamespacesTest {
    @Test
    void exactPrefixParsingOverlapCollisionAndNoImplicitDefault() {
        assertThrows(IllegalArgumentException.class, () -> Namespaces.from(new Properties()));
        for (String p : Arrays.asList("", " bad_", "bad_ ", "bad-", "bad\0", "中"))
            assertThrows(IllegalArgumentException.class, () -> new Namespaces(p, List.of()));
        assertThrows(IllegalArgumentException.class, () -> new Namespaces("sol_n2_", List.of("")));
        assertThrows(
                IllegalArgumentException.class,
                () -> new Namespaces("puppis_", List.of("puppis_by_")));
        var n = new Namespaces("puppis_", List.of("puppis_a_", "puppis_"));
        assertEquals(Set.of("puppis_", "puppis_a_"), n.reads);
        assertEquals("puppis_", Namespaces.owner("puppis_" + "a".repeat(64)));
        assertEquals("puppis_a_", Namespaces.owner("puppis_a_" + "a".repeat(64)));
        assertThrows(IllegalArgumentException.class, () -> Namespaces.owner("a".repeat(64)));
        assertThrows(
                IllegalArgumentException.class,
                () -> Namespaces.owner("puppis_" + "A".repeat(64)));
        assertDoesNotThrow(() -> new Namespaces("a".repeat(128), List.of()));
        assertThrows(
                IllegalArgumentException.class,
                () -> new Namespaces("a".repeat(129), List.of()));
        assertEquals("puppis_a_", n.schemaOwner("puppis_a_node_id"));
        assertThrows(IllegalArgumentException.class, () -> n.requireOwnName("puppis_a_node_id"));
        assertEquals("puppis_node_id", n.name("node_id"));
        assertEquals("puppis_contract", n.name("n2_namespace"));
        assertEquals("n2_source_root", Namespaces.logical("puppis_", "puppis_source_root"));
        assertEquals("source_root", Namespaces.logicalType("puppis_", "puppis_source_root"));
    }

    @Test
    void oldPhysicalAliasesReject() {
        assertThrows(
                IllegalArgumentException.class,
                () -> Namespaces.logical("sol_n2_", "sol_n2_n2_concept_contract"));
        assertThrows(
                IllegalArgumentException.class,
                () -> Namespaces.logicalType("sol_n2_", "sol_n2__n2_source_tree"));
    }

    @Test
    void explicitToolFreePreparationAndScopeRestoration() {
        var a = new Namespaces("sol_n2_", List.of());
        var b = new Namespaces("puppis_a_", List.of());
        String ar = a.run(() -> TypedIds.root("é\0\ufeff\r\n")),
                br = b.run(() -> TypedIds.root("é\0\ufeff\r\n"));
        assertEquals(ar.substring(7), br.substring(9));
        assertNotEquals(ar, br);
        assertNotEquals(
                a.run(() -> TypedIds.child("source_edge", ar, 0)).substring(7),
                b.run(() -> TypedIds.child("source_edge", br, 0)).substring(9));
        a.run(
                () -> {
                    assertEquals("sol_n2_", Namespaces.current().primary);
                    b.run(() -> assertEquals("puppis_a_", Namespaces.current().primary));
                    assertEquals("sol_n2_", Namespaces.current().primary);
                });
    }

    @Test
    void remoteCompilerScopesNestedTraversalWithoutRewritingLiterals() {
        var ns = new Namespaces("sol_n2_", List.of("puppis_a_"));
        var p =
                NamespaceGremlin.compile(
                        "g.V().has('sol_n2_node_content','puppis_a_node_id').outE('sol_n2_synonym').inV().values('puppis_a_node_id')",
                        ns);
        assertTrue(p.query().contains("has('sol_n2_node_content','puppis_a_node_id')"));
        assertTrue(p.query().contains("puppis_a_namespace"));
        assertTrue(p.query().contains(".filter(__.outV()"));
        assertThrows(
                IllegalArgumentException.class, () -> NamespaceGremlin.compile("g.V().drop()", ns));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        NamespaceGremlin.validateMutationNames(
                                "g.addV('sol_n2_x').property('puppis_a_bad',1)", ns));
    }
}
