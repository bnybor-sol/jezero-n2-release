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

package us.solkirkman.jezero.integration;

import static org.junit.jupiter.api.Assertions.*;
import static us.solkirkman.jezero.bulk.Bulk.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.bulk.*;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.jg.api.HBaseBackend;
import us.solkirkman.jezero.jg.bulk.JanusBulkGraph;
import us.solkirkman.jezero.jg.management.JanusManagement;

import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

@EnabledIfSystemProperty(named = "jezero.test.hbase.port", matches = "[1-9][0-9]*")
class HBaseRollbackTest {
    @TempDir Path directory;

    @Test
    void disjointCompletionAndParentThenChildReleaseUseRealHBase() throws Exception {
        exercise(false);
    }

    @Test
    void ancestorFailureUnwindsRetryingChildAndKeepsDisjointWriteOnRealHBase() throws Exception {
        exercise(true);
    }

    private void exercise(boolean abort) throws Exception {
        var config = new Properties();
        config.setProperty(Configuration.DIRECTORY, directory.toString());
        config.setProperty("namespace.primary-prefix", "rollback_test_");
        config.setProperty("janusgraph.storage.backend", "hbase");
        config.setProperty("janusgraph.storage.hostname",
                System.getProperty("jezero.test.hbase.host", "127.0.0.1"));
        config.setProperty("janusgraph.storage.port", System.getProperty("jezero.test.hbase.port"));
        config.setProperty("janusgraph.storage.hbase.table",
                "jezero_rb_" + UUID.randomUUID().toString().replace("-", ""));
        config.setProperty("management.state-directory", "management");
        config.setProperty("bulk.bootstrap-schema", "true");
        config.setProperty("mcp.max-request-bytes", "1048576");
        config.setProperty("bulk.hydration-bytes", "8388608");
        var namespace = Namespaces.from(config);
        String source = namespace.run(() -> TypedIds.root("ancestor"));
        String independentSource = namespace.run(() -> TypedIds.root("independent prerequisite"));
        String disjointRoot = namespace.run(() -> TypedIds.root("disjoint survivor"));
        String mainConcept = namespace.run(() -> TypedIds.concept("concept_leaf", "main dependent concept"));
        String otherConcept = namespace.run(() -> TypedIds.concept("concept_leaf", "unrelated child effect"));
        String descendantConcept = namespace.run(() -> TypedIds.concept("concept_leaf", "grandchild concept"));
        String independentEdge = Bindings.primaryEdge(independentSource, otherConcept, "synonym");
        var aPrepared = new CountDownLatch(1);
        var bPrepared = new CountDownLatch(1);
        var dPrepared = new CountDownLatch(1);
        var aDecision = new CountDownLatch(1);
        var releases = new CopyOnWriteArrayList<String>();
        Consumer<String> barrier = point -> {
            switch (point) {
                case "managed_before_commit:A" -> {
                    aPrepared.countDown();
                    try {
                        if (!aDecision.await(90, TimeUnit.SECONDS))
                            throw new IllegalStateException("Test barrier expired");
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(e);
                    }
                    if (abort) throw new IllegalStateException("Injected producer failure");
                }
                case "managed_before_commit:B" -> bPrepared.countDown();
                case "managed_before_commit:D" -> dPrepared.countDown();
                default -> {
                    if (point.startsWith("managed_release:"))
                        releases.add(point.substring("managed_release:".length()));
                }
            }
        };
        try (var provider = new HBaseBackend()) {
            assertTrue(provider.configure(config));
            try (var management = new JanusManagement(provider.graph(), config, provider.storageTarget(config))) {
                var target = new JanusBulkGraph(provider.graph(), management, config, provider.storageTarget(config));
                try (var service = BulkService.managed(target, config, directory.resolve("bulk"), barrier);
                     var pool = Executors.newVirtualThreadPerTaskExecutor()) {
                    try {
                        assertEquals("complete", service.handleData("insert_source_trees",
                                tree("foundation", "independent prerequisite"), "caller").get("status"));
                        var a = pool.submit(() -> service.handleData("insert_source_trees",
                                tree("A", "ancestor"), "caller"));
                        assertTrue(aPrepared.await(60, TimeUnit.SECONDS), a.isDone() ? a.get().toString() : "A did not stage");
                        assertEquals("CONFLICT", recall(service, source).get("code"));
                        var bRequest = m("language", "und", "operation_id", "B", "on_failure", "retry",
                                "new_concepts", List.of(m("ref", "main", "content", "main dependent concept"),
                                        m("ref", "other", "content", "unrelated child effect")),
                                "assignments", List.of(binding("main", source, "main"),
                                        binding("other", independentSource, "other")));
                        var b = pool.submit(() -> service.handleData("bind_source_concepts", bRequest, "caller"));
                        assertTrue(bPrepared.await(60, TimeUnit.SECONDS), b.isDone() ? b.get().toString() : "B did not stage");
                        var dRequest = m("language", "und", "operation_id", "D", "on_failure", "retry",
                                "new_concepts", List.of(m("ref", "descendant", "content", "grandchild concept")),
                                "assignments", List.of(m("ref", "descendant", "source_id", source,
                                        "selections", List.of(m("concept_id", mainConcept, "relation", "synonym")),
                                        "synonyms", List.of(m("new_ref", "descendant")))));
                        var d = pool.submit(() -> service.handleData("bind_source_concepts", dRequest, "caller"));
                        assertTrue(dPrepared.await(60, TimeUnit.SECONDS), d.isDone() ? d.get().toString() : "D did not stage");
                        var c = pool.submit(() -> service.handleData("insert_source_trees",
                                tree("C", "disjoint survivor"), "independent"));
                        assertEquals("complete", c.get(60, TimeUnit.SECONDS).get("status"));
                        assertFalse(a.isDone());
                        assertFalse(b.isDone());
                        assertFalse(d.isDone());
                        assertEquals("in_progress", service.handleData("bind_source_concepts",
                                m("operation_id", "B", "status", true), "caller").get("status"));
                        aDecision.countDown();
                        var aResult = a.get(60, TimeUnit.SECONDS);
                        var bResult = b.get(60, TimeUnit.SECONDS);
                        var dResult = d.get(60, TimeUnit.SECONDS);
                        String status = abort ? "rolled_back" : "complete";
                        assertEquals(status, aResult.get("status"), aResult.toString());
                        assertEquals(status, bResult.get("status"), bResult.toString());
                        assertEquals(status, dResult.get("status"), dResult.toString());
                        assertEquals(List.of("foundation", "C", "A", "B", "D"), releases);
                        assertEquals(aResult, service.handleData("insert_source_trees",
                                tree("A", "ancestor"), "caller"));
                        var changed = new LinkedHashMap<>(bRequest);
                        changed.put("on_failure", "rollback");
                        assertEquals("OPERATION_CONFLICT",
                                service.handleData("bind_source_concepts", changed, "caller").get("code"));
                        assertEquals(List.of(m("source_id", disjointRoot, "text", "disjoint survivor",
                                        "writer_principal", us.solkirkman.jezero.bulk.TypedIds.securityPrincipal(
                                                us.solkirkman.jezero.config.Namespaces.owner(disjointRoot), "independent"))),
                                recall(service, disjointRoot).get("records"));
                        if (abort) {
                            assertEquals("ANCESTOR_ROLLBACK", bResult.get("code"));
                            assertEquals("A", bResult.get("ancestor_operation_id"));
                            assertEquals("ANCESTOR_ROLLBACK", dResult.get("code"));
                            assertNull(target.read(r -> r.node(source)));
                            assertNull(target.read(r -> r.node(mainConcept)));
                            assertNull(target.read(r -> r.node(otherConcept)));
                            assertNull(target.read(r -> r.node(descendantConcept)));
                            assertNull(target.read(r -> r.edge(independentEdge)));
                            assertNotEquals("error", recall(service, independentSource).get("status"));
                        } else {
                            assertNotEquals("error", recall(service, source).get("status"));
                            assertNotNull(target.read(r -> r.edge(independentEdge)));
                            assertEquals(1, target.read(r -> r.find("node_id", mainConcept)).size());
                        }
                    } finally {
                        aDecision.countDown();
                    }
                }
            }
        }
    }

    private static Map<String, Object> recall(BulkService service, String id) {
        return service.handleData("get_source_results",
                m("source_nodes", List.of(m("ref", "source", "id", id))), "reader");
    }

    private static Map<String, Object> binding(String ref, String source, String concept) {
        return m("ref", ref, "source_id", source, "selections",
                List.of(m("new_ref", concept, "relation", "synonym")));
    }

    private static Map<String, Object> tree(String id, String body) {
        return m("language", "und", "operation_id", id, "trees", List.of(m("language", "und", "tree_ref", "root", "content", body,
                "operations", List.of(m("op", "push", "node_ref", "leaf", "content", "leaf text"),
                        m("op", "pop")))));
    }
}
