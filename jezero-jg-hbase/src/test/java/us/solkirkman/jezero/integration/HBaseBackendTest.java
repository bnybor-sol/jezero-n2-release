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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.api.BackendLoader;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.json.Json;

import java.net.InetAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

class HBaseBackendTest {
    @TempDir Path directory;

    private Properties config() {
        var config = new Properties();
        config.setProperty(Configuration.DIRECTORY, directory.toString());
        config.setProperty("namespace.primary-prefix", "hbase_test_");
        config.setProperty("janusgraph.storage.backend", "hbase");
        config.setProperty("janusgraph.storage.hbase.table",
                "jezero_it_" + UUID.randomUUID().toString().replace("-", ""));
        return config;
    }

    @Test
    void packagedClientDependenciesDoNotBreakJavaDns() throws Exception {
        assertTrue(InetAddress.getByName("localhost").isLoopbackAddress());
    }

    @Test
    @EnabledIfSystemProperty(named = "jezero.test.hbase.port", matches = "[1-9][0-9]*")
    void opensHBaseThroughTheProviderAndReopensTheSameTable() throws InterruptedException {
        var config = config();
        config.setProperty("janusgraph.storage.hostname",
                System.getProperty("jezero.test.hbase.host", "127.0.0.1"));
        config.setProperty("janusgraph.storage.port", System.getProperty("jezero.test.hbase.port"));
        config.setProperty("management.state-directory", "management");
        var definition = Map.<String, Object>of(
                "operation", "ensure_schema",
                "operation_id", "hbase-test-schema",
                "schema", Map.of("properties", List.of(
                        Map.of("name", "hbase_test_name", "type", "string", "cardinality", "SINGLE"))));
        var operation = Map.<String, Object>of(
                "operation", "get_operation", "operation_id", "hbase-test-schema");
        try (var backend = BackendLoader.load()) {
            assertTrue(backend.configure(config));
            assertFalse(backend.supportsBulkTools());
            Map<String, Object> result = backend.manageGraph(definition);
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (List.of("accepted", "running").contains(result.get("status"))
                    && System.nanoTime() < deadline) {
                Thread.sleep(50);
                result = backend.manageGraph(operation);
            }
            assertEquals("succeeded", result.get("status"), Json.string(result));
            assertEquals(List.of("persisted"), backend.executeGremlin(
                    "g.addV('hbase_test_item').property('hbase_test_identity_key','fixture-1').property('hbase_test_name','persisted')"
                            + ".values('hbase_test_name')"));
            backend.executeGremlin(
                    "g.addV('hbase_test_other').property('hbase_test_identity_key','fixture-2').iterate();"
                            + "g.V().hasLabel('hbase_test_item').addE('hbase_test_links').property('hbase_test_identity_key','fixture-3')"
                            + ".to(__.V().hasLabel('hbase_test_other')).iterate()");
        }
        try (var backend = BackendLoader.load()) {
            assertTrue(backend.configure(config));
            assertEquals(List.of("persisted"), backend.executeGremlin(
                    "g.V().hasLabel('hbase_test_item').values('hbase_test_name')"));
            assertEquals(List.of("hbase_test_other"), backend.executeGremlin(
                    "g.V().hasLabel('hbase_test_item').out('hbase_test_links').label()"));
            String owner = "hbase_test_";
            String item = us.solkirkman.jezero.bulk.TypedIds.rawVertex(owner, "item", "fixture-1");
            String other = us.solkirkman.jezero.bulk.TypedIds.rawVertex(owner, "other", "fixture-2");
            String link = us.solkirkman.jezero.bulk.TypedIds.rawEdge(owner, "links", item, other, "fixture-3");
            assertEquals(List.of(item), backend.executeGremlin(
                    "g.V().hasLabel('hbase_test_item').values('hbase_test_node_id')"));
            assertEquals(List.of(link), backend.executeGremlin(
                    "g.E().hasLabel('hbase_test_links').values('hbase_test_edge_id')"));
            assertEquals("succeeded", backend.manageGraph(operation).get("status"));
        }
        var differentTable = config();
        config.setProperty("janusgraph.storage.hbase.table",
                differentTable.getProperty("janusgraph.storage.hbase.table"));
        try (var backend = BackendLoader.load()) {
            assertFalse(backend.configure(config), "A different table cannot reuse the journal");
        }
    }
}
