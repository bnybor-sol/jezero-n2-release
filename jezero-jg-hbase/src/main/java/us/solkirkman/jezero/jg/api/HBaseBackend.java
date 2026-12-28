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

package us.solkirkman.jezero.jg.api;

import org.apache.commons.configuration2.BaseConfiguration;
import org.apache.hadoop.hbase.HBaseConfiguration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.client.ConnectionFactory;
import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphFactory;
import org.janusgraph.diskstorage.hbase.HBaseStoreManager;

import java.io.IOException;
import java.util.Properties;

public final class HBaseBackend implements JanusGraphBackend {
    private static final String HBASE_OPTIONS = "storage.hbase.ext.";
    private JanusGraph graph;
    private String target;

    @Override
    public synchronized boolean configure(Properties config) {
        close();
        try {
            var graphConfig = JanusGraphBackend.graphConfiguration(config);
            if (!graphConfig.getString("storage.backend", "hbase").equals("hbase"))
                throw new IllegalArgumentException(
                        "This provider requires janusgraph.storage.backend=hbase");
            if (graphConfig.containsKey("storage.directory"))
                throw new IllegalArgumentException(
                        "HBase uses a remote table. Remove janusgraph.storage.directory");
            var table = TableName.valueOf(
                    graphConfig.getString(
                            "storage.hbase.table",
                            graphConfig.getString(
                                    "graph.graphname",
                                    HBaseStoreManager.HBASE_TABLE.getDefaultValue())));
            graphConfig.setProperty("storage.backend", "hbase");
            graphConfig.setProperty("storage.hbase.table", table.getNameAsString());

            String clusterId = clusterId(graphConfig);
            graph = JanusGraphFactory.open(graphConfig);
            target = "jg:hbase:" + clusterId + "\0" + table.getNameWithNamespaceInclAsString();
            return true;
        } catch (IOException | RuntimeException error) {
            System.err.println("HBase configuration failed: " + error.getMessage());
            close();
            return false;
        }
    }

    private static String clusterId(BaseConfiguration graphConfig) throws IOException {
        // Match HBaseStoreManager: load the site configuration, apply ext overrides,
        // then give the standard JanusGraph host and port settings precedence.
        var client = HBaseConfiguration.create();
        graphConfig.getKeys("storage.hbase.ext").forEachRemaining(
                key -> {
                    if (key.startsWith(HBASE_OPTIONS))
                        client.set(key.substring(HBASE_OPTIONS.length()), graphConfig.getString(key));
                });
        if (graphConfig.containsKey("storage.hostname"))
            client.set("hbase.zookeeper.quorum",
                    String.join(",", graphConfig.getStringArray("storage.hostname")));
        if (graphConfig.containsKey("storage.port"))
            client.setInt("hbase.zookeeper.property.clientPort", graphConfig.getInt("storage.port"));

        try (var connection = ConnectionFactory.createConnection(client)) {
            String id = connection.getClusterId();
            if (id == null || id.isBlank())
                throw new IllegalStateException("HBase did not report a cluster ID");
            return id;
        }
    }

    @Override
    public synchronized JanusGraph graph() {
        if (graph == null || graph.isClosed())
            throw new IllegalStateException("HBase backend is not configured");
        return graph;
    }

    @Override
    public synchronized String storageTarget(Properties config) {
        graph();
        return target;
    }

    @Override
    public boolean supportsAtomicWrites() {
        return false;
    }

    @Override
    public synchronized void close() {
        boolean interrupted = Thread.interrupted();
        try {
            if (graph != null) graph.close();
        } finally {
            graph = null;
            target = null;
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
