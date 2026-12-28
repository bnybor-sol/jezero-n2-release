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

import org.janusgraph.core.JanusGraph;
import org.janusgraph.core.JanusGraphFactory;

import us.solkirkman.jezero.config.Configuration;

import java.util.Properties;

public class BerkeleyDBBackend implements JanusGraphBackend {
    private JanusGraph graph;

    @Override
    public synchronized boolean configure(Properties config) {
        close();
        try {
            var graphConfig = JanusGraphBackend.graphConfiguration(config);
            String backend = graphConfig.getString("storage.backend", "berkeleyje");
            if (!backend.equals("berkeleyje")) {
                throw new IllegalArgumentException(
                        "This provider requires janusgraph.storage.backend=berkeleyje");
            }
            graphConfig.setProperty("storage.backend", "berkeleyje");
            graphConfig.setProperty(
                    "storage.directory",
                    Configuration.path(config, "janusgraph.storage.directory").toString());
            graph = JanusGraphFactory.open(graphConfig);
            return true;
        } catch (RuntimeException error) {
            System.err.println("BerkeleyDB configuration failed: " + error.getMessage());
            error.printStackTrace(System.err);
            close();
            return false;
        }
    }

    @Override
    public synchronized JanusGraph graph() {
        if (graph == null || graph.isClosed()) {
            throw new IllegalStateException("BerkeleyDB backend is not configured");
        }
        return graph;
    }

    @Override
    public synchronized void close() {
        boolean interrupted = Thread.interrupted();
        try {
            if (graph != null) {
                try {
                    graph.close();
                } finally {
                    graph = null;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
