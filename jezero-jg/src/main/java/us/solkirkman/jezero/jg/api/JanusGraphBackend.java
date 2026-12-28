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
import org.janusgraph.core.JanusGraph;

import us.solkirkman.jezero.config.Configuration;

import java.util.Properties;

public interface JanusGraphBackend extends AutoCloseable {
    boolean configure(Properties config);

    JanusGraph graph();

    default String storageTarget(Properties config) {
        return directoryTarget(config);
    }

    /** Whether the store can commit graph changes and a receipt across rows atomically. */
    default boolean supportsAtomicWrites() {
        return true;
    }

    static String directoryTarget(Properties config) {
        return "jg:" + Configuration.path(config, "janusgraph.storage.directory");
    }

    static BaseConfiguration graphConfiguration(Properties config) {
        BaseConfiguration graphConfig = new BaseConfiguration();
        for (String key : config.stringPropertyNames()) {
            if (key.startsWith("janusgraph.")) {
                graphConfig.setProperty(
                        key.substring("janusgraph.".length()), config.getProperty(key));
            }
        }
        return graphConfig;
    }

    @Override
    void close();
}
