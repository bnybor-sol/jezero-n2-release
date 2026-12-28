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

package us.solkirkman.jezero.api;

import java.util.List;
import java.util.Properties;

public interface Backend extends AutoCloseable {
    /** Configures the backend, returning true on success and false on failure. */
    boolean configure(Properties config);

    List<Object> executeGremlin(String query);

    default java.util.Map<String, Object> verifyEmptyPrototype() {
        throw new UnsupportedOperationException("Whole database reset requires a local prototype backend");
    }

    default java.util.Map<String, Object> manageGraph(java.util.Map<String, Object> request) {
        throw new UnsupportedOperationException("Management is not implemented by this provider");
    }

    default java.util.Map<String, Object> manageGraph(
            java.util.Map<String, Object> request, String principal) {
        return manageGraph(us.solkirkman.jezero.management.ManagementRequest.validate(request));
    }

    default java.util.Map<String, Object> dataOperation(
            String tool, java.util.Map<String, Object> request, String principal) {
        throw new UnsupportedOperationException(
                "Bulk API requires bulk.enabled and prepared indexes/journal");
    }

    /** Executes a typed review operation in the namespace granted by management admission. */
    default java.util.Map<String, Object> semanticMaintenanceOperation(
            String tool, java.util.Map<String, Object> request, String principal, String grantedNamespace) {
        throw new UnsupportedOperationException("Semantic maintenance is not implemented by this provider");
    }

    default java.util.Map<String, Object> overlayRead(
            java.util.Map<String, Object> request, java.util.Set<String> allowed) {
        throw new UnsupportedOperationException("This backend has no primary overlay interface");
    }

    default void configureEndpointGraph(us.solkirkman.jezero.bulk.EndpointGraph endpointGraph) {
        throw new UnsupportedOperationException("This backend cannot compose an endpoint graph");
    }

    default boolean supportsBulkTools() {
        return true;
    }

    @Override
    default void close() {}
}
