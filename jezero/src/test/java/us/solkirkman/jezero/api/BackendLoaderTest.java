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

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import us.solkirkman.jezero.config.Namespaces;

import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.Properties;
import java.util.ServiceConfigurationError;
import java.util.concurrent.atomic.AtomicInteger;

public class BackendLoaderTest {
    private Namespaces.Scope namespaceScope;

    @org.junit.jupiter.api.BeforeEach
    void enterNamespaceScope() {
        namespaceScope = new Namespaces("sol_n2_", java.util.List.of()).enter();
    }

    @org.junit.jupiter.api.AfterEach
    void finishNamespaceScope() {
        namespaceScope.close();
    }

    @TempDir Path directory;
    static final AtomicInteger instances = new AtomicInteger();

    void withProviders(String names, Runnable assertion) throws Exception {
        Path descriptor = directory.resolve("providers");
        Files.writeString(descriptor, names);
        URL resource = descriptor.toUri().toURL();
        Thread thread = Thread.currentThread();
        ClassLoader original = thread.getContextClassLoader();
        ClassLoader isolated =
                new ClassLoader(original) {
                    @Override
                    public Enumeration<URL> getResources(String name) throws java.io.IOException {
                        if (name.equals("META-INF/services/us.solkirkman.jezero.api.Backend"))
                            return Collections.enumeration(List.of(resource));
                        return super.getResources(name);
                    }
                };
        instances.set(0);
        thread.setContextClassLoader(isolated);
        try {
            assertion.run();
        } finally {
            thread.setContextClassLoader(original);
        }
    }

    @Test
    void missingProviderIsConfigurationError() throws Exception {
        withProviders("", () -> assertThrows(ServiceConfigurationError.class, BackendLoader::load));
    }

    @Test
    void multipleProvidersFailBeforeEitherConstructorRuns() throws Exception {
        withProviders(
                One.class.getName() + "\n" + Two.class.getName() + "\n",
                () -> {
                    assertThrows(ServiceConfigurationError.class, BackendLoader::load);
                    assertEquals(0, instances.get());
                });
    }

    @Test
    void singleProviderIsInstantiatedOnce() throws Exception {
        withProviders(
                One.class.getName() + "\n",
                () -> {
                    assertInstanceOf(One.class, BackendLoader.load());
                    assertEquals(1, instances.get());
                });
    }

    public static class One implements Backend {
        public One() {
            instances.incrementAndGet();
        }

        public boolean configure(Properties config) {
            return true;
        }

        public List<Object> executeGremlin(String query) {
            return List.of();
        }
    }

    public static class Two extends One {
        public Two() {
            super();
        }
    }
}
