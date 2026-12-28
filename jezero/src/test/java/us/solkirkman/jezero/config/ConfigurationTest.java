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
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;

class ConfigurationTest {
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

    @Test
    void readsUtf8EnvironmentAndRelativePaths() throws Exception {
        Path file = directory.resolve("server.properties");
        Files.writeString(
                file, "message=héllo\nsecret=${TOKEN}\njanusgraph.storage.directory=data\n");
        Properties config =
                Configuration.load(
                        file, name -> name.equals("TOKEN") ? "value$with\\slashes" : null);
        assertEquals("héllo", config.getProperty("message"));
        assertEquals("value$with\\slashes", config.getProperty("secret"));
        assertEquals(
                directory.resolve("data"),
                Configuration.path(config, "janusgraph.storage.directory"));
    }

    @Test
    void missingEnvironmentFailsInsteadOfUsingPlaceholder() throws Exception {
        Path file = directory.resolve("bad.properties");
        Files.writeString(file, "secret=${ABSENT}\n");
        assertThrows(IllegalArgumentException.class, () -> Configuration.load(file, name -> null));
    }

    @Test
    void rejectsInvalidTypedSettings() {
        Properties config = new Properties();
        config.setProperty("namespace.primary-prefix", "sol_n2_");
        config.setProperty("flag", "maybe");
        config.setProperty("number", "-1");
        assertThrows(
                IllegalArgumentException.class, () -> Configuration.flag(config, "flag", false));
        assertThrows(
                IllegalArgumentException.class,
                () -> Configuration.integer(config, "number", 1, 0, 10));
    }
}
