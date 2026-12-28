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

package us.solkirkman.jezero;

import us.solkirkman.jezero.api.BackendLoader;
import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.management.DatabaseReset;

import java.nio.file.Path;
import java.util.ServiceConfigurationError;

public final class JezeroN2 {
    private JezeroN2() {}

    public static void main(String[] args) {
        if (args.length != 2 || (!args[0].equals("--config") && !args[0].equals("--verify-empty-reset"))) {
            System.err.println("Usage: JezeroN2 --config <properties-file>");
            System.exit(2);
        }
        try {
            var configFile = Path.of(args[1]);
            var config = Configuration.load(configFile);
            var reset = DatabaseReset.installed(configFile);
            if (args[0].equals("--verify-empty-reset")) {
                if (reset == null || !reset.verifying())
                    throw new IllegalStateException("A local reset must be in the verification phase");
                try (var backend = BackendLoader.load()) {
                    if (!backend.configure(config))
                        throw new IllegalStateException("Unable to open the freshly reset backend");
                    System.out.println(Json.string(backend.verifyEmptyPrototype()));
                }
                return;
            }
            if (reset != null) reset.prepareStartup();
            var protocolOutput = System.out;
            if (Configuration.text(config, "mcp.transport", "http").equals("stdio")) {
                System.setOut(System.err);
            }
            try (var server = JezeroServer.start(config, BackendLoader.load(), protocolOutput, null, reset)) {
                Thread hook = new Thread(server::close, "jezero-shutdown");
                Runtime.getRuntime().addShutdownHook(hook);
                try {
                    if (Configuration.text(config, "mcp.transport", "http").equals("http")) {
                        System.err.println(
                                "Jezero MCP listening on configured interface, port "
                                        + server.port());
                    }
                    server.await();
                } finally {
                    try {
                        Runtime.getRuntime().removeShutdownHook(hook);
                    } catch (IllegalStateException ignored) {
                    }
                }
            }
        } catch (Exception | ServiceConfigurationError error) {
            System.err.println("Jezero startup failed: " + error.getMessage());
            System.exit(1);
        }
    }
}
