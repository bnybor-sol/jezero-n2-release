/*
 * SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Robyn Kirkman
 */

package us.solkirkman.jezero.management;

import us.solkirkman.jezero.json.Json;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** Bridge to the fixed, installation-local reset coordinator. */
public final class DatabaseReset {
    public static final String INSPECT = "inspect_database_reset_target";
    public static final String RESET = "reset_database";
    public static final String STATUS = "get_database_reset";

    private final Path script;
    private final Path pending;
    private final String target;

    public DatabaseReset(Path script, Path pending, String target) {
        this.script = script;
        this.pending = pending;
        this.target = target;
    }

    /** An operator must explicitly wire a deployment's reset coordinator in the JVM. */
    public static DatabaseReset installed(Path configFile) {
        var configuredFile = System.getProperty("jezero.reset.config");
        var target = System.getProperty("jezero.reset.target");
        if (configuredFile == null || !("primary".equals(target) || "puppis".equals(target))) {
            return null;
        }
        var actual = configFile.toAbsolutePath().normalize();
        if (!actual.equals(Path.of(configuredFile).toAbsolutePath().normalize())
                || actual.getParent() == null || actual.getParent().getParent() == null) {
            return null;
        }
        var root = actual.getParent().getParent();
        var script = root.resolve("current/scripts/database_reset.py");
        if (!Files.isRegularFile(script)) {
            return null;
        }
        return new DatabaseReset(script, root.resolve(".n2-database-reset/pending.json"), target);
    }

    public static boolean isResetTool(Object tool) {
        return INSPECT.equals(tool) || RESET.equals(tool) || STATUS.equals(tool);
    }

    public boolean pending() {
        try {
            return pendingRecord() != null;
        } catch (IOException | IllegalArgumentException e) {
            return true;
        }
    }

    public boolean verifying() throws IOException {
        var record = pendingRecord();
        return record != null && "verifying".equals(record.get("phase"));
    }

    public void prepareStartup() throws IOException, InterruptedException {
        var record = pendingRecord();
        if (record == null) return;
        invoke("resume", Map.of());
        if (!"starting".equals(record.get("phase"))) {
            throw new IllegalStateException("An installation database reset is pending");
        }
    }

    private Map<String, Object> pendingRecord() throws IOException {
        try {
            return Json.object(Files.readString(pending));
        } catch (NoSuchFileException e) {
            return null;
        }
    }

    public static Map<String, Object> schema(String tool) {
        var operation = Map.of("type", "string", "pattern", "^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}$");
        var nonempty = Map.of("type", "string", "minLength", 1, "maxLength", 128);
        return switch (tool) {
            case INSPECT -> object(Map.of());
            case STATUS -> object(Map.of("operation_id", operation));
            case RESET -> object(Map.of("operation_id", operation, "expect", object(Map.of(
                    "installation", Map.of("enum", List.of("primary", "puppis")),
                    "build", nonempty, "generation", nonempty))));
            default -> throw new IllegalArgumentException("Unknown reset tool");
        };
    }

    private static Map<String, Object> object(Map<String, Object> properties) {
        return Map.of("type", "object", "properties", properties,
                "required", properties.keySet(), "additionalProperties", false);
    }

    public Map<String, Object> call(String tool, Map<String, Object> arguments) {
        var action = switch (tool) {
            case INSPECT -> "inspect";
            case RESET -> "submit";
            case STATUS -> "status";
            default -> throw new IllegalArgumentException("Unknown reset tool");
        };
        try {
            return Json.object(invoke(action, arguments == null ? Map.of() : arguments));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (IOException | IllegalArgumentException e) {
            // An interrupted acknowledgement may follow durable acceptance.
        }
        return Map.of("status", "error", "code", "COORDINATOR_UNAVAILABLE", "effects", "unknown");
    }

    private String invoke(String action, Map<String, Object> arguments)
            throws IOException, InterruptedException {
        byte[] input = Json.string(arguments).getBytes(StandardCharsets.UTF_8);
        if (input.length > 4096) {
            return "{\"status\":\"error\",\"code\":\"INVALID_REQUEST\",\"effects\":\"none\"}";
        }
        Process process = new ProcessBuilder("/usr/bin/python3", script.toString(), action, target)
                .redirectError(ProcessBuilder.Redirect.INHERIT).start();
        try {
            try (var out = process.getOutputStream()) {
                out.write(input);
            }
            if (!process.waitFor(12, TimeUnit.SECONDS) || process.exitValue() != 0) {
                throw new IOException("Reset coordinator unavailable");
            }
            try (var in = process.getInputStream()) {
                return new String(in.readNBytes(8192), StandardCharsets.UTF_8);
            }
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }
}
