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

package us.solkirkman.jezero.management;

import static us.solkirkman.jezero.management.ManagementRequest.object;
import static us.solkirkman.jezero.management.ManagementRequest.text;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;

/** Small target-bound durable operation journal. A crash never authorizes blind replay. */
public abstract class ManagementService implements AutoCloseable {
    protected final String backend;
    protected final Namespaces namespaces;
    protected final String target;
    private final Path directory;
    private FileChannel lockChannel;
    private FileLock directoryLock;
    private final ExecutorService worker = Executors.newThreadPerTaskExecutor(
            Thread.ofPlatform().daemon().name("graph-management-", 0).factory());
    private final Map<String, CompletableFuture<Map<String, Object>>> live =
            new ConcurrentHashMap<>();
    private final Set<String> changingDefinitions = new HashSet<>();

    protected ManagementService(String backend, String target, Path directory, Namespaces ns) {
        namespaces = ns;
        this.backend = backend;
        this.target = target;
        this.directory = directory;
        if (directory != null)
            try {
                Files.createDirectories(directory);
                try {
                    Files.setPosixFilePermissions(
                            directory,
                            java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));
                } catch (UnsupportedOperationException ignored) {
                }
                lockChannel =
                        FileChannel.open(
                                directory.resolve(".lock"),
                                StandardOpenOption.CREATE,
                                StandardOpenOption.WRITE);
                directoryLock = lockChannel.tryLock();
                if (directoryLock == null)
                    throw new IllegalStateException("Management journal is in use");
                Path identity = directory.resolve("target.json");
                if (Files.exists(identity)) {
                    if (!target.equals(Json.object(Files.readString(identity)).get("target")))
                        throw new IllegalArgumentException(
                                "Management journal belongs to a different write target");
                } else {
                    Files.writeString(
                            identity,
                            Json.string(Map.of("target", target, "contract", "n2-namespaces-v3")),
                            StandardOpenOption.CREATE_NEW);
                    try (var channel = FileChannel.open(identity, StandardOpenOption.WRITE)) {
                        channel.force(true);
                    }
                    try (var channel = FileChannel.open(directory, StandardOpenOption.READ)) {
                        channel.force(true);
                    }
                }
            } catch (Exception e) {
                close();
                throw new IllegalStateException("Unable to acquire management journal", e);
            }
    }

    public Map<String, Object> handle(Map<String, Object> raw) {
        return namespaces == null ? handleScoped(raw) : namespaces.run(() -> handleScoped(raw));
    }

    private Map<String, Object> handleScoped(Map<String, Object> raw) {
        var request = ManagementRequest.validate(raw);
        String op = (String) request.get("operation");
        validateTarget(request);
        if (op.equals("get_operation")) return operation((String) request.get("operation_id"));
        if (List.of("capabilities", "inspect_schema", "inspect_indexes").contains(op))
            return result("succeeded", false, inspect(op));
        if (!supportsMutations())
            return result(
                    "unsupported",
                    false,
                    Map.of(
                            "reason",
                            "This backend does not expose schema/index DDL; automatic indexes do"
                                    + " not satisfy custom constraints"));
        if (directory == null)
            return result(
                    "unavailable",
                    false,
                    Map.of("reason", "Configure management.state-directory for durable mutations"));
        String id = (String) request.get("operation_id");
        var definitions = definitions(request);
        CompletableFuture<Map<String, Object>> future;
        synchronized (live) {
            var prior = read(id);
            if (prior != null) {
                if (!Objects.equals(prior.get("intent"), canonical(request)))
                    return result(
                            "conflict",
                            false,
                            Map.of(
                                    "reason",
                                    "operation_id already binds a different normalized intent",
                                    "operation_id",
                                    id));
                return operation(id);
            }
            if (worker.isShutdown() || !Collections.disjoint(changingDefinitions, definitions))
                return result(
                        "unavailable",
                        false,
                        Map.of("reason", "Management is closing or a selected definition is already changing. No operation admitted."));
            var entry = new LinkedHashMap<String, Object>();
            entry.put("operation_id", id);
            entry.put("target", target);
            entry.put("intent", canonical(request));
            entry.put("state", "accepted");
            entry.put("changed", false);
            entry.put("updated_at", Instant.now().toString());
            write(id, entry);
            future = new CompletableFuture<>();
            live.put(id, future);
            changingDefinitions.addAll(definitions);
            worker.execute(
                    () -> {
                        try {
                            if (namespaces != null)
                                namespaces.run(() -> executeMutation(request, id, entry, future));
                            else executeMutation(request, id, entry, future);
                        } finally {
                            synchronized (live) {
                                changingDefinitions.removeAll(definitions);
                            }
                        }
                    });
        }
        try {
            return future.get(100, TimeUnit.MILLISECONDS);
        } catch (TimeoutException | InterruptedException e) {
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
            return result("running", false, Map.of("operation_id", id));
        } catch (ExecutionException e) {
            throw new IllegalStateException(e);
        }
    }

    private static Set<String> definitions(Map<String, Object> request) {
        return switch (text(request, "operation")) {
            case "ensure_schema" -> {
                var schema = object(request.get("schema"));
                var names = new HashSet<String>();
                for (String kind : List.of("properties", "vertices", "edges"))
                    if (schema.get(kind) instanceof List<?> items)
                        for (Object item : items) names.add(text(object(item), "name"));
                yield names;
            }
            case "ensure_index" -> Set.of(text(object(request.get("index")), "name"));
            case "maintain_index" -> Set.of(text(request, "name"));
            default -> throw new IllegalArgumentException("Unsupported management mutation");
        };
    }

    private void executeMutation(
            Map<String, Object> request,
            String id,
            Map<String, Object> entry,
            CompletableFuture<Map<String, Object>> future) {
        try {
            try {
                entry.put("state", "running");
                entry.put("changed", false);
                write(id, entry);
                active.set(entry);
                var outcome = mutate(request);
                entry.put("state", outcome.status());
                entry.put("changed", outcome.changed());
                entry.put("data", outcome.data());
                write(id, entry);
                future.complete(snapshot(entry));
                live.remove(id);
            } finally {
                active.remove();
            }
        } catch (Throwable error) {
            // Once native work may have started, absence of a completion receipt is
            // not an abort proof.
            entry.put(
                    "state",
                    error instanceof Conflict && !Boolean.TRUE.equals(entry.get("native_started"))
                            ? "conflict"
                            : "outcome_unknown");
            entry.put("changed", false);
            entry.put(
                    "data",
                    Map.of(
                            "reason",
                            error instanceof Conflict
                                            && !Boolean.TRUE.equals(entry.get("native_started"))
                                    ? error.getMessage()
                                    : "Native operation did not produce verified completion;"
                                            + " inspect native state before retry",
                            "last_native_observation",
                            entry.getOrDefault("data", Map.of())));
            try {
                write(id, entry);
            } catch (RuntimeException ignored) {
            }
            future.complete(snapshot(entry));
            live.remove(id);
        }
    }

    private Map<String, Object> operation(String id) {
        var saved = read(id);
        if (saved == null)
            return result(
                    "unavailable",
                    false,
                    Map.of("operation_id", id, "reason", "No operation evidence for this target"));
        if (!target.equals(saved.get("target")))
            return result(
                    "conflict",
                    false,
                    Map.of(
                            "operation_id",
                            id,
                            "reason",
                            "Journal belongs to another configured target"));
        if (List.of("accepted", "running").contains(saved.get("state")) && !live.containsKey(id)) {
            saved.put("state", "outcome_unknown");
            saved.put(
                    "data",
                    Map.of(
                            "reason",
                            "Process ended before durable completion; inspect native definitions"
                                    + " and lifecycle state"));
        }
        return snapshot(saved);
    }

    private Map<String, Object> snapshot(Map<String, Object> e) {
        var data = new LinkedHashMap<String, Object>();
        data.put("operation_id", e.get("operation_id"));
        data.put("updated_at", e.get("updated_at"));
        data.put("evidence", e.getOrDefault("data", Map.of()));
        data.put("request", Json.parse((String) e.get("intent")));
        return result((String) e.get("state"), Boolean.TRUE.equals(e.get("changed")), data);
    }

    private final ThreadLocal<Map<String, Object>> active = new ThreadLocal<>();

    protected void starting() {
        var e = active.get();
        if (e != null) {
            e.put("native_started", true);
            write((String) e.get("operation_id"), e);
        }
    }

    protected void progress(Map<String, Object> data) {
        starting();
        var e = active.get();
        if (e != null) {
            e.put("data", data);
            write((String) e.get("operation_id"), e);
        }
    }

    protected void validateTarget(Map<String, Object> request) {}

    protected abstract Map<String, Object> inspect(String operation);

    protected abstract Outcome mutate(Map<String, Object> request) throws Exception;

    protected boolean supportsMutations() {
        return true;
    }

    protected record Outcome(String status, boolean changed, Map<String, Object> data) {
        public Outcome {}
    }

    public static final class Conflict extends IllegalArgumentException {
        public Conflict(String message) {
            super(message);
        }
    }

    protected static void conflict(String message) {
        throw new Conflict(message);
    }

    public Map<String, Object> result(String status, boolean changed, Map<String, Object> data) {
        var result = new LinkedHashMap<String, Object>();
        result.put("backend", backend);
        if (namespaces != null) {
            result.put("namespaces", namespaces.descriptor());
            result.put("name_mappings", namespaces.mappings());
        }
        result.put("target", target);
        result.put("status", status);
        result.put(
                "changed",
                List.of("accepted", "running", "outcome_unknown").contains(status)
                        ? null
                        : changed);
        result.put("data", data);
        return result;
    }

    private Path file(String id) {
        return directory.resolve(hash(id) + ".json");
    }

    private Map<String, Object> read(String id) {
        if (directory == null || !Files.exists(file(id))) return null;
        try {
            return Json.object(Files.readString(file(id)));
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Management journal cannot be read; no mutation attempted", e);
        }
    }

    private void write(String id, Map<String, Object> entry) {
        entry.put("updated_at", Instant.now().toString());
        try {
            Path dest = file(id), temp = Files.createTempFile(directory, ".operation-", ".tmp");
            Files.writeString(temp, Json.string(entry), StandardCharsets.UTF_8);
            try (var channel = FileChannel.open(temp, StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            Files.move(
                    temp,
                    dest,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            try (var channel = FileChannel.open(directory, StandardOpenOption.READ)) {
                channel.force(true);
            }
        } catch (Exception e) {
            throw new IllegalStateException("Unable to persist management operation", e);
        }
    }

    public static String hash(String value) {
        try {
            return Namespaces.current().primary
                    + HexFormat.of()
                            .formatHex(
                                    MessageDigest.getInstance("SHA-256")
                                            .digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public static String canonical(Object value) {
        if (value instanceof Map<?, ?> m) {
            var sorted = new TreeMap<String, Object>();
            m.forEach((k, v) -> sorted.put((String) k, Json.parse(canonical(v))));
            return Json.string(sorted);
        }
        if (value instanceof List<?> l)
            return "["
                    + String.join(",", l.stream().map(ManagementService::canonical).toList())
                    + "]";
        return Json.string(value);
    }

    @Override
    public void close() {
        synchronized (live) {
            worker.shutdown();
        }
        boolean interrupted = Thread.interrupted();
        try {
            while (!worker.awaitTermination(1, TimeUnit.SECONDS)) {}
        } catch (InterruptedException e) {
            interrupted = true;
            while (!worker.isTerminated()) {
                try {
                    worker.awaitTermination(1, TimeUnit.SECONDS);
                } catch (InterruptedException ignored) {
                }
            }
        } finally {
            try {
                if (directoryLock != null) directoryLock.release();
                if (lockChannel != null) lockChannel.close();
            } catch (Exception ignored) {
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
    }
}
