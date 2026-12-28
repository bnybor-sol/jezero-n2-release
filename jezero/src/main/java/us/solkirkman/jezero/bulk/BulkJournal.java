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

package us.solkirkman.jezero.bulk;

import static us.solkirkman.jezero.bulk.Bulk.*;

import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.json.Json;

import java.io.IOException;
import java.nio.channels.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.*;
import java.util.*;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/** Fsynced target-scoped plans/results. All workers for a target share this private directory. */
public final class BulkJournal implements AutoCloseable {
    private final Path directory;
    private final FileChannel channel;
    private final FileLock lock;
    private final byte[] secret;
    private final String target;
    private final Namespaces ns;
    private final String viewGeneration;

    public BulkJournal(Path directory, String target) {
        this(directory, target, "");
    }

    public BulkJournal(Path directory, String target, String policyGeneration) {
        this.directory = directory;
        ns = Namespaces.current();
        this.target = target;
        try {
            Files.createDirectories(directory);
            try {
                Files.setPosixFilePermissions(
                        directory,
                        java.nio.file.attribute.PosixFilePermissions.fromString("rwx------"));
            } catch (UnsupportedOperationException ignored) {
            }
            channel =
                    FileChannel.open(
                            directory.resolve(".lock"),
                            StandardOpenOption.CREATE,
                            StandardOpenOption.WRITE);
            FileLock acquired;
            try {
                acquired = channel.tryLock();
            } catch (RuntimeException e) {
                channel.close();
                throw e;
            }
            if (acquired == null) {
                channel.close();
                throw new IllegalStateException("Bulk journal already in use");
            }
            lock = acquired;
            Path identity = directory.resolve("target.json");
            Map<String, Object> old =
                    Files.exists(identity) ? Json.object(Files.readString(identity)) : null;
            if (old != null
                    && (!target.equals(old.get("target"))
                            || !ns.primary.equals(old.get("primary"))
                            || !CONTRACT.equals(old.get("contract")))) {
                close();
                fail("TARGET_CONFLICT", "Bulk journal belongs to another immutable write target");
            }
            if (old == null) {
                try (var entries = Files.list(directory)) {
                    if (entries.anyMatch(
                            p ->
                                    p.getFileName().toString().endsWith(".json")
                                            || p.getFileName().toString().equals("cursor.key"))) {
                        close();
                        fail(
                                "TARGET_CONFLICT",
                                "Unrecognized/older journal has no matching immutable target"
                                        + " manifest");
                    }
                }
                Files.writeString(
                        identity,
                        Json.string(
                                m("target", target, "primary", ns.primary, "contract", CONTRACT)),
                        StandardOpenOption.CREATE_NEW);
                try (var c = FileChannel.open(identity, StandardOpenOption.WRITE)) {
                    c.force(true);
                }
                try (var c = FileChannel.open(directory, StandardOpenOption.READ)) {
                    c.force(true);
                }
            }
            var view = read("namespace-view");
            String descriptor = Json.string(policyGeneration.isEmpty() ? ns.descriptor()
                    : m("profile", ns.descriptor(), "policy_generation", policyGeneration));
            viewGeneration =
                    view != null && descriptor.equals(view.get("descriptor"))
                            ? text(view, "generation")
                            : uuid();
            write("namespace-view", m("descriptor", descriptor, "generation", viewGeneration));
            Path key = directory.resolve("cursor.key");
            if (!Files.exists(key)) {
                byte[] bytes = new byte[32];
                new SecureRandom().nextBytes(bytes);
                Files.write(key, bytes, StandardOpenOption.CREATE_NEW);
                try {
                    Files.setPosixFilePermissions(
                            key,
                            java.nio.file.attribute.PosixFilePermissions.fromString("rw-------"));
                } catch (UnsupportedOperationException ignored) {
                }
                try (var c = FileChannel.open(key, StandardOpenOption.WRITE)) {
                    c.force(true);
                }
            }
            secret = Files.readAllBytes(key);
            if (secret.length != 32) throw new IllegalStateException("Invalid cursor key");
        } catch (Exception e) {
            throw new IllegalStateException("Bulk journal unavailable: " + e.getMessage(), e);
        }
    }

    public Map<String, Object> read(String key) {
        Path p = directory.resolve(hash(key) + ".json");
        if (!Files.exists(p)) return null;
        try (var input = Files.newInputStream(p)) {
            return Json.object(input);
        } catch (Exception e) {
            throw new IllegalStateException("Corrupt bulk journal; do not repeat mutations", e);
        }
    }

    /** Remove terminal/replay state that no longer participates in recovery. */
    public void delete(String key) {
        try {
            Files.deleteIfExists(directory.resolve(hash(key) + ".json"));
        } catch (Exception e) {
            throw new IllegalStateException("Bulk journal cleanup failed", e);
        }
    }

    public void write(String key, Map<String, Object> value) {
        Path temp = null;
        try {
            Path p = directory.resolve(hash(key) + ".json");
            temp = Files.createTempFile(directory, ".bulk-", ".tmp");
            try (var stream = Files.newOutputStream(temp)) {
                Json.write(stream, value);
            }
            try (var c = FileChannel.open(temp, StandardOpenOption.WRITE)) {
                c.force(true);
            }
            Files.move(
                    temp, p, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            try (var c = FileChannel.open(directory, StandardOpenOption.READ)) {
                c.force(true);
            }
        } catch (Exception e) {
            if (e instanceof Failure failure) throw failure;
            if (e.getCause() instanceof Failure failure) throw failure;
            throw new IllegalStateException(
                    "Bulk journal publication failed; inspect the same operation ID", e);
        } finally {
            if (temp != null) {
                try {
                    Files.deleteIfExists(temp);
                } catch (IOException cleanup) {
                    System.getLogger(BulkJournal.class.getName()).log(System.Logger.Level.WARNING,
                            "Could not remove an unpublished bulk journal temporary file", cleanup);
                }
            }
        }
    }

    /** A replacement for the same target must reopen the matching journal. */
    String writerFingerprint() {
        return Namespaces.digest(ns.primary, secret);
    }

    public String viewGeneration() {
        return viewGeneration;
    }

    public void bindView(Map<String, Object> state) {
        state.put("namespace_view", viewGeneration);
    }

    public void verifyView(Map<String, Object> state) {
        if (!viewGeneration.equals(state.get("namespace_view")))
            fail("INVALID_CURSOR", "Read configuration changed; request a new observation");
    }

    private byte[] mac(String text) {
        try {
            var m = Mac.getInstance("HmacSHA256");
            m.init(new SecretKeySpec(secret, "HmacSHA256"));
            return m.doFinal(text.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    public String cursor(
            String key,
            int offset,
            int generation,
            String principal,
            String tool,
            String selection,
            long expires) {
        String body =
                Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(
                                Json.string(
                                                m(
                                                        "key",
                                                        key,
                                                        "offset",
                                                        offset,
                                                        "generation",
                                                        generation,
                                                        "principal",
                                                        principal,
                                                        "target",
                                                        target,
                                                        "namespace_view",
                                                        viewGeneration,
                                                        "tool",
                                                        tool,
                                                        "selection",
                                                        selection,
                                                        "contract",
                                                        CONTRACT,
                                                        "expires",
                                                        expires))
                                        .getBytes(StandardCharsets.UTF_8));
        return body + "." + Base64.getUrlEncoder().withoutPadding().encodeToString(mac(body));
    }

    public Map<String, Object> decode(String token, String principal, String tool) {
        try {
            String[] parts = token.split("\\.", -1);
            if (parts.length != 2
                    || !MessageDigest.isEqual(
                            mac(parts[0]), Base64.getUrlDecoder().decode(parts[1]))
                    || !Base64.getUrlEncoder()
                            .withoutPadding()
                            .encodeToString(Base64.getUrlDecoder().decode(parts[1]))
                            .equals(parts[1])) throw new IllegalArgumentException();
            var data =
                    Json.object(
                            new String(
                                    Base64.getUrlDecoder().decode(parts[0]),
                                    StandardCharsets.UTF_8));
            if (!viewGeneration.equals(data.get("namespace_view"))
                    || !target.equals(data.get("target"))
                    || !principal.equals(data.get("principal"))
                    || !tool.equals(data.get("tool"))
                    || !CONTRACT.equals(data.get("contract"))
                    || ((Number) data.get("expires")).longValue() < System.currentTimeMillis())
                throw new IllegalArgumentException();
            return data;
        } catch (Exception e) {
            fail(
                    "INVALID_CURSOR",
                    "Cursor expired, modified, or belongs to another selection, caller or target");
            return null;
        }
    }

    public void close() {
        try {
            if (lock != null && lock.isValid()) lock.release();
            if (channel != null) channel.close();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
