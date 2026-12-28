// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Robyn Kirkman
package us.solkirkman.jezero.management;

import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.bulk.SourceIds;
import us.solkirkman.jezero.bulk.TypedIds;
import us.solkirkman.jezero.json.Json;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;

/** Installation-local identity metadata, separate from authentication and graph grants. */
public final class PrincipalEquivalence {
    public static final String TOOL = "manage_security_principals";
    private static final String FILE = "principal-equivalence-v1.json";
    private static final String OPERATION_PATTERN = "^[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}$";
    private static final Pattern OPERATION_ID = Pattern.compile(OPERATION_PATTERN);
    private static final int MAX_PRINCIPAL_LENGTH = 512;
    private final Path stateFile;
    private final String issuer;
    private final String resource;

    public PrincipalEquivalence(Properties config) {
        stateFile = Path.of(config.getProperty(Configuration.DIRECTORY, "."))
                .toAbsolutePath().normalize().resolve(FILE);
        issuer = Configuration.required(config, "oauth.issuer");
        resource = Configuration.required(config, "oauth.resource");
    }

    public static Map<String, Object> schema() {
        var subject = Map.of("type", "string", "minLength", 1, "maxLength", MAX_PRINCIPAL_LENGTH);
        var fields = Map.of(
                "operation_id", Map.of("type", "string", "pattern", OPERATION_PATTERN),
                "action", Map.of("enum", List.of("link", "unlink")),
                "principals", Map.of("type", "array", "items", subject, "minItems", 2, "maxItems", 2,
                        "uniqueItems", true));
        return Map.of("type", "object", "properties", fields, "required", fields.keySet(),
                "additionalProperties", false);
    }

    public List<String> equivalents(String principal) {
        var adjacent = new HashMap<String, List<String>>();
        for (var link : read().links()) {
            adjacent.computeIfAbsent(link.first(), ignored -> new ArrayList<>()).add(link.second());
            adjacent.computeIfAbsent(link.second(), ignored -> new ArrayList<>()).add(link.first());
        }
        var members = new TreeSet<String>();
        var pending = new ArrayDeque<String>();
        members.add(principal);
        pending.add(principal);
        while (!pending.isEmpty()) {
            for (String neighbor : adjacent.getOrDefault(pending.removeFirst(), List.of())) {
                if (members.add(neighbor)) pending.addLast(neighbor);
            }
        }
        return List.copyOf(members);
    }

    public synchronized Map<String, Object> change(String caller, Map<String, Object> request,
                                                    String namespace, Set<String> admitted) {
        if (request == null || !request.keySet().equals(Set.of("operation_id", "action", "principals"))
                || !(request.get("operation_id") instanceof String operationId)
                || !OPERATION_ID.matcher(operationId).matches()
                || !(request.get("action") instanceof String action)
                || !Set.of("link", "unlink").contains(action)
                || !(request.get("principals") instanceof List<?> subjects) || subjects.size() != 2
                || !(subjects.get(0) instanceof String first) || !(subjects.get(1) instanceof String second)) {
            throw new IllegalArgumentException("Supply an operation ID, link or unlink, and two principal identifiers");
        }
        Path lockFile = stateFile.resolveSibling(FILE + ".lock");
        try (var channel = FileChannel.open(lockFile, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                var ignored = channel.lock()) {
            var state = read();
            var link = new Link(resolve(first, namespace, admitted, state), resolve(second, namespace, admitted, state));
            for (var receipt : state.receipts()) {
                if (!receipt.caller().equals(caller) || !receipt.operationId().equals(operationId)) continue;
                if (!receipt.action().equals(action) || !receipt.link().equals(link)) {
                    throw new IllegalArgumentException("Operation ID already binds a different principal change");
                }
                return receipt.result(namespace);
            }
            var links = new ArrayList<>(state.links());
            boolean changed = "link".equals(action) ? !links.contains(link) && links.add(link) : links.remove(link);
            var receipt = new Receipt(caller, operationId, action, link, changed);
            var receipts = new ArrayList<>(state.receipts());
            receipts.add(receipt);
            write(new State(1, issuer, resource, links, receipts));
            return receipt.result(namespace);
        } catch (IOException | OverlappingFileLockException e) {
            throw new IllegalStateException("Principal equivalence state is unavailable", e);
        }
    }

    private static String resolve(String identifier, String namespace, Set<String> admitted, State state) {
        if (!SourceIds.canonical(identifier)) return identifier;
        if (!namespace.equals(Namespaces.owner(identifier)))
            throw new IllegalArgumentException("Principal hash belongs to a different namespace");
        var candidates = new TreeSet<>(admitted);
        for (var alias : state.links()) {
            candidates.add(alias.first());
            candidates.add(alias.second());
        }
        for (var receipt : state.receipts()) {
            candidates.add(receipt.link().first());
            candidates.add(receipt.link().second());
        }
        return candidates.stream().filter(subject -> identifier.equals(TypedIds.securityPrincipal(namespace, subject)))
                .findFirst().orElseThrow(() -> new IllegalArgumentException("Unknown principal hash in this namespace"));
    }

    private State read() {
        try {
            var state = Json.MAPPER.readValue(Files.readString(stateFile), State.class);
            if (state == null || !issuer.equals(state.issuer()) || !resource.equals(state.resource())) {
                throw new IOException("Principal equivalence state belongs to a different OAuth resource");
            }
            return state;
        } catch (NoSuchFileException e) {
            return new State(1, issuer, resource, List.of(), List.of());
        } catch (IOException | IllegalArgumentException e) {
            throw new IllegalStateException("Principal equivalence state is unavailable", e);
        }
    }

    private void write(State state) throws IOException {
        byte[] encoded = Json.MAPPER.writeValueAsBytes(state);
        Path directory = stateFile.getParent();
        Path temporary = Files.createTempFile(directory, ".principal-equivalence-", ".tmp");
        try {
            Files.write(temporary, encoded);
            try (var file = FileChannel.open(temporary, StandardOpenOption.WRITE)) { file.force(true); }
            Files.move(temporary, stateFile, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            try (var parent = FileChannel.open(directory, StandardOpenOption.READ)) { parent.force(true); }
        } finally {
            Files.deleteIfExists(temporary);
        }
    }

    private record Link(String first, String second) {
        private Link {
            if (!validPrincipal(first) || !validPrincipal(second) || first.equals(second)) {
                throw new IllegalArgumentException("Two distinct exact principal IDs are required");
            }
            if (first.compareTo(second) > 0) {
                String swap = first;
                first = second;
                second = swap;
            }
        }

        private static boolean validPrincipal(String subject) {
            return subject != null && !subject.isEmpty() && subject.length() <= MAX_PRINCIPAL_LENGTH
                    && subject.codePoints().noneMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c));
        }
    }

    private record Receipt(String caller, String operationId, String action, Link link, boolean changed) {
        private Receipt {
            if (caller == null || caller.isBlank() || operationId == null || !OPERATION_ID.matcher(operationId).matches()
                    || action == null || !Set.of("link", "unlink").contains(action) || link == null) {
                throw new IllegalArgumentException("Invalid principal operation receipt");
            }
        }

        Map<String, Object> result(String namespace) {
            return Map.of("status", "complete", "operation_id", operationId, "action", action,
                    "namespace", namespace, "principals", List.of(TypedIds.securityPrincipal(namespace, link.first()),
                            TypedIds.securityPrincipal(namespace, link.second())).stream().sorted().toList(),
                    "changed", changed);
        }
    }

    private record State(int version, String issuer, String resource, List<Link> links, List<Receipt> receipts) {
        private State {
            if (version != 1 || links == null || receipts == null) {
                throw new IllegalArgumentException("Invalid principal equivalence state");
            }
            links = List.copyOf(links);
            receipts = List.copyOf(receipts);
        }
    }
}
