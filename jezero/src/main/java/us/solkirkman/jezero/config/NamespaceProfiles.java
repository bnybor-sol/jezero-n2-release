// SPDX-License-Identifier: MIT
// Copyright (c) 2026 Robyn Kirkman
package us.solkirkman.jezero.config;

import static us.solkirkman.jezero.bulk.Bulk.*;

import java.nio.file.*;
import java.nio.channels.FileChannel;
import java.util.*;
import us.solkirkman.jezero.bulk.SemanticMaintenance;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.management.ManagementService;

/** Resolves authenticated requests to a fixed local profile before touching a provider. */
public final class NamespaceProfiles {
    public static final class Rejected extends us.solkirkman.jezero.bulk.Bulk.Failure {
        Rejected(String code, String message) { super(code, message); }
    }

    private record Grant(String defaultPrefix, Set<String> read, Set<String> write) {}
    public record Selection(String prefix, Map<String, Object> request) {}
    private final Namespaces root;
    private final Map<String, Namespaces> profiles;
    private final Map<String, Grant> grants;
    private final boolean scoped;
    private final String descriptor;

    private NamespaceProfiles(Namespaces root, Map<String, Namespaces> profiles,
                              Map<String, Grant> grants, boolean scoped, String descriptor) {
        this.root = root;
        this.profiles = Map.copyOf(profiles);
        this.grants = Map.copyOf(grants);
        this.scoped = scoped;
        this.descriptor = descriptor;
    }

    public static NamespaceProfiles from(Properties config) {
        String policy = config.getProperty("namespace.policy");
        if (policy == null) {
            var old = Namespaces.from(config);
            return new NamespaceProfiles(old, Map.of(old.primary, old), Map.of(), false, "");
        }
        if (config.containsKey("namespace.read-prefixes"))
            throw new IllegalArgumentException("Scoped profiles own their read-prefix configuration");
        String root = Configuration.required(config, "namespace.primary-prefix");
        var input = Json.object(policy);
        fields(input, "profiles", "principals");
        var profiles = new TreeMap<String, Namespaces>();
        var readableCatalog = new TreeSet<String>();
        obj(input.get("profiles")).forEach((prefix, spec) -> {
            var profile = obj(spec);
            fields(profile, "read");
            var namespace = new Namespaces(prefix, prefixes(profile.getOrDefault("read", List.of())));
            profiles.put(prefix, namespace);
            readableCatalog.addAll(namespace.reads);
        });
        if (!profiles.containsKey(root)) throw new IllegalArgumentException("Root profile is undeclared");
        new Namespaces(root, readableCatalog); // Check physical collisions across the complete catalog.
        var grants = new TreeMap<String, Grant>();
        obj(input.get("principals")).forEach((principal, spec) -> {
            if (principal.isBlank() || principal.strip().length() != principal.length()
                    || principal.chars().anyMatch(Character::isISOControl))
                throw new IllegalArgumentException("Invalid authenticated principal");
            var grant = obj(spec);
            fields(grant, "default", "read", "write");
            String defaultPrefix = text(grant, "default");
            var read = prefixes(grant.get("read"));
            var write = prefixes(grant.getOrDefault("write", List.of()));
            if (!profiles.keySet().containsAll(read) || !read.containsAll(write)
                    || !read.contains(defaultPrefix))
                throw new IllegalArgumentException("Invalid default, profile or write grant");
            grants.put(principal, new Grant(defaultPrefix, read, write));
        });
        if (grants.isEmpty()) throw new IllegalArgumentException("Scoped namespace policy has no principals");
        var admission = new TreeMap<String, String>();
        for (String key : List.of("mcp.auth", "oauth.issuer", "oauth.resource", "oauth.audience",
                "oauth.management-resource", "oauth.management-audience", "oauth.allowed-subjects",
                "oauth.management-subjects", "oauth.root-subjects", "oauth.scopes",
                "oauth.semantic-maintenance-subjects", "oauth.semantic-maintenance-namespace"))
            if (config.containsKey(key)) admission.put(key, config.getProperty(key));
        return new NamespaceProfiles(profiles.get(root), profiles, grants, true,
                ManagementService.canonical(m("root", root, "policy", input, "admission", admission)));
    }

    private static Set<String> prefixes(Object value) {
        var out = new TreeSet<String>();
        for (Object item : list(value)) {
            if (!(item instanceof String prefix)) throw new IllegalArgumentException("Expected a prefix string");
            Namespaces.validPrefix(prefix);
            if (!out.add(prefix)) throw new IllegalArgumentException("Duplicate configured prefix");
        }
        return Collections.unmodifiableSet(out);
    }

    public Namespaces root() { return root; }
    public Set<String> keys() { return profiles.keySet(); }
    public boolean scoped() { return scoped; }

    public boolean canWrite(String prefix, String principal) {
        if (!scoped) return root.primary.equals(prefix);
        var grant = grants.get(principal);
        return grant != null && grant.write().contains(prefix);
    }

    public Selection select(Map<String, Object> request, String principal, boolean write) {
        String requested = null;
        if (request.containsKey("namespace")) {
            if (!(request.get("namespace") instanceof String))
                throw new Rejected("INVALID_REQUEST", "Invalid namespace selector");
            requested = (String) request.get("namespace");
            try {
                Namespaces.validPrefix(requested);
            } catch (IllegalArgumentException badPrefix) {
                throw new Rejected("INVALID_REQUEST", "Invalid namespace selector");
            }
        }
        Grant grant = scoped ? grants.get(principal) : null;
        if (scoped && grant == null) throw new Rejected("NAMESPACE_DENIED", "Namespace is not permitted");
        String prefix = requested == null ? scoped ? grant.defaultPrefix() : root.primary : requested;
        if (!profiles.containsKey(prefix) || (scoped && !(write ? grant.write() : grant.read()).contains(prefix)))
            throw new Rejected("NAMESPACE_DENIED", "Namespace is not permitted");
        return selection(prefix, request);
    }

    public Selection selectMaintenance(String tool, Map<String, Object> request, String grantedNamespace) {
        if (!SemanticMaintenance.isTool(tool) || !root.primary.equals(grantedNamespace)
                || !grantedNamespace.equals(request.getOrDefault("namespace", grantedNamespace))) {
            throw new Rejected("NAMESPACE_DENIED", "Request is outside the semantic maintenance grant");
        }
        return selection(grantedNamespace, request);
    }

    private static Selection selection(String prefix, Map<String, Object> request) {
        var clean = new LinkedHashMap<>(request);
        clean.remove("namespace");
        return new Selection(prefix, clean);
    }

    /** Change the persisted generation on every activated policy transition, including ABA. */
    public String generation(Path directory) {
        if (directory == null || (!scoped && !Files.exists(directory.resolve("namespace-policy.json")))) return "";
        try {
            Files.createDirectories(directory);
            try (var channel = FileChannel.open(directory.resolve(".namespace-policy.lock"),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE); var ignored = channel.lock()) {
                Path path = directory.resolve("namespace-policy.json");
                if (Files.exists(path)) {
                    var current = Json.object(Files.readString(path));
                    if (descriptor.equals(current.get("descriptor")))
                        return scoped ? text(current, "generation") : "";
                }
                String generation = UUID.randomUUID().toString();
                Path temporary = Files.createTempFile(directory, ".namespace-policy-", ".tmp");
                try {
                    Files.writeString(temporary, Json.string(m("descriptor", descriptor, "generation", generation)));
                    try (var data = FileChannel.open(temporary, StandardOpenOption.WRITE)) { data.force(true); }
                    Files.move(temporary, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    try (var parent = FileChannel.open(directory, StandardOpenOption.READ)) { parent.force(true); }
                } finally {
                    Files.deleteIfExists(temporary);
                }
                return scoped ? generation : "";
            }
        } catch (java.io.IOException|java.nio.channels.OverlappingFileLockException e) {
            throw new IllegalStateException("Namespace policy generation is unavailable", e);
        }
    }

    public Properties config(Properties base, String prefix, String generation) {
        if (!scoped) return base;
        var ns = profiles.get(prefix);
        var out = new Properties();
        out.putAll(base);
        out.setProperty("namespace.primary-prefix", prefix);
        out.setProperty("namespace.read-prefixes", String.join(",", ns.reads));
        out.setProperty("namespace.policy-generation", generation);
        return out;
    }

    public Map<String, Object> operation(Selection selection, String principal) {
        if (!scoped || !selection.request().containsKey("operation_id")) return selection.request();
        var scopedRequest = new LinkedHashMap<>(selection.request());
        var values = List.of(principal, text(scopedRequest, "operation_id"));
        scopedRequest.put("operation_id", Namespaces.digest(selection.prefix(),
                Json.string(values).getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        return scopedRequest;
    }

    public Map<String, Object> result(Selection selected, Map<String, Object> response) {
        if (Set.of("error", "conflict", "outcome_unknown", "rolled_back")
                .contains(String.valueOf(response.get("status"))))
            return response;
        var result = new LinkedHashMap<>(response);
        result.put("namespace", selected.prefix());
        return result;
    }
}
