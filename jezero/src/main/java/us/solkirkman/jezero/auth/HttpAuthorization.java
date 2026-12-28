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

package us.solkirkman.jezero.auth;

import com.auth0.jwk.Jwk;
import com.auth0.jwk.JwkException;
import com.auth0.jwk.JwkProvider;
import com.auth0.jwk.JwkProviderBuilder;
import com.auth0.jwk.NetworkException;
import com.auth0.jwk.SigningKeyNotFoundException;
import com.auth0.jwt.JWT;
import com.auth0.jwt.algorithms.Algorithm;
import com.auth0.jwt.exceptions.JWTVerificationException;

import us.solkirkman.jezero.config.Configuration;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.interfaces.RSAPublicKey;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;

/** HTTP admission shared by the MCP transport and its OAuth discovery metadata. */
public final class HttpAuthorization {
    public enum Failure {
        INVALID_TOKEN,
        INSUFFICIENT_SCOPE,
        KEYS_UNAVAILABLE
    }

    private final byte[] bearer;
    private final String issuer;
    private final String audience;
    private final String resource;
    private final String metadataUrl;
    private final List<String> scopes;
    private final List<String> authorizationScopes;
    private final Set<String> subjects;
    private final JwkProvider keys;
    private final Set<String> managers;
    private final boolean localManagement;
    private final Set<String> roots;
    private final Set<String> localRoots;
    private final boolean rawSurface;
    private final boolean advertisesManagement;
    private final boolean overlayAudience;
    private final Set<String> maintainers;
    private final String maintenanceNamespace;

    public static HttpAuthorization create(Properties config) {
        return new HttpAuthorization(config, null);
    }

    // A supplied provider permits isolated signed-token tests without an identity service.
    public HttpAuthorization(Properties config, JwkProvider provider) {
        this(config, provider, false);
    }

    private HttpAuthorization(Properties config, JwkProvider provider, boolean rawSurface) {
        this(config, provider, rawSurface, !rawSurface);
    }

    private HttpAuthorization(Properties config, JwkProvider provider, boolean rawSurface,
                              boolean advertisesManagement) {
        this.rawSurface = rawSurface;
        this.advertisesManagement = advertisesManagement;
        overlayAudience = !rawSurface && !advertisesManagement;
        roots = csv(Configuration.text(config, "oauth.root-subjects", ""));
        maintainers = csv(Configuration.text(config, "oauth.semantic-maintenance-subjects", ""));
        maintenanceNamespace = Configuration.text(config, "oauth.semantic-maintenance-namespace", "");
        if ((!maintainers.isEmpty() && maintenanceNamespace.isEmpty())
                || (!maintenanceNamespace.isEmpty() && !maintenanceNamespace.equals(
                        Configuration.text(config, "namespace.primary-prefix", ""))))
            throw new IllegalArgumentException("Semantic maintenance requires the exact primary namespace");
        localRoots = csv(Configuration.text(config, "root.principals", ""));
        localManagement = Configuration.flag(config, "management.enabled", false);
        managers =
                Arrays.stream(
                                Configuration.text(config, "oauth.management-subjects", "")
                                        .split(","))
                        .map(String::strip)
                        .filter(v -> !v.isEmpty())
                        .collect(Collectors.toUnmodifiableSet());
        String mode = Configuration.text(config, "mcp.auth", "bearer");
        if (mode.equals("bearer")) {
            if (!maintenanceNamespace.isEmpty())
                throw new IllegalArgumentException("Semantic maintenance requires an OAuth management audience");
            bearer =
                    Configuration.required(config, "mcp.bearer-token")
                            .getBytes(StandardCharsets.UTF_8);
            issuer = audience = resource = metadataUrl = null;
            scopes = authorizationScopes = List.of();
            subjects = Set.of();
            keys = null;
            return;
        }
        if (!mode.equals("oauth2"))
            throw new IllegalArgumentException("mcp.auth must be bearer or oauth2");
        bearer = null;
        issuer = https(Configuration.required(config, "oauth.issuer"));
        if (!issuer.endsWith("/"))
            throw new IllegalArgumentException("oauth.issuer must end with /");
        resource = https(Configuration.required(config, "oauth.resource"));
        URI uri = URI.create(resource);
        if (!uri.getRawPath().equals(Configuration.text(config, "mcp.path", "/mcp"))) {
            throw new IllegalArgumentException("oauth.resource path must equal mcp.path");
        }
        audience = Configuration.text(config, "oauth.audience", resource);
        metadataUrl =
                uri.getScheme()
                        + "://"
                        + uri.getRawAuthority()
                        + "/.well-known/oauth-protected-resource"
                        + uri.getRawPath();
        scopes = words(Configuration.text(config, "oauth.scopes", "graph:execute"));
        authorizationScopes =
                words(
                        Configuration.text(
                                config, "oauth.authorization-scopes", String.join(" ", scopes)));
        if (scopes.isEmpty() || !authorizationScopes.containsAll(scopes)) {
            throw new IllegalArgumentException(
                    "oauth.authorization-scopes must contain all required oauth.scopes");
        }
        subjects =
                Arrays.stream(Configuration.required(config, "oauth.allowed-subjects").split(","))
                        .map(String::strip)
                        .filter(s -> !s.isEmpty())
                        .collect(Collectors.toUnmodifiableSet());
        if (scopes.contains("graph:manage") || authorizationScopes.contains("graph:manage"))
            throw new IllegalArgumentException(
                    "graph:manage belongs to management tool metadata, not global required/sign-in"
                            + " scopes");
        if (!subjects.containsAll(managers))
            throw new IllegalArgumentException(
                    "Management subjects must already be allowed subjects");
        if (!subjects.containsAll(roots))
            throw new IllegalArgumentException("Root subjects must already be allowed subjects");
        if (!subjects.containsAll(maintainers) || !java.util.Collections.disjoint(roots, maintainers))
            throw new IllegalArgumentException("Semantic maintenance subjects must be admitted non-root principals");
        if (subjects.isEmpty())
            throw new IllegalArgumentException("oauth.allowed-subjects must not be empty");
        try {
            String jwks =
                    https(
                            Configuration.text(
                                    config, "oauth.jwks-uri", issuer + ".well-known/jwks.json"));
            keys =
                    provider != null
                            ? provider
                            : new JwkProviderBuilder(URI.create(jwks).toURL())
                                    .cached(10, Duration.ofMinutes(10))
                                    .rateLimited(10, 1, java.util.concurrent.TimeUnit.MINUTES)
                                    .timeouts(2000, 2000)
                                    .build();
        } catch (java.net.MalformedURLException error) {
            throw new IllegalArgumentException("Invalid oauth.jwks-uri", error);
        }
    }

    /** Separate audience, same trusted issuer/key provider; no role is inferred from admission. */
    public HttpAuthorization managementSurface(Properties config, String path) {
        Properties surface = new Properties();
        surface.putAll(config);
        surface.setProperty("mcp.path", path);
        if (oauth()) {
            URI ordinary = URI.create(resource);
            String expected = ordinary.getScheme() + "://" + ordinary.getRawAuthority() + path;
            surface.setProperty(
                    "oauth.resource",
                    Configuration.text(config, "oauth.management-resource", expected));
            surface.setProperty(
                    "oauth.audience",
                    Configuration.text(
                            config,
                            "oauth.management-audience",
                            surface.getProperty("oauth.resource")));
            if (surface.getProperty("oauth.audience").equals(audience))
                throw new IllegalArgumentException(
                        "Management must have a distinct OAuth audience");
        }
        return new HttpAuthorization(surface, keys, true);
    }

    /** Overlay tokens are confined to a dedicated audience and have no management role. */
    public HttpAuthorization overlaySurface(Properties config, String path, Set<String> subjects,
                                                    HttpAuthorization management) {
        var surface = new Properties();
        surface.putAll(config);
        surface.setProperty("mcp.path", path);
        URI ordinary = URI.create(resource);
        String overlayResource = ordinary.getScheme() + "://" + ordinary.getRawAuthority() + path;
        if (overlayResource.equals(audience) || overlayResource.equals(management.audience))
            throw new IllegalArgumentException("Overlay must have a distinct OAuth audience");
        surface.setProperty("oauth.resource", overlayResource);
        surface.setProperty("oauth.audience", overlayResource);
        surface.setProperty("oauth.allowed-subjects", String.join(",", subjects));
        surface.remove("oauth.root-subjects");
        surface.remove("oauth.management-subjects");
        surface.remove("oauth.semantic-maintenance-subjects");
        surface.remove("oauth.semantic-maintenance-namespace");
        return new HttpAuthorization(surface, keys, false, false);
    }

    public Failure authenticateRoot(String credential) {
        Failure failure = authenticate(credential);
        if (failure != null) return failure;
        boolean root =
                oauth()
                        ? roots.contains(principal(credential))
                        : localRoots.contains(principal(credential));
        return root ? null : Failure.INSUFFICIENT_SCOPE;
    }

    public Failure authenticateManagementSurface(String credential) {
        var failure = authenticate(credential);
        if (failure != null) return failure;
        String principal = principal(credential);
        return isRoot(principal) || maintenanceNamespace(principal) != null
                ? null : Failure.INSUFFICIENT_SCOPE;
    }

    public boolean isRoot(String principal) {
        return (oauth() ? roots : localRoots).contains(principal);
    }

    public boolean semanticMaintenanceEnabled() {
        return rawSurface && oauth() && !maintenanceNamespace.isEmpty();
    }

    public String maintenanceNamespace(String principal) {
        return semanticMaintenanceEnabled() && (roots.contains(principal) || maintainers.contains(principal))
                ? maintenanceNamespace : null;
    }

    private static Set<String> csv(String value) {
        return Arrays.stream(value.split(","))
                .map(String::strip)
                .filter(s -> !s.isEmpty())
                .collect(Collectors.toUnmodifiableSet());
    }

    /** Called only after successful authenticate, never a replacement for token verification. */
    public String principal(String credential) {
        return oauth()
                ? JWT.decode(credential.substring(7)).getSubject()
                : "bearer:" + credentialHash(bearer);
    }

    private static String credentialHash(byte[] bytes) {
        try {
            return java.util.HexFormat.of()
                    .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    public boolean oauth() {
        return bearer == null;
    }

    public Set<String> admittedSubjects() {
        return subjects;
    }

    public String metadataPath() {
        return URI.create(metadataUrl).getRawPath();
    }

    public Map<String, Object> metadata() {
        return Map.of(
                "resource",
                resource,
                "authorization_servers",
                List.of(issuer),
                "scopes_supported",
                discoveryScopes(),
                "bearer_methods_supported",
                List.of("header"));
    }

    private List<String> discoveryScopes() {
        var all = new java.util.ArrayList<>(authorizationScopes);
        if (advertisesManagement && !all.contains("graph:manage")) all.add("graph:manage");
        return List.copyOf(all);
    }

    public Map<String, Object> toolMetadata() {
        return toolMetadata(false);
    }

    public Map<String, Object> toolMetadata(boolean management) {
        return oauth()
                ? Map.of(
                        "securitySchemes",
                        List.of(
                                Map.of(
                                        "type",
                                        "oauth2",
                                        "scopes",
                                        management ? discoveryScopes() : authorizationScopes)))
                : Map.of();
    }

    public String challenge(Failure failure, boolean missing) {
        return challenge(failure, missing, false);
    }

    public String challenge(Failure failure, boolean missing, boolean management) {
        if (!oauth()) return "Bearer realm=\"Jezero\"";
        String challenge =
                "Bearer resource_metadata=\""
                        + metadataUrl
                        + "\", scope=\""
                        + String.join(" ", management ? discoveryScopes() : authorizationScopes)
                        + "\"";
        if (!missing) {
            challenge +=
                    failure == Failure.INSUFFICIENT_SCOPE
                            ? ", error=\"insufficient_scope\", error_description=\"Required scope"
                                    + " is missing\""
                            : ", error=\"invalid_token\", error_description=\"Sign in to"
                                    + " continue\"";
        }
        return challenge;
    }

    /** Null means admitted; no credential or token claim is logged or returned. */
    public Failure authenticate(String authorization) {
        return authenticate(authorization, false);
    }

    public Failure authenticate(String authorization, boolean management) {
        if (authorization == null || !authorization.regionMatches(true, 0, "Bearer ", 0, 7))
            return Failure.INVALID_TOKEN;
        String token = authorization.substring(7);
        if (token.isBlank() || token.length() > 16384) return Failure.INVALID_TOKEN;
        if (!oauth()) {
            if (!MessageDigest.isEqual(bearer, token.getBytes(StandardCharsets.UTF_8)))
                return Failure.INVALID_TOKEN;
            return management && !localManagement ? Failure.INSUFFICIENT_SCOPE : null;
        }
        try {
            var decoded = JWT.decode(token);
            for (String field : List.of("exp", "nbf", "iat")) {
                var claim = decoded.getClaim(field);
                if (claim.isMissing()) {
                    if (field.equals("exp")) return Failure.INVALID_TOKEN;
                } else if (!(claim.as(Object.class) instanceof Number number)
                        || !Double.isFinite(number.doubleValue())) {
                    return Failure.INVALID_TOKEN;
                }
            }
            if (!"RS256".equals(decoded.getAlgorithm())
                    || !decoded.getHeaderClaim("crit").isMissing()
                    || !decoded.getHeaderClaim("b64").isMissing()) return Failure.INVALID_TOKEN;
            String kid = decoded.getKeyId();
            if (kid == null || kid.isBlank() || kid.length() > 256) return Failure.INVALID_TOKEN;
            Jwk jwk = keys.get(kid);
            if (!"RSA".equals(jwk.getType())
                    || (jwk.getAlgorithm() != null && !"RS256".equals(jwk.getAlgorithm()))
                    || (jwk.getUsage() != null && !"sig".equals(jwk.getUsage())))
                return Failure.INVALID_TOKEN;
            if (!(jwk.getPublicKey() instanceof RSAPublicKey key)
                    || key.getModulus().bitLength() < 2048
                    || key.getModulus().bitLength() > 8192) return Failure.INVALID_TOKEN;
            var verified =
                    JWT.require(Algorithm.RSA256(key, null))
                            .withIssuer(issuer)
                            .withAudience(audience)
                            .withClaimPresence("exp")
                            .withClaimPresence("sub")
                            .build()
                            .verify(decoded);
            if (!subjects.contains(verified.getSubject())) return Failure.INVALID_TOKEN;
            if (overlayAudience) {
                // Auth0 includes its own UserInfo audience when a client requests OpenID.
                // The signed audience check above already requires this overlay's resource.
                var tokenAudiences = verified.getAudience();
                if (!(tokenAudiences.size() == 1
                        || (tokenAudiences.size() == 2 && tokenAudiences.contains(issuer + "userinfo"))))
                    return Failure.INVALID_TOKEN;
            }
            Set<String> granted =
                    new java.util.HashSet<>(words(verified.getClaim("scope").asString()));
            Object scp = verified.getClaim("scp").as(Object.class);
            if (scp instanceof String value) granted.addAll(words(value));
            else if (scp instanceof List<?> list)
                for (Object value : list) {
                    if (!(value instanceof String scope)) return Failure.INVALID_TOKEN;
                    granted.add(scope);
                }
            if (!granted.containsAll(scopes)) return Failure.INSUFFICIENT_SCOPE;
            if (management
                    && (!granted.contains("graph:manage")
                            || !granted.contains("graph:execute")
                            || !managers.contains(verified.getSubject())))
                return Failure.INSUFFICIENT_SCOPE;
            return null;
        } catch (NetworkException error) {
            return Failure.KEYS_UNAVAILABLE;
        } catch (SigningKeyNotFoundException
                | JWTVerificationException
                | IllegalArgumentException error) {
            return Failure.INVALID_TOKEN;
        } catch (JwkException error) {
            return Failure.KEYS_UNAVAILABLE;
        }
    }

    private static List<String> words(String value) {
        if (value == null || value.isBlank()) return List.of();
        List<String> result = Arrays.stream(value.strip().split("[,\\s]+")).distinct().toList();
        for (String scope : result) {
            if (scope.chars().anyMatch(c -> c < 33 || c > 126 || c == 34 || c == 92)) {
                throw new IllegalArgumentException("Invalid OAuth scope");
            }
        }
        return result;
    }

    private static String https(String text) {
        URI uri = URI.create(text);
        if (!"https".equals(uri.getScheme())
                || uri.getHost() == null
                || uri.getUserInfo() != null
                || uri.getRawQuery() != null
                || uri.getRawFragment() != null) {
            throw new IllegalArgumentException(
                    "OAuth URLs must be absolute HTTPS URLs without userinfo, query or fragment");
        }
        return uri.toString();
    }
}
