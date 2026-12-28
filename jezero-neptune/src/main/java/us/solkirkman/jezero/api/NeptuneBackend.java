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

import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4SignerParams;
import software.amazon.awssdk.http.SdkHttpFullRequest;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.regions.Region;

import us.solkirkman.jezero.config.Configuration;
import us.solkirkman.jezero.config.Namespaces;
import us.solkirkman.jezero.config.NamespaceProfiles;
import us.solkirkman.jezero.bulk.BulkService;
import us.solkirkman.jezero.json.Json;
import us.solkirkman.jezero.query.NamespaceGremlin;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

public class NeptuneBackend implements Backend {
    private static final long LAMBDA_THROTTLE_WINDOW = TimeUnit.SECONDS.toNanos(30);
    private static final long LAMBDA_PACED_INTERVAL = TimeUnit.MILLISECONDS.toNanos(25);
    private static final long LAMBDA_ADMISSION_BACKOFF = TimeUnit.MILLISECONDS.toNanos(100);
    private final ThreadLocal<Boolean> nativeMutation = new ThreadLocal<>();
    private final LambdaAdmission readAdmission = new LambdaAdmission();
    private final LambdaAdmission writeAdmission = new LambdaAdmission();
    private Semaphore writerSlots;
    private URI endpoint;
    private URI lambdaInvocation;
    private URI lambdaWriteInvocation;
    private Namespaces namespaces;
    private HttpClient client;
    private AwsCredentialsProvider credentials;
    private String region;
    private static final int LAMBDA_SYNC_BYTES = 6 * 1024 * 1024;
    private boolean metadataEnabled;
    private boolean cypherSourceWrites;
    private BulkService bulk;
    private us.solkirkman.jezero.bulk.EndpointGraph endpointGraph;
    private us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph namespaceGraph;
    private NamespaceProfiles policy;
    private record Profile(Namespaces namespaces, String target, BulkService bulk) {}
    private final Map<String, Profile> profiles = new java.util.LinkedHashMap<>();

    @Override
    public synchronized boolean configure(Properties config) {
        close();
        try {
            policy = NamespaceProfiles.from(config);
            namespaces = policy.root();
            try {
                endpoint = URI.create(Configuration.required(config, "neptune.endpoint"));
            } catch (IllegalArgumentException error) {
                throw new IllegalArgumentException("Invalid neptune.endpoint URI");
            }
            boolean https = "https".equalsIgnoreCase(endpoint.getScheme());
            boolean testHttp =
                    "http".equalsIgnoreCase(endpoint.getScheme())
                            && Configuration.flag(config, "neptune.allow-http", false);
            if ((!https && !testHttp)
                    || endpoint.getHost() == null
                    || endpoint.getUserInfo() != null
                    || endpoint.getFragment() != null) {
                throw new IllegalArgumentException(
                        "neptune.endpoint requires HTTPS without embedded credentials or"
                                + " fragments");
            }
            int writerConcurrency = Configuration.integer(config, "neptune.max-concurrent-writes", 0, 0, Integer.MAX_VALUE);
            writerSlots = writerConcurrency == 0 ? null : new Semaphore(writerConcurrency, true);
            metadataEnabled = Configuration.flag(config, "neptune.metadata.enabled", false);
            cypherSourceWrites = Configuration.flag(config, "neptune.opencypher-source-writes", false);
            String auth = Configuration.text(config, "neptune.auth", "iam");
            if (auth.equals("iam")) {
                region = Configuration.required(config, "neptune.region");
                if (config.containsKey("neptune.aws.access-key-id")
                        || config.containsKey("neptune.aws.secret-access-key")) {
                    String key = Configuration.required(config, "neptune.aws.access-key-id");
                    String secret = Configuration.required(config, "neptune.aws.secret-access-key");
                    String session = Configuration.text(config, "neptune.aws.session-token", "");
                    credentials =
                            StaticCredentialsProvider.create(
                                    session.isEmpty()
                                            ? AwsBasicCredentials.create(key, secret)
                                            : AwsSessionCredentials.create(key, secret, session));
                } else if (config.containsKey("neptune.aws.profile")) {
                    credentials =
                            ProfileCredentialsProvider.create(
                                    Configuration.required(config, "neptune.aws.profile"));
                } else {
                    credentials = DefaultCredentialsProvider.builder().build();
                }
            } else if (!auth.equals("none")) {
                throw new IllegalArgumentException("neptune.auth must be iam or none");
            }
            String function = Configuration.text(config, "neptune.lambda-function", "");
            lambdaInvocation = invocationUri(function, auth);
            lambdaWriteInvocation = invocationUri(Configuration.text(config, "neptune.lambda-write-function", ""), auth);
            client =
                    HttpClient.newBuilder()
                            .version(HttpClient.Version.HTTP_1_1)
                            .followRedirects(HttpClient.Redirect.NEVER)
                            .build();
            boolean bulkEnabled = Configuration.flag(config, "bulk.enabled", false);
            var directory = bulkEnabled ? Configuration.path(config, "bulk.state-directory") : null;
            String generation = bulkEnabled ? policy.generation(directory) : "";
            var publications = new java.util.concurrent.ConcurrentHashMap<String, String>();
            for (String prefix : policy.keys()) {
                var scoped = policy.config(config, prefix, generation);
                var scope = Namespaces.from(scoped);
                String scopedTarget = scope.target("neptune:" + endpoint);
                BulkService service = null;
                if (bulkEnabled) {
                    var store = new us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph(
                            this::bulkQuery, cypherSourceWrites ? this::cypherQuery : null, scopedTarget, scoped,
                            publications, this::submitNativeWrite);
                    service = BulkService.managed(store, scoped,
                            policy.scoped() ? directory.resolve(prefix) : directory,
                            prefix.equals(namespaces.primary) ? endpointGraph : null);
                    if (prefix.equals(namespaces.primary)) namespaceGraph = store;
                }
                profiles.put(prefix, new Profile(scope, scopedTarget, service));
            }
            bulk = profiles.get(namespaces.primary).bulk();
            return true;
        } catch (RuntimeException error) {
            System.err.println("Neptune configuration failed: " + error.getMessage());
            close();
            return false;
        }
    }

    private URI invocationUri(String function, String auth) {
        if (function.isEmpty()) return null;
        if (!auth.equals("iam") || !function.matches("[A-Za-z0-9_-]{1,64}")
                || !region.matches("[a-z0-9-]+") || !"https".equalsIgnoreCase(endpoint.getScheme())
                || !"/gremlin".equals(endpoint.getPath()) || endpoint.getQuery() != null)
            throw new IllegalArgumentException("Private Lambda requires IAM, a function name and a writer /gremlin endpoint");
        return URI.create("https://lambda." + region
                + ".amazonaws.com/2015-03-31/functions/" + function + "/invocations");
    }

    @Override
    public List<Object> executeGremlin(String query) {
        if (client == null) throw new IllegalStateException("Neptune backend is not configured");
        if (query == null || query.isBlank())
            throw new IllegalArgumentException("query must not be blank");
        var plan = NamespaceGremlin.compile(query, namespaces);
        return namespaces.run(
                () -> {
                    if (plan.bootstrapControl()) {
                        var rows = submitNativeWrite(() -> bulkQuery(plan.query()));
                        if (rows.size() != 1)
                            throw new IllegalStateException("Namespace bootstrap outcome is unknown");
                        var control = us.solkirkman.jezero.bulk.Bulk.obj(
                                us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph.decode(rows.getFirst()));
                        if (!matchesControl(control, "node_id", namespaces.control())
                                || !matchesControl(control, "namespace", namespaces.primary)
                                || !matchesControl(control, "node_type", namespaces.name("control"))
                                || !matchesControl(control, "contract", us.solkirkman.jezero.bulk.Bulk.CONTRACT))
                            throw new IllegalArgumentException("Control address is occupied by incompatible data");
                        return List.of();
                    }
                    if (plan.mutation() && plan.selector() != null) {
                        var selected = bulkQuery(plan.selector() + ".valueMap(true)");
                        for (Object x : selected) {
                            var raw =
                                    us.solkirkman.jezero.bulk.Bulk.obj(
                                            us.solkirkman.jezero.neptune.bulk.NeptuneBulkGraph
                                                    .decode(x));
                            Object owner = raw.get(namespaces.name("namespace"));
                            if (owner instanceof List<?> list && list.size() == 1)
                                owner = list.getFirst();
                            if (!namespaces.primary.equals(owner))
                                throw new IllegalArgumentException(
                                        "Foreign namespace mutation rejected before effects");
                            Object writeOwner = raw.get(namespaces.name("write_owner"));
                            if (writeOwner instanceof List<?> list && list.size() == 1)
                                writeOwner = list.getFirst();
                            if (writeOwner != null) {
                                String writerId = (String) writeOwner;
                                namespaces.requireOwned(writerId);
                                var phases = bulkQuery("g.V(" + Json.string(writerId)
                                        + ").values(" + Json.string(namespaces.name("write_phase")) + ")");
                                if (!phases.equals(List.of("committed")))
                                    throw new IllegalArgumentException("Provisional or retired effects are immutable");
                            }
                            Object type = raw.get(namespaces.name("node_type"));
                            if (type instanceof List<?> list && list.size() == 1)
                                type = list.getFirst();
                            for (String reserved :
                                    List.of(
                                            "control",
                                            "receipt",
                                            "source_tree",
                                            "primary_binding",
                                            "synonym_identity",
                                            "vocabulary_assertion", "write_operation", "write_effect"))
                                if (namespaces.name(reserved).equals(type))
                                    throw new IllegalArgumentException(
                                            "Managed internal mutation is reserved");
                        }
                    }
                    if (namespaceGraph != null) {
                        if (plan.mutation() && bulk != null)
                            return bulk.withManagementMutation(() -> namespaceGraph.executeRaw(plan));
                        return namespaceGraph.executeRaw(plan);
                    }
                    if (plan.mutation())
                        throw new IllegalArgumentException(
                                "Namespace writes require prepared control and bulk.enabled");
                    return bulkQuery(plan.query());
                });
    }

    private boolean matchesControl(Map<String, Object> control, String field, String expected) {
        Object value = control.get(namespaces.name(field));
        return expected.equals(value) || List.of(expected).equals(value);
    }

    private List<Object> submitNativeWrite(Supplier<List<Object>> mutation) {
        var slots = writerSlots;
        try {
            if (slots != null) slots.acquire();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new BulkService.KnownAbort("NATIVE_ABORT", "Interrupted before admitting a Neptune mutation request");
        }
        nativeMutation.set(true);
        try {
            return mutation.get();
        } finally {
            nativeMutation.remove();
            if (slots != null) slots.release();
        }
    }

    private URI lambdaTarget() {
        return Boolean.TRUE.equals(nativeMutation.get()) && lambdaWriteInvocation != null
                ? lambdaWriteInvocation : lambdaInvocation;
    }

    private List<Object> bulkQuery(String query) {
        URI target = lambdaTarget();
        Map<String, Object> payload = target == null
                ? sendSigned(endpoint, "POST", Json.string(Map.of("gremlin", query)).getBytes(StandardCharsets.UTF_8),
                        "neptune-db")
                : invokeLambda(target, Map.of("target", endpoint.toString(), "op", "query", "gremlin", query));
        if (payload.get("status") instanceof Map<?, ?> status
                && status.get("code") instanceof Number code
                && code.intValue() >= 400) {
            throw new IllegalArgumentException(
                    "Neptune rejected Gremlin query: " + status.get("message"));
        }
        if (!(payload.get("result") instanceof Map<?, ?> result) || !result.containsKey("data")) {
            throw new IllegalStateException("Neptune response is missing result.data");
        }
        Object data = result.get("data");
        if (data instanceof Map<?, ?> typed && "g:List".equals(typed.get("@type")))
            data = typed.get("@value");
        List<Object> values =
                data instanceof List<?> list
                        ? new ArrayList<>(list)
                        : new ArrayList<>(Collections.singletonList(data));
        return values;
    }

    @Override
    public void configureEndpointGraph(us.solkirkman.jezero.bulk.EndpointGraph view) {
        endpointGraph = java.util.Objects.requireNonNull(view);
    }

    @Override
    public Map<String,Object> overlayRead(Map<String,Object> request, java.util.Set<String> allowed) {
        if (bulk == null) throw new UnsupportedOperationException("Bulk tools must be enabled");
        return bulk.overlayRead(request,allowed);
    }

    @Override
    public java.util.Map<String, Object> dataOperation(
            String tool, java.util.Map<String, Object> request, String principal) {
        var selected = policy.select(request, principal,
                java.util.Set.of("insert_source_trees", "bind_source_concepts",
                        us.solkirkman.jezero.bulk.Bulk.INGEST,
                        us.solkirkman.jezero.bulk.Bulk.ASSERT_SYNONYM).contains(tool)
                        || us.solkirkman.jezero.bulk.SemanticMaintenance.writes(tool));
        return runDataOperation(tool, selected, principal);
    }

    @Override
    public Map<String, Object> semanticMaintenanceOperation(
            String tool, Map<String, Object> request, String principal, String grantedNamespace) {
        return runDataOperation(tool, policy.selectMaintenance(tool, request, grantedNamespace), principal);
    }

    private Map<String, Object> runDataOperation(
            String tool, NamespaceProfiles.Selection selected, String principal) {
        var service = profiles.get(selected.prefix()).bulk();
        if (service == null)
            throw new UnsupportedOperationException(
                    "Configure bulk.enabled, bulk.state-directory and initialize the N2 bulk"
                            + " control");
        return policy.result(selected, service.handleData(tool, selected.request(), principal,
                policy.canWrite(selected.prefix(), principal)));
    }

    private Map<String, Object> send(URI uri, String method, byte[] body) {
        if (lambdaInvocation == null) return sendSigned(uri, method, body, "neptune-db");
        Map<String, Object> event = new java.util.LinkedHashMap<>();
        event.put("target", endpoint.toString());
        if (uri.equals(endpoint.resolve("/status")) && method.equals("GET")) {
            event.put("op", "status");
        } else if (uri.equals(endpoint.resolve("/pg/statistics/summary?mode=detailed")) && method.equals("GET")) {
            event.put("op", "summary");
        } else {
            throw new IllegalArgumentException("Unsupported private Neptune operation");
        }
        return invokeLambda(lambdaInvocation, event);
    }

    private Map<String,Object> invokeLambda(URI target, Map<String,Object> event) {
        boolean separateWriter = target.equals(lambdaWriteInvocation) && !target.equals(lambdaInvocation);
        var admission = separateWriter ? writeAdmission : readAdmission;
        boolean prioritize = !separateWriter && Boolean.TRUE.equals(nativeMutation.get());
        byte[] encoded = Json.string(event).getBytes(StandardCharsets.UTF_8);
        if (encoded.length > LAMBDA_SYNC_BYTES)
            throw new BulkService.KnownAbort("ATOMIC_UNIT_TOO_LARGE",
                    "AWS Lambda synchronous invocation needs " + encoded.length
                            + " bytes and allows " + LAMBDA_SYNC_BYTES + " bytes",
                    Map.of("measured_bytes", encoded.length, "limit_bytes", LAMBDA_SYNC_BYTES,
                            "limit_setting", "AWS Lambda synchronous invocation payload"));
        for (int attempt = 0; ; attempt++) {
            admission.awaitLambdaAdmission(prioritize);
            try {
                return sendSigned(target, "POST", encoded, "lambda");
            } catch (LambdaAdmissionThrottle throttled) {
                // The Lambda Invoke API rejected admission. The private function did not execute.
                admission.rejected(attempt);
                if (attempt == 3)
                    throw new TransportUnavailable("Private Neptune Lambda admission was throttled", throttled);
            }
        }
    }

    private static final class LambdaAdmission {
        private boolean pacingLambda;
        private long paceLambdaUntil;
        private long nextLambdaRequest;
        private int pacedMutationsWaiting;

        synchronized void rejected(int attempt) {
            long now = System.nanoTime();
            paceLambdaUntil = now + LAMBDA_THROTTLE_WINDOW;
            long retryAfter = now + (LAMBDA_ADMISSION_BACKOFF << attempt);
            nextLambdaRequest = pacingLambda && nextLambdaRequest - retryAfter > 0
                    ? nextLambdaRequest : retryAfter;
            pacingLambda = true;
            notifyAll();
        }

        synchronized void awaitLambdaAdmission(boolean mutation) {
            long now = System.nanoTime();
            if (!pacingLambda) return;
            if (mutation) pacedMutationsWaiting++;
            try {
                // Lambda rejected admission. Take slots as they become available
                // so speculative reads cannot reserve the next mutation's turn.
                while (pacingLambda) {
                    long remaining = paceLambdaUntil - now;
                    if (remaining <= 0) {
                        pacingLambda = false;
                        notifyAll();
                        return;
                    }
                    boolean eligible = mutation || pacedMutationsWaiting == 0;
                    long untilSlot = nextLambdaRequest - now;
                    if (eligible && untilSlot <= 0) {
                        nextLambdaRequest = now + LAMBDA_PACED_INTERVAL;
                        return;
                    }
                    TimeUnit.NANOSECONDS.timedWait(this, eligible ? Math.min(remaining, untilSlot) : remaining);
                    now = System.nanoTime();
                }
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                throw new TransportUnavailable("Private Neptune Lambda admission wait was interrupted", error);
            } finally {
                if (mutation && --pacedMutationsWaiting == 0) notifyAll();
            }
        }
    }

    private static final class LambdaAdmissionThrottle extends IllegalStateException {}

    private List<Object> cypherQuery(String query, Map<String,Object> parameters) {
        Map<String,Object> payload;
        URI target = lambdaTarget();
        if (target != null) {
            payload = invokeLambda(target, Map.of("target",endpoint.toString(),
                    "op","opencypher","query",query,"parameters",parameters));
        } else {
            String form = "query=" + URLEncoder.encode(query, StandardCharsets.UTF_8)
                    + "&parameters=" + URLEncoder.encode(Json.string(parameters), StandardCharsets.UTF_8);
            payload = sendSigned(endpoint.resolve("/openCypher"),"POST",
                    form.getBytes(StandardCharsets.UTF_8),"neptune-db",
                    "application/x-www-form-urlencoded","application/json");
        }
        if (!(payload.get("results") instanceof List<?> rows))
            throw new IllegalStateException("openCypher acknowledgement is missing");
        return new ArrayList<>(rows);
    }

    private Map<String,Object> sendSigned(URI uri, String method, byte[] body, String service) {
        return sendSigned(uri,method,body,service,"application/json","application/vnd.gremlin-v3.0+json");
    }

    private Map<String,Object> sendSigned(URI uri, String method, byte[] body, String service,
                                          String contentType, String accept) {
        var builder = HttpRequest.newBuilder(uri).version(HttpClient.Version.HTTP_1_1);
        Map<String, List<String>> headers =
                Map.of(
                        "Content-Type",
                        List.of(contentType),
                        "Accept",
                        List.of(accept));
        if (credentials != null) {
            var request =
                    SdkHttpFullRequest.builder()
                            .method(SdkHttpMethod.fromValue(method))
                            .uri(uri)
                            .headers(headers)
                            .contentStreamProvider(() -> new ByteArrayInputStream(body))
                            .build();
            headers =
                    Aws4Signer.create()
                            .sign(
                                    request,
                                    Aws4SignerParams.builder()
                                            .awsCredentials(credentials.resolveCredentials())
                                            .signingName(service)
                                            .signingRegion(Region.of(region))
                                            .build())
                            .headers();
        }
        headers.forEach(
                (key, values) -> {
                    if (!key.equalsIgnoreCase("host") && !key.equalsIgnoreCase("content-length")) {
                        values.forEach(value -> builder.header(key, value));
                    }
                });
        var pending =
                client.sendAsync(
                        builder.method(method, HttpRequest.BodyPublishers.ofByteArray(body))
                                .build(),
                        response -> service.equals("lambda") ? new LimitedBody(LAMBDA_SYNC_BYTES)
                                : HttpResponse.BodySubscribers.ofByteArray());
        try {
            HttpResponse<byte[]> response = pending.get();
            if (response.statusCode() < 200 || response.statusCode() >= 300) {
                if (response.statusCode() == 429 && service.equals("lambda"))
                    throw new LambdaAdmissionThrottle();
                if (response.statusCode() == 429 || response.statusCode() == 503)
                    throw new TransportUnavailable("Neptune transport returned HTTP " + response.statusCode(),null);
                if (service.equals("neptune-db")) {
                    try {
                        var error = Json.object(response.body());
                        checkNativeError(error.get("code"), error.get("detailedMessage"),error.get("requestId"));
                    } catch (IllegalArgumentException ignored) {
                        // Non-Neptune error bodies cannot prove a native transaction abort.
                    }
                }
                throw new IllegalStateException(
                        "Neptune HTTP status "
                                + response.statusCode()
                                + "; query outcome may be unknown. Do not automatically retry"
                                + " writes.");
            }
            Map<String, Object> payload = Json.object(response.body());
            if (response.headers().firstValue("x-amz-function-error").isPresent()) {
                if ("Neptune response exceeds private transport budget".equals(payload.get("errorMessage")))
                    throw new NativeResponseTooLarge();
                if (payload.get("errorType") instanceof String type
                        && java.util.Set.of("ProtocolError", "ReadTimeoutError", "ConnectTimeoutError",
                                "NewConnectionError").contains(type))
                    throw new TransportUnavailable("Private Neptune executor transport failed", null);
                throw new IllegalStateException("Private Neptune executor failed; query outcome may be unknown");
            }
            if (payload.containsKey("executor_error"))
                checkNativeError(payload.get("executor_error"), payload.get("detail"),payload.get("request_id"));
            if (payload.containsKey("executor_error"))
                throw new IllegalStateException("Neptune " + payload.get("executor_error")
                        + " (HTTP " + payload.get("http_status") + ", request " + payload.get("request_id")
                        + "); reconcile before retrying writes");
            return payload;
        } catch (InterruptedException error) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Neptune request interrupted; query outcome may be unknown", error);
        } catch (ExecutionException error) {
            if (error.getCause() instanceof NativeResponseTooLarge tooLarge) throw tooLarge;
            throw new TransportUnavailable(
                    "Neptune request failed; query outcome may be unknown. "
                            + "Do not automatically retry writes.",
                    error.getCause());
        }
    }

    public static final class TransportUnavailable extends IllegalStateException {
        TransportUnavailable(String message, Throwable cause) { super(message, cause); }
    }

    public static final class NativeCapacityExceeded extends IllegalStateException {
        NativeCapacityExceeded(String requestId) {
            super("Neptune rejected the transaction at its memory limit (MemoryLimitExceededException, request "
                    + requestId + ")");
        }
    }

    public static final class NativeResponseTooLarge extends IllegalStateException {
        NativeResponseTooLarge() { super("Neptune response exceeds its transport budget"); }
    }

    private static void checkNativeError(Object code, Object detail, Object requestId) {
        if (!(requestId instanceof String id) || id.isBlank()) return;
        if ("MemoryLimitExceededException".equals(code)) throw new NativeCapacityExceeded(id);
        if ("QueryTooLargeException".equals(code))
            throw new BulkService.KnownAbort("ATOMIC_UNIT_TOO_LARGE",
                    "Neptune rejected the native query at its size limit (request " + id + ")");
        if ("ConcurrentModificationException".equals(code))
            throw new BulkService.KnownAbort("GRAPH_CHANGED", "Neptune aborted a conflicting transaction");
        if ("FailureByQueryException".equals(code) && "N2_NATIVE_GUARD".equals(detail))
            throw new BulkService.KnownAbort("GRAPH_CHANGED", "Neptune transaction guard rejected the operation");
    }

    @Override
    public Map<String, Object> manageGraph(Map<String, Object> raw) {
        return manageGraph(raw, "stdio");
    }

    @Override
    public Map<String, Object> manageGraph(Map<String, Object> raw, String principal) {
        if (client == null) throw new IllegalStateException("Neptune backend is not configured");
        var selected = policy.select(raw, principal, java.util.Set.of(
                "ensure_schema", "ensure_index", "maintain_index", "get_operation")
                .contains(String.valueOf(raw.get("operation"))));
        var profile = profiles.get(selected.prefix());
        var namespaces = profile.namespaces();
        var r = us.solkirkman.jezero.management.ManagementRequest.validate(
                policy.operation(selected, principal));
        String op = (String) r.get("operation");
        Map<String, Object> data;
        String status = "succeeded";
        switch (op) {
            case "capabilities" -> {
                var info = new java.util.LinkedHashMap<String, Object>();
                info.put(
                        "operations",
                        List.of(
                                "capabilities",
                                "inspect_schema",
                                "inspect_indexes",
                                "get_operation"));
                info.put("schema", "schemaless");
                info.put("source_write_mode", cypherSourceWrites ? "opencypher_scalar" : "gremlin");
                info.put("ddl", "unsupported");
                info.put("summary_configured", metadataEnabled);
                info.put("optional_osgp", "unknown");
                info.put("engine_version", "unknown");
                if (metadataEnabled)
                    try {
                        var nativeStatus = send(endpoint.resolve("/status"), "GET", new byte[0]);
                        if (nativeStatus.get("dbEngineVersion") instanceof String v)
                            info.put("engine_version", v);
                    } catch (RuntimeException e) {
                        info.put("metadata_status", "unavailable");
                    }
                data = info;
            }
            case "inspect_schema" -> {
                var info = new java.util.LinkedHashMap<String, Object>();
                info.put("enforced", false);
                info.put("schema", "schemaless");
                info.put("coverage", "unavailable");
                info.put("observed_metadata", Map.of());
                if (!metadataEnabled) {
                    status = "unavailable";
                    info.put(
                            "reason",
                            "Enable neptune.metadata.enabled with graph-summary permissions; no"
                                    + " implicit scans are performed");
                } else
                    try {
                        var response =
                                send(
                                        endpoint.resolve("/pg/statistics/summary?mode=detailed"),
                                        "GET",
                                        new byte[0]);
                        if (!(response.get("payload") instanceof Map<?, ?> payload)
                                || !(payload.get("graphSummary") instanceof Map<?, ?>))
                            throw new IllegalStateException("Graph summary is not available");
                        var summary = new java.util.LinkedHashMap<String, Object>();
                        for (String key : List.of("version", "lastStatisticsComputationTime"))
                            if (payload.containsKey(key)) summary.put(key, payload.get(key));
                        var graph = (Map<?, ?>) payload.get("graphSummary");
                        var known = new java.util.TreeSet<String>(namespaces.reads);
                        for (String key : List.of("nodeProperties", "edgeProperties"))
                            if (graph.get(key) instanceof List<?> values)
                                for (Object v : values)
                                    if (v instanceof Map<?, ?> fields)
                                        for (Object field : fields.keySet()) {
                                            String name = String.valueOf(field);
                                            if (name.endsWith("namespace"))
                                                try {
                                                    String owner =
                                                            name.substring(
                                                                    0,
                                                                    name.length()
                                                                            - "namespace".length());
                                                    Namespaces.validPrefix(owner);
                                                    known.add(owner);
                                                } catch (IllegalArgumentException ignored) {
                                                }
                                        }
                        var catalog = new Namespaces(namespaces.primary, known);
                        var filtered = new java.util.TreeMap<String, Object>();
                        for (String key :
                                List.of(
                                        "nodeLabels",
                                        "edgeLabels",
                                        "nodeProperties",
                                        "edgeProperties")) {
                            var names = new java.util.TreeSet<String>();
                            if (graph.get(key) instanceof List<?> values)
                                for (Object v : values) {
                                    var candidates =
                                            v instanceof Map<?, ?> fields
                                                    ? fields.keySet()
                                                    : java.util.Set.of(v);
                                    for (Object field : candidates) {
                                        String name = String.valueOf(field);
                                        if (namespaces.reads.contains(catalog.schemaOwner(name)))
                                            names.add(name);
                                    }
                                }
                            filtered.put(key, new ArrayList<>(names));
                        }
                        summary.put("graphSummary", filtered);
                        info.put("observed_metadata", summary);
                        info.put("scoped_counts_available", false);
                        info.put("complete", false);
                        info.put(
                                "coverage",
                                "readable namespace names from backend statistics; descriptive, not"
                                    + " a complete live schema; scoped counts unavailable");
                    } catch (RuntimeException e) {
                        status = "unavailable";
                        info.put(
                                "reason",
                                "Neptune summary unavailable; check target metadata capability and"
                                        + " credentials");
                    }
                data = info;
            }
            case "inspect_indexes" ->
                    data =
                            Map.of(
                                    "indexes",
                                    List.of("SPOG", "POGS", "GPSO").stream()
                                            .map(
                                                    n ->
                                                            Map.of(
                                                                    "name",
                                                                    n,
                                                                    "classification",
                                                                    "automatically_managed",
                                                                    "owner",
                                                                    "neptune",
                                                                    "basis",
                                                                    "https://docs.aws.amazon.com/neptune/latest/userguide/feature-overview-storage-indexing.html"))
                                            .toList(),
                                    "optional_osgp",
                                    "unknown",
                                    "live_optional_configuration_observed",
                                    false);
            case "get_operation" -> {
                status = "unavailable";
                data =
                        Map.of(
                                "operation_id",
                                r.get("operation_id"),
                                "reason",
                                "No management mutation jobs are supported by this Neptune"
                                        + " provider");
            }
            default -> {
                status = "unsupported";
                data =
                        Map.of(
                                "reason",
                                "Neptune does not expose JanusGraph schema/custom-index DDL or"
                                        + " lifecycle management. Built-in indexes do not satisfy"
                                        + " requested type, uniqueness, or key-order constraints.");
            }
        }
        var result = new java.util.LinkedHashMap<String, Object>();
        result.putAll(
                Map.of(
                        "backend",
                        "neptune",
                        "target",
                        profile.target(),
                        "status",
                        status,
                        "changed",
                        false,
                        "data",
                        data,
                        "namespaces",
                        namespaces.descriptor(),
                        "name_mappings",
                        namespaces.mappings()));
        result.put("view_generation", profile.bulk() == null ? null : profile.bulk().viewGeneration());
        return policy.result(selected, result);
    }

    @Override
    public synchronized void close() {
        profiles.values().forEach(profile -> { if (profile.bulk() != null) profile.bulk().close(); });
        profiles.clear();
        bulk = null;
        namespaceGraph = null;
        lambdaInvocation = null;
        lambdaWriteInvocation = null;
        if (client != null) {
            client.shutdownNow();
            client = null;
        }
        if (credentials instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception ignored) {
            }
        }
        credentials = null;
    }

    private static final class LimitedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final int maximum;
        private final ByteArrayOutputStream data = new ByteArrayOutputStream();
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private Flow.Subscription subscription;

        LimitedBody(int maximum) {
            this.maximum = maximum;
        }

        @Override
        public CompletionStage<byte[]> getBody() {
            return body;
        }

        @Override
        public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(Long.MAX_VALUE);
        }

        @Override
        public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                if (buffer.remaining() > maximum - data.size()) {
                    subscription.cancel();
                    body.completeExceptionally(
                            new NativeResponseTooLarge());
                    return;
                }
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                data.writeBytes(bytes);
            }
        }

        @Override
        public void onError(Throwable error) {
            body.completeExceptionally(error);
        }

        @Override
        public void onComplete() {
            body.complete(data.toByteArray());
        }
    }
}
