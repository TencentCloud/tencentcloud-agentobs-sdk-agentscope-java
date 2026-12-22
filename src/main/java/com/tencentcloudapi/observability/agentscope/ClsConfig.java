package com.tencentcloudapi.observability.agentscope;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Resolves Tencent Cloud CLS configuration for OTLP/HTTP trace upload.
 *
 * <p>Resolution priority (highest first):
 * <ol>
 *     <li>Explicit values passed to the builder</li>
 *     <li>Process environment variables ({@code AGENTOBS_ENDPOINT} etc.;
 *         the legacy {@code CLS_ENDPOINT} names are still accepted)</li>
 *     <li>An optional {@code .env} file — {@code ./.env} or
 *         {@code ~/.agentobs-agentscope/config.env}. Existing environment
 *         variables are never overridden by the file.</li>
 * </ol>
 *
 * <p>Every setting accepts two variable names: the recommended
 * {@code AGENTOBS_*} name and its legacy {@code CLS_*} alias. Within a source
 * the {@code AGENTOBS_*} name wins; a blank {@code AGENTOBS_*} value falls
 * back to the legacy name. When both names are set to different values a
 * warning naming only the variables is logged once.
 *
 * <p>The same fields ({@code endpoint}/{@code topicId}/{@code secretId}/
 * {@code secretKey}) that the CLS-native SDK uses are reused here: with OTLP,
 * {@code secretId}/{@code secretKey} become the HTTP Basic {@code Authorization}
 * header and {@code topicId} becomes the {@code topic_id} header.
 *
 * <p>An {@code apiKey} ({@code AGENTOBS_API_KEY}) takes precedence over
 * {@code secretId}/{@code secretKey}: when set, it is sent as the
 * {@code x-cls-apikey} header and no {@code Authorization} header is sent.
 */
public final class ClsConfig {

    private static final Logger LOG = LoggerFactory.getLogger(ClsConfig.class);
    private static final Set<String> ENV_CONFLICT_WARNED = ConcurrentHashMap.newKeySet();
    static volatile Consumer<String> envConflictWarningSinkForTest;

    /**
     * Preferred environment variable names. Fall back to the legacy
     * {@code CLS_*} variables below when unset or blank.
     */
    public static final String ENV_AGENTOBS_ENDPOINT = "AGENTOBS_ENDPOINT";
    public static final String ENV_AGENTOBS_TOPIC_ID = "AGENTOBS_TOPIC_ID";
    /** CLS API Key; takes precedence over SecretId/SecretKey and is sent as x-cls-apikey. */
    public static final String ENV_AGENTOBS_API_KEY = "AGENTOBS_API_KEY";
    public static final String ENV_AGENTOBS_SECRET_ID = "AGENTOBS_SECRET_ID";
    public static final String ENV_AGENTOBS_SECRET_KEY = "AGENTOBS_SECRET_KEY";
    public static final String ENV_AGENTOBS_SERVICE_NAME = "AGENTOBS_SERVICE_NAME";
    public static final String ENV_AGENTOBS_SOURCE = "AGENTOBS_SOURCE";
    public static final String ENV_AGENTOBS_BATCH_SIZE = "AGENTOBS_BATCH_SIZE";
    public static final String ENV_AGENTOBS_DEBUG = "AGENTOBS_DEBUG";
    public static final String ENV_AGENTOBS_CAPTURE_FRAMEWORK_CALLS =
            "AGENTOBS_CAPTURE_FRAMEWORK_CALLS";
    public static final String ENV_AGENTOBS_PROPAGATE_ACROSS_SCHEDULERS =
            "AGENTOBS_PROPAGATE_ACROSS_SCHEDULERS";
    public static final String ENV_AGENTOBS_CAPTURE_FORMAT_CALLS =
            "AGENTOBS_CAPTURE_FORMAT_CALLS";
    /** Non-empty enables span-linkage debug output (see {@code ClsTracingMiddleware}). */
    public static final String ENV_AGENTOBS_TRACE_DEBUG = "AGENTOBS_TRACE_DEBUG";

    /** Legacy environment variable names, still accepted as fallbacks. */
    public static final String ENV_ENDPOINT = "CLS_ENDPOINT";
    public static final String ENV_TOPIC_ID = "CLS_TOPIC_ID";
    /**
     * CLS API Key. Takes precedence over {@link #ENV_SECRET_ID} /
     * {@link #ENV_SECRET_KEY}; sent as the {@code x-cls-apikey} header.
     */
    public static final String ENV_API_KEY = "CLS_API_KEY";
    public static final String ENV_SECRET_ID = "CLS_SECRET_ID";
    public static final String ENV_SECRET_KEY = "CLS_SECRET_KEY";
    public static final String ENV_SERVICE_NAME = "CLS_SERVICE_NAME";
    public static final String ENV_SOURCE = "CLS_SOURCE";
    public static final String ENV_BATCH_SIZE = "CLS_BATCH_SIZE";
    public static final String ENV_DEBUG = "CLS_DEBUG";
    /** Set to {@code 0/false/no} to stop tracing model calls the agent middleware never sees. */
    public static final String ENV_CAPTURE_FRAMEWORK_CALLS = "CLS_CAPTURE_FRAMEWORK_CALLS";
    /**
     * Set to {@code 0/false/no} to stop carrying turn context across Reactor {@code Scheduler}
     * hops. Only affects correlation of framework model calls dispatched as detached
     * subscriptions; those calls are still traced, just not attached to the originating turn.
     */
    public static final String ENV_PROPAGATE_ACROSS_SCHEDULERS =
            "CLS_PROPAGATE_ACROSS_SCHEDULERS";
    /**
     * Set to {@code 1/true/yes} to emit a {@code format} span for each prompt-formatting call.
     *
     * <p>Off by default: a formatter runs on every model call, so enabling this roughly doubles
     * the span count of a turn, and what it records is a re-encoding of the messages already on
     * the sibling {@code chat} span. Turn it on to debug provider-specific prompt assembly.
     */
    public static final String ENV_CAPTURE_FORMAT_CALLS = "CLS_CAPTURE_FORMAT_CALLS";
    /** Legacy name for {@link #ENV_AGENTOBS_TRACE_DEBUG}. */
    public static final String ENV_TRACE_DEBUG = "CLS_TRACE_DEBUG";

    private static final String DEFAULT_SERVICE_NAME = "agentscope-app";
    private static final int DEFAULT_BATCH_SIZE = 32;
    private static final int MAX_BATCH_SIZE = 1000;

    private final String endpoint;
    private final String topicId;
    private final String apiKey;
    private final String secretId;
    private final String secretKey;
    private final String serviceName;
    private final String source;
    private final int batchSize;
    private final boolean debug;
    private final boolean captureFrameworkModelCalls;
    private final boolean propagateAcrossSchedulers;
    private final boolean captureFormatCalls;

    private ClsConfig(String endpoint, String topicId, String apiKey, String secretId,
                      String secretKey, String serviceName, String source, int batchSize,
                      boolean debug, boolean captureFrameworkModelCalls,
                      boolean propagateAcrossSchedulers, boolean captureFormatCalls) {
        this.endpoint = endpoint;
        this.topicId = topicId;
        this.apiKey = apiKey;
        this.secretId = secretId;
        this.secretKey = secretKey;
        this.serviceName = serviceName;
        this.source = source;
        this.batchSize = batchSize;
        this.debug = debug;
        this.captureFrameworkModelCalls = captureFrameworkModelCalls;
        this.propagateAcrossSchedulers = propagateAcrossSchedulers;
        this.captureFormatCalls = captureFormatCalls;
    }

    public String endpoint() {
        return endpoint;
    }

    public String topicId() {
        return topicId;
    }

    /** CLS API Key, or an empty string when SecretId/SecretKey are used. */
    public String apiKey() {
        return apiKey;
    }

    /**
     * Whether uploads authenticate with {@link #apiKey()} rather than
     * {@code secretId}/{@code secretKey}. When true no {@code Authorization}
     * header is sent.
     */
    public boolean usesApiKey() {
        return !apiKey.isEmpty();
    }

    public String secretId() {
        return secretId;
    }

    public String secretKey() {
        return secretKey;
    }

    public String serviceName() {
        return serviceName;
    }

    public String source() {
        return source;
    }

    public int batchSize() {
        return batchSize;
    }

    public boolean debug() {
        return debug;
    }

    /**
     * Whether model calls that bypass the agent's middleware chain — the framework's own memory
     * flush / history summarisation prompts, which call {@code Model.stream()} directly — are
     * traced by hooking AgentScope's {@code TracerRegistry}. Defaults to {@code true}.
     */
    public boolean captureFrameworkModelCalls() {
        return captureFrameworkModelCalls;
    }

    /**
     * Whether the turn context is carried across Reactor {@code Scheduler} hops, via a
     * {@code Schedulers.onScheduleHook} that snapshots the turn on the submitting thread and
     * restores it around the task. Defaults to {@code true}.
     *
     * <p>This is what correlates a framework model call dispatched as a <em>detached</em>
     * subscription — {@code Mono.defer(..).subscribeOn(..).subscribe(cb, cb)}, which
     * {@code agentscope-harness}'s memory flush uses — with the turn that triggered it. Without
     * it such calls are still traced, but form their own traces whenever more than one session is
     * in flight.
     *
     * <p>The hook is process-wide: every task submitted to any Scheduler passes through it. Tasks
     * carrying no turn are returned unwrapped after three {@code ThreadLocal} reads, so the cost
     * to unrelated application code is small but not zero. Turn it off if your deployment cannot
     * accept a hook on the shared Reactor Schedulers, and accept uncorrelated framework spans.
     */
    public boolean propagateAcrossSchedulers() {
        return propagateAcrossSchedulers;
    }

    /**
     * Whether prompt-formatting calls get their own {@code format} span.
     *
     * @see #ENV_CAPTURE_FORMAT_CALLS
     */
    public boolean captureFormatCalls() {
        return captureFormatCalls;
    }

    /**
     * Build the {@code Authorization} header value for CLS's OTLP/HTTP trace
     * endpoint: {@code Basic base64(SecretId:SecretKey)}.
     *
     * <p>CLS authenticates OTLP uploads with HTTP Basic auth rather than a
     * signed request, so the exporter attaches this header on every batch.
     */
    public String authorizationHeader() {
        String raw = secretId + ":" + secretKey;
        String encoded = java.util.Base64.getEncoder()
                .encodeToString(raw.getBytes(StandardCharsets.UTF_8));
        return "Basic " + encoded;
    }

    /**
     * Full OTLP/HTTP traces URL for CLS: {@code <endpoint>/v1/traces}.
     *
     * <p>CLS accepts uploads on the standard OTLP/HTTP trace path {@code /v1/traces}
     * (the same path the official {@code otlptracehttp} exporter appends by default),
     * not a custom {@code /opentelemetry/...} path.
     */
    public String otlpTracesUrl() {
        String base = endpoint;
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        return base + "/v1/traces";
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Fluent builder that layers explicit values over env vars and a {@code .env} file. */
    public static final class Builder {
        private String endpoint;
        private String topicId;
        private String apiKey;
        private String secretId;
        private String secretKey;
        private String serviceName;
        private String source;
        private Integer batchSize;
        private Boolean debug;
        private Boolean captureFrameworkModelCalls;
        private Boolean propagateAcrossSchedulers;
        private Boolean captureFormatCalls;

        public Builder endpoint(String endpoint) {
            this.endpoint = endpoint;
            return this;
        }

        public Builder topicId(String topicId) {
            this.topicId = topicId;
            return this;
        }

        /**
         * CLS API Key. Takes precedence over {@link #secretId}/{@link #secretKey}:
         * when set it is sent as the {@code x-cls-apikey} header and no
         * {@code Authorization} header is sent.
         */
        public Builder apiKey(String apiKey) {
            this.apiKey = apiKey;
            return this;
        }

        public Builder secretId(String secretId) {
            this.secretId = secretId;
            return this;
        }

        public Builder secretKey(String secretKey) {
            this.secretKey = secretKey;
            return this;
        }

        public Builder serviceName(String serviceName) {
            this.serviceName = serviceName;
            return this;
        }

        public Builder source(String source) {
            this.source = source;
            return this;
        }

        public Builder batchSize(Integer batchSize) {
            this.batchSize = batchSize;
            return this;
        }

        public Builder debug(Boolean debug) {
            this.debug = debug;
            return this;
        }

        /**
         * Trace model calls that never enter the agent's middleware chain — the framework's own
         * memory flush / history summarisation prompts. Enabled by default.
         */
        public Builder captureFrameworkModelCalls(Boolean captureFrameworkModelCalls) {
            this.captureFrameworkModelCalls = captureFrameworkModelCalls;
            return this;
        }

        /**
         * Carry the turn context across Reactor {@code Scheduler} hops, so a framework model call
         * dispatched as a detached subscription (the framework's post-turn memory flush) is still
         * attributed to the turn that triggered it. Enabled by default.
         *
         * <p>Installs a process-wide {@code Schedulers.onScheduleHook}. Disable to keep the shared
         * Reactor Schedulers untouched, at the cost of such spans forming their own traces.
         */
        public Builder propagateAcrossSchedulers(Boolean propagateAcrossSchedulers) {
            this.propagateAcrossSchedulers = propagateAcrossSchedulers;
            return this;
        }

        /**
         * Emit a {@code format} span per prompt-formatting call. Disabled by default.
         *
         * <p>A formatter runs on every model call, so this roughly doubles a turn's span count
         * while recording a re-encoding of the messages already on the sibling {@code chat} span.
         * Enable it when debugging provider-specific prompt assembly.
         */
        public Builder captureFormatCalls(Boolean captureFormatCalls) {
            this.captureFormatCalls = captureFormatCalls;
            return this;
        }

        /**
         * Resolve the final configuration.
         *
         * @throws IllegalStateException when a required field is missing —
         *     {@code endpoint}, {@code topicId}, and either {@code apiKey} or
         *     {@code secretId} + {@code secretKey} — listing exactly which ones,
         *     or when the API Key is malformed.
         */
        public ClsConfig build() {
            Map<String, String> envFile = loadEnvFile();
            Map<String, String> processEnv = System.getenv();

            String resolvedEndpoint = normalizeEndpoint(
                    resolve(endpoint, ENV_AGENTOBS_ENDPOINT, ENV_ENDPOINT, processEnv, envFile, ""));
            String resolvedTopicId = resolve(topicId, ENV_AGENTOBS_TOPIC_ID, ENV_TOPIC_ID,
                    processEnv, envFile, "");
            String resolvedApiKey = resolve(apiKey, ENV_AGENTOBS_API_KEY, ENV_API_KEY,
                    processEnv, envFile, "").trim();
            String resolvedSecretId = resolve(secretId, ENV_AGENTOBS_SECRET_ID, ENV_SECRET_ID,
                    processEnv, envFile, "");
            String resolvedSecretKey = resolve(secretKey, ENV_AGENTOBS_SECRET_KEY, ENV_SECRET_KEY,
                    processEnv, envFile, "");
            String resolvedServiceName = resolve(serviceName, ENV_AGENTOBS_SERVICE_NAME,
                    ENV_SERVICE_NAME, processEnv, envFile, DEFAULT_SERVICE_NAME);
            String resolvedSource = resolve(source, ENV_AGENTOBS_SOURCE, ENV_SOURCE,
                    processEnv, envFile, "");
            if (resolvedSource.isEmpty()) {
                resolvedSource = detectLocalIp();
            }

            int resolvedBatchSize = DEFAULT_BATCH_SIZE;
            if (batchSize != null) {
                resolvedBatchSize = batchSize;
            } else {
                String raw = resolve(null, ENV_AGENTOBS_BATCH_SIZE, ENV_BATCH_SIZE,
                        processEnv, envFile, "");
                if (!raw.isEmpty()) {
                    try {
                        resolvedBatchSize = Integer.parseInt(raw.trim());
                    } catch (NumberFormatException ignored) {
                        resolvedBatchSize = DEFAULT_BATCH_SIZE;
                    }
                }
            }
            resolvedBatchSize = Math.max(1, Math.min(resolvedBatchSize, MAX_BATCH_SIZE));

            boolean resolvedDebug;
            if (debug != null) {
                resolvedDebug = debug;
            } else {
                String raw = resolve(null, ENV_AGENTOBS_DEBUG, ENV_DEBUG,
                        processEnv, envFile, "").trim().toLowerCase();
                resolvedDebug = raw.equals("1") || raw.equals("true") || raw.equals("yes");
            }

            boolean resolvedCaptureFrameworkCalls = true;
            if (captureFrameworkModelCalls != null) {
                resolvedCaptureFrameworkCalls = captureFrameworkModelCalls;
            } else {
                String raw = resolve(null, ENV_AGENTOBS_CAPTURE_FRAMEWORK_CALLS,
                        ENV_CAPTURE_FRAMEWORK_CALLS, processEnv, envFile, "").trim().toLowerCase();
                if (!raw.isEmpty()) {
                    resolvedCaptureFrameworkCalls =
                            !(raw.equals("0") || raw.equals("false") || raw.equals("no"));
                }
            }

            boolean resolvedPropagateAcrossSchedulers = true;
            if (propagateAcrossSchedulers != null) {
                resolvedPropagateAcrossSchedulers = propagateAcrossSchedulers;
            } else {
                String raw = resolve(null, ENV_AGENTOBS_PROPAGATE_ACROSS_SCHEDULERS,
                        ENV_PROPAGATE_ACROSS_SCHEDULERS, processEnv, envFile, "")
                        .trim().toLowerCase();
                if (!raw.isEmpty()) {
                    resolvedPropagateAcrossSchedulers =
                            !(raw.equals("0") || raw.equals("false") || raw.equals("no"));
                }
            }

            StringBuilder missing = new StringBuilder();
            if (resolvedEndpoint.isEmpty()) {
                missing.append("\n    ").append(ENV_AGENTOBS_ENDPOINT);
            }
            if (resolvedTopicId.isEmpty()) {
                missing.append("\n    ").append(ENV_AGENTOBS_TOPIC_ID);
            }
            // Auth precedence: API Key > SecretId + SecretKey. The key travels
            // verbatim in a header, so a malformed one is rejected (without echoing
            // it) rather than silently falling back to the secrets.
            if (!resolvedApiKey.isEmpty() && !isValidApiKey(resolvedApiKey)) {
                throw new IllegalStateException(
                        ENV_AGENTOBS_API_KEY + " / " + ENV_API_KEY
                                + " must not contain whitespace or control characters");
            }
            boolean hasSecrets = !resolvedSecretId.isEmpty() && !resolvedSecretKey.isEmpty();
            if (resolvedApiKey.isEmpty() && !hasSecrets) {
                if (resolvedSecretId.isEmpty() && resolvedSecretKey.isEmpty()) {
                    missing.append("\n    ").append(ENV_AGENTOBS_API_KEY).append(" (or ")
                            .append(ENV_AGENTOBS_SECRET_ID).append(" + ")
                            .append(ENV_AGENTOBS_SECRET_KEY).append(")");
                } else {
                    // A half-filled pair: name the one that is absent.
                    missing.append("\n    ")
                            .append(resolvedSecretId.isEmpty()
                                    ? ENV_AGENTOBS_SECRET_ID : ENV_AGENTOBS_SECRET_KEY);
                }
            }
            if (missing.length() > 0) {
                throw new IllegalStateException(
                        "CLS configuration incomplete, missing required field(s):" + missing
                                + "\n\n  Provide them via one of:\n"
                                + "    1. Environment variables: export AGENTOBS_ENDPOINT=... "
                                + "AGENTOBS_TOPIC_ID=... AGENTOBS_API_KEY=...\n"
                                + "       (or AGENTOBS_SECRET_ID=... AGENTOBS_SECRET_KEY=..."
                                + " instead of AGENTOBS_API_KEY;\n"
                                + "        the legacy CLS_* names are still accepted)\n"
                                + "    2. A .env file (./.env or ~/.agentobs-agentscope/config.env)\n"
                                + "    3. Builder args: ClsConfig.builder().endpoint(...)"
                                + ".topicId(...).apiKey(...).build()");
            }

            boolean resolvedCaptureFormatCalls = false;
            if (captureFormatCalls != null) {
                resolvedCaptureFormatCalls = captureFormatCalls;
            } else {
                String raw = resolve(null, ENV_AGENTOBS_CAPTURE_FORMAT_CALLS,
                        ENV_CAPTURE_FORMAT_CALLS, processEnv, envFile, "").trim().toLowerCase();
                resolvedCaptureFormatCalls =
                        raw.equals("1") || raw.equals("true") || raw.equals("yes");
            }

            return new ClsConfig(resolvedEndpoint, resolvedTopicId, resolvedApiKey,
                    resolvedSecretId, resolvedSecretKey, resolvedServiceName, resolvedSource,
                    resolvedBatchSize,
                    resolvedDebug, resolvedCaptureFrameworkCalls,
                    resolvedPropagateAcrossSchedulers, resolvedCaptureFormatCalls);
        }
    }

    // ── resolution helpers ────────────────────────────────────────────────

    /**
     * Resolve one setting: explicit &gt; process env {@code AGENTOBS_*} &gt; process env
     * {@code CLS_*} &gt; .env {@code AGENTOBS_*} &gt; .env {@code CLS_*} &gt; default.
     *
     * <p>A blank {@code AGENTOBS_*} value counts as unset and falls back to the legacy name.
     * Process environment variables of either spelling always win over the .env file. When the
     * two names are set to different values within the same source, the {@code AGENTOBS_*} value
     * wins and a warning naming only the variables is logged once.
     */
    static String resolve(String explicit, String primaryKey, String legacyKey,
                          Map<String, String> processEnv, Map<String, String> envFile,
                          String defaultValue) {
        if (explicit != null && !explicit.isEmpty()) {
            return explicit;
        }
        String envPrimary = processEnv.get(primaryKey);
        String envLegacy = processEnv.get(legacyKey);
        if (isSet(envPrimary)) {
            warnOnEnvConflict(primaryKey, legacyKey, envPrimary, envLegacy);
            return envPrimary;
        }
        if (isSet(envLegacy)) {
            return envLegacy;
        }
        String filePrimary = envFile.get(primaryKey);
        String fileLegacy = envFile.get(legacyKey);
        if (isSet(filePrimary)) {
            warnOnEnvConflict(primaryKey, legacyKey, filePrimary, fileLegacy);
            return filePrimary;
        }
        if (isSet(fileLegacy)) {
            return fileLegacy;
        }
        return defaultValue;
    }

    private static boolean isSet(String value) {
        return value != null && !value.trim().isEmpty();
    }

    static void resetEnvConflictWarningsForTest() {
        ENV_CONFLICT_WARNED.clear();
    }

    private static void warnOnEnvConflict(String primaryKey, String legacyKey,
                                          String primaryValue, String legacyValue) {
        if (!isSet(legacyValue) || primaryValue.trim().equals(legacyValue.trim())) {
            return;
        }
        if (ENV_CONFLICT_WARNED.add(primaryKey)) {
            String message = "both " + primaryKey + " and " + legacyKey
                    + " are set with different values, using " + primaryKey;
            LOG.warn(message);
            Consumer<String> sink = envConflictWarningSinkForTest;
            if (sink != null) {
                sink.accept(message);
            }
        }
    }

    /**
     * An API Key travels verbatim in a header, so whitespace or control characters
     * would make the request fail with the key echoed back in the error.
     */
    private static boolean isValidApiKey(String apiKey) {
        return apiKey.codePoints()
                .noneMatch(c -> Character.isWhitespace(c) || Character.isISOControl(c));
    }

    private static String normalizeEndpoint(String endpoint) {
        if (endpoint == null || endpoint.isEmpty()) {
            return "";
        }
        if (endpoint.contains("://")) {
            return endpoint;
        }
        return "https://" + endpoint;
    }

    /**
     * Load {@code KEY=value} pairs from the first existing candidate file.
     * Never throws — a missing/unreadable file yields an empty map.
     */
    private static Map<String, String> loadEnvFile() {
        Map<String, String> result = new LinkedHashMap<>();
        for (Path candidate : candidatePaths()) {
            if (candidate == null || !Files.isRegularFile(candidate)) {
                continue;
            }
            try (BufferedReader reader = Files.newBufferedReader(candidate, StandardCharsets.UTF_8)) {
                String line;
                while ((line = reader.readLine()) != null) {
                    parseLine(line, result);
                }
                return result;
            } catch (IOException ignored) {
                // Try the next candidate.
            }
        }
        return result;
    }

    private static Path[] candidatePaths() {
        Path cwdEnv = Paths.get(System.getProperty("user.dir", "."), ".env");
        String home = System.getProperty("user.home");
        Path homeEnv = home != null
                ? Paths.get(home, ".agentobs-agentscope", "config.env")
                : null;
        return new Path[]{cwdEnv, homeEnv};
    }

    private static void parseLine(String line, Map<String, String> out) {
        String stripped = line.trim();
        if (stripped.isEmpty() || stripped.startsWith("#") || !stripped.contains("=")) {
            return;
        }
        int eq = stripped.indexOf('=');
        String key = stripped.substring(0, eq).trim();
        if (key.isEmpty()) {
            return;
        }
        String value = stripped.substring(eq + 1).trim();
        if (value.length() >= 2
                && value.charAt(0) == value.charAt(value.length() - 1)
                && (value.charAt(0) == '\'' || value.charAt(0) == '"')) {
            value = value.substring(1, value.length() - 1);
        }
        out.put(key, value);
    }

    private static String detectLocalIp() {
        try {
            return java.net.InetAddress.getLocalHost().getHostAddress();
        } catch (Exception e) {
            return "127.0.0.1";
        }
    }
}
