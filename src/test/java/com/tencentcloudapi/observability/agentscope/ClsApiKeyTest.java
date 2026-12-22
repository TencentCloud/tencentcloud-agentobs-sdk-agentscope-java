package com.tencentcloudapi.observability.agentscope;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import com.sun.net.httpserver.HttpServer;
import io.agentscope.core.tracing.TracerRegistry;
import io.opentelemetry.api.trace.Span;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import reactor.core.scheduler.Schedulers;

/** API Key authentication: precedence, validation and the headers actually sent. */
@SuppressWarnings("removal")
class ClsApiKeyTest {

    private static final String API_KEY = "test-api-key-value";

    private static boolean envSet(String key) {
        String value = System.getenv(key);
        return value != null && !value.isEmpty();
    }

    private static ClsConfig.Builder base() {
        return ClsConfig.builder()
                .endpoint("ap-guangzhou.cls.tencentcs.com")
                .topicId("topic-x");
    }

    @Test
    void apiKeyAloneIsEnough() {
        ClsConfig config = base().apiKey(API_KEY).build();
        assertTrue(config.usesApiKey());
        assertEquals(API_KEY, config.apiKey());
        assertEquals("https://ap-guangzhou.cls.tencentcs.com/v1/traces", config.otlpTracesUrl());
    }

    @Test
    void apiKeyIsTrimmedAndWinsOverSecrets() {
        ClsConfig config = base().apiKey("  " + API_KEY + "\n").secretId("id").secretKey("key").build();
        assertTrue(config.usesApiKey());
        assertEquals(API_KEY, config.apiKey());
    }

    @Test
    void secretsStillWorkWithoutApiKey() {
        assumeTrue(!envSet(ClsConfig.ENV_AGENTOBS_API_KEY) && !envSet(ClsConfig.ENV_API_KEY),
                "ambient API key would take precedence");
        ClsConfig config = base().secretId("id").secretKey("key").build();
        assertFalse(config.usesApiKey());
        assertTrue(config.authorizationHeader().startsWith("Basic "));
    }

    @Test
    void malformedApiKeyIsRejectedWithoutEcho() {
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> base().apiKey("bad key").secretId("id").secretKey("key").build());
        assertTrue(e.getMessage().contains(ClsConfig.ENV_AGENTOBS_API_KEY));
        assertTrue(e.getMessage().contains(ClsConfig.ENV_API_KEY));
        assertFalse(e.getMessage().contains("bad key"));
    }

    @Test
    void missingCredentialsMentionApiKey() {
        assumeTrue(!envSet(ClsConfig.ENV_AGENTOBS_API_KEY) && !envSet(ClsConfig.ENV_API_KEY)
                && !envSet(ClsConfig.ENV_AGENTOBS_SECRET_ID) && !envSet(ClsConfig.ENV_SECRET_ID),
                "ambient credentials present");
        IllegalStateException e = assertThrows(IllegalStateException.class, () -> base().build());
        assertTrue(e.getMessage().contains(ClsConfig.ENV_AGENTOBS_API_KEY));
        assertTrue(e.getMessage().contains(ClsConfig.ENV_AGENTOBS_SECRET_ID));
        assertTrue(e.getMessage().contains(ClsConfig.ENV_AGENTOBS_SECRET_KEY));
    }

    @Test
    void exporterSendsOnlyTheApiKey() throws Exception {
        List<Map<String, List<String>>> received = new CopyOnWriteArrayList<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/traces", exchange -> {
            received.add(exchange.getRequestHeaders());
            exchange.getRequestBody().readAllBytes();
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();
        try {
            ClsConfig config = ClsConfig.builder()
                    .endpoint("http://127.0.0.1:" + server.getAddress().getPort())
                    .topicId("topic-x")
                    .apiKey(API_KEY)
                    .secretId("id")
                    .secretKey("key")
                    .build();
            ClsObservability obs = ClsObservability.install(config);
            try {
                Span span = obs.tracer().spanBuilder("apikey-test").startSpan();
                span.end();
                obs.flush();
            } finally {
                obs.shutdown();
                Schedulers.resetOnScheduleHooks();
                TracerRegistry.resetToNoop();
            }
        } finally {
            server.stop(0);
        }

        assertFalse(received.isEmpty(), "no export request received");
        Map<String, List<String>> headers = received.get(0);
        assertEquals(List.of(API_KEY), headers.get("X-cls-apikey"));
        assertEquals(List.of("topic-x"), headers.get("Topic_id"));
        assertNull(headers.get("Authorization"), "Authorization must not be sent with an API key");
    }
}
