package com.datamodel.service.llm;

import com.datamodel.common.BizException;
import com.datamodel.sql.DagNode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LlmClientTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicInteger calls = new AtomicInteger();
    private HttpServer server;
    private LlmClient client;

    @BeforeEach
    void setUp() {
        client = new LlmClient();
        client.setRetryBaseMillis(1L);
    }

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    private LlmConfig config() throws Exception {
        String endpoint = "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
        JsonNode json = mapper.readTree("{\"inputFields\":[\"remark\"],\"outputField\":\"level\","
                + "\"enumValues\":[\"已下定\",\"未下定\"],\"endpoint\":\"" + endpoint + "\","
                + "\"model\":\"mock-model\",\"promptTemplate\":\"${input_text}\","
                + "\"timeoutSeconds\":10,\"maxRetries\":2}");
        return LlmConfig.parse(new DagNode("n1", "llm", "LLM", json, json));
    }

    private void start(int firstStatus, int secondStatus, String content) throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        http.createContext("/v1/chat/completions", exchange -> {
            exchange.getRequestBody().readAllBytes();
            int call = calls.incrementAndGet();
            int status = call == 1 ? firstStatus : secondStatus;
            String body = status == 200
                    ? "{\"choices\":[{\"message\":{\"role\":\"assistant\",\"content\":"
                            + mapper.writeValueAsString(content) + "}}],"
                            + "\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,"
                            + "\"total_tokens\":15}}"
                    : "{\"error\":{\"message\":\"mock error\"}}";
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        http.start();
        server = http;
    }

    @Test
    void successReturnsContentAndUsage() throws Exception {
        start(200, 200, "[{\"id\":\"1\",\"value\":\"已下定\"}]");
        LlmClient.ChatResult result = client.chat(config(), "sk-test-key", "prompt", 10, 2);
        assertTrue(result.content().contains("已下定"));
        assertEquals(15, result.totalTokens());
        assertEquals(1, calls.get());
    }

    @Test
    void unauthorizedFailsImmediatelyWithoutRetry() throws Exception {
        start(401, 200, "[]");
        LlmException e = assertThrows(LlmException.class,
                () -> client.chat(config(), "sk-bad", "prompt", 10, 3));
        assertEquals("LLM_AUTH_FAILED", e.getReason());
        assertFalse(e.getMessage().contains("sk-bad"));
        assertEquals(1, calls.get());
    }

    @Test
    void rateLimitRetriesThenSucceeds() throws Exception {
        start(429, 200, "[{\"id\":\"1\",\"value\":\"未下定\"}]");
        LlmClient.ChatResult result = client.chat(config(), "sk-test", "prompt", 10, 2);
        assertTrue(result.content().contains("未下定"));
        assertEquals(2, calls.get());
    }

    @Test
    void persistentServerErrorExhaustsRetries() throws Exception {
        start(500, 500, "[]");
        LlmException e = assertThrows(LlmException.class,
                () -> client.chat(config(), "sk-test", "prompt", 10, 1));
        assertEquals("LLM_SERVER_ERROR", e.getReason());
        assertEquals(2, calls.get());
    }

    @Test
    void privateAndHttpEndpointsAreAccepted() {
        assertDoesNotThrow(() -> client.checkUrl("http://127.0.0.1:18080/v1", "n1"));
        assertDoesNotThrow(() -> client.checkUrl("http://192.168.10.13:8000/v1", "n1"));
        assertDoesNotThrow(() -> client.checkUrl("http://10.0.0.5:11434/api", "n1"));
        assertDoesNotThrow(() -> client.checkUrl("http://localhost:11434/v1", "n1"));
        assertDoesNotThrow(() -> client.checkUrl("https://api.example.com/v1", "n1"));
    }

    @Test
    void illegalUrlsAreStillRejected() {
        for (String url : new String[]{"ftp://example.com/v1", "not a url", "http://", "://x"}) {
            BizException e = assertThrows(BizException.class, () -> client.checkUrl(url, "n1"), url);
            assertEquals("LLM_ENDPOINT_INVALID", ((Map<?, ?>) e.getData()).get("reason"));
        }
    }

    @Test
    void chatWorksAgainstPrivateEndpointWithoutExtraConfig() throws Exception {
        start(200, 200, "[{\"id\":\"1\",\"value\":\"已下定\"}]");
        LlmClient.ChatResult result = client.chat(config(), "sk-test-key", "prompt", 10, 0);
        assertTrue(result.content().contains("已下定"));
        assertEquals(1, calls.get());
    }

    private void startModels(int status, String body) throws IOException {
        HttpServer http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        http.createContext("/v1/models", exchange -> {
            calls.incrementAndGet();
            String auth = exchange.getRequestHeaders().getFirst("Authorization");
            String text = auth == null || !auth.equals("Bearer sk-test-key")
                    ? "{\"error\":{\"message\":\"no key\"}}" : body;
            byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, bytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(bytes);
            }
        });
        http.start();
        server = http;
    }

    private String modelsUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/v1/models";
    }

    @Test
    void modelsAreDedupedAndSorted() throws IOException {
        startModels(200, "{\"data\":[{\"id\":\"qwen-plus\"},{\"id\":\"gpt-4o\"},"
                + "{\"id\":\"qwen-plus\"},{\"id\":\"\"}]}");
        assertEquals(java.util.List.of("gpt-4o", "qwen-plus"),
                client.listModels(modelsUrl(), "sk-test-key", 15, "n1"));
        assertEquals(1, calls.get());
    }

    @Test
    void modelsAuthFailureIsChineseAndHidesKey() throws IOException {
        startModels(401, "{\"error\":{\"message\":\"bad key\"}}");
        BizException e = assertThrows(BizException.class,
                () -> client.listModels(modelsUrl(), "sk-test-key", 15, "n1"));
        assertTrue(e.getMessage().contains("鉴权失败"));
        assertFalse(e.getMessage().contains("sk-test-key"));
        assertEquals("LLM_MODELS_FAILED", ((Map<?, ?>) e.getData()).get("reason"));
        assertEquals(1, calls.get());
    }

    @Test
    void modelsUnsupportedEndpointMessage() throws IOException {
        startModels(404, "{\"error\":{\"message\":\"not found\"}}");
        BizException e = assertThrows(BizException.class,
                () -> client.listModels(modelsUrl(), "sk-test-key", 15, "n1"));
        assertEquals("该地址不支持模型列表，请手动填写模型名称", e.getMessage());
    }

    @Test
    void modelsEmptyResponseIsUnsupported() throws IOException {
        startModels(200, "{\"data\":[]}");
        BizException e = assertThrows(BizException.class,
                () -> client.listModels(modelsUrl(), "sk-test-key", 15, "n1"));
        assertEquals("该地址不支持模型列表，请手动填写模型名称", e.getMessage());
    }

}
