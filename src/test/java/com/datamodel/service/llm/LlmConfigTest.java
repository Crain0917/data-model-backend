package com.datamodel.service.llm;

import com.datamodel.common.BizException;
import com.datamodel.sql.DagNode;
import com.datamodel.sql.OutputColumn;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LlmConfigTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final List<OutputColumn> upstream = List.of(
            new OutputColumn("remark", "STRING"),
            new OutputColumn("amount", "DECIMAL(10,2)"));

    private DagNode node(String config) throws Exception {
        JsonNode json = mapper.readTree(config);
        return new DagNode("n1", "llm", "LLM", json, json);
    }

    private String valid() {
        return "{\"alias\":\"a\",\"inputFields\":[\"remark\"],\"outputField\":\"status_level\","
                + "\"enumValues\":[\"已下定\",\"未下定\"],\"batchRows\":20,"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"gpt-4o-mini\","
                + "\"promptTemplate\":\"请判断 ${input_text}，可选：${enum_list}\","
                + "\"unknownValue\":\"未知\",\"timeoutSeconds\":60,\"maxRetries\":2}";
    }

    private void assertReason(String config, String reason) throws Exception {
        LlmConfig parsed = LlmConfig.parse(node(config));
        BizException e = assertThrows(BizException.class, () -> parsed.validate(upstream));
        assertEquals(reason, ((Map<?, ?>) e.getData()).get("reason"));
    }

    @Test
    void parsesDefaultsAndFrozenFields() throws Exception {
        LlmConfig config = LlmConfig.parse(node(
                "{\"inputFields\":[\"remark\"],\"outputField\":\"level\","
                        + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                        + "\"promptTemplate\":\"${input_text}\"}"));
        assertEquals("a", config.alias());
        assertEquals("未知", config.unknownValue());
        assertEquals(20, config.batchRows());
        assertEquals(60, config.timeoutSeconds());
        assertEquals(2, config.maxRetries());
        assertEquals("https://api.example.com/v1/chat/completions", config.chatUrl());
    }

    @Test
    void validConfigPasses() throws Exception {
        LlmConfig config = LlmConfig.parse(node(valid()));
        config.validate(upstream);
    }

    @Test
    void emptyEndpoint() throws Exception {
        assertReason(valid().replace("https://api.example.com/v1", ""), "LLM_ENDPOINT_EMPTY");
    }

    @Test
    void invalidScheme() throws Exception {
        assertReason(valid().replace("https://api.example.com/v1", "ftp://api.example.com/v1"),
                "LLM_ENDPOINT_INVALID");
    }

    @Test
    void emptyModel() throws Exception {
        assertReason(valid().replace("\"gpt-4o-mini\"", "\"\""), "LLM_MODEL_EMPTY");
    }

    @Test
    void emptyInputFields() throws Exception {
        assertReason(valid().replace("[\"remark\"]", "[]"), "LLM_INPUT_FIELDS_EMPTY");
    }

    @Test
    void unknownInputField() throws Exception {
        assertReason(valid().replace("[\"remark\"]", "[\"nope\"]"), "LLM_INPUT_FIELD_UNKNOWN");
    }

    @Test
    void outputFieldDuplicate() throws Exception {
        assertReason(valid().replace("\"status_level\"", "\"amount\""), "LLM_OUTPUT_FIELD_DUP");
    }

    @Test
    void templateWithoutAnyData() throws Exception {
        assertReason(valid().replace("请判断 ${input_text}，可选：${enum_list}", "只输出分类"),
                "LLM_TEMPLATE_NO_DATA");
    }

    @Test
    void rowModeUsesFieldVariable() throws Exception {
        LlmConfig config = LlmConfig.parse(node(valid().replace(
                "请判断 ${input_text}，可选：${enum_list}",
                "请判断 ${remark}，可选：${enum_list}，无法判断返回 ${fallback}")));
        config.validate(upstream);
        assertEquals(LlmConfig.Mode.ROW, config.mode());
        assertTrue(config.rowMode());
        String prompt = config.renderPrompt("", new LlmRow(1, List.of("remark"),
                List.of("客户已付定金")));
        assertEquals("请判断 客户已付定金，可选：- 已下定\n- 未下定，无法判断返回 未知", prompt);
    }

    @Test
    void batchModeStaysBatchWithFallback() throws Exception {
        LlmConfig config = LlmConfig.parse(node(valid()));
        assertEquals(LlmConfig.Mode.BATCH, config.mode());
        String prompt = config.renderPrompt("[{\"id\":\"1\"}]",
                new LlmRow(1, List.of("remark"), List.of("x")));
        assertTrue(prompt.contains("请判断 [{\"id\":\"1\"}]，可选："));
        assertFalse(prompt.contains("${fallback}"));
    }

    @Test
    void inputVariablesDefaultToFieldNames() throws Exception {
        LlmConfig config = LlmConfig.parse(node(valid()));
        assertEquals(1, config.variables().size());
        LlmVariable variable = config.variables().get(0);
        assertEquals("remark", variable.field());
        assertEquals("remark", variable.variable());
    }

    @Test
    void inputVariablesMapFieldToVariableAndFetchUnion() throws Exception {
        String json = "{\"inputFields\":[\"remark\"],"
                + "\"inputVariables\":[{\"field\":\"remark\",\"variable\":\"note\"},"
                + "{\"field\":\"amount\",\"variable\":\"amt\"}],"
                + "\"outputField\":\"level\",\"enumValues\":[\"已下定\"],\"batchRows\":20,"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"${note} / ${amt}\"}";
        LlmConfig config = LlmConfig.parse(node(json));
        config.validate(upstream);
        assertEquals(LlmConfig.Mode.ROW, config.mode());
        assertEquals(List.of("remark", "amount"), config.fetchFields());
        assertEquals(2, config.variables().size());
        String prompt = config.renderPrompt("", new LlmRow(1, config.fetchFields(),
                List.of("已付", "300")));
        assertEquals("已付 / 300", prompt);
    }

    @Test
    void invalidVariableName() throws Exception {
        String json = "{\"inputFields\":[\"remark\"],"
                + "\"inputVariables\":[{\"field\":\"remark\",\"variable\":\"1bad-name\"}],"
                + "\"outputField\":\"level\",\"enumValues\":[\"已下定\"],"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"${input_text}\"}";
        assertReason(json, "LLM_VAR_INVALID");
    }

    @Test
    void duplicateVariableName() throws Exception {
        String json = "{\"inputFields\":[\"remark\"],"
                + "\"inputVariables\":[{\"field\":\"remark\",\"variable\":\"v\"},"
                + "{\"field\":\"amount\",\"variable\":\"v\"}],"
                + "\"outputField\":\"level\",\"enumValues\":[\"已下定\"],"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"${input_text}\"}";
        assertReason(json, "LLM_VAR_DUP");
    }

    @Test
    void reservedVariableName() throws Exception {
        String json = "{\"inputFields\":[\"remark\"],"
                + "\"inputVariables\":[{\"field\":\"remark\",\"variable\":\"fallback\"}],"
                + "\"outputField\":\"level\",\"enumValues\":[\"已下定\"],"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"${fallback}\"}";
        assertReason(json, "LLM_VAR_INVALID");
    }

    private LlmConfig endpointConfig(String endpoint) throws Exception {
        return LlmConfig.parse(node("{\"inputFields\":[\"remark\"],\"outputField\":\"level\","
                + "\"endpoint\":\"" + endpoint + "\",\"model\":\"m\","
                + "\"promptTemplate\":\"${input_text}\"}"));
    }

    @Test
    void chatUrlAppendsCompletionsToBase() throws Exception {
        assertEquals("https://api.example.com/chat/completions",
                endpointConfig("https://api.example.com").chatUrl());
        assertEquals("https://api.example.com/v1/chat/completions",
                endpointConfig("https://api.example.com/v1").chatUrl());
        assertEquals("https://api.example.com/v1/chat/completions",
                endpointConfig("https://api.example.com/v1/").chatUrl());
    }

    @Test
    void chatUrlKeepsCompleteEndpointCaseInsensitive() throws Exception {
        assertEquals("https://api.example.com/chat/completions",
                endpointConfig("https://api.example.com/chat/completions").chatUrl());
        assertEquals("https://api.deepseek.com/v1/chat/completions",
                endpointConfig("https://api.deepseek.com/v1/chat/completions/").chatUrl());
        assertEquals("https://api.example.com/v1/Chat/Completions",
                endpointConfig("https://api.example.com/v1/Chat/Completions").chatUrl());
    }

    @Test
    void modelsUrlHandlesTrailingSlashAndCase() {
        assertEquals("https://api.example.com/v1/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1/chat/completions/"));
        assertEquals("https://api.example.com/v1/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1/Chat/Completions"));
        assertEquals("https://api.example.com/v1/Models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1/Models"));
        assertEquals("https://api.example.com/v1/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1/models/"));
    }

    @Test
    void modelsUrlNormalization() {
        assertEquals("https://api.example.com/v1/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1"));
        assertEquals("https://api.example.com/v1/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1/"));
        assertEquals("https://api.example.com/v1/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1/chat/completions"));
        assertEquals("https://api.example.com/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com"));
        assertEquals("https://api.example.com/v1/models",
                LlmConfig.normalizeModelsUrl("https://api.example.com/v1/models"));
    }

    @Test
    void batchRowsOutOfRange() throws Exception {
        assertReason(valid().replace("\"batchRows\":20", "\"batchRows\":0"),
                "LLM_BATCH_ROWS_OUT_OF_RANGE");
        assertReason(valid().replace("\"batchRows\":20", "\"batchRows\":201"),
                "LLM_BATCH_ROWS_OUT_OF_RANGE");
    }

    @Test
    void timeoutOutOfRange() throws Exception {
        assertReason(valid().replace("\"timeoutSeconds\":60", "\"timeoutSeconds\":0"),
                "LLM_TIMEOUT_OUT_OF_RANGE");
    }

    @Test
    void retriesOutOfRange() throws Exception {
        assertReason(valid().replace("\"maxRetries\":2", "\"maxRetries\":6"),
                "LLM_MAX_RETRIES_OUT_OF_RANGE");
    }

    @Test
    void enumEmptyEntry() throws Exception {
        assertReason(valid().replace("[\"已下定\",\"未下定\"]", "[\"已下定\",\"\"]"),
                "LLM_ENUM_INVALID");
    }

    @Test
    void placeholderDetection() throws Exception {
        assertTrue(LlmConfig.isPlaceholder(node("{\"inputFields\":[],\"outputField\":\"\"}")));
        assertFalse(LlmConfig.isPlaceholder(node(valid())));
    }
}
