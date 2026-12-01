package com.datamodel.service.llm;

import com.datamodel.sql.DagNode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class LlmResponseParserTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final LlmResponseParser parser = new LlmResponseParser();

    private LlmConfig config() throws Exception {
        JsonNode json = mapper.readTree("{\"inputFields\":[\"remark\"],"
                + "\"outputField\":\"level\",\"enumValues\":[\"已下定\",\"未下定\"],"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"${input_text}\",\"unknownValue\":\"未知\"}");
        return LlmConfig.parse(new DagNode("n1", "llm", "LLM", json, json));
    }

    @Test
    void alignsByIdNotOrder() throws Exception {
        String content = "[{\"id\":\"3\",\"value\":\"未下定\"},{\"id\":\"1\",\"value\":\"已下定\"}]";
        LlmResponseParser.ParsedBatch batch = parser.parse(content, List.of(1L, 2L, 3L), config());
        assertEquals("已下定", batch.values().get(1L));
        assertEquals("未知", batch.values().get(2L));
        assertEquals("未下定", batch.values().get(3L));
        assertEquals(1, batch.missing());
    }

    @Test
    void numericIdIsAccepted() throws Exception {
        String content = "[{\"id\":1,\"value\":\"已下定\"}]";
        LlmResponseParser.ParsedBatch batch = parser.parse(content, List.of(1L), config());
        assertEquals("已下定", batch.values().get(1L));
        assertEquals(1, batch.matched());
    }

    @Test
    void duplicateIdLastWins() throws Exception {
        String content = "[{\"id\":\"1\",\"value\":\"已下定\"},{\"id\":\"1\",\"value\":\"未下定\"}]";
        LlmResponseParser.ParsedBatch batch = parser.parse(content, List.of(1L), config());
        assertEquals("未下定", batch.values().get(1L));
        assertEquals(1, batch.duplicate());
    }

    @Test
    void invalidEnumAndEmptyBecomeUnknown() throws Exception {
        String content = "[{\"id\":\"1\",\"value\":\"__INVALID_ENUM__\"},"
                + "{\"id\":\"2\",\"value\":\"\"},{\"id\":\"3\",\"value\":\"已下定\"}]";
        LlmResponseParser.ParsedBatch batch = parser.parse(content, List.of(1L, 2L, 3L), config());
        assertEquals("未知", batch.values().get(1L));
        assertEquals("未知", batch.values().get(2L));
        assertEquals(2, batch.invalid());
    }

    @Test
    void toleratesFenceAndNoise() throws Exception {
        String fence = "```json\n[{\"id\":\"1\",\"value\":\"已下定\"}]\n```";
        assertEquals("已下定", parser.parse(fence, List.of(1L), config()).values().get(1L));
        String noise = "好的，结果如下：\n[{\"id\":\"1\",\"value\":\"未下定\"}]\n如需调整请告知。";
        assertEquals("未下定", parser.parse(noise, List.of(1L), config()).values().get(1L));
    }

    @Test
    void badJsonIsRejected() throws Exception {
        LlmException e = assertThrows(LlmException.class,
                () -> parser.parse("{\"id\": \"broken\", \"value\":", List.of(1L), config()));
        assertEquals("LLM_PARSE_FAILED", e.getReason());
        assertNull(LlmResponseParser.extractJsonArray("no array here"));
    }

    @Test
    void objectValueIsStringifiedAndLongValueTruncated() throws Exception {
        JsonNode json = mapper.readTree("{\"inputFields\":[\"remark\"],"
                + "\"outputField\":\"level\",\"enumValues\":[],"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"${input_text}\",\"unknownValue\":\"未知\"}");
        LlmConfig config = LlmConfig.parse(new DagNode("n1", "llm", "LLM", json, json));

        String content = "[{\"id\":\"1\",\"value\":{\"a\":1}}]";
        assertEquals("{\"a\":1}", parser.parse(content, List.of(1L), config).values().get(1L));

        String longValue = "x".repeat(5000);
        String longContent = "[{\"id\":\"1\",\"value\":\"" + longValue + "\"}]";
        assertEquals(LlmResponseParser.VALUE_MAX_CHARS,
                parser.parse(longContent, List.of(1L), config).values().get(1L).length());
    }
}
