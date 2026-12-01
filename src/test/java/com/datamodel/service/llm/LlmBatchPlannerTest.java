package com.datamodel.service.llm;

import com.datamodel.sql.DagNode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LlmBatchPlannerTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private LlmConfig batchConfig() throws Exception {
        JsonNode json = mapper.readTree("{\"inputFields\":[\"remark\"],\"outputField\":\"level\","
                + "\"enumValues\":[\"已下定\",\"未下定\"],\"batchRows\":20,"
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"判断 ${input_text}，可选：${enum_list}\"}");
        return LlmConfig.parse(new DagNode("n1", "llm", "LLM", json, json));
    }

    private LlmConfig rowConfig() throws Exception {
        JsonNode json = mapper.readTree("{\"inputFields\":[\"remark\",\"status\"],"
                + "\"inputVariables\":[{\"field\":\"remark\",\"variable\":\"note\"},"
                + "{\"field\":\"status\",\"variable\":\"st\"}],"
                + "\"outputField\":\"level\",\"enumValues\":[\"已下定\",\"未下定\"],"
                + "\"batchRows\":20,\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"状态：${st}；备注：${note}；枚举：${enum_list}\"}");
        return LlmConfig.parse(new DagNode("n1", "llm", "LLM", json, json));
    }

    private static List<LlmRow> rows(int count, int valueChars) {
        List<LlmRow> rows = new ArrayList<>();
        for (int i = 1; i <= count; i++) {
            rows.add(new LlmRow(i, List.of("remark"), List.of("x".repeat(valueChars))));
        }
        return rows;
    }

    @Test
    void splitsOversizedBatchByHalf() throws Exception {
        LlmConfig config = batchConfig();
        LlmBatchPlanner planner = new LlmBatchPlanner(24000);
        LlmBatchPlanner.Plan plan = planner.plan(rows(20, 3219), config);

        assertEquals(4, plan.batches().size());
        for (LlmBatchPlanner.Batch batch : plan.batches()) {
            assertEquals(5, batch.rows().size());
            assertTrue(batch.prompt().length() <= 24000, "prompt 超限");
        }
        assertTrue(plan.overlong().isEmpty());
    }

    @Test
    void singleOverlongRowIsDegraded() throws Exception {
        LlmConfig config = batchConfig();
        LlmBatchPlanner planner = new LlmBatchPlanner(24000);
        LlmBatchPlanner.Plan plan = planner.plan(rows(1, 30000), config);

        assertTrue(plan.batches().isEmpty());
        assertEquals(1, plan.overlong().size());
        assertEquals(1L, plan.overlong().get(0).id());
    }

    @Test
    void keepsAllRowsAndOrder() throws Exception {
        LlmConfig config = batchConfig();
        LlmBatchPlanner planner = new LlmBatchPlanner(24000);
        List<LlmRow> rows = rows(25, 3219);
        LlmBatchPlanner.Plan plan = planner.plan(rows, config);

        List<Long> ids = new ArrayList<>();
        for (LlmBatchPlanner.Batch batch : plan.batches()) {
            for (LlmRow row : batch.rows()) {
                ids.add(row.id());
            }
        }
        assertEquals(25, ids.size());
        for (int i = 0; i < ids.size(); i++) {
            assertEquals(i + 1L, ids.get(i));
        }
    }

    @Test
    void inputTextIsNamedPayloadWithStringIds() throws Exception {
        LlmConfig config = rowConfig();
        LlmRow row = new LlmRow(10, config.fetchFields(), List.of("客户\"已付", "预订成功"));
        String json = LlmBatchPlanner.inputText(List.of(row), config);
        assertEquals("[{\"id\":\"10\",\"note\":\"客户\\\"已付\",\"st\":\"预订成功\"}]", json);
    }

    @Test
    void rowModePlansOneBatchPerRow() throws Exception {
        LlmConfig config = rowConfig();
        List<LlmRow> rows = List.of(
                new LlmRow(1, config.fetchFields(), List.of("a", "预订成功")),
                new LlmRow(2, config.fetchFields(), List.of("b", "已取消")));
        LlmBatchPlanner.Plan plan = new LlmBatchPlanner(24000).plan(rows, config);

        assertEquals(2, plan.batches().size());
        assertEquals(1, plan.batches().get(0).rows().size());
        String first = plan.batches().get(0).prompt();
        assertTrue(first.startsWith("状态：预订成功；备注：a；枚举：- 已下定\n- 未下定"), first);
        assertTrue(first.contains("当前记录（JSON 数组，仅含该行）：\n"
                + "[{\"id\":\"1\",\"note\":\"a\",\"st\":\"预订成功\"}]"), first);
        assertTrue(first.contains("格式为 [{\"id\":\"1\",\"value\":\"枚举值\"}]"), first);
        String second = plan.batches().get(1).prompt();
        assertTrue(second.startsWith("状态：已取消；备注：b；枚举：- 已下定\n- 未下定"), second);
        assertTrue(second.contains("[{\"id\":\"2\",\"note\":\"b\",\"st\":\"已取消\"}]"), second);
        assertEquals("[{\"id\":\"2\",\"note\":\"b\",\"st\":\"已取消\"}]",
                plan.batches().get(1).inputText());
        assertTrue(plan.overlong().isEmpty());
    }

    @Test
    void rowModeDegradesOverlongSingleRow() throws Exception {
        LlmConfig config = rowConfig();
        LlmRow row = new LlmRow(1, config.fetchFields(), List.of("x".repeat(30000), "s"));
        LlmBatchPlanner.Plan plan = new LlmBatchPlanner(24000).plan(List.of(row), config);

        assertTrue(plan.batches().isEmpty());
        assertEquals(1, plan.overlong().size());
    }
}
