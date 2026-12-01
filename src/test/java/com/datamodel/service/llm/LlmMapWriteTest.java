package com.datamodel.service.llm;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.service.doris.StreamLoadResult;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LlmMapWriteTest {

    private static Map<Long, String> values() {
        Map<Long, String> values = new LinkedHashMap<>();
        values.put(1L, "已下定");
        values.put(2L, "未\"下定");
        return values;
    }

    @Test
    void bodyIsJsonLines() {
        String body = new String(LlmExecuteService.mapBody(values()), StandardCharsets.UTF_8);
        assertEquals("{\"dm_vid\":1,\"dm_value\":\"已下定\"}\n"
                + "{\"dm_vid\":2,\"dm_value\":\"未\\\"下定\"}\n", body);
    }

    @Test
    void labelUsesFlowNodeBatchIndexAndRunToken() {
        assertEquals("dmllm_187_llm1_3_r1", LlmExecuteService.mapLabel(187L, "llm1", 3, "r1"));
        assertEquals("dmllm_9_node_x_1_r1", LlmExecuteService.mapLabel(9L, "node-x", 1, "r1"));
        assertTrue(LlmExecuteService.mapLabel(9L, "llm1", 1, "a")
                .startsWith("dmllm_9_llm1_1_"));
        assertTrue(LlmExecuteService.mapLabel(9L, "llm1", 1, "b")
                .startsWith("dmllm_9_llm1_1_"));
    }

    @Test
    void runTokenIsStableFormatAndUnique() {
        assertTrue(LlmExecuteService.runToken().matches("[A-Za-z0-9]+"));
        assertTrue(!LlmExecuteService.runToken().equals(LlmExecuteService.runToken()));
    }

    @Test
    void loadedRowCountMustMatch() {
        assertDoesNotThrow(() -> LlmExecuteService.checkLoadedRows(
                new StreamLoadResult(true, 2, "Success", "", 5), 2, "l1"));

        BizException e = assertThrows(BizException.class, () -> LlmExecuteService.checkLoadedRows(
                new StreamLoadResult(true, 1, "Success", "", 5), 2, "l1"));
        assertEquals(ErrorCode.DORIS_EXEC_FAILED, e.getErrorCode());
        assertTrue(e.getMessage().contains("预期 2 行，实际 1 行"));
    }

    @Test
    void labelAlreadyExistsIsTreatedAsCommitted() {
        assertDoesNotThrow(() -> LlmExecuteService.checkLoadedRows(
                new StreamLoadResult(true, 0, "Label Already Exists", "Label Already Exists", 5),
                2, "l1"));
    }
}
