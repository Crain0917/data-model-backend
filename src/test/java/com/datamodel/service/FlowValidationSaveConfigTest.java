package com.datamodel.service;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 保存画布的结构性配置校验：只拦截必填结构项为空，其余算子保持宽松。 */
class FlowValidationSaveConfigTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private JsonNode dag(String nodes) throws Exception {
        return mapper.readTree("{\"nodes\":[" + nodes + "],\"edges\":[]}");
    }

    private static String columnsToRows(String nameOutput, String valueOutput) {
        return "{\"id\":\"c2r\",\"type\":\"columns_to_rows\",\"data\":{\"config\":{"
                + "\"keepFields\":[\"id\"],\"valueFields\":[{\"field\":\"v1\",\"label\":\"A\"}],"
                + "\"nameOutput\":\"" + nameOutput + "\",\"valueOutput\":\"" + valueOutput + "\","
                + "\"valueType\":\"STRING\",\"skipNull\":false}}}";
    }

    @Test
    void columnsToRowsEmptyNameOutputIsRejected() throws Exception {
        BizException e = assertThrows(BizException.class,
                () -> FlowValidation.validateSaveConfig(dag(columnsToRows("", "val"))));
        assertEquals(ErrorCode.DAG_INVALID, e.getErrorCode());
        Map<?, ?> data = (Map<?, ?>) e.getData();
        assertEquals("c2r", data.get("nodeId"));
        assertEquals("COLUMNS_TO_ROWS_OUTPUT_EMPTY", data.get("reason"));
        assertTrue(e.getMessage().contains("名称列"), e.getMessage());
        assertTrue(e.getMessage().contains("c2r"), e.getMessage());
    }

    @Test
    void columnsToRowsEmptyValueOutputIsRejected() throws Exception {
        BizException e = assertThrows(BizException.class,
                () -> FlowValidation.validateSaveConfig(dag(columnsToRows("name", " "))));
        assertEquals(ErrorCode.DAG_INVALID, e.getErrorCode());
        Map<?, ?> data = (Map<?, ?>) e.getData();
        assertEquals("c2r", data.get("nodeId"));
        assertEquals("COLUMNS_TO_ROWS_OUTPUT_EMPTY", data.get("reason"));
        assertTrue(e.getMessage().contains("值列"), e.getMessage());
    }

    @Test
    void columnsToRowsValidOutputsPass() throws Exception {
        assertDoesNotThrow(() -> FlowValidation.validateSaveConfig(dag(columnsToRows("name", "val"))));
    }

    @Test
    void rowsToColumnsEmptyPivotOutputIsRejected() throws Exception {
        String node = "{\"id\":\"r2c\",\"type\":\"rows_to_columns\",\"data\":{\"config\":{"
                + "\"groupFields\":[\"id\"],\"pivotField\":\"k\",\"valueField\":\"v\","
                + "\"aggregate\":\"MAX\",\"pivotValues\":["
                + "{\"value\":\"A\",\"output\":\"\"},{\"value\":\"B\",\"output\":\"b\"}]}}}";
        BizException e = assertThrows(BizException.class,
                () -> FlowValidation.validateSaveConfig(dag(node)));
        assertEquals(ErrorCode.DAG_INVALID, e.getErrorCode());
        Map<?, ?> data = (Map<?, ?>) e.getData();
        assertEquals("r2c", data.get("nodeId"));
        assertEquals("ROWS_TO_COLUMNS_OUTPUT_EMPTY", data.get("reason"));
        assertTrue(e.getMessage().contains("第 1 个透视列"), e.getMessage());
        assertTrue(e.getMessage().contains("r2c"), e.getMessage());
    }

    @Test
    void incompleteOperatorsStayLenientOnSave() throws Exception {
        String nodes = "{\"id\":\"l1\",\"type\":\"llm\",\"data\":{\"config\":{}}},"
                + "{\"id\":\"x1\",\"type\":\"columns_to_rows\",\"data\":{\"config\":"
                + "{\"nameOutput\":\"n\",\"valueOutput\":\"v\"}}},"
                + "{\"id\":\"r2c\",\"type\":\"rows_to_columns\",\"data\":{\"config\":{}}}";
        assertDoesNotThrow(() -> FlowValidation.validateSaveConfig(dag(nodes)));
    }

    @Test
    void validDagStillPassesFullSaveValidation() throws Exception {
        String source = "{\"id\":\"s1\",\"type\":\"source\",\"data\":{\"config\":{"
                + "\"dataSourceId\":1,\"tableName\":\"t\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"BIGINT\"}]}}}";
        String edge = "{\"id\":\"e1\",\"source\":\"s1\",\"target\":\"c2r\","
                + "\"sourceHandle\":\"out\",\"targetHandle\":\"in-0\"}";
        JsonNode json = mapper.readTree("{\"nodes\":[" + source + ","
                + columnsToRows("name", "val") + "],\"edges\":[" + edge + "]}");

        assertDoesNotThrow(() -> FlowValidation.validate(json));
        assertDoesNotThrow(() -> FlowValidation.validateSaveConfig(json));
    }
}
