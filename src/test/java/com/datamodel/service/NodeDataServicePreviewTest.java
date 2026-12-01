package com.datamodel.service;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.common.crypto.AesGcmCipher;
import com.datamodel.config.AppProperties;
import com.datamodel.domain.FlowEntity;
import com.datamodel.dto.NodeDataPreviewRequest;
import com.datamodel.dto.NodeDataPreviewResponse;
import com.datamodel.service.connector.JdbcConnector;
import com.datamodel.service.doris.DorisClient;
import com.datamodel.service.doris.DorisNameSanitizer;
import com.datamodel.service.doris.SourceTableNameService;
import com.datamodel.service.doris.TypeMappingRegistry;
import com.datamodel.sql.SqlBuildResult;
import com.datamodel.sql.SqlBuilderFactory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** 预览必须按请求里的当前 DAG 草稿生成 SQL，而不是读上次物化表。 */
class NodeDataServicePreviewTest {

    private static final long FLOW_ID = 109L;
    private static final String SOURCE_TABLE = "dm_src_109_ops_aa1f98";

    private final ObjectMapper mapper = new ObjectMapper();
    private final DorisNameSanitizer sanitizer = new DorisNameSanitizer();
    private final DorisClient dorisClient = mock(DorisClient.class);
    private final SourceTableNameService sourceTableNameService = mock(SourceTableNameService.class);
    private final Connection connection = mock(Connection.class);
    private final PreparedStatement statement = mock(PreparedStatement.class);
    private final ResultSet resultSet = mock(ResultSet.class);
    private final ResultSetMetaData meta = mock(ResultSetMetaData.class);
    private NodeDataService service;

    @BeforeEach
    void setUp() throws Exception {
        FlowService flowService = mock(FlowService.class);
        FlowEntity flow = new FlowEntity();
        flow.setId(FLOW_ID);
        when(flowService.getEntity(FLOW_ID)).thenReturn(flow);
        when(sourceTableNameService.resolve(FLOW_ID, 1L, "ops")).thenReturn(SOURCE_TABLE);
        when(dorisClient.tableExists(SOURCE_TABLE)).thenReturn(true);
        when(dorisClient.open()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(resultSet);

        when(resultSet.getMetaData()).thenReturn(meta);
        when(meta.getColumnCount()).thenReturn(2);
        when(meta.getColumnLabel(1)).thenReturn("city");
        when(meta.getColumnLabel(2)).thenReturn("cnt");
        when(meta.getColumnTypeName(1)).thenReturn("VARCHAR(64)");
        when(meta.getColumnTypeName(2)).thenReturn("BIGINT");
        when(resultSet.next()).thenReturn(true, false);
        when(resultSet.getObject(1)).thenReturn("SH");
        when(resultSet.getObject(2)).thenReturn(2L);

        AppProperties appProperties = new AppProperties();
        service = new NodeDataService(flowService, mock(DataSourceService.class),
                mock(AesGcmCipher.class), mock(JdbcConnector.class), appProperties,
                dorisClient, sanitizer, sourceTableNameService,
                new SqlBuilderFactory(sanitizer, null, new TypeMappingRegistry(), null),
                mock(com.datamodel.service.llm.LlmExecuteService.class));
    }

    @Test
    void previewUsesCurrentDraftInsteadOfMaterializedResult() throws Exception {
        NodeDataPreviewResponse first = service.preview(FLOW_ID, "f1",
                request(dagJson("SH", 10), 50));
        NodeDataPreviewResponse second = service.preview(FLOW_ID, "f1",
                request(dagJson("GZ", 20), 50));

        assertTrue(first.getSql().startsWith("SELECT * FROM ("), first.getSql());
        assertTrue(first.getSql().contains("WHERE (`a`.`city` = ?)"), first.getSql());
        assertTrue(first.getSql().contains("LIMIT 10\n) AS `dm_preview` LIMIT 50"),
                first.getSql());
        assertTrue(second.getSql().contains("LIMIT 20\n) AS `dm_preview` LIMIT 50"),
                second.getSql());

        verify(statement).setObject(1, "SH");
        verify(statement).setObject(1, "GZ");
        assertEquals(2, first.getColumns().size());
        assertEquals("city", first.getColumns().get(0).getName());
        assertEquals(1, first.getRows().size());
        assertEquals("SH", first.getRows().get(0).get(0));
    }

    @Test
    void previewNeverWritesOrCreatesTables() throws Exception {
        service.preview(FLOW_ID, "f1", request(dagJson("SH", 10), 50));
        verify(dorisClient, times(1)).tableExists(SOURCE_TABLE);
        verify(dorisClient, times(0)).createTable(anyString(), anyString());
        verify(dorisClient, times(0)).dropTable(anyString());
        verify(connection, times(0)).createStatement();
    }

    @Test
    void previewReportsMissingUpstreamTable() throws Exception {
        when(dorisClient.tableExists(SOURCE_TABLE)).thenReturn(false);
        BizException e = assertThrows(BizException.class,
                () -> service.preview(FLOW_ID, "f1", request(dagJson("SH", 10), 50)));
        assertEquals("上游尚未物化，请先执行上游节点", e.getMessage());
        @SuppressWarnings("unchecked")
        java.util.Map<String, Object> data = (java.util.Map<String, Object>) e.getData();
        assertEquals("s1", data.get("nodeId"));
        assertEquals("UPSTREAM_NOT_MATERIALIZED", data.get("reason"));
    }

    @Test
    void previewMapsUnknownColumnToChineseBusinessError() throws Exception {
        when(statement.executeQuery()).thenThrow(new SQLException(
                "errCode = 2, detailMessage = Unknown column 'nope' in 'a' in FILTER clause(line 13, pos 7)"));

        BizException e = assertThrows(BizException.class,
                () -> service.preview(FLOW_ID, "f1", request(dagJson("SH", 10), 50)));

        assertEquals(ErrorCode.PARAM_ERROR, e.getErrorCode());
        assertEquals(4000, e.getErrorCode().getCode());
        assertTrue(e.getMessage().contains("字段「nope」不存在"), e.getMessage());
        assertTrue(e.getMessage().contains("节点 f1"), e.getMessage());
        assertFalse(e.getMessage().contains("Unknown column"), e.getMessage());
        assertFalse(e.getMessage().contains("errCode"), e.getMessage());
        Map<?, ?> data = (Map<?, ?>) e.getData();
        assertEquals("f1", data.get("nodeId"));
        assertEquals("PREVIEW_UNKNOWN_COLUMN", data.get("reason"));
        assertEquals("nope", data.get("column"));
    }

    @Test
    void previewMapsOtherQueryFailureWithoutEnglishDetail() throws Exception {
        when(statement.executeQuery()).thenThrow(new SQLException(
                "errCode = 2, detailMessage = Syntax error near 'from'"));

        BizException e = assertThrows(BizException.class,
                () -> service.preview(FLOW_ID, "f1", request(dagJson("SH", 10), 50)));

        assertEquals(4000, e.getErrorCode().getCode());
        assertTrue(e.getMessage().contains("查询执行失败"), e.getMessage());
        assertTrue(e.getMessage().contains("节点 f1"), e.getMessage());
        assertFalse(e.getMessage().contains("Syntax error"), e.getMessage());
        Map<?, ?> data = (Map<?, ?>) e.getData();
        assertEquals("f1", data.get("nodeId"));
        assertEquals("PREVIEW_QUERY_FAILED", data.get("reason"));
    }

    @Test
    void previewMapsSqlBuildFailureToChineseBusinessError() throws Exception {
        SqlBuilderFactory failing = new SqlBuilderFactory(sanitizer, null,
                new TypeMappingRegistry(), null) {
            @Override
            public SqlBuildResult build(JsonNode dagJson, long flowId, String targetNodeId) {
                throw new IllegalStateException("Index 3 out of bounds");
            }
        };
        FlowService flowService = mock(FlowService.class);
        FlowEntity flow = new FlowEntity();
        flow.setId(FLOW_ID);
        when(flowService.getEntity(FLOW_ID)).thenReturn(flow);
        NodeDataService broken = new NodeDataService(flowService, mock(DataSourceService.class),
                mock(AesGcmCipher.class), mock(JdbcConnector.class), new AppProperties(),
                dorisClient, sanitizer, sourceTableNameService, failing,
                mock(com.datamodel.service.llm.LlmExecuteService.class));

        BizException e = assertThrows(BizException.class,
                () -> broken.preview(FLOW_ID, "f1", request(dagJson("SH", 10), 50)));

        assertEquals(4000, e.getErrorCode().getCode());
        assertTrue(e.getMessage().contains("无法生成 SQL"), e.getMessage());
        assertTrue(e.getMessage().contains("节点 f1"), e.getMessage());
        assertFalse(e.getMessage().contains("Index 3"), e.getMessage());
        Map<?, ?> data = (Map<?, ?>) e.getData();
        assertEquals("f1", data.get("nodeId"));
        assertEquals("PREVIEW_SQL_BUILD_FAILED", data.get("reason"));
    }

    @Test
    void sinkPreviewReadsItsUpstreamWithCurrentConfig() throws Exception {
        NodeDataPreviewResponse response = service.preview(FLOW_ID, "k1",
                request(sinkDagJson("SH", 10), 30));
        assertTrue(response.getSql().contains("WHERE (`a`.`city` = ?)"), response.getSql());
        assertTrue(response.getSql().contains("LIMIT 10\n) AS `dm_preview` LIMIT 30"),
                response.getSql());
        assertEquals("DORIS", response.getSource());
        assertEquals("DORIS", response.getSink().get("targetType"));
    }

    @Test
    void limitIsPushedDownThroughWrapper() {
        assertEquals("SELECT * FROM (\nSELECT 1\n) AS `dm_preview` LIMIT 7",
                NodeDataService.limitWrapperSql("SELECT 1", 7));
    }

    private NodeDataPreviewRequest request(String dagJson, Integer limit) throws Exception {
        NodeDataPreviewRequest request = new NodeDataPreviewRequest();
        request.setDagJson(mapper.readTree(dagJson));
        request.setLimit(limit);
        return request;
    }

    private String dagJson(String city, int innerLimit) {
        return "{\"nodes\":[" + sourceNode() + ",{\"id\":\"f1\",\"type\":\"filter\","
                + "\"data\":{\"config\":{\"alias\":\"a\",\"passthrough\":true,"
                + "\"conditions\":[{\"logic\":\"AND\",\"indent\":0,\"left\":\"city\","
                + "\"op\":\"EQ\",\"rightType\":\"CONST\",\"right\":\"" + city + "\"}],"
                + "\"limit\":" + innerLimit + "}}}],"
                + "\"edges\":[{\"id\":\"e1\",\"source\":\"s1\",\"target\":\"f1\","
                + "\"targetHandle\":\"in-0\"}]}";
    }

    private String sinkDagJson(String city, int innerLimit) {
        return "{\"nodes\":[" + sourceNode() + ",{\"id\":\"f1\",\"type\":\"filter\","
                + "\"data\":{\"config\":{\"alias\":\"a\",\"passthrough\":true,"
                + "\"conditions\":[{\"logic\":\"AND\",\"indent\":0,\"left\":\"city\","
                + "\"op\":\"EQ\",\"rightType\":\"CONST\",\"right\":\"" + city + "\"}],"
                + "\"limit\":" + innerLimit + "}}},"
                + "{\"id\":\"k1\",\"type\":\"sink\",\"data\":{\"config\":"
                + "{\"targetType\":\"DORIS\",\"tableName\":\"out_t\",\"writeMode\":\"APPEND\"}}}],"
                + "\"edges\":[{\"id\":\"e1\",\"source\":\"s1\",\"target\":\"f1\","
                + "\"targetHandle\":\"in-0\"},{\"id\":\"e2\",\"source\":\"f1\","
                + "\"target\":\"k1\",\"targetHandle\":\"in-0\"}]}";
    }

    private String sourceNode() {
        return "{\"id\":\"s1\",\"type\":\"source\",\"data\":{\"config\":"
                + "{\"dataSourceId\":1,\"tableName\":\"ops\",\"fields\":["
                + "{\"name\":\"city\",\"type\":\"VARCHAR(64)\"},"
                + "{\"name\":\"cnt\",\"type\":\"BIGINT\"}]}}}";
    }
}
