package com.datamodel.service;

import com.datamodel.common.crypto.AesGcmCipher;
import com.datamodel.config.AppProperties;
import com.datamodel.domain.DataSourceEntity;
import com.datamodel.domain.FlowEntity;
import com.datamodel.dto.NodeDataPreviewRequest;
import com.datamodel.dto.NodeDataPreviewResponse;
import com.datamodel.service.connector.JdbcConnector;
import com.datamodel.service.doris.DorisClient;
import com.datamodel.service.doris.DorisNameSanitizer;
import com.datamodel.service.doris.SourceTableNameService;
import com.datamodel.service.llm.LlmExecuteService;
import com.datamodel.sql.SqlBuilderFactory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class NodeDataServiceSourceCommentTest {

    @Test
    void sourcePreviewFallsBackCommentToColumnName() throws Exception {
        FlowService flowService = mock(FlowService.class);
        DataSourceService dataSourceService = mock(DataSourceService.class);
        AesGcmCipher cipher = mock(AesGcmCipher.class);
        JdbcConnector connector = mock(JdbcConnector.class);
        NodeDataService service = new NodeDataService(flowService, dataSourceService, cipher,
                connector, new AppProperties(), mock(DorisClient.class),
                mock(DorisNameSanitizer.class), mock(SourceTableNameService.class),
                mock(SqlBuilderFactory.class), mock(LlmExecuteService.class));

        when(flowService.getEntity(1L)).thenReturn(new FlowEntity());
        DataSourceEntity ds = new DataSourceEntity();
        ds.setId(31L);
        ds.setType("MYSQL");
        ds.setDefaultDb("testdb");
        ds.setPasswordEnc("enc");
        when(dataSourceService.getEntity(31L)).thenReturn(ds);
        when(cipher.decrypt("enc")).thenReturn("pwd");
        when(connector.validateTableName("qa_orders")).thenReturn("qa_orders");

        Connection connection = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        ResultSetMetaData meta = mock(ResultSetMetaData.class);
        when(connector.openConnection(eq(ds), eq("pwd"), anyInt())).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        when(rs.getMetaData()).thenReturn(meta);
        when(meta.getColumnCount()).thenReturn(2);
        when(meta.getColumnLabel(1)).thenReturn("order_id");
        when(meta.getColumnLabel(2)).thenReturn("city");
        when(meta.getColumnTypeName(1)).thenReturn("VARCHAR");
        when(meta.getColumnTypeName(2)).thenReturn("VARCHAR");
        when(rs.next()).thenReturn(false);

        String dag = "{\"nodes\":[{\"id\":\"s1\",\"type\":\"source\",\"data\":{\"config\":{"
                + "\"dataSourceId\":31,\"tableName\":\"qa_orders\",\"fields\":["
                + "{\"name\":\"order_id\",\"type\":\"bigint\"},"
                + "{\"name\":\"city\",\"type\":\"varchar(64)\"}]}}}],\"edges\":[]}";
        JsonNode dagJson = new ObjectMapper().readTree(dag);
        NodeDataPreviewRequest request = new NodeDataPreviewRequest();
        request.setDagJson(dagJson);

        NodeDataPreviewResponse response = service.preview(1L, "s1", request);

        assertEquals("order_id", response.getColumns().get(0).getComment());
        assertEquals("city", response.getColumns().get(1).getComment());
    }
}
