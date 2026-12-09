package com.datamodel.service;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.dto.RunLogVO;
import com.datamodel.service.doris.DorisClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.startsWith;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** run_log 迁 Doris：Group Commit 写入、按 run/节点读取、按 run 删除、历史迁移。 */
class RunLogServiceTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final DorisClient dorisClient = mock(DorisClient.class);
    private final JdbcTemplate mysql = mock(JdbcTemplate.class);
    private RunLogService service;

    @BeforeEach
    void setUp() {
        when(dorisClient.qualifiedQuoted(RunLogService.TABLE))
                .thenReturn("`data_model`.`data_model_run_log`");
        service = new RunLogService(dorisClient);
    }

    @Test
    void writeBuffersUntilFlushThenSendsOneBatch() throws Exception {
        service.write(88L, "n1", "INFO", "开始执行");
        service.write(88L, "n1", "INFO", "第二步");

        verify(dorisClient, never()).streamLoadGroupCommit(anyString(), any(byte[].class),
                anyList(), anyInt());

        service.flush();

        ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<String>> paths = ArgumentCaptor.forClass(List.class);
        verify(dorisClient, times(1)).streamLoadGroupCommit(eq(RunLogService.TABLE),
                body.capture(), paths.capture(), anyInt());

        assertEquals(List.of("$.flow_run_id", "$.id", "$.create_time", "$.node_id",
                "$.level", "$.message"), paths.getValue());
        String text = new String(body.getValue(), StandardCharsets.UTF_8);
        assertTrue(text.endsWith("\n"));
        assertEquals(2, text.strip().split("\n").length, "缓冲中的日志合并为一次 Stream Load");

        JsonNode node = mapper.readTree(text.strip().split("\n")[0]);
        assertEquals(88L, node.get("flow_run_id").asLong());
        assertEquals("n1", node.get("node_id").asText());
        assertEquals("INFO", node.get("level").asText());
        assertEquals("开始执行", node.get("message").asText());
        assertTrue(node.get("id").asLong() > 0L);
        assertTrue(node.get("create_time").asText().matches("\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2}"));
    }

    @Test
    void flushWithoutBufferedLogsDoesNotImport() {
        service.flush();

        verify(dorisClient, never()).streamLoadGroupCommit(anyString(), any(byte[].class),
                anyList(), anyInt());
    }

    @Test
    void writeNullNodeAndBlankLevelAreNormalized() throws Exception {
        service.write(89L, null, " ", null);

        service.flush();

        ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        verify(dorisClient).streamLoadGroupCommit(eq(RunLogService.TABLE), body.capture(),
                anyList(), anyInt());
        JsonNode node = mapper.readTree(new String(body.getValue(), StandardCharsets.UTF_8).strip());
        assertTrue(node.get("node_id").isNull());
        assertEquals("INFO", node.get("level").asText());
        assertEquals("", node.get("message").asText());
    }

    @Test
    void flushFailureDoesNotThrowAndDropsFailedBatch() {
        doThrow(new BizException(ErrorCode.DORIS_EXEC_FAILED, "doris down"))
                .when(dorisClient).streamLoadGroupCommit(anyString(), any(byte[].class),
                        anyList(), anyInt());

        service.write(90L, "n1", "ERROR", "写日志也会失败");
        service.flush();
        service.flush();

        verify(dorisClient, times(1)).streamLoadGroupCommit(anyString(), any(byte[].class),
                anyList(), anyInt());
    }

    @Test
    void flushOnShutdownWritesPendingLogs() {
        service.write(91L, "n1", "INFO", "最后一行");

        service.flushOnShutdown();

        verify(dorisClient, times(1)).streamLoadGroupCommit(anyString(), any(byte[].class),
                anyList(), anyInt());
    }

    @Test
    void listReadsOrderedRows() throws Exception {
        Connection connection = mock(Connection.class);
        PreparedStatement ps = mock(PreparedStatement.class);
        ResultSet rs = mock(ResultSet.class);
        when(dorisClient.open()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(ps);
        when(ps.executeQuery()).thenReturn(rs);
        Timestamp t1 = Timestamp.valueOf("2026-11-27 10:00:00");
        Timestamp t2 = Timestamp.valueOf("2026-11-27 10:00:01");
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getTimestamp(1)).thenReturn(t1, t2);
        when(rs.getString(2)).thenReturn("INFO", "ERROR");
        when(rs.getString(3)).thenReturn("第一步", "第二步失败");

        List<RunLogVO> logs = service.list(88L, "n1");

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(connection).prepareStatement(sql.capture());
        assertTrue(sql.getValue().contains("ORDER BY `create_time` ASC, `id` ASC"), sql.getValue());
        verify(ps).setLong(1, 88L);
        verify(ps).setString(2, "n1");

        assertEquals(2, logs.size());
        assertEquals(LocalDateTime.of(2026, 11, 27, 10, 0, 0), logs.get(0).getTime());
        assertEquals("INFO", logs.get(0).getLevel());
        assertEquals("第一步", logs.get(0).getMessage());
        assertEquals("ERROR", logs.get(1).getLevel());
    }

    @Test
    void listReturnsEmptyInsteadOfFailingWhenDorisUnavailable() throws Exception {
        when(dorisClient.open()).thenThrow(new SQLException("connect refused"));
        assertTrue(service.list(88L, "n1").isEmpty());
    }

    @Test
    void deleteByRunIdsUsesKeyColumnInClauseAndSweepsTwice() {
        service.deleteByRunIds(List.of(11L, 12L));

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        // 第二次删除兜住 Group Commit 删除版本之后才落库的残行
        verify(dorisClient, times(2)).execute(sql.capture());
        for (String value : sql.getAllValues()) {
            assertTrue(value.startsWith("DELETE FROM `data_model`.`data_model_run_log`"), value);
            assertTrue(value.contains("WHERE `flow_run_id` IN (11,12)"), value);
        }
    }

    @Test
    void deleteByRunIdsIgnoresEmptyInput() {
        service.deleteByRunIds(List.of());
        service.deleteByRunIds(null);
        verify(dorisClient, never()).execute(anyString());
    }

    private static Map<String, Object> row(long id, long runId) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("flow_run_id", runId);
        row.put("node_id", "n1");
        row.put("level", "INFO");
        row.put("message", "历史日志 " + id);
        row.put("create_time", Timestamp.valueOf("2026-11-20 08:00:00"));
        return row;
    }

    @Test
    @SuppressWarnings("unchecked")
    void migratePreservesIdsAndStopsOnEmptyPage() {
        when(mysql.queryForList(anyString(), any(Object[].class)))
                .thenReturn(List.of(row(10L, 88L), row(11L, 88L)))
                .thenReturn(List.of());

        RunLogService.MigrationResult result = service.migrateFromMysql(
                mysql, LocalDateTime.of(2026, 11, 27, 12, 0, 0));

        ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        verify(dorisClient).streamLoad(eq(RunLogService.TABLE), body.capture(),
                startsWith("runlog_migrate_10_11"), anyList(), eq(120));
        String text = new String(body.getValue(), StandardCharsets.UTF_8);
        assertEquals(2, text.strip().split("\n").length, "一批两行");
        assertTrue(text.contains("\"id\":10"), text);
        assertTrue(text.contains("\"id\":11"), text);

        assertEquals(2, result.scanned());
        assertEquals(2, result.migrated());
        assertEquals(0, result.failed());
        assertEquals(1, result.batches());
        assertEquals(LocalDateTime.of(2026, 10, 28, 12, 0, 0), result.since());
    }

    @Test
    @SuppressWarnings("unchecked")
    void migrateCountsFailedBatchWithoutThrowing() {
        when(mysql.queryForList(anyString(), any(Object[].class)))
                .thenReturn(List.of(row(10L, 88L)))
                .thenReturn(List.of());
        doThrow(new BizException(ErrorCode.DORIS_EXEC_FAILED, "load failed"))
                .when(dorisClient).streamLoad(anyString(), any(byte[].class), anyString(),
                        anyList(), anyInt());

        RunLogService.MigrationResult result = service.migrateFromMysql(
                mysql, LocalDateTime.of(2026, 11, 27, 12, 0, 0));

        assertEquals(1, result.scanned());
        assertEquals(0, result.migrated());
        assertEquals(1, result.failed());
    }

    @Test
    @SuppressWarnings("unchecked")
    void migrateSkipsWhenMysqlTableMissing() {
        when(mysql.queryForList(anyString(), any(Object[].class)))
                .thenThrow(new RuntimeException("Table 'data_model_run_log' doesn't exist"));

        RunLogService.MigrationResult result = service.migrateFromMysql(
                mysql, LocalDateTime.of(2026, 11, 27, 12, 0, 0));

        assertEquals(0, result.scanned());
        assertEquals(0, result.migrated());
        assertEquals(0, result.batches());
    }

    @Test
    void ddlIsIdempotentWithDynamicPartitionsAndGroupCommit() {
        String ddl = RunLogService.CREATE_TABLE_DDL;
        assertTrue(ddl.startsWith("CREATE TABLE IF NOT EXISTS " + RunLogService.TABLE));
        assertTrue(ddl.contains("UNIQUE KEY(`flow_run_id`, `id`, `create_time`)"));
        assertTrue(ddl.contains("\"dynamic_partition.enable\" = \"true\""));
        assertTrue(ddl.contains("\"dynamic_partition.time_unit\" = \"DAY\""));
        assertTrue(ddl.contains("\"dynamic_partition.start\" = \"-30\""));
        assertTrue(ddl.contains("\"dynamic_partition.end\" = \"3\""));
        assertTrue(ddl.contains("\"group_commit_interval_ms\" = \"1000\""));
    }
}
