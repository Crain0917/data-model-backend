package com.datamodel.service.llm;

import com.datamodel.config.AppProperties;
import com.datamodel.service.doris.DorisClient;
import com.datamodel.service.doris.DorisNameSanitizer;
import com.datamodel.service.doris.MaterializeService;
import com.datamodel.sql.Dag;
import com.datamodel.sql.DagNode;
import com.datamodel.sql.OutputColumn;
import com.datamodel.sql.SqlBuilderFactory;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 预览必须返回上游全部列并与 columns 同序；取数条数 = 单次批量行数（batchRows），
 * 请求 limit 更大时以 batchRows 为准，未填 batchRows 时回退默认 20。
 */
class LlmExecuteServicePreviewTest {

    private static final long FLOW_ID = 109L;
    private static final String NODE_ID = "n1";
    private static final String TABLE = "db.src";
    private static final int ROWS = 25;
    private static final int BATCH_ROWS = 2;

    private final ObjectMapper mapper = new ObjectMapper();
    private final AppProperties appProperties = new AppProperties();
    private final LlmCredentialService credentialService = mock(LlmCredentialService.class);
    private final LlmClient llmClient = mock(LlmClient.class);
    private final DorisClient dorisClient = mock(DorisClient.class);
    private final SqlBuilderFactory sqlBuilderFactory = mock(SqlBuilderFactory.class);
    private final Connection connection = mock(Connection.class);
    private final PreparedStatement statement = mock(PreparedStatement.class);
    private final ResultSet resultSet = mock(ResultSet.class);
    /** 记录 fetchRows 实际下发的 LIMIT 参数。 */
    private final int[] limitBox = {Integer.MAX_VALUE};

    private JsonNode dagJson;
    private DagNode llmNode;
    private LlmExecuteService service;

    @BeforeEach
    void setUp() throws Exception {
        when(dorisClient.qualifiedQuoted(TABLE)).thenReturn(TABLE);
        when(dorisClient.open()).thenReturn(connection);
        when(connection.prepareStatement(anyString())).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(resultSet);
        doAnswer(inv -> {
            limitBox[0] = inv.getArgument(1);
            return null;
        }).when(statement).setInt(eq(2), anyInt());

        int[] pointer = {0};
        when(resultSet.next()).thenAnswer(inv -> {
            int row = pointer[0]++;
            return row < Math.min(ROWS, limitBox[0]);
        });
        when(resultSet.getLong(1)).thenAnswer(inv -> (long) pointer[0]);
        when(resultSet.getString(anyInt())).thenAnswer(inv -> {
            int column = inv.getArgument(0);
            return "r" + pointer[0] + "c" + column;
        });

        when(credentialService.plainKey(FLOW_ID, NODE_ID)).thenReturn("sk-test");
        when(llmClient.chat(any(LlmConfig.class), eq("sk-test"), anyString(), anyInt(), anyInt()))
                .thenAnswer(inv -> new LlmClient.ChatResult(reply(inv.getArgument(2)), 10, 5, 15, 200));

        service = new LlmExecuteService(appProperties, credentialService, llmClient, dorisClient,
                new DorisNameSanitizer(), sqlBuilderFactory, mock(MaterializeService.class));

        buildDag(BATCH_ROWS);
    }

    /** batchRows <= 0 时不写该配置项，验证默认值回退。 */
    private void buildDag(int batchRows) throws Exception {
        String batch = batchRows > 0 ? "\"batchRows\":" + batchRows + "," : "";
        String json = "{\"nodes\":["
                + "{\"id\":\"s1\",\"type\":\"source\",\"data\":{\"config\":{}}},"
                + "{\"id\":\"" + NODE_ID + "\",\"type\":\"llm\",\"data\":{\"config\":{"
                + "\"inputFields\":[\"status_note\",\"remark\"],\"outputField\":\"dd_status\","
                + "\"enumValues\":[\"已下定\",\"未下定\"]," + batch
                + "\"endpoint\":\"https://api.example.com/v1\",\"model\":\"m\","
                + "\"promptTemplate\":\"判断 ${input_text}，可选：${enum_list}\"}}}],"
                + "\"edges\":[{\"id\":\"e1\",\"source\":\"s1\",\"target\":\"" + NODE_ID + "\","
                + "\"sourceHandle\":\"out\",\"targetHandle\":\"in-0\"}]}";
        dagJson = mapper.readTree(json);
        llmNode = Dag.parse(dagJson).node(NODE_ID);
        limitBox[0] = Integer.MAX_VALUE;
        when(sqlBuilderFactory.materializedTable(dagJson, FLOW_ID, "s1")).thenReturn(TABLE);
        when(sqlBuilderFactory.nodeColumns(dagJson, FLOW_ID, "s1")).thenReturn(List.of(
                new OutputColumn("id", "BIGINT"),
                new OutputColumn("status_note", "VARCHAR(255)"),
                new OutputColumn("remark", "VARCHAR(255)")));
    }

    /** 从渲染后的 prompt 里取 input_text 的 id，逐条回填“已下定”。 */
    private static String reply(String prompt) {
        Matcher matcher = Pattern.compile("\"id\":\"(\\d+)\"").matcher(prompt);
        List<String> items = new ArrayList<>();
        while (matcher.find()) {
            items.add("{\"id\":\"" + matcher.group(1) + "\",\"value\":\"已下定\"}");
        }
        return "[" + String.join(",", items) + "]";
    }

    @Test
    void previewSelectsAllUpstreamColumnsInOrder() throws Exception {
        LlmExecuteService.PreviewResult result = service.preview(dagJson, FLOW_ID, llmNode, 20);

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(connection).prepareStatement(sql.capture());
        String sqlText = sql.getValue();
        assertTrue(sqlText.contains("`__dm_rowid`"), sqlText);
        assertTrue(sqlText.contains("`id`"), sqlText);
        assertTrue(sqlText.contains("`status_note`"), sqlText);
        assertTrue(sqlText.contains("`remark`"), sqlText);
        assertTrue(sqlText.indexOf("`id`") < sqlText.indexOf("`status_note`"), sqlText);

        assertEquals(4, result.columns().size());
        assertEquals("id", result.columns().get(0).getName());
        assertEquals("status_note", result.columns().get(1).getName());
        assertEquals("remark", result.columns().get(2).getName());
        assertEquals("dd_status", result.columns().get(3).getName());

        assertEquals(BATCH_ROWS, result.rows().size());
        assertEquals(BATCH_ROWS, result.limit());
        assertEquals(BATCH_ROWS, result.batchRows());
        for (int i = 0; i < result.rows().size(); i++) {
            List<Object> row = result.rows().get(i);
            assertEquals(4, row.size(), "每行值数必须与列数一致");
            assertEquals("r" + (i + 1) + "c2", row.get(0));
            assertEquals("r" + (i + 1) + "c3", row.get(1));
            assertEquals("r" + (i + 1) + "c4", row.get(2));
            assertEquals("已下定", row.get(3));
        }
    }

    @Test
    void previewRowsEqualBatchRowsWhenRequestLimitIsLarger() throws Exception {
        LlmExecuteService.PreviewResult result = service.preview(dagJson, FLOW_ID, llmNode, 20);

        assertEquals(2, result.rows().size());
        assertEquals(2, limitBox[0], "下发的 SQL LIMIT 应为 batchRows");
        assertEquals(1, result.calls());
        assertEquals(1, result.batches());
        verify(llmClient, times(1)).chat(any(LlmConfig.class), eq("sk-test"), anyString(),
                anyInt(), anyInt());
    }

    @Test
    void previewFollowsFiveRowBatch() throws Exception {
        buildDag(5);
        LlmExecuteService.PreviewResult result = service.preview(dagJson, FLOW_ID, llmNode, 20);

        assertEquals(5, result.rows().size());
        assertEquals(5, result.batchRows());
        assertEquals(5, limitBox[0]);
        assertEquals(1, result.calls());
        assertEquals(1, result.batches());
    }

    @Test
    void previewFallsBackToTwentyWhenBatchRowsMissing() throws Exception {
        buildDag(0);
        LlmExecuteService.PreviewResult result = service.preview(dagJson, FLOW_ID, llmNode, 20);

        assertEquals(20, result.rows().size());
        assertEquals(20, result.batchRows());
        assertEquals(20, limitBox[0]);
        assertEquals(1, result.calls());
    }

    @Test
    void previewHonorsSmallerRequestLimit() throws Exception {
        buildDag(5);
        LlmExecuteService.PreviewResult result = service.preview(dagJson, FLOW_ID, llmNode, 3);

        assertEquals(3, result.rows().size());
        assertEquals(3, limitBox[0]);
    }
}
