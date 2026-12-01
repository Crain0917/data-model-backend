package com.datamodel.service.export;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.config.ExportProperties;
import com.datamodel.domain.ExportTaskEntity;
import com.datamodel.domain.FlowEntity;
import com.datamodel.domain.NodeRunEntity;
import com.datamodel.dto.ExportEligibilityVO;
import com.datamodel.dto.ExportTaskCreateRequest;
import com.datamodel.dto.ExportTaskCreateResult;
import com.datamodel.mapper.ExportTaskMapper;
import com.datamodel.mapper.NodeRunMapper;
import com.datamodel.service.FlowService;
import com.datamodel.service.doris.DorisClient;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.concurrent.ExecutorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** 导出资格：除 Sink 外所有算子按最近一次成功运行的目标表导出。 */
class ExportServiceEligibilityTest {

    private static final Long FLOW_ID = 109L;
    private static final String JOIN = "node_join";
    private static final String SINK = "node_sink";
    private static final String TARGET = "dm_mid_109_node_join";

    private ExportTaskMapper exportTaskMapper;
    private NodeRunMapper nodeRunMapper;
    private FlowService flowService;
    private DorisClient dorisClient;
    private ExportService service;

    @BeforeEach
    void setUp() throws Exception {
        exportTaskMapper = mock(ExportTaskMapper.class);
        nodeRunMapper = mock(NodeRunMapper.class);
        flowService = mock(FlowService.class);
        dorisClient = mock(DorisClient.class);
        ExecutorService executor = mock(ExecutorService.class);
        ExportProperties properties = new ExportProperties();

        FlowEntity flow = new FlowEntity();
        flow.setId(FLOW_ID);
        flow.setName("flow-109");
        when(flowService.getEntity(FLOW_ID)).thenReturn(flow);
        ObjectMapper mapper = new ObjectMapper();
        JsonNode dag = mapper.readTree("{\"nodes\":["
                + "{\"id\":\"node_join\",\"type\":\"join\",\"data\":{\"label\":\"join\"}},"
                + "{\"id\":\"node_sink\",\"type\":\"sink\",\"data\":{\"label\":\"sink\"}}"
                + "],\"edges\":[]}");
        when(flowService.parseDag(any())).thenReturn(dag);

        service = new ExportService(exportTaskMapper, nodeRunMapper, flowService, dorisClient,
                mock(DorisExporter.class), mock(SiloClient.class), properties, mapper,
                executor, mock(ExportCrcService.class));
    }

    private NodeRunEntity run(String status, String targetTable) {
        NodeRunEntity run = new NodeRunEntity();
        run.setFlowId(FLOW_ID);
        run.setNodeId(JOIN);
        run.setNodeName("join");
        run.setStatus(status);
        run.setTargetTable(targetTable);
        return run;
    }

    @Test
    void nonSinkSuccessfulRunWithExistingTableIsEligible() {
        when(nodeRunMapper.selectOne(any())).thenReturn(run("SUCCESS", TARGET));
        when(dorisClient.tableExists(TARGET)).thenReturn(true);

        ExportEligibilityVO vo = service.eligibility(FLOW_ID, JOIN);

        assertTrue(vo.isEligible());
        assertNull(vo.getReason());
        assertEquals(TARGET, vo.getTargetTable());
        assertEquals("SUCCESS", vo.getLastRunStatus());
    }

    @Test
    void sinkIsRejectedBeforeLookingUpRuns() {
        ExportEligibilityVO vo = service.eligibility(FLOW_ID, SINK);

        assertFalse(vo.isEligible());
        assertEquals("Sink 节点不支持导出，请导出其上游节点", vo.getReason());
        verify(nodeRunMapper, never()).selectOne(any());
    }

    @Test
    void nonSinkNeverRunIsRejected() {
        when(nodeRunMapper.selectOne(any())).thenReturn(null);

        ExportEligibilityVO vo = service.eligibility(FLOW_ID, JOIN);

        assertFalse(vo.isEligible());
        assertEquals("节点尚未运行，请先成功运行一次", vo.getReason());
        assertNull(vo.getLastRunStatus());
    }

    @Test
    void nonSinkFailedRunIsRejected() {
        when(nodeRunMapper.selectOne(any())).thenReturn(run("FAILED", TARGET));

        ExportEligibilityVO vo = service.eligibility(FLOW_ID, JOIN);

        assertFalse(vo.isEligible());
        assertEquals("节点最近一次运行未成功，无法导出", vo.getReason());
        assertEquals("FAILED", vo.getLastRunStatus());
    }

    @Test
    void nonSinkRunWithoutTargetTableIsRejected() {
        when(nodeRunMapper.selectOne(any())).thenReturn(run("SUCCESS", "  "));

        ExportEligibilityVO vo = service.eligibility(FLOW_ID, JOIN);

        assertFalse(vo.isEligible());
        assertEquals("运行结果缺少目标表", vo.getReason());
    }

    @Test
    void nonSinkMissingDorisTableIsRejected() {
        when(nodeRunMapper.selectOne(any())).thenReturn(run("SUCCESS", TARGET));
        when(dorisClient.tableExists(TARGET)).thenReturn(false);

        ExportEligibilityVO vo = service.eligibility(FLOW_ID, JOIN);

        assertFalse(vo.isEligible());
        assertEquals("Doris 目标表不存在：" + TARGET, vo.getReason());
        assertEquals(TARGET, vo.getTargetTable());
    }

    @Test
    void createUsesSameEligibilityAndCompactTimestampPrefix() {
        when(nodeRunMapper.selectOne(any())).thenReturn(run("SUCCESS", TARGET));
        when(dorisClient.tableExists(TARGET)).thenReturn(true);
        doAnswer(invocation -> {
            ExportTaskEntity entity = invocation.getArgument(0);
            entity.setId(77L);
            return 1;
        }).when(exportTaskMapper).insert(any(ExportTaskEntity.class));

        ExportTaskCreateRequest request = new ExportTaskCreateRequest();
        request.setFlowId(FLOW_ID);
        request.setNodeId(JOIN);
        request.setFormat("parquet");
        ExportTaskCreateResult result = service.create(request);

        assertEquals(77L, result.getId());
        assertEquals(ExportService.STATUS_INIT, result.getStatus());
        ArgumentCaptor<ExportTaskEntity> captor = ArgumentCaptor.forClass(ExportTaskEntity.class);
        verify(exportTaskMapper).updateById(captor.capture());
        ExportTaskEntity saved = captor.getValue();
        assertEquals(TARGET, saved.getTableName());
        assertTrue(saved.getSiloPrefix().matches(
                        "export/109/" + TARGET + "/\\d{8}-\\d{6}/77/"),
                saved.getSiloPrefix());
        assertTrue(saved.getManifestPath().endsWith("/77/manifest.json"));
    }

    @Test
    void createRejectsSinkWithNewReason() {
        ExportTaskCreateRequest request = new ExportTaskCreateRequest();
        request.setFlowId(FLOW_ID);
        request.setNodeId(SINK);
        request.setFormat("parquet");

        BizException e = assertThrows(BizException.class, () -> service.create(request));

        assertEquals(ErrorCode.EXPORT_NOT_ELIGIBLE, e.getErrorCode());
        assertEquals("Sink 节点不支持导出，请导出其上游节点", e.getMessage());
        verify(exportTaskMapper, never()).insert(any(ExportTaskEntity.class));
    }

    @Test
    void unknownNodeIsRejected() {
        ExportEligibilityVO vo = service.eligibility(FLOW_ID, "node_missing");

        assertFalse(vo.isEligible());
        assertEquals("节点不存在", vo.getReason());
        verify(nodeRunMapper, never()).selectOne(any());
        verify(dorisClient, never()).tableExists(anyString());
    }
}
