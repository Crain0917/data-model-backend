package com.datamodel.service.export;

import com.datamodel.config.ExportProperties;
import com.datamodel.domain.ExportTaskEntity;
import com.datamodel.dto.ExportTaskVO;
import com.datamodel.mapper.ExportTaskMapper;
import com.datamodel.mapper.NodeRunMapper;
import com.datamodel.service.FlowService;
import com.datamodel.service.doris.DorisClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.concurrent.ExecutorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** 导出任务 progress：运行中透出 Doris 实际进度，成功后固定 100%。 */
class ExportTaskProgressTest {

    private ExportTaskMapper taskMapper;
    private DorisExporter exporter;
    private ExportService service;

    @BeforeEach
    void setUp() {
        taskMapper = mock(ExportTaskMapper.class);
        exporter = mock(DorisExporter.class);
        service = new ExportService(taskMapper, mock(NodeRunMapper.class),
                mock(FlowService.class), mock(DorisClient.class), exporter,
                mock(SiloClient.class), new ExportProperties(), new ObjectMapper(),
                mock(ExecutorService.class), mock(ExportCrcService.class));
    }

    private ExportTaskEntity task(Long id, String status, String progress) {
        ExportTaskEntity entity = new ExportTaskEntity();
        entity.setId(id);
        entity.setFlowId(109L);
        entity.setFlowName("asdf");
        entity.setNodeId("node_join");
        entity.setNodeName("join");
        entity.setTableName("dm_mid_109_node_join");
        entity.setFormat("parquet");
        entity.setStatus(status);
        entity.setProgress(progress);
        return entity;
    }

    @Test
    void successfulTaskWithoutStoredProgressReports100Percent() {
        when(taskMapper.selectById(21L)).thenReturn(task(21L, ExportService.STATUS_SUCCESS, null));

        ExportTaskVO vo = service.get(21L);

        assertEquals("100%", vo.getProgress());
        assertEquals("asdf-join", vo.getNodeLabel());
    }

    @Test
    void successfulTaskWithStoredProgressKeepsIt() {
        when(taskMapper.selectById(22L)).thenReturn(task(22L, ExportService.STATUS_SUCCESS, "100%"));

        assertEquals("100%", service.get(22L).getProgress());
    }

    @Test
    void failedTaskWithoutProgressReportsNull() {
        when(taskMapper.selectById(23L)).thenReturn(task(23L, ExportService.STATUS_FAILED, null));

        assertNull(service.get(23L).getProgress());
    }

    @Test
    void failedTaskKeepsLastReportedProgress() {
        when(taskMapper.selectById(24L)).thenReturn(task(24L, ExportService.STATUS_FAILED, "35%"));

        assertEquals("35%", service.get(24L).getProgress());
    }

    @Test
    void runningTaskReportsLatestDorisProgress() {
        when(taskMapper.selectById(25L)).thenReturn(task(25L, ExportService.STATUS_EXPORTING, "35%"));

        assertEquals("35%", service.get(25L).getProgress());
    }

    @Test
    void initTaskHasNoProgress() {
        when(taskMapper.selectById(26L)).thenReturn(task(26L, ExportService.STATUS_INIT, null));

        assertNull(service.get(26L).getProgress());
    }

    @Test
    void pollPersistsDorisProgressWhileExporting() {
        ExportTaskEntity running = task(5L, ExportService.STATUS_EXPORTING, null);
        running.setExportJobId(99L);
        when(taskMapper.selectList(any())).thenReturn(List.of(running), List.of());
        when(exporter.showByJobId(99L)).thenReturn(new DorisExporter.ExportJobInfo(
                99L, "dmexport_5", "EXPORTING", "35%", null, null, null));

        service.pollDorisExports();

        ArgumentCaptor<ExportTaskEntity> patch = ArgumentCaptor.forClass(ExportTaskEntity.class);
        verify(taskMapper).updateById(patch.capture());
        assertEquals(5L, patch.getValue().getId());
        assertEquals("35%", patch.getValue().getProgress());
    }

    @Test
    void pollSkipsWriteWhenProgressUnchanged() {
        ExportTaskEntity running = task(6L, ExportService.STATUS_EXPORTING, "35%");
        running.setExportJobId(98L);
        when(taskMapper.selectList(any())).thenReturn(List.of(running), List.of());
        when(exporter.showByJobId(98L)).thenReturn(new DorisExporter.ExportJobInfo(
                98L, "dmexport_6", "EXPORTING", "35%", null, null, null));

        service.pollDorisExports();

        verify(taskMapper, org.mockito.Mockito.never()).updateById(any(ExportTaskEntity.class));
    }
}
