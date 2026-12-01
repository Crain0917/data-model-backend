package com.datamodel.service.export;

import com.datamodel.config.ExportProperties;
import com.datamodel.domain.ExportTaskEntity;
import com.datamodel.dto.ExportManifest;
import com.datamodel.mapper.ExportTaskMapper;
import com.datamodel.mapper.NodeRunMapper;
import com.datamodel.service.FlowService;
import com.datamodel.service.doris.DorisClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.concurrent.ExecutorService;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Doris FINISHED 后列举分片生成 manifest：fileList 按文件名升序，manifest.json 自身不列入。 */
class ExportManifestOrderTest {

    @Test
    void manifestListsShardsSortedByNameAndSkipsManifestItself() throws Exception {
        ExportTaskMapper taskMapper = mock(ExportTaskMapper.class);
        SiloClient silo = mock(SiloClient.class);
        DorisExporter exporter = mock(DorisExporter.class);
        ObjectMapper mapper = new ObjectMapper();

        ExportTaskEntity task = new ExportTaskEntity();
        task.setId(5L);
        task.setFlowId(109L);
        task.setNodeId("node_join");
        task.setTableName("t");
        task.setFormat("parquet");
        task.setStatus(ExportService.STATUS_EXPORTING);
        task.setExportJobId(99L);
        task.setSiloPrefix("export/109/t/20261127-19:05:28/5/");

        when(taskMapper.selectList(any())).thenReturn(List.of(task), List.of());
        when(exporter.showByJobId(99L)).thenReturn(new DorisExporter.ExportJobInfo(
                99L, "dmexport_5", "FINISHED", "100%", "s3://datamodel/x/", null, null));
        when(silo.bucket()).thenReturn("datamodel");
        when(silo.list("export/109/t/20261127-19:05:28/5/")).thenReturn(List.of(
                new SiloClient.ShardObject("export/109/t/20261127-19:05:28/5/"
                        + "zzz-2_0.parquet", "zzz-2_0.parquet", 20L, "e2"),
                new SiloClient.ShardObject("export/109/t/20261127-19:05:28/5/manifest.json",
                        "manifest.json", 10L, "e3"),
                new SiloClient.ShardObject("export/109/t/20261127-19:05:28/5/"
                        + "aaa-1_0.parquet", "aaa-1_0.parquet", 11L, "e1")));

        ExportService service = new ExportService(taskMapper, mock(NodeRunMapper.class),
                mock(FlowService.class), mock(DorisClient.class), exporter, silo,
                new ExportProperties(), mapper, mock(ExecutorService.class),
                mock(ExportCrcService.class));

        service.pollDorisExports();

        ArgumentCaptor<byte[]> body = ArgumentCaptor.forClass(byte[].class);
        verify(silo).putBytes(eq("export/109/t/20261127-19:05:28/5/manifest.json"),
                body.capture(), eq("application/json"));
        ExportManifest manifest = mapper.readValue(body.getValue(), ExportManifest.class);
        assertEquals(2, manifest.getFileList().size());
        assertEquals("aaa-1_0.parquet", manifest.getFileList().get(0).getFileName());
        assertEquals("zzz-2_0.parquet", manifest.getFileList().get(1).getFileName());
        assertEquals("5", manifest.getExportTaskId());
        assertTrue(!manifest.isChecksumReady());
    }
}
