package com.datamodel.service.export;

import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.config.ExportProperties;
import com.datamodel.domain.ExportTaskEntity;
import com.datamodel.dto.ExportManifest;
import com.datamodel.dto.ExportManifestFile;
import com.datamodel.mapper.ExportTaskMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * 手动 CRC 校验：逐个分片流式全量读取并计算 CRC32，回填 manifest。
 *
 * 风险与边界：
 * 1. 全量读取流量与导出文件总大小相当，默认按 crc-max-bytes-per-second 限速；
 * 2. 使用独立的低优先级线程池 crcExecutor，避免挤占业务线程；
 * 3. 每个分片独立 CRC32 实例，读取失败按 crc-max-retries 重试（默认 3 次）；
 * 4. 本轮不实现 CRC 看门狗：进程重启后停留在 CRC_RUNNING 的任务不会自动续跑，
 *    需要用户重新触发（触发接口会因 RUNNING 返回 409）——这是已知限制。
 */
@Service
public class ExportCrcService {

    private static final Logger log = LoggerFactory.getLogger(ExportCrcService.class);
    private static final int BUFFER_SIZE = 64 * 1024;

    private final ExportTaskMapper exportTaskMapper;
    private final SiloClient siloClient;
    private final ExportProperties properties;
    private final ObjectMapper objectMapper;
    private final ExecutorService crcExecutor;

    public ExportCrcService(ExportTaskMapper exportTaskMapper, SiloClient siloClient,
                            ExportProperties properties, ObjectMapper objectMapper,
                            @Qualifier("crcExecutor") ExecutorService crcExecutor) {
        this.exportTaskMapper = exportTaskMapper;
        this.siloClient = siloClient;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.crcExecutor = crcExecutor;
    }

    /** 异步提交；调用方已把 crc_status 原子置为 CRC_RUNNING。 */
    public void submit(Long taskId) {
        try {
            crcExecutor.submit(() -> run(taskId));
        } catch (RejectedExecutionException e) {
            finish(taskId, ExportService.CRC_FAIL, "CRC 线程池已关闭，任务未能执行", 0);
        }
    }

    void run(Long taskId) {
        ExportTaskEntity task = exportTaskMapper.selectById(taskId);
        if (task == null || !ExportService.CRC_RUNNING.equals(task.getCrcStatus())) {
            return;
        }
        AtomicInteger retries = new AtomicInteger();
        try {
            ExportManifest manifest = readManifest(task);
            BandwidthLimiter limiter = new BandwidthLimiter(properties.getCrcMaxBytesPerSecond());
            for (ExportManifestFile file : manifest.getFileList()) {
                String key = task.getSiloPrefix() + file.getFileName();
                long crc = computeShardCrc(taskId, key, limiter, retries);
                file.setCrc32(String.format("%08X", crc));
                log.info("CRC 完成 task={}, file={}, crc32={}", taskId, file.getFileName(),
                        String.format("%08X", crc));
            }
            manifest.setChecksumReady(true);
            siloClient.putBytes(task.getSiloPrefix() + "manifest.json",
                    objectMapper.writeValueAsBytes(manifest), "application/json");
            finish(taskId, ExportService.CRC_SUCCESS, null, retries.get());
            log.info("CRC 校验完成 task={}, shards={}, retries={}",
                    taskId, manifest.getFileList().size(), retries.get());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            finish(taskId, ExportService.CRC_FAIL, "CRC 校验被中断", retries.get());
        } catch (Exception e) {
            String message = e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
            log.warn("CRC 校验失败 task={}：{}", taskId, message);
            finish(taskId, ExportService.CRC_FAIL, truncate(message, 1000), retries.get());
        }
    }

    private ExportManifest readManifest(ExportTaskEntity task) throws IOException {
        byte[] bytes = siloClient.getBytes(task.getSiloPrefix() + "manifest.json");
        ExportManifest manifest = objectMapper.readValue(bytes, ExportManifest.class);
        if (manifest.getFileList() == null) {
            manifest.setFileList(new java.util.ArrayList<>());
        }
        return manifest;
    }

    /**
     * 单分片 CRC 全量读取；每次尝试都新建 Crc32FilterInputStream 与 CRC32 实例，
     * 失败按 crc-max-retries 重试。限流器在整个任务内共享，重试读取的字节也计入限速。
     */
    private long computeShardCrc(Long taskId, String key, BandwidthLimiter limiter,
                                 AtomicInteger retries) throws InterruptedException {
        int maxRetries = Math.max(0, properties.getCrcMaxRetries());
        RuntimeException last = null;
        for (int attempt = 0; attempt <= maxRetries; attempt++) {
            if (attempt > 0) {
                retries.incrementAndGet();
                log.warn("CRC 分片读取重试 task={}, key={}, attempt={}/{}",
                        taskId, key, attempt, maxRetries);
                Thread.sleep(300L * attempt);
            }
            try (Crc32FilterInputStream input = new Crc32FilterInputStream(
                    siloClient.openObject(key), limiter)) {
                byte[] buffer = new byte[BUFFER_SIZE];
                while (input.read(buffer) != -1) {
                    // 读取即计算，limit 在流内部生效
                }
                return input.getValue();
            } catch (IOException | RuntimeException e) {
                last = e instanceof RuntimeException
                        ? (RuntimeException) e
                        : new BizException(ErrorCode.EXPORT_STORAGE_FAILED, e.getMessage());
            }
        }
        String detail = last == null || last.getMessage() == null
                ? "未知错误" : last.getMessage();
        throw new BizException(ErrorCode.EXPORT_STORAGE_FAILED,
                "分片 CRC 计算失败（已重试 " + maxRetries + " 次）：" + detail);
    }

    private void finish(Long taskId, String crcStatus, String error, int retries) {
        exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                .eq(ExportTaskEntity::getId, taskId)
                .eq(ExportTaskEntity::getCrcStatus, ExportService.CRC_RUNNING)
                .set(ExportTaskEntity::getCrcStatus, crcStatus)
                .set(ExportTaskEntity::getCrcError, error)
                .set(ExportTaskEntity::getCrcRetryCount, retries)
                .set(ExportTaskEntity::getUpdateTime, LocalDateTime.now()));
    }

    private static String truncate(String value, int max) {
        return value.length() <= max ? value : value.substring(0, max);
    }
}
