package com.datamodel.service.export;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.toolkit.Wrappers;
import com.baomidou.mybatisplus.extension.plugins.pagination.Page;
import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.config.ExportProperties;
import com.datamodel.domain.ExportTaskEntity;
import com.datamodel.domain.FlowEntity;
import com.datamodel.domain.NodeRunEntity;
import com.datamodel.dto.ExportDownloadFile;
import com.datamodel.dto.ExportDownloadInfo;
import com.datamodel.dto.ExportEligibilityVO;
import com.datamodel.dto.ExportManifest;
import com.datamodel.dto.ExportManifestFile;
import com.datamodel.dto.ExportTaskCreateRequest;
import com.datamodel.dto.ExportTaskCreateResult;
import com.datamodel.dto.ExportTaskPage;
import com.datamodel.dto.ExportTaskSqlVO;
import com.datamodel.dto.ExportTaskVO;
import com.datamodel.mapper.ExportTaskMapper;
import com.datamodel.mapper.NodeRunMapper;
import com.datamodel.service.FlowService;
import com.datamodel.service.doris.DorisClient;
import com.datamodel.sql.Dag;
import com.datamodel.sql.DagNode;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.stream.Collectors;

/**
 * 整表导出任务：创建、列表、下载信息、状态轮询与收尾。
 *
 * 状态机：INIT → DORIS_EXPORTING → DORIS_EXPORT_SUCCESS / DORIS_EXPORT_FAILED。
 * 没有打包阶段（PACKING/PACK_SUCCESS/PACK_FAIL），分片由 Doris 直接写入 Silo。
 *
 * 轻量校验风险：FINISHED 后只按对象列表的 size / etag / 文件名生成 manifest，
 * 不额外 HEAD 每个分片，也不做内容级校验；需要内容校验只能手动触发 CRC。
 */
@Service
public class ExportService {

    private static final Logger log = LoggerFactory.getLogger(ExportService.class);

    public static final String STATUS_INIT = "INIT";
    public static final String STATUS_EXPORTING = "DORIS_EXPORTING";
    public static final String STATUS_SUCCESS = "DORIS_EXPORT_SUCCESS";
    public static final String STATUS_FAILED = "DORIS_EXPORT_FAILED";

    public static final String CRC_NONE = "NONE";
    public static final String CRC_RUNNING = "CRC_RUNNING";
    public static final String CRC_SUCCESS = "CRC_SUCCESS";
    public static final String CRC_FAIL = "CRC_FAIL";

    private static final DateTimeFormatter PREFIX_TIME = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
    private static final long INIT_RECOVER_SECONDS = 60L;
    private static final String MANIFEST_NAME = "manifest.json";

    private final ExportTaskMapper exportTaskMapper;
    private final NodeRunMapper nodeRunMapper;
    private final FlowService flowService;
    private final DorisClient dorisClient;
    private final DorisExporter dorisExporter;
    private final SiloClient siloClient;
    private final ExportProperties properties;
    private final ObjectMapper objectMapper;
    private final ExecutorService exportJobExecutor;
    private final ExportCrcService exportCrcService;

    public ExportService(ExportTaskMapper exportTaskMapper, NodeRunMapper nodeRunMapper,
                         FlowService flowService,
                         DorisClient dorisClient, DorisExporter dorisExporter,
                         SiloClient siloClient, ExportProperties properties,
                         ObjectMapper objectMapper,
                         @Qualifier("exportJobExecutor") ExecutorService exportJobExecutor,
                         ExportCrcService exportCrcService) {
        this.exportTaskMapper = exportTaskMapper;
        this.nodeRunMapper = nodeRunMapper;
        this.flowService = flowService;
        this.dorisClient = dorisClient;
        this.dorisExporter = dorisExporter;
        this.siloClient = siloClient;
        this.properties = properties;
        this.objectMapper = objectMapper;
        this.exportJobExecutor = exportJobExecutor;
        this.exportCrcService = exportCrcService;
    }

    // ------------------------------------------------------------------ 资格校验

    public ExportEligibilityVO eligibility(Long flowId, String nodeId) {
        Resolution resolution = resolve(flowId, nodeId);
        return new ExportEligibilityVO(resolution.eligible, resolution.reason,
                resolution.targetTable, resolution.lastRunStatus);
    }

    /**
     * 解析节点是否可导出：除 Sink 外所有算子，最近一次节点运行成功且其物化表存在。
     * 校验顺序：节点存在 → 非 Sink → 最近一次运行存在 → 运行成功 → 目标表非空 → Doris 表存在。
     */
    private Resolution resolve(Long flowId, String nodeId) {
        Resolution result = new Resolution();
        FlowEntity flow;
        try {
            flow = flowService.getEntity(flowId);
        } catch (BizException e) {
            result.reason = e.getMessage();
            return result;
        }
        result.flow = flow;
        if (!StringUtils.hasText(nodeId)) {
            result.reason = "nodeId 不能为空";
            return result;
        }
        Dag dag;
        try {
            JsonNode dagJson = flowService.parseDag(flow);
            dag = Dag.parse(dagJson);
        } catch (RuntimeException e) {
            result.reason = "画布解析失败：" + e.getMessage();
            return result;
        }
        DagNode node = dag.node(nodeId);
        if (node == null) {
            result.reason = "节点不存在";
            return result;
        }
        result.node = node;
        if ("sink".equals(node.type())) {
            result.reason = "Sink 节点不支持导出，请导出其上游节点";
            return result;
        }

        NodeRunEntity latest = latestNodeRun(flowId, nodeId);
        result.latestRun = latest;
        result.lastRunStatus = latest == null ? null : latest.getStatus();
        if (latest == null) {
            result.reason = "节点尚未运行，请先成功运行一次";
            return result;
        }
        if (!"SUCCESS".equalsIgnoreCase(latest.getStatus())) {
            result.reason = "节点最近一次运行未成功，无法导出";
            return result;
        }
        result.targetTable = latest.getTargetTable();
        if (!StringUtils.hasText(result.targetTable)) {
            result.reason = "运行结果缺少目标表";
            return result;
        }
        if (!exportTableExists(result.targetTable)) {
            result.reason = "Doris 目标表不存在：" + result.targetTable;
            return result;
        }
        result.eligible = true;
        return result;
    }

    /** 普通中间表在平台库；同集群源表直查的目标写的是「库.表」，需到对应库检查。 */
    private boolean exportTableExists(String targetTable) {
        int dot = targetTable.lastIndexOf('.');
        if (dot > 0 && dot < targetTable.length() - 1) {
            return dorisClient.tableExistsIn(targetTable.substring(0, dot),
                    targetTable.substring(dot + 1));
        }
        return dorisClient.tableExists(targetTable);
    }

    private NodeRunEntity latestNodeRun(Long flowId, String nodeId) {
        LambdaQueryWrapper<NodeRunEntity> wrapper = new LambdaQueryWrapper<>();
        wrapper.eq(NodeRunEntity::getFlowId, flowId)
                .eq(NodeRunEntity::getNodeId, nodeId)
                .orderByDesc(NodeRunEntity::getId)
                .last("LIMIT 1");
        return nodeRunMapper.selectOne(wrapper);
    }

    // ------------------------------------------------------------------ 创建

    public ExportTaskCreateResult create(ExportTaskCreateRequest request) {
        String format = request.getFormat() == null ? "" : request.getFormat().trim().toLowerCase(Locale.ROOT);
        if (!DorisExporter.isSupportedFormat(format)) {
            throw new BizException(ErrorCode.PARAM_ERROR,
                    "不支持的导出格式：" + request.getFormat()
                            + "，可选 csv / csv_with_names / csv_with_names_and_types / parquet / orc");
        }
        String separator = DorisExporter.normalizeSeparator(format, request.getSeparator());
        Resolution resolution = resolve(request.getFlowId(), request.getNodeId());
        if (!resolution.eligible) {
            throw new BizException(ErrorCode.EXPORT_NOT_ELIGIBLE, resolution.reason);
        }

        LocalDateTime now = LocalDateTime.now();
        ExportTaskEntity entity = new ExportTaskEntity();
        entity.setFlowId(request.getFlowId());
        entity.setFlowName(resolution.flow.getName());
        entity.setNodeId(request.getNodeId());
        entity.setNodeName(resolveNodeName(resolution));
        entity.setTableName(resolution.targetTable);
        entity.setFormat(format);
        entity.setSeparator(separator);
        entity.setStatus(STATUS_INIT);
        entity.setShardCount(0);
        entity.setTotalSize(0L);
        entity.setCrcStatus(CRC_NONE);
        entity.setCrcRetryCount(0);
        entity.setCreateTime(now);
        entity.setUpdateTime(now);
        exportTaskMapper.insert(entity);

        String prefix = "export/" + entity.getFlowId() + "/" + entity.getTableName() + "/"
                + now.format(PREFIX_TIME) + "/" + entity.getId() + "/";
        entity.setSiloPrefix(prefix);
        entity.setManifestPath(siloFullPath(prefix + MANIFEST_NAME));
        // 持久化“查看导出 SQL”用的语句，密钥一律脱敏，执行时按存储字段重建真实语句
        entity.setExportSql(dorisExporter.buildMaskedExportSql(entity.getTableName(), prefix,
                format, exportLabel(entity.getId()), separator));
        exportTaskMapper.updateById(entity);

        submitExport(entity.getId());
        log.info("创建整表导出任务 id={}, flow={}, node={}, table={}, format={}, separator={}, prefix={}",
                entity.getId(), entity.getFlowId(), entity.getNodeId(),
                entity.getTableName(), format, separator, prefix);
        return new ExportTaskCreateResult(entity.getId(), STATUS_INIT);
    }

    private String resolveNodeName(Resolution resolution) {
        if (resolution.latestRun != null && StringUtils.hasText(resolution.latestRun.getNodeName())) {
            return resolution.latestRun.getNodeName();
        }
        if (StringUtils.hasText(resolution.node.label())) {
            return resolution.node.label();
        }
        return resolution.node.id();
    }

    private void submitExport(Long taskId) {
        try {
            exportJobExecutor.submit(() -> runExport(taskId));
        } catch (RejectedExecutionException e) {
            markExportFailed(taskId, "导出线程池已关闭，任务未能提交");
        }
    }

    /** 提交 Doris EXPORT。由 exportJobExecutor 串行执行。 */
    void runExport(Long taskId) {
        ExportTaskEntity task = exportTaskMapper.selectById(taskId);
        if (task == null || !STATUS_INIT.equals(task.getStatus())) {
            return;
        }
        int changed = exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                .eq(ExportTaskEntity::getId, taskId)
                .eq(ExportTaskEntity::getStatus, STATUS_INIT)
                .set(ExportTaskEntity::getStatus, STATUS_EXPORTING)
                .set(ExportTaskEntity::getUpdateTime, LocalDateTime.now()));
        if (changed == 0) {
            return;
        }
        try {
            DorisExporter.ExportJobInfo info = dorisExporter.start(
                    task.getTableName(), task.getSiloPrefix(), task.getFormat(),
                    exportLabel(taskId), task.getSeparator());
            String initialProgress = info.getProgress() == null ? null : info.getProgress().trim();
            exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                    .eq(ExportTaskEntity::getId, taskId)
                    .set(ExportTaskEntity::getExportJobId, info.getJobId())
                    .set(StringUtils.hasText(initialProgress),
                            ExportTaskEntity::getProgress,
                            initialProgress == null ? "" : truncate(initialProgress, 32))
                    .set(ExportTaskEntity::getUpdateTime, LocalDateTime.now()));
            log.info("Doris EXPORT 已启动 task={}, jobId={}, state={}",
                    taskId, info.getJobId(), info.getState());
        } catch (RuntimeException e) {
            log.error("[EXPORT-START-FAIL] task={} flow={} node={} table={} label={} exClass={} msg={}",
                    taskId, task.getFlowId(), task.getNodeId(), task.getTableName(),
                    exportLabel(taskId), e.getClass().getName(), e.getMessage(), e);
            markExportFailed(taskId, e.getMessage());
        }
    }

    // ------------------------------------------------------------------ 轮询与收尾

    /** 每 10 秒轮询 Doris 作业状态；同时补偿进程重启后停留在 INIT 的任务。 */
    @Scheduled(initialDelayString = "${app.export.poll-interval-ms:10000}",
            fixedDelayString = "${app.export.poll-interval-ms:10000}")
    public void pollDorisExports() {
        List<ExportTaskEntity> exporting = exportTaskMapper.selectList(
                new LambdaQueryWrapper<ExportTaskEntity>()
                        .eq(ExportTaskEntity::getStatus, STATUS_EXPORTING)
                        .orderByAsc(ExportTaskEntity::getId));
        for (ExportTaskEntity task : exporting) {
            try {
                pollOne(task);
            } catch (RuntimeException e) {
                log.error("[EXPORT-POLL-FAIL] task={} table={} label={} jobId={} exClass={} msg={}",
                        task.getId(), task.getTableName(), exportLabel(task.getId()),
                        task.getExportJobId(), e.getClass().getName(), e.getMessage(), e);
            }
        }
        recoverStuckInitTasks();
    }

    private void pollOne(ExportTaskEntity task) {
        DorisExporter.ExportJobInfo info;
        if (task.getExportJobId() != null) {
            info = dorisExporter.showByJobId(task.getExportJobId());
        } else {
            info = dorisExporter.showByLabel(exportLabel(task.getId()));
            if (info != null && info.getJobId() != null) {
                exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                        .eq(ExportTaskEntity::getId, task.getId())
                        .set(ExportTaskEntity::getExportJobId, info.getJobId())
                        .set(ExportTaskEntity::getUpdateTime, LocalDateTime.now()));
            }
        }
        if (info == null) {
            return;
        }
        recordProgress(task, info.getProgress());
        if (info.isFinished()) {
            finalizeExport(task, info);
        } else if (info.isFailed()) {
            String message = StringUtils.hasText(info.getErrorMsg())
                    ? info.getErrorMsg() : "Doris 导出作业 " + info.getState();
            log.error("[EXPORT-JOB-FAILED] task={} table={} label={} jobId={} state={}"
                            + " progress={} errorMsg={}",
                    task.getId(), task.getTableName(), exportLabel(task.getId()),
                    info.getJobId(), info.getState(), info.getProgress(), message);
            markExportFailed(task.getId(), message);
        }
    }

    /** 每次轮询把 Doris 的实际进度落库；值未变化时不写库，失败时保留最后一次进度。 */
    private void recordProgress(ExportTaskEntity task, String progress) {
        if (!StringUtils.hasText(progress)) {
            return;
        }
        String value = truncate(progress.trim(), 32);
        if (value.equals(task.getProgress())) {
            return;
        }
        ExportTaskEntity patch = new ExportTaskEntity();
        patch.setId(task.getId());
        patch.setProgress(value);
        patch.setUpdateTime(LocalDateTime.now());
        exportTaskMapper.updateById(patch);
        task.setProgress(value);
    }

    /**
     * Doris FINISHED：列举分片 → 生成 manifest.json → 标记成功。
     * 只读取 list 结果中的 size/etag/文件名，零额外读流量；CRC 一律为 null。
     */
    private void finalizeExport(ExportTaskEntity task, DorisExporter.ExportJobInfo info) {
        String prefix = task.getSiloPrefix();
        List<SiloClient.ShardObject> objects = siloClient.list(prefix);
        List<ExportManifestFile> files = new ArrayList<>();
        long totalSize = 0L;
        for (SiloClient.ShardObject object : objects) {
            if (MANIFEST_NAME.equals(object.getFileName())) {
                continue;
            }
            files.add(new ExportManifestFile(object.getFileName(), object.getSize(),
                    object.getEtag(), null));
            totalSize += object.getSize();
        }
        files.sort(Comparator.comparing(ExportManifestFile::getFileName));
        ExportManifest manifest = new ExportManifest(false, String.valueOf(task.getId()), files);
        byte[] body;
        try {
            body = objectMapper.writeValueAsBytes(manifest);
        } catch (Exception e) {
            throw new BizException(ErrorCode.EXPORT_STORAGE_FAILED,
                    "生成 manifest 失败：" + e.getMessage());
        }
        String manifestKey = prefix + MANIFEST_NAME;
        siloClient.putBytes(manifestKey, body, "application/json");

        exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                .eq(ExportTaskEntity::getId, task.getId())
                .eq(ExportTaskEntity::getStatus, STATUS_EXPORTING)
                .set(ExportTaskEntity::getStatus, STATUS_SUCCESS)
                .set(ExportTaskEntity::getProgress, "100%")
                .set(ExportTaskEntity::getShardCount, files.size())
                .set(ExportTaskEntity::getTotalSize, totalSize)
                .set(ExportTaskEntity::getManifestPath, siloFullPath(manifestKey))
                .set(ExportTaskEntity::getExportJobId, info.getJobId())
                .set(ExportTaskEntity::getFinishTime, LocalDateTime.now())
                .set(ExportTaskEntity::getUpdateTime, LocalDateTime.now())
                .set(ExportTaskEntity::getErrorMsg, null));
        log.info("整表导出完成 task={}, shards={}, totalSize={}", task.getId(), files.size(), totalSize);
    }

    private void recoverStuckInitTasks() {
        LocalDateTime threshold = LocalDateTime.now().minusSeconds(INIT_RECOVER_SECONDS);
        List<ExportTaskEntity> stuck = exportTaskMapper.selectList(
                new LambdaQueryWrapper<ExportTaskEntity>()
                        .eq(ExportTaskEntity::getStatus, STATUS_INIT)
                        .lt(ExportTaskEntity::getCreateTime, threshold));
        for (ExportTaskEntity task : stuck) {
            try {
                // 可能上次已提交成功但状态未落库，先按 label 反查，避免重复提交
                DorisExporter.ExportJobInfo info = dorisExporter.showByLabel(exportLabel(task.getId()));
                if (info == null) {
                    submitExport(task.getId());
                } else {
                    exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                            .eq(ExportTaskEntity::getId, task.getId())
                            .eq(ExportTaskEntity::getStatus, STATUS_INIT)
                            .set(ExportTaskEntity::getStatus, STATUS_EXPORTING)
                            .set(ExportTaskEntity::getExportJobId, info.getJobId())
                            .set(ExportTaskEntity::getUpdateTime, LocalDateTime.now()));
                }
            } catch (RuntimeException e) {
                log.warn("补偿 INIT 导出任务失败 task={}：{}", task.getId(), e.getMessage());
            }
        }
    }

    private void markExportFailed(Long taskId, String message) {
        String safe = truncate(StringUtils.hasText(message) ? message : "Doris 导出失败", 1000);
        exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                .eq(ExportTaskEntity::getId, taskId)
                .in(ExportTaskEntity::getStatus, STATUS_INIT, STATUS_EXPORTING)
                .set(ExportTaskEntity::getStatus, STATUS_FAILED)
                .set(ExportTaskEntity::getErrorMsg, safe)
                .set(ExportTaskEntity::getFinishTime, LocalDateTime.now())
                .set(ExportTaskEntity::getUpdateTime, LocalDateTime.now()));
        log.warn("整表导出失败 task={}：{}", taskId, safe);
    }

    // ------------------------------------------------------------------ 查询

    public ExportTaskPage list(String keyword, Integer page, Integer pageSize) {
        int p = page == null || page < 1 ? 1 : page;
        int size = pageSize == null || pageSize < 1 ? 20 : Math.min(pageSize, 200);
        LambdaQueryWrapper<ExportTaskEntity> wrapper = new LambdaQueryWrapper<>();
        if (StringUtils.hasText(keyword)) {
            String kw = keyword.trim();
            Long id = parseLong(kw);
            wrapper.and(q -> {
                q.like(ExportTaskEntity::getFlowName, kw)
                        .or().like(ExportTaskEntity::getNodeName, kw)
                        .or().like(ExportTaskEntity::getNodeId, kw)
                        .or().like(ExportTaskEntity::getTableName, kw);
                if (id != null) {
                    q.or().eq(ExportTaskEntity::getId, id);
                }
            });
        }
        wrapper.orderByDesc(ExportTaskEntity::getId);
        Page<ExportTaskEntity> result = exportTaskMapper.selectPage(new Page<>(p, size), wrapper);
        List<ExportTaskVO> records = result.getRecords().stream()
                .map(this::toVO)
                .collect(Collectors.toList());
        return new ExportTaskPage(result.getTotal(), p, size, records);
    }

    public ExportTaskVO get(Long id) {
        return toVO(requireTask(id));
    }

    /** 查看任务提交给 Doris 的 EXPORT 语句；密钥固定脱敏，旧任务按存储字段重建。 */
    public ExportTaskSqlVO exportSql(Long id) {
        ExportTaskEntity task = requireTask(id);
        String sql = task.getExportSql();
        if (!StringUtils.hasText(sql)) {
            sql = dorisExporter.buildMaskedExportSql(task.getTableName(), task.getSiloPrefix(),
                    task.getFormat(), exportLabel(task.getId()), task.getSeparator());
        }
        String separator = null;
        if (DorisExporter.isCsvFormat(task.getFormat())) {
            // 注意：制表符是空白字符，不能用 hasText 判断，否则会误判为默认逗号
            separator = task.getSeparator() == null || task.getSeparator().isEmpty()
                    ? DorisExporter.DEFAULT_SEPARATOR : task.getSeparator();
        }
        return new ExportTaskSqlVO(task.getId(), task.getFormat(), separator, sql);
    }

    /** 契约 §4：返回 manifest 与批量预签名 GET URL；调用即记录 lastDownloadAt。 */
    public ExportDownloadInfo downloadInfo(Long id) {
        ExportTaskEntity task = requireTask(id);
        if (isExpired(task)) {
            throw new BizException(ErrorCode.EXPORT_EXPIRED, "超过7天的任务需要重新下载");
        }
        if (!STATUS_SUCCESS.equals(task.getStatus())) {
            throw new BizException(ErrorCode.EXPORT_STATE_CONFLICT, "导出尚未完成，暂不可下载");
        }
        ExportManifest manifest = readManifest(task);
        List<ExportDownloadFile> files = new ArrayList<>();
        for (ExportManifestFile file : manifest.getFileList()) {
            String key = task.getSiloPrefix() + file.getFileName();
            files.add(new ExportDownloadFile(file.getFileName(),
                    siloClient.presignGet(key), file.getSize()));
        }
        LocalDateTime now = LocalDateTime.now();
        exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                .eq(ExportTaskEntity::getId, id)
                .set(ExportTaskEntity::getLastDownloadTime, now)
                .set(ExportTaskEntity::getUpdateTime, now));
        return new ExportDownloadInfo(manifest, files);
    }

    /** 契约 §5：手动触发 CRC。RUNNING 时 409；NONE/SUCCESS/FAIL 均可触发（含失败重试）。 */
    public String triggerCrc(Long id) {
        ExportTaskEntity task = requireTask(id);
        if (!STATUS_SUCCESS.equals(task.getStatus())) {
            throw new BizException(ErrorCode.EXPORT_STATE_CONFLICT, "导出尚未完成，无法校验");
        }
        LocalDateTime now = LocalDateTime.now();
        int changed = exportTaskMapper.update(null, Wrappers.<ExportTaskEntity>lambdaUpdate()
                .eq(ExportTaskEntity::getId, id)
                .ne(ExportTaskEntity::getCrcStatus, CRC_RUNNING)
                .set(ExportTaskEntity::getCrcStatus, CRC_RUNNING)
                .set(ExportTaskEntity::getCrcError, null)
                .set(ExportTaskEntity::getCrcRetryCount, 0)
                .set(ExportTaskEntity::getUpdateTime, now));
        if (changed == 0) {
            throw new BizException(ErrorCode.EXPORT_STATE_CONFLICT, "CRC 校验正在进行中，请勿重复触发");
        }
        exportCrcService.submit(id);
        return CRC_RUNNING;
    }

    ExportTaskEntity requireTask(Long id) {
        ExportTaskEntity task = id == null ? null : exportTaskMapper.selectById(id);
        if (task == null) {
            throw new BizException(ErrorCode.NOT_FOUND, "导出任务不存在");
        }
        return task;
    }

    private ExportManifest readManifest(ExportTaskEntity task) {
        String key = task.getSiloPrefix() + MANIFEST_NAME;
        try {
            byte[] bytes = siloClient.getBytes(key);
            return objectMapper.readValue(bytes, ExportManifest.class);
        } catch (BizException e) {
            throw e;
        } catch (Exception e) {
            throw new BizException(ErrorCode.EXPORT_STORAGE_FAILED,
                    "读取 manifest 失败：" + e.getMessage());
        }
    }

    private ExportTaskVO toVO(ExportTaskEntity entity) {
        ExportTaskVO vo = new ExportTaskVO();
        vo.setId(entity.getId());
        vo.setFlowId(entity.getFlowId());
        vo.setFlowName(entity.getFlowName());
        vo.setNodeId(entity.getNodeId());
        vo.setNodeName(entity.getNodeName());
        vo.setNodeLabel(nodeLabel(entity.getFlowName(), entity.getNodeName(), entity.getNodeId()));
        vo.setFormat(entity.getFormat());
        vo.setStatus(entity.getStatus());
        vo.setProgress(effectiveProgress(entity));
        vo.setShardCount(entity.getShardCount() == null ? 0 : entity.getShardCount());
        vo.setCreatedAt(entity.getCreateTime());
        vo.setLastDownloadAt(entity.getLastDownloadTime());
        vo.setCrcStatus(entity.getCrcStatus() == null ? CRC_NONE : entity.getCrcStatus());
        vo.setExpired(isExpired(entity));
        vo.setErrorMsg(entity.getErrorMsg());
        return vo;
    }

    /** 历史成功任务未存进度时按 100% 展示；运行中返回最近一次 Doris 进度；其余为 null。 */
    static String effectiveProgress(ExportTaskEntity task) {
        if (StringUtils.hasText(task.getProgress())) {
            return task.getProgress();
        }
        return STATUS_SUCCESS.equals(task.getStatus()) ? "100%" : null;
    }

    private boolean isExpired(ExportTaskEntity task) {
        return task.getCreateTime() != null
                && task.getCreateTime().plusDays(properties.getExpiryDays()).isBefore(LocalDateTime.now());
    }

    static String nodeLabel(String flowName, String nodeName, String nodeId) {
        String flow = StringUtils.hasText(flowName) ? flowName : "";
        String node = StringUtils.hasText(nodeName) ? nodeName : nodeId;
        if (!StringUtils.hasText(node)) {
            return flow;
        }
        return flow.isEmpty() ? node : flow + "-" + node;
    }

    private static String exportLabel(Long taskId) {
        return "dmexport_" + taskId;
    }

    private String siloFullPath(String key) {
        return "/" + siloClient.bucket() + "/" + key;
    }

    private static Long parseLong(String value) {
        try {
            return Long.valueOf(value);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String truncate(String value, int max) {
        return value.length() <= max ? value : value.substring(0, max);
    }

    private static final class Resolution {
        private FlowEntity flow;
        private DagNode node;
        private NodeRunEntity latestRun;
        private String targetTable;
        private String lastRunStatus;
        private boolean eligible;
        private String reason;
    }
}
