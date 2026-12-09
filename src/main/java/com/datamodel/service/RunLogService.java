package com.datamodel.service;

import com.datamodel.common.BizException;
import com.datamodel.common.JsonUtils;
import com.datamodel.dto.RunLogVO;
import com.datamodel.service.doris.DorisClient;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 执行日志明细存 Doris data_model.data_model_run_log：
 * Unique Key(flow_run_id, id, create_time) + 按天动态分区（保留 30 天）；
 * 日志先进入内存缓冲，默认每 5 秒合并成一次 Stream Load group_commit:async_mode；
 * 缓冲为空时不做任何导入。写入失败只告警（每个 run 只告警一次），绝不阻断任务。
 */
@Service
public class RunLogService {

    private static final Logger log = LoggerFactory.getLogger(RunLogService.class);

    public static final String TABLE = "data_model_run_log";
    /** 动态分区保留天数；早于该天数的历史日志不迁移。 */
    public static final int RETAIN_DAYS = 30;
    private static final int MAX_MESSAGE = 4000;
    private static final int STREAM_LOAD_TIMEOUT_SECONDS = 30;
    private static final int MIGRATION_BATCH = 2000;
    private static final int DELETE_CHUNK = 500;
    /** 与表属性 group_commit_interval_ms 对齐，删除前等一个提交周期。 */
    static final long GROUP_COMMIT_SETTLE_MILLIS = 1200L;
    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    /** 与 jsonpaths 顺序一致。 */
    private static final List<String> JSON_PATHS = List.of(
            "$.flow_run_id", "$.id", "$.create_time", "$.node_id", "$.level", "$.message");

    /** 幂等 DDL：与 Doris 实库验证过的结构一致（唯一键需包含分区列 create_time）。 */
    public static final String CREATE_TABLE_DDL =
            "CREATE TABLE IF NOT EXISTS " + TABLE + " (\n"
                    + "  `flow_run_id` BIGINT NOT NULL COMMENT '所属 runId',\n"
                    + "  `id` BIGINT NOT NULL COMMENT '日志主键（历史迁移沿用 MySQL 自增 id）',\n"
                    + "  `create_time` DATETIME NOT NULL COMMENT '日志产生时间（动态分区列）',\n"
                    + "  `node_id` VARCHAR(64) NULL COMMENT '节点 ID（任务级日志为 NULL）',\n"
                    + "  `level` VARCHAR(16) NOT NULL COMMENT '级别：INFO / WARN / ERROR',\n"
                    + "  `message` STRING NULL COMMENT '日志内容'\n"
                    + ") ENGINE=OLAP\n"
                    + "UNIQUE KEY(`flow_run_id`, `id`, `create_time`)\n"
                    + "COMMENT '执行日志明细（按天动态分区，Group Commit 写入）'\n"
                    + "PARTITION BY RANGE(`create_time`)()\n"
                    + "DISTRIBUTED BY HASH(`flow_run_id`) BUCKETS 1\n"
                    + "PROPERTIES (\n"
                    + "  \"replication_num\" = \"1\",\n"
                    + "  \"enable_unique_key_merge_on_write\" = \"true\",\n"
                    + "  \"dynamic_partition.enable\" = \"true\",\n"
                    + "  \"dynamic_partition.time_unit\" = \"DAY\",\n"
                    + "  \"dynamic_partition.start\" = \"-" + RETAIN_DAYS + "\",\n"
                    + "  \"dynamic_partition.end\" = \"3\",\n"
                    + "  \"dynamic_partition.prefix\" = \"p\",\n"
                    + "  \"dynamic_partition.create_history_partition\" = \"true\",\n"
                    + "  \"group_commit_interval_ms\" = \"1000\"\n"
                    + ")";

    private final DorisClient dorisClient;
    /** 高 44 位毫秒时间 + 低 20 位进程内序号，避免与迁移来的小 id 冲突。 */
    private final AtomicLong idSeq = new AtomicLong(System.currentTimeMillis() * 1000L);
    private final Set<Long> warnedRuns = ConcurrentHashMap.newKeySet();
    /** 待导入日志；由 write 追加、定时 flush 整体取出，避免每行一次 Stream Load。 */
    private final List<BufferedLog> buffer = new ArrayList<>();

    public RunLogService(DorisClient dorisClient) {
        this.dorisClient = dorisClient;
    }

    private record BufferedLog(Long runId, String line) {
    }

    /** 幂等建表；Doris 不可达时抛出，由启动初始化记录告警。 */
    public void ensureTable() {
        dorisClient.execute(CREATE_TABLE_DDL);
    }

    public boolean tableExists() {
        return dorisClient.tableExists(TABLE);
    }

    /** 日志只入内存缓冲，由定时任务合并导入；失败在上报批次时统一告警，不阻断任务。 */
    public void write(Long runId, String nodeId, String level, String message) {
        long id = idSeq.incrementAndGet();
        String line = line(id, runId, LocalDateTime.now(), nodeId, level, message);
        synchronized (buffer) {
            buffer.add(new BufferedLog(runId, line));
        }
    }

    /**
     * 默认每 5 秒把缓冲中的日志合并成一次 Stream Load；缓冲为空直接返回，不产生导入请求。
     * 单批过大时仍由 group_commit 合并，避免长时间占用内存。
     */
    @Scheduled(fixedDelayString = "${app.run-log.flush-interval-ms:5000}")
    public void flush() {
        List<BufferedLog> batch;
        synchronized (buffer) {
            if (buffer.isEmpty()) {
                return;
            }
            batch = new ArrayList<>(buffer);
            buffer.clear();
        }
        StringBuilder body = new StringBuilder(batch.size() * 160);
        for (BufferedLog item : batch) {
            body.append(item.line());
        }
        try {
            dorisClient.streamLoadGroupCommit(TABLE,
                    body.toString().getBytes(StandardCharsets.UTF_8),
                    JSON_PATHS, STREAM_LOAD_TIMEOUT_SECONDS);
        } catch (RuntimeException e) {
            for (BufferedLog item : batch) {
                if (item.runId() != null && warnedRuns.add(item.runId())) {
                    log.warn("写入 Doris 执行日志失败 run={}（后续失败不再重复告警）：{}", item.runId(),
                            safe(e.getMessage()));
                }
            }
        }
    }

    /** 停机前把缓冲日志刷出，避免最后几秒的日志丢失；失败只告警。 */
    @PreDestroy
    public void flushOnShutdown() {
        flush();
    }

    /** 按 run + 节点读取；异步提交可能尚不可见，查不到或查询失败返回空列表，不报 500。 */
    public List<RunLogVO> list(Long runId, String nodeId) {
        String sql = "SELECT `create_time`, `level`, `message` FROM "
                + dorisClient.qualifiedQuoted(TABLE)
                + " WHERE `flow_run_id` = ? AND `node_id` = ?"
                + " ORDER BY `create_time` ASC, `id` ASC";
        List<RunLogVO> logs = new ArrayList<>();
        try (Connection connection = dorisClient.open();
             PreparedStatement ps = connection.prepareStatement(sql)) {
            ps.setQueryTimeout(30);
            ps.setLong(1, runId);
            ps.setString(2, nodeId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Timestamp time = rs.getTimestamp(1);
                    logs.add(RunLogVO.of(time == null ? null : time.toLocalDateTime(),
                            rs.getString(2), rs.getString(3)));
                }
            }
            return logs;
        } catch (SQLException | RuntimeException e) {
            log.warn("读取 Doris 执行日志失败 run={} node={}：{}", runId, nodeId, safe(e.getMessage()));
            return logs;
        }
    }

    /**
     * 流程删除时清理该流程全部 run 的日志；Doris DELETE 仅按 Key 列（flow_run_id）过滤。
     * Group Commit 是异步提交：删除瞬间还在缓冲区里的日志会在删除版本之后落库，
     * 因此等一个提交周期（表属性 group_commit_interval_ms=1000）后再删一次，兜住这些残行。
     */
    public void deleteByRunIds(List<Long> runIds) {
        if (runIds == null || runIds.isEmpty()) {
            return;
        }
        deleteOnce(runIds);
        sleepQuietly(GROUP_COMMIT_SETTLE_MILLIS);
        deleteOnce(runIds);
    }

    private void deleteOnce(List<Long> runIds) {
        for (int start = 0; start < runIds.size(); start += DELETE_CHUNK) {
            List<Long> chunk = runIds.subList(start, Math.min(start + DELETE_CHUNK, runIds.size()));
            StringBuilder sql = new StringBuilder("DELETE FROM ")
                    .append(dorisClient.qualifiedQuoted(TABLE))
                    .append(" WHERE `flow_run_id` IN (");
            for (int i = 0; i < chunk.size(); i++) {
                if (i > 0) {
                    sql.append(',');
                }
                sql.append(chunk.get(i));
            }
            sql.append(')');
            dorisClient.execute(sql.toString());
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 把 MySQL 历史日志（保留期内的行）迁移到 Doris；保留原 id，唯一键保证重复执行幂等。
     * MySQL 表保留作备份，应用此后不再写入。
     */
    public MigrationResult migrateFromMysql(JdbcTemplate mysql, LocalDateTime now) {
        LocalDateTime since = now.minus(RETAIN_DAYS, ChronoUnit.DAYS);
        long scanned = 0;
        long migrated = 0;
        long failed = 0;
        int batches = 0;
        try {
            long lastId = 0L;
            while (true) {
                List<Map<String, Object>> rows = mysql.queryForList(
                        "SELECT id, flow_run_id, node_id, level, message, create_time"
                                + " FROM data_model_run_log WHERE create_time >= ? AND id > ?"
                                + " ORDER BY id LIMIT ?",
                        Timestamp.valueOf(since), lastId, MIGRATION_BATCH);
                if (rows.isEmpty()) {
                    break;
                }
                StringBuilder body = new StringBuilder(rows.size() * 160);
                long firstId = 0L;
                for (Map<String, Object> row : rows) {
                    long id = ((Number) row.get("id")).longValue();
                    if (firstId == 0L) {
                        firstId = id;
                    }
                    lastId = id;
                    Object time = row.get("create_time");
                    LocalDateTime createTime = time instanceof Timestamp
                            ? ((Timestamp) time).toLocalDateTime() : parseTime(time);
                    body.append(line(id, ((Number) row.get("flow_run_id")).longValue(), createTime,
                            (String) row.get("node_id"), (String) row.get("level"),
                            (String) row.get("message")));
                }
                scanned += rows.size();
                batches++;
                // label 每次启动唯一：重复迁移靠唯一键去重，固定 label 会被 Doris 在 HTTP 层直接拒收
                String label = "runlog_migrate_" + firstId + "_" + lastId + "_"
                        + System.currentTimeMillis();
                try {
                    dorisClient.streamLoad(TABLE, body.toString().getBytes(StandardCharsets.UTF_8),
                            label, JSON_PATHS, 120);
                    migrated += rows.size();
                } catch (BizException e) {
                    failed += rows.size();
                    log.warn("迁移执行日志到 Doris 失败（label={}，{} 行）：{}", label, rows.size(),
                            safe(e.getMessage()));
                }
            }
        } catch (RuntimeException e) {
            // MySQL 表不存在或无权限时不影响启动
            log.warn("读取 MySQL 历史执行日志失败，跳过迁移：{}", safe(e.getMessage()));
        }
        return new MigrationResult(scanned, migrated, failed, batches, since);
    }

    private static String line(long id, long runId, LocalDateTime createTime, String nodeId,
                               String level, String message) {
        ObjectNode node = JsonUtils.mapper().createObjectNode();
        node.put("flow_run_id", runId);
        node.put("id", id);
        node.put("create_time", createTime.format(TS));
        if (nodeId == null) {
            node.putNull("node_id");
        } else {
            node.put("node_id", truncate(nodeId, 64));
        }
        node.put("level", level == null || level.trim().isEmpty() ? "INFO" : truncate(level, 16));
        node.put("message", message == null ? "" : truncate(message, MAX_MESSAGE));
        return node.toString() + "\n";
    }

    private static LocalDateTime parseTime(Object value) {
        String text = String.valueOf(value);
        if (text.length() > 19) {
            text = text.substring(0, 19);
        }
        return LocalDateTime.parse(text.replace(' ', 'T'));
    }

    private static String truncate(String value, int max) {
        return value.length() > max ? value.substring(0, max) : value;
    }

    private static String safe(String message) {
        if (message == null) {
            return "unknown";
        }
        return message.length() > 500 ? message.substring(0, 500) : message;
    }

    public record MigrationResult(long scanned, long migrated, long failed, int batches,
                                  LocalDateTime since) {
        public Map<String, Object> toMap() {
            Map<String, Object> map = new LinkedHashMap<>();
            map.put("since", since.format(TS));
            map.put("scanned", scanned);
            map.put("migrated", migrated);
            map.put("failed", failed);
            map.put("batches", batches);
            return map;
        }
    }
}
