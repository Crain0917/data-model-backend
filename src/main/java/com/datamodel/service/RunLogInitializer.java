package com.datamodel.service;

import com.datamodel.config.DorisProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.core.annotation.Order;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.time.LocalDateTime;

/**
 * 启动时幂等创建 Doris 执行日志表，并把 MySQL 历史日志（保留期内）迁移进 Doris。
 * MySQL 表保留作备份，应用此后只写 Doris。Doris 不可用时只告警，不影响启动与任务执行。
 */
@Component
@Order(20)
public class RunLogInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RunLogInitializer.class);

    private final RunLogService runLogService;
    private final DorisProperties dorisProperties;
    private final JdbcTemplate jdbcTemplate;

    public RunLogInitializer(RunLogService runLogService, DorisProperties dorisProperties,
                             JdbcTemplate jdbcTemplate) {
        this.runLogService = runLogService;
        this.dorisProperties = dorisProperties;
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!dorisProperties.isInitRegistryTables()) {
            return;
        }
        if (!dorisProperties.isConfigured()) {
            log.warn("Doris 未配置，跳过执行日志表的创建与迁移");
            return;
        }
        try {
            runLogService.ensureTable();
            log.info("执行日志表就绪：Doris {}.{}（按天动态分区，保留 {} 天，Group Commit）",
                    dorisProperties.getSchema(), RunLogService.TABLE, RunLogService.RETAIN_DAYS);
        } catch (RuntimeException e) {
            log.warn("创建 Doris 执行日志表失败（日志改为只告警，不阻断任务）：{}", e.getMessage());
            return;
        }
        try {
            RunLogService.MigrationResult result = runLogService.migrateFromMysql(
                    jdbcTemplate, LocalDateTime.now());
            log.info("MySQL 执行日志迁移完成：扫描 {} 行，迁移 {} 行，失败 {} 行，共 {} 批（自 {} 起）",
                    result.scanned(), result.migrated(), result.failed(), result.batches(),
                    result.since());
        } catch (RuntimeException e) {
            log.warn("迁移 MySQL 执行日志失败（不影响启动）：{}", e.getMessage());
        }
    }
}
