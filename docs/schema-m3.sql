-- M3 新增协调元数据表（元数据库 MySQL，库名 data_model）
-- 应用启动时会以 CREATE TABLE IF NOT EXISTS 幂等创建；运维也可手工执行本文件。
-- 本文件不包含任何 ALTER / DROP，不影响既有 7 张共享表。

CREATE TABLE IF NOT EXISTS `data_model_table_registry` (
  `id`                 BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
  `doris_table`        VARCHAR(64)  NOT NULL COMMENT 'Doris 表名（唯一事实源）',
  `kind`               VARCHAR(8)   NOT NULL COMMENT 'SRC=源副本表 / MID=中间表',
  `flow_id`            BIGINT       NULL     COMMENT '中间表所属任务',
  `node_id`            VARCHAR(64)  NULL     COMMENT '中间表所属节点',
  `ds_id`              BIGINT       NULL     COMMENT '源副本表所属数据源',
  `src_table`          VARCHAR(128) NULL     COMMENT '源表名',
  `schema_fingerprint` VARCHAR(64)  NULL     COMMENT '列名:类型 的 SHA-256 前 16 位',
  `key_cols`           VARCHAR(255) NULL     COMMENT 'Key 列 JSON，当前为 ["__dm_rowid"]',
  `row_count`          BIGINT       NOT NULL DEFAULT 0 COMMENT '最近一次成功导入行数',
  `byte_size`          BIGINT       NOT NULL DEFAULT 0 COMMENT '表占用字节（可选）',
  `status`             VARCHAR(16)  NOT NULL DEFAULT 'READY' COMMENT 'READY / SYNCING / FAILED',
  `create_time`        DATETIME     NOT NULL,
  `update_time`        DATETIME     NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_registry_table` (`doris_table`),
  KEY `idx_registry_flow` (`flow_id`),
  KEY `idx_registry_ds` (`ds_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Doris 物化表登记';

CREATE TABLE IF NOT EXISTS `data_model_sync_log` (
  `id`          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
  `doris_table` VARCHAR(64)  NOT NULL COMMENT '目标 Doris 表',
  `label`       VARCHAR(128) NULL     COMMENT 'Stream Load label（幂等键）',
  `attempt`     INT          NOT NULL DEFAULT 1 COMMENT '第几次尝试',
  `status`      VARCHAR(16)  NOT NULL COMMENT 'SUCCESS / FAILED',
  `row_count`   BIGINT       NOT NULL DEFAULT 0 COMMENT '本次导入行数',
  `err_msg`     TEXT         NULL     COMMENT '失败原因',
  `cost_ms`     BIGINT       NOT NULL DEFAULT 0 COMMENT '本次耗时（毫秒）',
  `create_time` DATETIME     NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_sync_table` (`doris_table`),
  KEY `idx_sync_create` (`create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Stream Load 每次尝试日志';

CREATE TABLE IF NOT EXISTS `data_model_sink_watermark` (
  `id`               BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
  `flow_id`          BIGINT       NOT NULL COMMENT '任务 ID',
  `node_id`          VARCHAR(64)  NOT NULL COMMENT 'Sink 节点 ID',
  `target_key`       VARCHAR(200) NOT NULL COMMENT 'DORIS:<table> 或 <TYPE>:<dsId>:<table>',
  `watermark_column` VARCHAR(64)  NULL     COMMENT '水位线列（NULL=未配置）',
  `last_value`       VARCHAR(512) NULL     COMMENT '最后已提交行的水位线值（字符串）',
  `last_value_type`  VARCHAR(32)  NULL     COMMENT '水位线列类型',
  `last_rowid`       BIGINT       NULL     COMMENT '最后已提交行的 __dm_rowid',
  `committed_rows`   BIGINT       NOT NULL DEFAULT 0 COMMENT '累计已提交行数',
  `create_time`      DATETIME     NOT NULL,
  `update_time`      DATETIME     NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_sink_watermark` (`flow_id`, `node_id`, `target_key`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Sink 写入水位线';

-- 大模型节点 API Key（AES-256-GCM）。api_key_enc 用 TEXT：
-- 4096 字符 Key 的密文约 5.5KB，VARCHAR(1024) 不足。
CREATE TABLE IF NOT EXISTS `data_model_llm_credential` (
  `id`          BIGINT       NOT NULL AUTO_INCREMENT COMMENT '主键',
  `flow_id`     BIGINT       NOT NULL COMMENT '所属任务',
  `node_id`     VARCHAR(64)  NOT NULL COMMENT 'LLM 节点 ID',
  `api_key_enc` TEXT         NOT NULL COMMENT 'AES-256-GCM 密文（v1:<iv>:<ct+tag>）',
  `key_mask`    VARCHAR(64)  NOT NULL COMMENT '掩码，如 sk-a1****xyz9',
  `create_time` DATETIME     NOT NULL,
  `update_time` DATETIME     NOT NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_llm_credential` (`flow_id`, `node_id`),
  KEY `idx_llm_credential_flow` (`flow_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='LLM 节点 API Key（AES-256-GCM 加密）';
