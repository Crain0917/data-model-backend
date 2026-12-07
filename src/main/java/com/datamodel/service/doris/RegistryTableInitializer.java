package com.datamodel.service.doris;

import com.datamodel.config.DorisProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

/**
 * 幂等创建 M3 新增的协调元数据表。
 * 只 CREATE TABLE IF NOT EXISTS，不 ALTER / DROP 任何既有表。
 */
@Component
public class RegistryTableInitializer implements ApplicationRunner {

    private static final Logger log = LoggerFactory.getLogger(RegistryTableInitializer.class);

    private static final String REGISTRY_DDL =
            "CREATE TABLE IF NOT EXISTS data_model_table_registry ("
                    + "id BIGINT IDENTITY(1,1) NOT NULL,"
                    + "doris_table VARCHAR(64 CHAR) NOT NULL,"
                    + "kind VARCHAR(8 CHAR) NOT NULL,"
                    + "flow_id BIGINT NULL,"
                    + "node_id VARCHAR(64 CHAR) NULL,"
                    + "ds_id BIGINT NULL,"
                    + "src_table VARCHAR(128 CHAR) NULL,"
                    + "schema_fingerprint VARCHAR(64 CHAR) NULL,"
                    + "key_cols VARCHAR(255 CHAR) NULL,"
                    + "row_count BIGINT NOT NULL DEFAULT 0,"
                    + "byte_size BIGINT NOT NULL DEFAULT 0,"
                    + "status VARCHAR(16 CHAR) NOT NULL DEFAULT 'READY',"
                    + "create_time DATETIME(0) NOT NULL,"
                    + "update_time DATETIME(0) NOT NULL,"
                    + "CONSTRAINT pk_table_registry PRIMARY KEY (id),"
                    + "CONSTRAINT uk_table_registry UNIQUE (doris_table)"
                    + ")";

    private static final String SYNC_LOG_DDL =
            "CREATE TABLE IF NOT EXISTS data_model_sync_log ("
                    + "id BIGINT IDENTITY(1,1) NOT NULL,"
                    + "doris_table VARCHAR(64 CHAR) NOT NULL,"
                    + "label VARCHAR(128 CHAR) NULL,"
                    + "attempt INT NOT NULL DEFAULT 1,"
                    + "status VARCHAR(16 CHAR) NOT NULL,"
                    + "row_count BIGINT NOT NULL DEFAULT 0,"
                    + "err_msg CLOB NULL,"
                    + "cost_ms BIGINT NOT NULL DEFAULT 0,"
                    + "create_time DATETIME(0) NOT NULL,"
                    + "CONSTRAINT pk_sync_log PRIMARY KEY (id)"
                    + ")";

    private static final String SINK_WATERMARK_DDL =
            "CREATE TABLE IF NOT EXISTS data_model_sink_watermark ("
                    + "id BIGINT IDENTITY(1,1) NOT NULL,"
                    + "flow_id BIGINT NOT NULL,"
                    + "node_id VARCHAR(64 CHAR) NOT NULL,"
                    + "target_key VARCHAR(200 CHAR) NOT NULL,"
                    + "watermark_column VARCHAR(64 CHAR) NULL,"
                    + "last_value VARCHAR(512 CHAR) NULL,"
                    + "last_value_type VARCHAR(32 CHAR) NULL,"
                    + "last_rowid BIGINT NULL,"
                    + "committed_rows BIGINT NOT NULL DEFAULT 0,"
                    + "create_time DATETIME(0) NOT NULL,"
                    + "update_time DATETIME(0) NOT NULL,"
                    + "CONSTRAINT pk_sink_watermark PRIMARY KEY (id),"
                    + "CONSTRAINT uk_sink_watermark UNIQUE (flow_id, node_id, target_key)"
                    + ")";

    /** api_key_enc 用 CLOB：4096 字符 Key 的密文约 5.5KB，VARCHAR(1024) 不够。 */
    private static final String LLM_CREDENTIAL_DDL =
            "CREATE TABLE IF NOT EXISTS data_model_llm_credential ("
                    + "id BIGINT IDENTITY(1,1) NOT NULL,"
                    + "flow_id BIGINT NOT NULL,"
                    + "node_id VARCHAR(64 CHAR) NOT NULL,"
                    + "api_key_enc CLOB NOT NULL,"
                    + "key_mask VARCHAR(64 CHAR) NOT NULL,"
                    + "create_time DATETIME(0) NOT NULL,"
                    + "update_time DATETIME(0) NOT NULL,"
                    + "CONSTRAINT pk_llm_credential PRIMARY KEY (id),"
                    + "CONSTRAINT uk_llm_credential UNIQUE (flow_id, node_id)"
                    + ")";

    private final JdbcTemplate jdbcTemplate;
    private final DorisProperties props;

    public RegistryTableInitializer(JdbcTemplate jdbcTemplate, DorisProperties props) {
        this.jdbcTemplate = jdbcTemplate;
        this.props = props;
    }

    @Override
    public void run(ApplicationArguments args) {
        if (!props.isInitRegistryTables()) {
            return;
        }
        createQuietly("data_model_table_registry", REGISTRY_DDL);
        createQuietly("data_model_sync_log", SYNC_LOG_DDL);
        createQuietly("data_model_sink_watermark", SINK_WATERMARK_DDL);
        createQuietly("data_model_llm_credential", LLM_CREDENTIAL_DDL);
    }

    private void createQuietly(String name, String ddl) {
        try {
            jdbcTemplate.execute(ddl);
            log.info("协调元数据表就绪：{}", name);
        } catch (Exception e) {
            log.warn("创建协调元数据表 {} 失败（不影响同步，可运维手工执行 项目管理/架构/schema-dm.sql）：{}",
                    name, e.getMessage());
        }
    }
}
