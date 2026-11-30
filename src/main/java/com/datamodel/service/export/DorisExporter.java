package com.datamodel.service.export;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.config.DorisProperties;
import com.datamodel.config.ExportProperties;
import com.datamodel.service.doris.DorisClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Doris EXPORT 执行与状态查询。
 *
 * 约束：
 * 1. 只用 EXPORT TABLE 整表导出，不支持分区/自定义查询/WHERE，禁止 OUTFILE；
 * 2. max_file_size 不小于 5MB（Doris 硬限制）；
 * 3. 本环境 FE 未开启 enable_delete_existing_files，因此不使用 delete_existing_files，
 *    改由每次导出使用唯一对象前缀保证幂等；
 * 4. EXPORT 是异步作业，执行后通过 SHOW EXPORT 轮询。
 */
@Component
public class DorisExporter {

    private static final Logger log = LoggerFactory.getLogger(DorisExporter.class);
    private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z0-9_$]+");
    public static final Set<String> SUPPORTED_FORMATS = Set.of(
            "csv", "csv_with_names", "csv_with_names_and_types", "parquet", "orc");
    private static final long MIN_MAX_FILE_SIZE = 5L * 1024 * 1024;

    private final DorisClient dorisClient;
    private final DorisProperties dorisProperties;
    private final ExportProperties exportProperties;

    public DorisExporter(DorisClient dorisClient, DorisProperties dorisProperties,
                         ExportProperties exportProperties) {
        this.dorisClient = dorisClient;
        this.dorisProperties = dorisProperties;
        this.exportProperties = exportProperties;
    }

    /** EXPORT 作业快照。 */
    public static final class ExportJobInfo {
        private final Long jobId;
        private final String label;
        private final String state;
        private final String progress;
        private final String path;
        private final String errorMsg;
        private final String outfileInfo;

        public ExportJobInfo(Long jobId, String label, String state, String progress,
                             String path, String errorMsg, String outfileInfo) {
            this.jobId = jobId;
            this.label = label;
            this.state = state;
            this.progress = progress;
            this.path = path;
            this.errorMsg = errorMsg;
            this.outfileInfo = outfileInfo;
        }

        public Long getJobId() {
            return jobId;
        }

        public String getLabel() {
            return label;
        }

        public String getState() {
            return state;
        }

        public String getProgress() {
            return progress;
        }

        public String getPath() {
            return path;
        }

        public String getErrorMsg() {
            return errorMsg;
        }

        public String getOutfileInfo() {
            return outfileInfo;
        }

        public boolean isFinished() {
            return "FINISHED".equalsIgnoreCase(state);
        }

        public boolean isFailed() {
            return "FAILED".equalsIgnoreCase(state)
                    || "CANCELLED".equalsIgnoreCase(state)
                    || "CANCELED".equalsIgnoreCase(state);
        }
    }

    public static boolean isSupportedFormat(String format) {
        return format != null && SUPPORTED_FORMATS.contains(format.trim().toLowerCase(Locale.ROOT));
    }

    /**
     * 启动 EXPORT 作业，返回 SHOW EXPORT 中的作业信息。
     * EXPORT 语句在部分 Doris 版本不返回结果集，因此执行后按 label 反查 JobId。
     */
    public ExportJobInfo start(String table, String prefix, String format, String label) {
        validateTable(table);
        String sql = buildExportSql(table, prefix, format, label);
        log.info("提交 Doris EXPORT：table={}, format={}, prefix={}, label={}",
                table, format, prefix, label);
        try (Connection connection = dorisClient.open();
             Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(60);
            statement.execute(sql);
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "Doris EXPORT 提交失败：" + safeMessage(e));
        }
        for (int i = 0; i < 5; i++) {
            ExportJobInfo info = showByLabel(label);
            if (info != null) {
                return info;
            }
            sleepQuietly(200L);
        }
        throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                "Doris EXPORT 已提交，但未能查询到作业状态（label=" + label + "）");
    }

    public ExportJobInfo showByLabel(String label) {
        return show("WHERE LABEL = " + sqlString(label));
    }

    public ExportJobInfo showByJobId(Long jobId) {
        return show("WHERE JobId = " + jobId);
    }

    private ExportJobInfo show(String where) {
        String sql = "SHOW EXPORT FROM " + dorisProperties.getSchema() + " " + where;
        try (Connection connection = dorisClient.open();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            if (!rs.next()) {
                return null;
            }
            ResultSetMetaData meta = rs.getMetaData();
            int jobIdIdx = findColumn(meta, "JobId");
            int labelIdx = findColumn(meta, "Label");
            int stateIdx = findColumn(meta, "State");
            int progressIdx = findColumn(meta, "Progress");
            int pathIdx = findColumn(meta, "Path");
            int errorIdx = findColumn(meta, "ErrorMsg");
            int outfileIdx = findColumn(meta, "OutfileInfo");
            Long jobId = jobIdIdx > 0 ? parseLong(rs.getString(jobIdIdx)) : null;
            return new ExportJobInfo(
                    jobId,
                    labelIdx > 0 ? rs.getString(labelIdx) : null,
                    stateIdx > 0 ? rs.getString(stateIdx) : null,
                    progressIdx > 0 ? rs.getString(progressIdx) : null,
                    pathIdx > 0 ? rs.getString(pathIdx) : null,
                    errorIdx > 0 ? rs.getString(errorIdx) : null,
                    outfileIdx > 0 ? rs.getString(outfileIdx) : null);
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "查询 Doris EXPORT 状态失败：" + safeMessage(e));
        }
    }

    String buildExportSql(String table, String prefix, String format, String label) {
        StringBuilder sql = new StringBuilder();
        sql.append("EXPORT TABLE ")
                .append(quoteIdentifier(dorisProperties.getSchema()))
                .append(".")
                .append(quoteIdentifier(table))
                .append(" TO ")
                .append(sqlString("s3://" + exportProperties.getS3().getBucket() + "/" + prefix))
                .append(" PROPERTIES(");
        sql.append(sqlString("format")).append("=").append(sqlString(format))
                .append(", ").append(sqlString("label")).append("=").append(sqlString(label))
                .append(", ").append(sqlString("max_file_size")).append("=")
                .append(sqlString(String.valueOf(Math.max(MIN_MAX_FILE_SIZE,
                        exportProperties.getMaxFileSizeBytes()))));
        if (format.toLowerCase(Locale.ROOT).startsWith("csv")) {
            sql.append(", ").append(sqlString("column_separator")).append("=").append(sqlString(","))
                    .append(", ").append(sqlString("line_delimiter")).append("=\"\\n\"");
        }
        sql.append(") WITH S3(");
        sql.append(sqlString("AWS_ENDPOINT")).append("=")
                .append(sqlString(exportProperties.getS3().getEndpoint()))
                .append(", ").append(sqlString("AWS_ACCESS_KEY")).append("=")
                .append(sqlString(exportProperties.getS3().getAccessKey()))
                .append(", ").append(sqlString("AWS_SECRET_KEY")).append("=")
                .append(sqlString(exportProperties.getS3().getSecretKey()))
                .append(", ").append(sqlString("AWS_REGION")).append("=")
                .append(sqlString(exportProperties.getS3().getRegion()))
                .append(", ").append(sqlString("AWS_BUCKET")).append("=")
                .append(sqlString(exportProperties.getS3().getBucket()))
                .append(")");
        return sql.toString();
    }

    private static void validateTable(String table) {
        if (table == null || !TABLE_NAME.matcher(table).matches()) {
            throw new BizException(ErrorCode.PARAM_ERROR, "目标表名不合法：" + table);
        }
    }

    private static String quoteIdentifier(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    private static String sqlString(String value) {
        String escaped = value == null ? "" : value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"");
        return "\"" + escaped + "\"";
    }

    private static int findColumn(ResultSetMetaData meta, String name) throws SQLException {
        for (int i = 1; i <= meta.getColumnCount(); i++) {
            String label = meta.getColumnLabel(i);
            if (label != null && label.equalsIgnoreCase(name)) {
                return i;
            }
        }
        return -1;
    }

    private static Long parseLong(String value) {
        if (value == null || value.trim().isEmpty()) {
            return null;
        }
        try {
            return Long.valueOf(value.trim());
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static String safeMessage(Exception e) {
        String message = e.getMessage();
        if (message == null) {
            return e.getClass().getSimpleName();
        }
        return message.length() > 500 ? message.substring(0, 500) : message;
    }
}
