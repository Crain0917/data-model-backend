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
    public static final String DEFAULT_SEPARATOR = ",";
    public static final String MASKED_SECRET = "******";
    private static final int MAX_SEPARATOR_CHARS = 8;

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

    public static boolean isCsvFormat(String format) {
        return format != null && format.trim().toLowerCase(Locale.ROOT).startsWith("csv");
    }

    /**
     * 校验并归一化 CSV 分隔符：仅 csv* 生效，空值默认逗号，支持输入 \t 表示制表符。
     * 非 CSV 格式一律返回 null（忽略用户输入）。
     */
    public static String normalizeSeparator(String format, String raw) {
        if (!isCsvFormat(format)) {
            return null;
        }
        if (raw == null || raw.isEmpty()) {
            return DEFAULT_SEPARATOR;
        }
        String value = raw;
        if ("\\t".equals(raw) || "\t".equals(raw)) {
            value = "\t";
        }
        if (value.indexOf('\r') >= 0 || value.indexOf('\n') >= 0) {
            throw new BizException(ErrorCode.PARAM_ERROR, "分隔符不能包含换行符");
        }
        int length = value.codePointCount(0, value.length());
        if (length < 1 || length > MAX_SEPARATOR_CHARS) {
            throw new BizException(ErrorCode.PARAM_ERROR,
                    "分隔符长度必须为 1~" + MAX_SEPARATOR_CHARS + " 个字符");
        }
        return value;
    }

    /**
     * 启动 EXPORT 作业，返回 SHOW EXPORT 中的作业信息。
     * EXPORT 语句在部分 Doris 版本不返回结果集，因此执行后按 label 反查 JobId。
     */
    public ExportJobInfo start(String table, String prefix, String format, String label) {
        return start(table, prefix, format, label, null);
    }

    public ExportJobInfo start(String table, String prefix, String format, String label,
                               String separator) {
        validateTable(table);
        return execute(buildExportSql(table, prefix, format, label, separator),
                table, format, prefix, label);
    }

    private ExportJobInfo execute(String sql, String table, String format, String prefix, String label) {
        log.info("提交 Doris EXPORT：table={}, format={}, prefix={}, label={}",
                table, format, prefix, label);
        try (Connection connection = dorisClient.open();
             Statement statement = connection.createStatement()) {
            statement.setQueryTimeout(60);
            statement.execute(sql);
        } catch (SQLException e) {
            log.error("[EXPORT-SUBMIT-FAIL] table={} format={} prefix={} label={} sqlState={}"
                            + " vendorCode={} exClass={} msg={}",
                    table, format, prefix, label, e.getSQLState(), e.getErrorCode(),
                    e.getClass().getName(), e.getMessage(), e);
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
        log.error("[EXPORT-NOT-FOUND] table={} format={} prefix={} label={} afterAttempts=5",
                table, format, prefix, label);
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
            log.error("[EXPORT-SHOW-FAIL] filter={} sqlState={} vendorCode={} exClass={} msg={}",
                    where, e.getSQLState(), e.getErrorCode(), e.getClass().getName(),
                    e.getMessage(), e);
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "查询 Doris EXPORT 状态失败：" + safeMessage(e));
        }
    }

    String buildExportSql(String table, String prefix, String format, String label) {
        return buildExportSql(table, prefix, format, label, null);
    }

    public String buildExportSql(String table, String prefix, String format, String label,
                                 String separator) {
        return buildExportSql(table, prefix, format, label, separator, false);
    }

    /** 用于“查看导出 SQL”：ACCESS/SECRET 固定为 ******，其余保持真实值。 */
    public String buildMaskedExportSql(String table, String prefix, String format, String label,
                                       String separator) {
        return buildExportSql(table, prefix, format, label, separator, true);
    }

    private String buildExportSql(String table, String prefix, String format, String label,
                                  String separator, boolean maskSecrets) {
        String accessKey = maskSecrets ? MASKED_SECRET : exportProperties.getS3().getAccessKey();
        String secretKey = maskSecrets ? MASKED_SECRET : exportProperties.getS3().getSecretKey();
        StringBuilder sql = new StringBuilder();
        sql.append("EXPORT TABLE ")
                .append(qualifiedTable(table))
                .append(" TO ")
                .append(sqlString("s3://" + exportProperties.getS3().getBucket() + "/" + prefix))
                .append(" PROPERTIES(");
        sql.append(sqlString("format")).append("=").append(sqlString(format))
                .append(", ").append(sqlString("label")).append("=").append(sqlString(label))
                .append(", ").append(sqlString("max_file_size")).append("=")
                .append(sqlString(String.valueOf(Math.max(MIN_MAX_FILE_SIZE,
                        exportProperties.getMaxFileSizeBytes()))));
        if (isCsvFormat(format)) {
            String effective = normalizeSeparator(format, separator);
            sql.append(", ").append(sqlString("column_separator")).append("=")
                    .append(sqlString(effective))
                    .append(", ").append(sqlString("line_delimiter")).append("=\"\\n\"");
        }
        sql.append(") WITH S3(");
        sql.append(sqlString("AWS_ENDPOINT")).append("=")
                .append(sqlString(exportProperties.getS3().getEndpoint()))
                .append(", ").append(sqlString("AWS_ACCESS_KEY")).append("=")
                .append(sqlString(accessKey))
                .append(", ").append(sqlString("AWS_SECRET_KEY")).append("=")
                .append(sqlString(secretKey))
                .append(", ").append(sqlString("AWS_REGION")).append("=")
                .append(sqlString(exportProperties.getS3().getRegion()))
                .append(", ").append(sqlString("AWS_BUCKET")).append("=")
                .append(sqlString(exportProperties.getS3().getBucket()))
                .append(")");
        return sql.toString();
    }

    /** 支持「库.表」（同集群源表直查）与平台库内表名。 */
    private static void validateTable(String table) {
        if (table == null) {
            throw new BizException(ErrorCode.PARAM_ERROR, "目标表名不合法：" + table);
        }
        int dot = table.lastIndexOf('.');
        String db = dot > 0 ? table.substring(0, dot) : null;
        String name = dot > 0 ? table.substring(dot + 1) : table;
        if (!TABLE_NAME.matcher(name).matches()
                || (db != null && !TABLE_NAME.matcher(db).matches())) {
            throw new BizException(ErrorCode.PARAM_ERROR, "目标表名不合法：" + table);
        }
    }

    private String qualifiedTable(String table) {
        int dot = table.lastIndexOf('.');
        if (dot > 0 && dot < table.length() - 1) {
            return quoteIdentifier(table.substring(0, dot)) + "."
                    + quoteIdentifier(table.substring(dot + 1));
        }
        return quoteIdentifier(dorisProperties.getSchema()) + "." + quoteIdentifier(table);
    }

    private static String quoteIdentifier(String identifier) {
        return "`" + identifier.replace("`", "``") + "`";
    }

    private static String sqlString(String value) {
        String escaped = value == null ? "" : value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\t", "\\t");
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
