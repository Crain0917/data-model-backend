package com.datamodel.dto;

/** 查看导出 SQL：提交给 Doris 的 EXPORT TABLE 语句，密钥已脱敏为 ******。 */
public class ExportTaskSqlVO {

    private final Long taskId;
    private final String format;
    private final String separator;
    private final String sql;

    public ExportTaskSqlVO(Long taskId, String format, String separator, String sql) {
        this.taskId = taskId;
        this.format = format;
        this.separator = separator;
        this.sql = sql;
    }

    public Long getTaskId() {
        return taskId;
    }

    public String getFormat() {
        return format;
    }

    public String getSeparator() {
        return separator;
    }

    public String getSql() {
        return sql;
    }
}
