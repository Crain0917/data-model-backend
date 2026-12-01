package com.datamodel.dto;

import jakarta.validation.constraints.NotNull;

/** 契约 §2：提交整表导出。 */
public class ExportTaskCreateRequest {

    @NotNull(message = "flowId 不能为空")
    private Long flowId;
    @NotNull(message = "nodeId 不能为空")
    private String nodeId;
    @NotNull(message = "format 不能为空")
    private String format;
    /** CSV 分隔符，仅 csv / csv_with_names / csv_with_names_and_types 生效；空值默认逗号。 */
    private String separator;

    public Long getFlowId() {
        return flowId;
    }

    public void setFlowId(Long flowId) {
        this.flowId = flowId;
    }

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public String getFormat() {
        return format;
    }

    public void setFormat(String format) {
        this.format = format;
    }

    public String getSeparator() {
        return separator;
    }

    public void setSeparator(String separator) {
        this.separator = separator;
    }
}
