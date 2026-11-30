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
}
