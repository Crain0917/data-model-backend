package com.datamodel.dto;

/** 契约 §5 响应：{status:"CRC_RUNNING"}。 */
public class ExportCrcResult {

    private String status;

    public ExportCrcResult() {
    }

    public ExportCrcResult(String status) {
        this.status = status;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }
}
