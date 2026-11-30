package com.datamodel.dto;

/** 契约 §2 响应：{id, status}。 */
public class ExportTaskCreateResult {

    private Long id;
    private String status;

    public ExportTaskCreateResult() {
    }

    public ExportTaskCreateResult(Long id, String status) {
        this.id = id;
        this.status = status;
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }
}
