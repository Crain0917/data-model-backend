package com.datamodel.dto;

/** 契约 §1：节点是否可用于整表导出。 */
public class ExportEligibilityVO {

    private boolean eligible;
    private String reason;
    private String targetTable;
    private String lastRunStatus;

    public ExportEligibilityVO() {
    }

    public ExportEligibilityVO(boolean eligible, String reason, String targetTable, String lastRunStatus) {
        this.eligible = eligible;
        this.reason = reason;
        this.targetTable = targetTable;
        this.lastRunStatus = lastRunStatus;
    }

    public static ExportEligibilityVO eligible(String targetTable, String lastRunStatus) {
        return new ExportEligibilityVO(true, null, targetTable, lastRunStatus);
    }

    public static ExportEligibilityVO ineligible(String reason, String targetTable, String lastRunStatus) {
        return new ExportEligibilityVO(false, reason, targetTable, lastRunStatus);
    }

    public boolean isEligible() {
        return eligible;
    }

    public void setEligible(boolean eligible) {
        this.eligible = eligible;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public String getTargetTable() {
        return targetTable;
    }

    public void setTargetTable(String targetTable) {
        this.targetTable = targetTable;
    }

    public String getLastRunStatus() {
        return lastRunStatus;
    }

    public void setLastRunStatus(String lastRunStatus) {
        this.lastRunStatus = lastRunStatus;
    }
}
