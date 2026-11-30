package com.datamodel.dto;

import java.util.List;

/** 契约 §3：分页结构 {total,page,pageSize,records}。 */
public class ExportTaskPage {

    private long total;
    private int page;
    private int pageSize;
    private List<ExportTaskVO> records;

    public ExportTaskPage() {
    }

    public ExportTaskPage(long total, int page, int pageSize, List<ExportTaskVO> records) {
        this.total = total;
        this.page = page;
        this.pageSize = pageSize;
        this.records = records;
    }

    public long getTotal() {
        return total;
    }

    public void setTotal(long total) {
        this.total = total;
    }

    public int getPage() {
        return page;
    }

    public void setPage(int page) {
        this.page = page;
    }

    public int getPageSize() {
        return pageSize;
    }

    public void setPageSize(int pageSize) {
        this.pageSize = pageSize;
    }

    public List<ExportTaskVO> getRecords() {
        return records;
    }

    public void setRecords(List<ExportTaskVO> records) {
        this.records = records;
    }
}
