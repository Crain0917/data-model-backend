package com.datamodel.dto;

public class AssetCatalogVO {

    private Long id;
    private String name;
    private Long parentId;
    private long tableCount;

    public AssetCatalogVO() {
    }

    public AssetCatalogVO(Long id, String name, Long parentId, long tableCount) {
        this.id = id;
        this.name = name;
        this.parentId = parentId;
        this.tableCount = tableCount;
    }

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Long getParentId() {
        return parentId;
    }

    public void setParentId(Long parentId) {
        this.parentId = parentId;
    }

    public long getTableCount() {
        return tableCount;
    }

    public void setTableCount(long tableCount) {
        this.tableCount = tableCount;
    }
}
