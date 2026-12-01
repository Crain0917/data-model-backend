package com.datamodel.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

public class AssetTableCreateRequest {

    @NotNull(message = "目录 ID 不能为空")
    private Long catalogId;

    @NotNull(message = "数据源 ID 不能为空")
    private Long dataSourceId;

    @NotBlank(message = "表名不能为空")
    private String tableName;

    public Long getCatalogId() {
        return catalogId;
    }

    public void setCatalogId(Long catalogId) {
        this.catalogId = catalogId;
    }

    public Long getDataSourceId() {
        return dataSourceId;
    }

    public void setDataSourceId(Long dataSourceId) {
        this.dataSourceId = dataSourceId;
    }

    public String getTableName() {
        return tableName;
    }

    public void setTableName(String tableName) {
        this.tableName = tableName;
    }
}
