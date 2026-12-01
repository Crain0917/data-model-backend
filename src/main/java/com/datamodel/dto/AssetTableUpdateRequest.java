package com.datamodel.dto;

import jakarta.validation.constraints.Size;

public class AssetTableUpdateRequest {

    @Size(max = 200, message = "展示名称不能超过 200 字符")
    private String displayName;

    private Long catalogId;

    public String getDisplayName() {
        return displayName;
    }

    public void setDisplayName(String displayName) {
        this.displayName = displayName;
    }

    public Long getCatalogId() {
        return catalogId;
    }

    public void setCatalogId(Long catalogId) {
        this.catalogId = catalogId;
    }
}
