package com.datamodel.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public class AssetCatalogUpdateRequest {

    @NotBlank(message = "目录名称不能为空")
    @Size(max = 100, message = "目录名称不能超过 100 字符")
    private String name;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }
}
