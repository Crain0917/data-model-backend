package com.datamodel.dto;

import java.util.ArrayList;
import java.util.List;

public class AssetTableDetailVO extends AssetTableVO {

    private List<AssetFieldVO> fields = new ArrayList<>();

    public List<AssetFieldVO> getFields() {
        return fields;
    }

    public void setFields(List<AssetFieldVO> fields) {
        this.fields = fields;
    }
}
