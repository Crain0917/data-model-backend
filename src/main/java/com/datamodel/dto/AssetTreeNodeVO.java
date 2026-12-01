package com.datamodel.dto;

import java.util.ArrayList;
import java.util.List;

public class AssetTreeNodeVO {

    private Long id;
    private String name;
    private Long parentId;
    private long tableCount;
    private List<AssetTreeNodeVO> children = new ArrayList<>();
    private List<AssetTableNodeVO> tables = new ArrayList<>();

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

    public List<AssetTreeNodeVO> getChildren() {
        return children;
    }

    public void setChildren(List<AssetTreeNodeVO> children) {
        this.children = children;
    }

    public List<AssetTableNodeVO> getTables() {
        return tables;
    }

    public void setTables(List<AssetTableNodeVO> tables) {
        this.tables = tables;
    }
}
