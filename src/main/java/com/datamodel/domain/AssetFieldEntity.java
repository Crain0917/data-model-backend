package com.datamodel.domain;

import com.baomidou.mybatisplus.annotation.FieldStrategy;
import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;

/** 资产表字段：column 与 comment 分开存储，展示名只写 display_comment。 */
@TableName("data_model_asset_field")
public class AssetFieldEntity {

    @TableId(type = IdType.AUTO)
    private Long id;
    private Long assetTableId;
    private String columnName;
    private String columnType;
    private String sourceType;
    /** 注释允许被清空，更新时必须把 null 一并写库（默认策略会跳过 null）。 */
    @TableField(updateStrategy = FieldStrategy.ALWAYS)
    private String sourceComment;
    @TableField(updateStrategy = FieldStrategy.ALWAYS)
    private String displayComment;
    private Integer sortOrder;

    public Long getId() {
        return id;
    }

    public void setId(Long id) {
        this.id = id;
    }

    public Long getAssetTableId() {
        return assetTableId;
    }

    public void setAssetTableId(Long assetTableId) {
        this.assetTableId = assetTableId;
    }

    public String getColumnName() {
        return columnName;
    }

    public void setColumnName(String columnName) {
        this.columnName = columnName;
    }

    public String getColumnType() {
        return columnType;
    }

    public void setColumnType(String columnType) {
        this.columnType = columnType;
    }

    public String getSourceType() {
        return sourceType;
    }

    public void setSourceType(String sourceType) {
        this.sourceType = sourceType;
    }

    public String getSourceComment() {
        return sourceComment;
    }

    public void setSourceComment(String sourceComment) {
        this.sourceComment = sourceComment;
    }

    public String getDisplayComment() {
        return displayComment;
    }

    public void setDisplayComment(String displayComment) {
        this.displayComment = displayComment;
    }

    public Integer getSortOrder() {
        return sortOrder;
    }

    public void setSortOrder(Integer sortOrder) {
        this.sortOrder = sortOrder;
    }
}
