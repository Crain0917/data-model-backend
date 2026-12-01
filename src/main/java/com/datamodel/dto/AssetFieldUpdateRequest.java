package com.datamodel.dto;

import jakarta.validation.constraints.Size;

public class AssetFieldUpdateRequest {

    /** null 表示清除自定义注释，恢复源表注释。 */
    @Size(max = 1000, message = "字段注释不能超过 1000 字符")
    private String comment;

    public String getComment() {
        return comment;
    }

    public void setComment(String comment) {
        this.comment = comment;
    }
}
