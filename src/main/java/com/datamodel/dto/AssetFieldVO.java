package com.datamodel.dto;

public class AssetFieldVO {

    private Long id;
    private String columnName;
    private String columnType;
    private String sourceType;
    private String sourceComment;
    private String displayComment;
    /** 展示用注释：displayComment 非空取它，否则回退 sourceComment。 */
    private String comment;

    public static AssetFieldVO of(Long id, String columnName, String columnType, String sourceType,
                                  String sourceComment, String displayComment) {
        AssetFieldVO vo = new AssetFieldVO();
        vo.id = id;
        vo.columnName = columnName;
        vo.columnType = columnType;
        vo.sourceType = sourceType;
        vo.sourceComment = sourceComment;
        vo.displayComment = displayComment;
        vo.comment = displayComment != null && !displayComment.trim().isEmpty()
                ? displayComment : sourceComment;
        return vo;
    }

    public Long getId() {
        return id;
    }

    public String getColumnName() {
        return columnName;
    }

    public String getColumnType() {
        return columnType;
    }

    public String getSourceType() {
        return sourceType;
    }

    public String getSourceComment() {
        return sourceComment;
    }

    public String getDisplayComment() {
        return displayComment;
    }

    public String getComment() {
        return comment;
    }
}
