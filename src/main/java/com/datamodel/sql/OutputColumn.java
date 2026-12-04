package com.datamodel.sql;

public class OutputColumn {

    private final String name;
    private final String dorisType;
    private final String comment;
    /** comment 为空时是否允许展示名兜底为物理列名。 */
    private final boolean commentFallbackToName;

    public OutputColumn(String name, String dorisType) {
        this(name, dorisType, null, true);
    }

    public OutputColumn(String name, String dorisType, String comment) {
        this(name, dorisType, comment, true);
    }

    /**
     * commentFallbackToName=false 时保留空注释（用于自动生成列名的算子，
     * 避免把 calc_1 之类的物理名写成展示名/DDL COMMENT）。
     */
    public OutputColumn(String name, String dorisType, String comment,
                        boolean commentFallbackToName) {
        this.name = name;
        this.dorisType = dorisType == null || dorisType.trim().isEmpty() ? "STRING" : dorisType.trim();
        this.commentFallbackToName = commentFallbackToName;
        // 契约：comment 为空时统一兜底为物理名（如 order_id/order_id）。
        this.comment = comment == null || comment.trim().isEmpty()
                ? (commentFallbackToName ? this.name : null) : comment.trim();
    }

    public String getName() {
        return name;
    }

    public String getDorisType() {
        return dorisType;
    }

    /** 展示名（中文注释）；没有注释时等于物理列名。 */
    public String getComment() {
        return comment;
    }

    /**
     * 生成的列（如 Calculator 的 calc_1）不兜底展示名，
     * 预览接口据此返回空 comment 而不是把物理名当展示名。
     */
    public boolean isCommentFallbackToName() {
        return commentFallbackToName;
    }
}
