package com.datamodel.dto;

/** 契约 §4：单个分片的预签名下载地址。 */
public class ExportDownloadFile {

    private String fileName;
    private String url;
    private long size;

    public ExportDownloadFile() {
    }

    public ExportDownloadFile(String fileName, String url, long size) {
        this.fileName = fileName;
        this.url = url;
        this.size = size;
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public String getUrl() {
        return url;
    }

    public void setUrl(String url) {
        this.url = url;
    }

    public long getSize() {
        return size;
    }

    public void setSize(long size) {
        this.size = size;
    }
}
