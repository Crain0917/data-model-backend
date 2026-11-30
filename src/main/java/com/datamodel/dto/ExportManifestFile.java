package com.datamodel.dto;

/** manifest.json 的单个分片。crc32 未计算时为 null。 */
public class ExportManifestFile {

    private String fileName;
    private long size;
    private String etag;
    private String crc32;

    public ExportManifestFile() {
    }

    public ExportManifestFile(String fileName, long size, String etag, String crc32) {
        this.fileName = fileName;
        this.size = size;
        this.etag = etag;
        this.crc32 = crc32;
    }

    public String getFileName() {
        return fileName;
    }

    public void setFileName(String fileName) {
        this.fileName = fileName;
    }

    public long getSize() {
        return size;
    }

    public void setSize(long size) {
        this.size = size;
    }

    public String getEtag() {
        return etag;
    }

    public void setEtag(String etag) {
        this.etag = etag;
    }

    public String getCrc32() {
        return crc32;
    }

    public void setCrc32(String crc32) {
        this.crc32 = crc32;
    }
}
