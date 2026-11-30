package com.datamodel.dto;

import java.util.ArrayList;
import java.util.List;

/** 契约 §4：manifest + 预签名 URL 列表。 */
public class ExportDownloadInfo {

    private ExportManifest manifest;
    private List<ExportDownloadFile> files = new ArrayList<>();

    public ExportDownloadInfo() {
    }

    public ExportDownloadInfo(ExportManifest manifest, List<ExportDownloadFile> files) {
        this.manifest = manifest;
        this.files = files;
    }

    public ExportManifest getManifest() {
        return manifest;
    }

    public void setManifest(ExportManifest manifest) {
        this.manifest = manifest;
    }

    public List<ExportDownloadFile> getFiles() {
        return files;
    }

    public void setFiles(List<ExportDownloadFile> files) {
        this.files = files;
    }
}
