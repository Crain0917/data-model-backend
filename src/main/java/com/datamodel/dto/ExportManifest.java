package com.datamodel.dto;

import java.util.ArrayList;
import java.util.List;

/** manifest.json 结构。 */
public class ExportManifest {

    private boolean checksumReady;
    private String exportTaskId;
    private List<ExportManifestFile> fileList = new ArrayList<>();

    public ExportManifest() {
    }

    public ExportManifest(boolean checksumReady, String exportTaskId, List<ExportManifestFile> fileList) {
        this.checksumReady = checksumReady;
        this.exportTaskId = exportTaskId;
        this.fileList = fileList;
    }

    public boolean isChecksumReady() {
        return checksumReady;
    }

    public void setChecksumReady(boolean checksumReady) {
        this.checksumReady = checksumReady;
    }

    public String getExportTaskId() {
        return exportTaskId;
    }

    public void setExportTaskId(String exportTaskId) {
        this.exportTaskId = exportTaskId;
    }

    public List<ExportManifestFile> getFileList() {
        return fileList;
    }

    public void setFileList(List<ExportManifestFile> fileList) {
        this.fileList = fileList;
    }
}
