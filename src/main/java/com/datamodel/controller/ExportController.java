package com.datamodel.controller;

import com.datamodel.common.ApiResponse;
import com.datamodel.dto.ExportCrcResult;
import com.datamodel.dto.ExportDownloadInfo;
import com.datamodel.dto.ExportEligibilityVO;
import com.datamodel.dto.ExportTaskCreateRequest;
import com.datamodel.dto.ExportTaskCreateResult;
import com.datamodel.dto.ExportTaskPage;
import com.datamodel.dto.ExportTaskSqlVO;
import com.datamodel.dto.ExportTaskVO;
import com.datamodel.service.export.ExportService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** 算子整表导出 API（契约 §1–§6）。 */
@RestController
@RequestMapping("/api/export")
public class ExportController {

    private final ExportService exportService;

    public ExportController(ExportService exportService) {
        this.exportService = exportService;
    }

    /** §1 导出资格：非 Sink / 最近一次运行未成功 / 目标表不存在均不可导出。 */
    @GetMapping("/eligibility")
    public ApiResponse<ExportEligibilityVO> eligibility(@RequestParam Long flowId,
                                                        @RequestParam String nodeId) {
        return ApiResponse.ok(exportService.eligibility(flowId, nodeId));
    }

    /** §2 提交整表导出，立即返回 INIT，异步执行 Doris EXPORT。 */
    @PostMapping("/tasks")
    public ApiResponse<ExportTaskCreateResult> create(
            @Valid @RequestBody ExportTaskCreateRequest request) {
        return ApiResponse.ok(exportService.create(request));
    }

    /** §3 下载管理分页列表。 */
    @GetMapping("/tasks")
    public ApiResponse<ExportTaskPage> list(
            @RequestParam(required = false) Integer page,
            @RequestParam(required = false) Integer pageSize,
            @RequestParam(required = false) String keyword) {
        return ApiResponse.ok(exportService.list(keyword, page, pageSize));
    }

    /** §6 单个导出任务。 */
    @GetMapping("/tasks/{id}")
    public ApiResponse<ExportTaskVO> get(@PathVariable Long id) {
        return ApiResponse.ok(exportService.get(id));
    }

    /** 查看导出 SQL：返回提交 Doris 的 EXPORT 语句，ACCESS/SECRET 脱敏为 ******。 */
    @GetMapping("/tasks/{id}/sql")
    public ApiResponse<ExportTaskSqlVO> exportSql(@PathVariable Long id) {
        return ApiResponse.ok(exportService.exportSql(id));
    }

    /** §4 manifest + 批量预签名 GET URL；超过 7 天返回 410 EXPORT_EXPIRED。 */
    @GetMapping("/tasks/{id}/download-info")
    public ApiResponse<ExportDownloadInfo> downloadInfo(@PathVariable Long id) {
        return ApiResponse.ok(exportService.downloadInfo(id));
    }

    /** §5 手动触发 CRC；RUNNING 返回 409，失败后可直接再次触发。 */
    @PostMapping("/tasks/{id}/crc")
    public ApiResponse<ExportCrcResult> triggerCrc(@PathVariable Long id) {
        return ApiResponse.ok(new ExportCrcResult(exportService.triggerCrc(id)));
    }
}
