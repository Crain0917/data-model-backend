package com.datamodel.service.doris;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;

/**
 * Stream Load 非成功响应。保留 HTTP 状态、Doris 响应体、Status/Message/ErrorURL，
 * 供同步层记录完整失败上下文；对外仍是 BizException，接口文案不变。
 */
public class StreamLoadException extends BizException {

    private final int httpStatus;
    private final String responseBody;
    private final String status;
    private final String statusMessage;
    private final String errorUrl;

    public StreamLoadException(String message, int httpStatus, String responseBody,
                               String status, String statusMessage, String errorUrl) {
        super(ErrorCode.DORIS_EXEC_FAILED, message);
        this.httpStatus = httpStatus;
        this.responseBody = responseBody;
        this.status = status;
        this.statusMessage = statusMessage;
        this.errorUrl = errorUrl;
    }

    public int getHttpStatus() {
        return httpStatus;
    }

    public String getResponseBody() {
        return responseBody;
    }

    public String getStatus() {
        return status;
    }

    public String getStatusMessage() {
        return statusMessage;
    }

    public String getErrorUrl() {
        return errorUrl;
    }
}
