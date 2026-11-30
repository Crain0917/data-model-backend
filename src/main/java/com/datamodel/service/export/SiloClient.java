package com.datamodel.service.export;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.config.ExportProperties;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;

import java.io.InputStream;
import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Supplier;

/**
 * Silo（S3 兼容）访问层：分片列举、manifest 上传、对象读取与预签名。
 *
 * 说明：
 * 1. 仅用于导出的对象读写，不参与业务数据链路；
 * 2. 轻量校验依赖 list 的 size/etag/文件名，不额外 HEAD 每个对象，零额外流量；
 * 3. CRC 需要全量读取对象内容，流量与对象总大小相当，默认限速，见 ExportProperties；
 * 4. 应用启动时不强制探测对象存储，避免 S3 暂时不可用导致整个服务起不来。
 */
@Component
public class SiloClient {

    private static final Logger log = LoggerFactory.getLogger(SiloClient.class);

    private final ExportProperties properties;
    private final S3Client s3;
    private final S3Presigner presigner;

    public SiloClient(ExportProperties properties) {
        this.properties = properties;
        ExportProperties.S3 cfg = properties.getS3();
        URI endpoint = URI.create(trimTrailingSlash(cfg.getEndpoint()));
        S3Configuration serviceConfiguration = S3Configuration.builder()
                .pathStyleAccessEnabled(true)
                // 关闭 aws-chunked，兼容只实现基础 S3 协议的对象存储
                .chunkedEncodingEnabled(false)
                .build();
        StaticCredentialsProvider credentials = StaticCredentialsProvider.create(
                AwsBasicCredentials.create(cfg.getAccessKey(), cfg.getSecretKey()));
        this.s3 = S3Client.builder()
                .endpointOverride(endpoint)
                .region(Region.of(cfg.getRegion()))
                .credentialsProvider(credentials)
                .serviceConfiguration(serviceConfiguration)
                .httpClientBuilder(UrlConnectionHttpClient.builder())
                .build();
        this.presigner = S3Presigner.builder()
                .endpointOverride(endpoint)
                .region(Region.of(cfg.getRegion()))
                .credentialsProvider(credentials)
                .serviceConfiguration(S3Configuration.builder()
                        .pathStyleAccessEnabled(true)
                        .build())
                .build();
    }

    @PreDestroy
    public void close() {
        if (s3 != null) {
            s3.close();
        }
        if (presigner != null) {
            presigner.close();
        }
    }

    public String bucket() {
        return properties.getS3().getBucket();
    }

    /** 分片对象：对象 key、相对文件名、大小、ETag。 */
    public static final class ShardObject {
        private final String key;
        private final String fileName;
        private final long size;
        private final String etag;

        public ShardObject(String key, String fileName, long size, String etag) {
            this.key = key;
            this.fileName = fileName;
            this.size = size;
            this.etag = etag;
        }

        public String getKey() {
            return key;
        }

        public String getFileName() {
            return fileName;
        }

        public long getSize() {
            return size;
        }

        public String getEtag() {
            return etag;
        }
    }

    /**
     * 列举前缀下所有对象（自动翻页）。prefix 必须以 / 结尾。
     * 返回按 fileName 升序的列表；调用方负责排除 manifest.json。
     */
    public List<ShardObject> list(String prefix) {
        String normalized = prefix.endsWith("/") ? prefix : prefix + "/";
        return withRetry("列举对象失败 prefix=" + normalized, () -> doList(normalized));
    }

    private List<ShardObject> doList(String normalized) {
        List<ShardObject> result = new ArrayList<>();
        String token = null;
        do {
            ListObjectsV2Request.Builder builder = ListObjectsV2Request.builder()
                    .bucket(bucket())
                    .prefix(normalized)
                    .maxKeys(1000);
            if (token != null) {
                builder.continuationToken(token);
            }
            ListObjectsV2Response response = s3.listObjectsV2(builder.build());
            for (S3Object object : response.contents()) {
                String key = object.key();
                String fileName = key.substring(normalized.length());
                if (fileName.isEmpty()) {
                    continue;
                }
                result.add(new ShardObject(key, fileName,
                        object.size() == null ? 0L : object.size(),
                        stripQuotes(object.eTag())));
            }
            token = response.isTruncated() != null && response.isTruncated()
                    ? response.nextContinuationToken() : null;
        } while (token != null);
        result.sort((a, b) -> a.getFileName().compareTo(b.getFileName()));
        return result;
    }

    public void putBytes(String key, byte[] content, String contentType) {
        withRetry("上传对象失败 key=" + key, () -> {
            PutObjectRequest request = PutObjectRequest.builder()
                    .bucket(bucket())
                    .key(key)
                    .contentType(contentType)
                    .contentLength((long) content.length)
                    .build();
            s3.putObject(request, RequestBody.fromBytes(content));
            return null;
        });
    }

    public byte[] getBytes(String key) {
        return withRetry("读取对象失败 key=" + key, () -> s3.getObjectAsBytes(
                GetObjectRequest.builder()
                        .bucket(bucket())
                        .key(key)
                        .build()).asByteArray());
    }

    /** 打开对象流；调用方负责关闭。用于 CRC 全量读取。 */
    public InputStream openObject(String key) {
        return withRetry("读取对象失败 key=" + key, () -> s3.getObject(
                GetObjectRequest.builder()
                        .bucket(bucket())
                        .key(key)
                        .build()));
    }

    /** 生成批量预签名 GET URL（默认 1 小时）。 */
    public String presignGet(String key) {
        try {
            GetObjectRequest objectRequest = GetObjectRequest.builder()
                    .bucket(bucket())
                    .key(key)
                    .build();
            PresignedGetObjectRequest presigned = presigner.presignGetObject(
                    GetObjectPresignRequest.builder()
                            .signatureDuration(Duration.ofMinutes(properties.getPresignMinutes()))
                            .getObjectRequest(objectRequest)
                            .build());
            return presigned.url().toString();
        } catch (RuntimeException e) {
            throw new BizException(ErrorCode.EXPORT_STORAGE_FAILED,
                    "生成下载地址失败：" + safeMessage(e));
        }
    }

    /**
     * 对象存储操作重试：连接被重置等瞬时错误最多重试 2 次（共 3 次尝试），
     * 4xx 不重试。长耗时 CRC 读取后连接可能已被对端回收，重试可拿到新连接。
     */
    private <T> T withRetry(String action, Supplier<T> call) {
        RuntimeException last = null;
        for (int attempt = 0; attempt < 3; attempt++) {
            if (attempt > 0) {
                sleepQuietly(300L * attempt);
            }
            try {
                return call.get();
            } catch (RuntimeException e) {
                last = e;
                if (!isRetryable(e)) {
                    break;
                }
                log.warn("对象存储操作重试 {}/2：{}：{}", attempt + 1, action, safeMessage(e));
            }
        }
        throw storageError(action, last);
    }

    private static boolean isRetryable(RuntimeException e) {
        if (e instanceof S3Exception) {
            int status = ((S3Exception) e).statusCode();
            return status <= 0 || status >= 500 || status == 408 || status == 429;
        }
        return true;
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private BizException storageError(String action, Exception e) {
        String detail = "";
        if (e instanceof S3Exception && ((S3Exception) e).statusCode() > 0) {
            detail = "（HTTP " + ((S3Exception) e).statusCode() + "）";
        }
        return new BizException(ErrorCode.EXPORT_STORAGE_FAILED,
                "对象存储" + action + detail + "：" + safeMessage(e));
    }

    private static String trimTrailingSlash(String value) {
        if (value == null) {
            return "";
        }
        String trimmed = value.trim();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        return trimmed;
    }

    private static String stripQuotes(String etag) {
        if (etag == null) {
            return null;
        }
        return etag.replace("\"", "");
    }

    private static String safeMessage(Exception e) {
        String message = e.getMessage();
        if (message == null) {
            return e.getClass().getSimpleName();
        }
        return message.length() > 500 ? message.substring(0, 500) : message;
    }
}
