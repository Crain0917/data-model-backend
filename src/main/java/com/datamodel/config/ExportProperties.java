package com.datamodel.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * 整表导出参数：Doris EXPORT → Silo 对象存储 → manifest → 预签名下载 → 可选 CRC。
 * 账号密码沿用项目约定，只从环境变量覆盖，默认值仅用于内网部署。
 */
@ConfigurationProperties(prefix = "app.export")
public class ExportProperties {

    private final S3 s3 = new S3();
    /** 每 10 秒轮询一次 SHOW EXPORT。 */
    private long pollIntervalMs = 10_000L;
    /** 单分片最大文件大小（Doris 要求 >= 5MB）。 */
    private long maxFileSizeBytes = 128L * 1024 * 1024;
    /** 预签名 GET URL 有效期（分钟），建议 1 小时。 */
    private int presignMinutes = 60;
    /** 任务保留天数，超过后下载返回 410。 */
    private int expiryDays = 7;
    /** CRC 全量读取限流（字节/秒），<=0 表示不限速。 */
    private long crcMaxBytesPerSecond = 5L * 1024 * 1024;
    /** CRC 低优先级线程池大小。 */
    private int crcThreadPoolSize = 1;
    /** 单分片 CRC 读取失败重试次数（不含首次）。 */
    private int crcMaxRetries = 3;

    public S3 getS3() {
        return s3;
    }

    public long getPollIntervalMs() {
        return pollIntervalMs;
    }

    public void setPollIntervalMs(long pollIntervalMs) {
        this.pollIntervalMs = pollIntervalMs;
    }

    public long getMaxFileSizeBytes() {
        return maxFileSizeBytes;
    }

    public void setMaxFileSizeBytes(long maxFileSizeBytes) {
        this.maxFileSizeBytes = maxFileSizeBytes;
    }

    public int getPresignMinutes() {
        return presignMinutes;
    }

    public void setPresignMinutes(int presignMinutes) {
        this.presignMinutes = presignMinutes;
    }

    public int getExpiryDays() {
        return expiryDays;
    }

    public void setExpiryDays(int expiryDays) {
        this.expiryDays = expiryDays;
    }

    public long getCrcMaxBytesPerSecond() {
        return crcMaxBytesPerSecond;
    }

    public void setCrcMaxBytesPerSecond(long crcMaxBytesPerSecond) {
        this.crcMaxBytesPerSecond = crcMaxBytesPerSecond;
    }

    public int getCrcThreadPoolSize() {
        return crcThreadPoolSize;
    }

    public void setCrcThreadPoolSize(int crcThreadPoolSize) {
        this.crcThreadPoolSize = crcThreadPoolSize;
    }

    public int getCrcMaxRetries() {
        return crcMaxRetries;
    }

    public void setCrcMaxRetries(int crcMaxRetries) {
        this.crcMaxRetries = crcMaxRetries;
    }

    public static class S3 {
        /** S3 兼容 endpoint（Silo 生产端口 9790），可由 EXPORT_S3_ENDPOINT 覆盖。 */
        private String endpoint = "http://192.168.10.13:9790";
        private String accessKey;
        private String secretKey;
        private String bucket = "datamodel";
        private String region = "us-east-1";

        public String getEndpoint() {
            return endpoint;
        }

        public void setEndpoint(String endpoint) {
            this.endpoint = endpoint;
        }

        public String getAccessKey() {
            return accessKey;
        }

        public void setAccessKey(String accessKey) {
            this.accessKey = accessKey;
        }

        public String getSecretKey() {
            return secretKey;
        }

        public void setSecretKey(String secretKey) {
            this.secretKey = secretKey;
        }

        public String getBucket() {
            return bucket;
        }

        public void setBucket(String bucket) {
            this.bucket = bucket;
        }

        public String getRegion() {
            return region;
        }

        public void setRegion(String region) {
            this.region = region;
        }
    }
}
