package com.datamodel.service.export;

import java.io.IOException;
import java.io.InterruptedIOException;

/**
 * 简单字节速率限流：按累计读取字节数与目标速率计算应耗时，不足则 sleep。
 * 仅用于 CRC 全量读取，避免占满对象存储带宽。
 */
public class BandwidthLimiter {

    private final long bytesPerSecond;
    private long totalBytes;
    private final long startNanos = System.nanoTime();

    public BandwidthLimiter(long bytesPerSecond) {
        this.bytesPerSecond = bytesPerSecond;
    }

    /** 记录本次读取字节数，必要时阻塞。 */
    public synchronized void throttle(int bytes) throws IOException {
        if (bytesPerSecond <= 0 || bytes <= 0) {
            return;
        }
        totalBytes += bytes;
        long expectedNanos = (long) (totalBytes * 1_000_000_000.0 / bytesPerSecond);
        long sleepNanos = expectedNanos - (System.nanoTime() - startNanos);
        if (sleepNanos <= 0) {
            return;
        }
        long millis = sleepNanos / 1_000_000L;
        int nanos = (int) (sleepNanos % 1_000_000L);
        try {
            Thread.sleep(millis, nanos);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new InterruptedIOException("CRC 限流等待被中断");
        }
    }
}
