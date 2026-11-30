package com.datamodel.service.export;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.zip.CRC32;

/**
 * 边读边算 CRC32。每个分片必须新建一个实例（CRC32 内部状态随实例重置），
 * 分片之间不得复用，否则校验值会串。
 *
 * 注意：CRC 需要全量读取对象内容，流量与导出文件总大小相当；
 * 传入 BandwidthLimiter 可限制读取速率，limiter 可为 null 表示不限速。
 */
public class Crc32FilterInputStream extends FilterInputStream {

    private final CRC32 crc = new CRC32();
    private final BandwidthLimiter limiter;

    public Crc32FilterInputStream(InputStream in) {
        this(in, null);
    }

    public Crc32FilterInputStream(InputStream in, BandwidthLimiter limiter) {
        super(in);
        this.limiter = limiter;
    }

    @Override
    public int read() throws IOException {
        int b = super.read();
        if (b != -1) {
            crc.update(b);
            throttle(1);
        }
        return b;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        int n = super.read(buffer, offset, length);
        if (n > 0) {
            crc.update(buffer, offset, n);
            throttle(n);
        }
        return n;
    }

    @Override
    public long skip(long n) throws IOException {
        // 为保证 CRC 覆盖全部字节，跳过也通过读取实现
        byte[] buffer = new byte[(int) Math.min(8192, Math.max(1, n))];
        long skipped = 0;
        while (skipped < n) {
            int read = read(buffer, 0, (int) Math.min(buffer.length, n - skipped));
            if (read < 0) {
                break;
            }
            skipped += read;
        }
        return skipped;
    }

    /** 当前累计 CRC32 值。 */
    public long getValue() {
        return crc.getValue();
    }

    /** 8 位大写十六进制。 */
    public String getHexValue() {
        return String.format("%08X", crc.getValue());
    }

    private void throttle(int bytes) throws IOException {
        if (limiter != null) {
            limiter.throttle(bytes);
        }
    }
}
