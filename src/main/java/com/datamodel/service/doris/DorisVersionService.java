package com.datamodel.service.doris;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * 计算层 Doris 版本探测：部分表函数语法只在 4.x 可用（如多数组 UNNEST），
 * 节点 SQL 生成据此选择 2.1 兼容写法。版本缓存 5 分钟，读不到时按新版本处理。
 */
@Component
public class DorisVersionService {

    private static final Logger log = LoggerFactory.getLogger(DorisVersionService.class);
    private static final long CACHE_TTL_MS = 5 * 60 * 1000L;
    private static final Pattern VERSION = Pattern.compile("(\\d+)\\.(\\d+)(?:\\.(\\d+))?");

    private final DorisClient dorisClient;
    private volatile Version cached;
    private volatile long checkedAt;
    private volatile boolean loaded;

    public DorisVersionService(DorisClient dorisClient) {
        this.dorisClient = dorisClient;
    }

    public Version current() {
        long now = System.currentTimeMillis();
        if (loaded && now - checkedAt < CACHE_TTL_MS) {
            return cached;
        }
        synchronized (this) {
            now = System.currentTimeMillis();
            if (loaded && now - checkedAt < CACHE_TTL_MS) {
                return cached;
            }
            cached = detect();
            checkedAt = now;
            loaded = true;
            return cached;
        }
    }

    /** 2.1.x 及更早版本：多数组 UNNEST 等 4.x 语法需要降级为 UNION ALL。 */
    public boolean isBefore4() {
        Version version = current();
        return version != null && version.major() < 4;
    }

    private Version detect() {
        try (Connection connection = dorisClient.open();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT @@version_comment")) {
            String comment = rs.next() ? rs.getString(1) : null;
            Version version = parse(comment);
            log.info("Doris 版本检测：{}（解析={}）", comment, version);
            return version;
        } catch (Exception e) {
            log.warn("读取 Doris 版本失败，按新版语法处理：{}", e.getMessage());
            return null;
        }
    }

    static Version parse(String comment) {
        if (comment == null) {
            return null;
        }
        Matcher matcher = VERSION.matcher(comment);
        if (!matcher.find()) {
            return null;
        }
        int major = Integer.parseInt(matcher.group(1));
        int minor = Integer.parseInt(matcher.group(2));
        int patch = matcher.group(3) == null ? 0 : Integer.parseInt(matcher.group(3));
        return new Version(major, minor, patch);
    }

    public record Version(int major, int minor, int patch) {
        @Override
        public String toString() {
            return major + "." + minor + "." + patch;
        }
    }
}
