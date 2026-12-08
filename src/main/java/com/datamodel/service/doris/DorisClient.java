package com.datamodel.service.doris;

import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.config.DorisProperties;
import com.datamodel.domain.DataSourceEntity;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Doris FE 访问层：JDBC（9030）执行 DDL/DML，HTTP（8040）走 Stream Load。
 */
@Component
public class DorisClient {

    private static final Logger log = LoggerFactory.getLogger(DorisClient.class);
    private static final Pattern KEY_MODEL = Pattern.compile(
            "\\b(UNIQUE|DUPLICATE|AGGREGATE)\\s+KEY\\s*\\(([^)]*)\\)", Pattern.CASE_INSENSITIVE);

    private final DorisProperties props;
    private final ObjectMapper objectMapper;

    public DorisClient(DorisProperties props, ObjectMapper objectMapper) {
        this.props = props;
        this.objectMapper = objectMapper;
    }

    /**
     * 一个 Doris 端点：Sink 目标可指向用户配置的 Doris 数据源，
     * 此时 JDBC 查询端口与 Stream Load HTTP 端口、库名、账号均来自该数据源。
     */
    public static final class DorisEndpoint {
        private final String name;
        private final String host;
        private final int queryPort;
        private final int httpPort;
        private final String user;
        private final String password;
        private final String database;

        public DorisEndpoint(String name, String host, int queryPort, int httpPort,
                             String user, String password, String database) {
            this.name = name;
            this.host = host;
            this.queryPort = queryPort;
            this.httpPort = httpPort;
            this.user = user;
            this.password = password;
            this.database = database;
        }

        public String getName() {
            return name;
        }

        public String getHost() {
            return host;
        }

        public int getQueryPort() {
            return queryPort;
        }

        public int getHttpPort() {
            return httpPort;
        }

        public String getUser() {
            return user;
        }

        public String getPassword() {
            return password;
        }

        public String getDatabase() {
            return database;
        }

        /** 日志标识：DORIS[dsName]@host:httpPort:db（不含口令）。 */
        public String describe() {
            String label = name == null || name.trim().isEmpty() ? "platform" : name.trim();
            return "DORIS[" + label + "]@" + host + ":" + httpPort + ":" + database;
        }
    }

    /** SHOW CREATE TABLE 解析结果：数据模型与 KEY 列（保持表内顺序）。 */
    public static final class TableMeta {
        private final String model;
        private final List<String> keyColumns;

        TableMeta(String model, List<String> keyColumns) {
            this.model = model;
            this.keyColumns = keyColumns;
        }

        public String getModel() {
            return model;
        }

        public List<String> getKeyColumns() {
            return keyColumns;
        }
    }

    /** 平台内置 Doris（上游物化表所在库）。 */
    public DorisEndpoint platformEndpoint() {
        return new DorisEndpoint("platform", props.getHost(), props.getQueryPort(),
                props.getHttpPort(), props.getUser(), props.getPassword(), props.getSchema());
    }

    public static final String STREAM_LOAD_PORT_MISSING_MESSAGE =
            "该 Doris 数据源未配置 Stream Load HTTP 端口，请在数据源配置中填写 httpPort（通常为 8040）后重试";

    /** 用户 Doris 数据源显式配置的 Stream Load HTTP 端口（extraParams.httpPort）；未配置返回 null。 */
    public Integer configuredHttpPort(DataSourceEntity ds) {
        return ds == null ? null : extraHttpPort(ds.getExtraParams());
    }

    /**
     * 由用户配置的 Doris 数据源构造端点。HTTP 端口只取 extraParams.httpPort，
     * 不再按 queryPort-1000 推导，避免写错端口后静默失败。
     */
    public DorisEndpoint endpointFor(DataSourceEntity ds, String plainPassword) {
        String host = ds.getHost();
        int queryPort = ds.getPort() == null ? props.getQueryPort() : ds.getPort();
        String database = ds.getDefaultDb() == null || ds.getDefaultDb().trim().isEmpty()
                ? props.getSchema() : ds.getDefaultDb().trim();
        Integer httpPort = configuredHttpPort(ds);
        if (httpPort == null) {
            throw new BizException(ErrorCode.SINK_CONFIG_INVALID, STREAM_LOAD_PORT_MISSING_MESSAGE);
        }
        return new DorisEndpoint(ds.getName(), host, queryPort, httpPort,
                ds.getUsername() == null ? "" : ds.getUsername(),
                plainPassword == null ? "" : plainPassword, database);
    }

    private Integer extraHttpPort(String extraParams) {
        if (extraParams == null || extraParams.trim().isEmpty()) {
            return null;
        }
        try {
            JsonNode node = objectMapper.readTree(extraParams);
            JsonNode value = node == null ? null : node.get("httpPort");
            if (value != null && !value.isNull()) {
                int port = value.isInt() ? value.asInt() : Integer.parseInt(value.asText().trim());
                return port > 0 ? port : null;
            }
        } catch (Exception e) {
            log.warn("解析数据源 extraParams.httpPort 失败，按默认端口推导：{}", e.getMessage());
        }
        return null;
    }

    public void requireConfigured() {
        if (!props.isConfigured()) {
            throw new BizException(ErrorCode.DRIVER_ERROR, "Doris 未配置：请设置 DORIS_USER / DORIS_PASSWORD");
        }
    }

    public String qualified(String table) {
        return props.getSchema() + "." + table;
    }

    public String qualifiedQuoted(String table) {
        return qualifiedQuoted(platformEndpoint(), table);
    }

    public String qualifiedQuoted(DorisEndpoint endpoint, String table) {
        return "`" + endpoint.getDatabase().replace("`", "``") + "`."
                + "`" + table.replace("`", "``") + "`";
    }

    public Connection open() throws SQLException {
        return open(platformEndpoint());
    }

    public Connection open(DorisEndpoint endpoint) throws SQLException {
        requireConfigured();
        try {
            Class.forName("com.mysql.cj.jdbc.Driver");
        } catch (ClassNotFoundException e) {
            throw new BizException(ErrorCode.DRIVER_ERROR, "MySQL/Doris 驱动未加载");
        }
        String url = "jdbc:mysql://" + endpoint.getHost() + ":" + endpoint.getQueryPort() + "/"
                + endpoint.getDatabase() + "?useUnicode=true&characterEncoding=utf8&useSSL=false"
                + "&allowPublicKeyRetrieval=true&serverTimezone=Asia/Shanghai&connectTimeout=5000";
        return DriverManager.getConnection(url, endpoint.getUser(), endpoint.getPassword());
    }

    public boolean tableExists(String table) {
        return tableExists(platformEndpoint(), table);
    }

    public boolean tableExists(DorisEndpoint endpoint, String table) {
        String sql = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?";
        try (Connection c = open(endpoint); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, endpoint.getDatabase());
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        } catch (SQLException e) {
            log.warn("查询 Doris 表是否存在失败 table={}: {}", table, e.getMessage());
            return false;
        }
    }

    /** 指定库（同一 Doris 集群）下是否存在表，用于同集群源表直查的导出校验。 */
    public boolean tableExistsIn(String database, String table) {
        DorisEndpoint endpoint = new DorisEndpoint("check", props.getHost(), props.getQueryPort(),
                props.getHttpPort(), props.getUser(), props.getPassword(), database);
        return tableExists(endpoint, table);
    }

    /** 与 tableExists 相同，但 Doris 不可达时抛出异常，供删除任务显式回报失败。 */
    public boolean tableExistsStrict(String table) {
        return tableExistsStrict(platformEndpoint(), table);
    }

    public boolean tableExistsStrict(DorisEndpoint endpoint, String table) {
        String sql = "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?";
        try (Connection c = open(endpoint); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, endpoint.getDatabase());
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() && rs.getLong(1) > 0;
            }
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "查询 Doris 表是否存在失败：" + safeMessage(e));
        }
    }

    /** 目标/上游表列与类型（Doris information_schema）。 */
    public List<com.datamodel.dto.ColumnInfo> listColumns(String table) {
        return listColumns(platformEndpoint(), table);
    }

    public List<com.datamodel.dto.ColumnInfo> listColumns(DorisEndpoint endpoint, String table) {
        String sql = "SELECT column_name, column_type FROM information_schema.columns"
                + " WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position";
        List<com.datamodel.dto.ColumnInfo> columns = new java.util.ArrayList<>();
        try (Connection c = open(endpoint); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, endpoint.getDatabase());
            ps.setString(2, table);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    columns.add(new com.datamodel.dto.ColumnInfo(rs.getString(1), rs.getString(2)));
                }
            }
            return columns;
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "查询 Doris 表结构失败：" + safeMessage(e));
        }
    }

    /** 读取目标表实际建表模型与 KEY 列，用于配置与已有表的一致性校验。 */
    public TableMeta describeTableModel(DorisEndpoint endpoint, String table) {
        String sql = "SHOW CREATE TABLE " + qualifiedQuoted(endpoint, table);
        String ddl;
        try (Connection c = open(endpoint); Statement st = c.createStatement()) {
            st.setQueryTimeout(props.getTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(sql)) {
                ddl = rs.next() ? rs.getString(2) : "";
            }
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "读取 Doris 表模型失败：" + safeMessage(e));
        }
        return parseTableMeta(ddl);
    }

    static TableMeta parseTableMeta(String ddl) {
        if (ddl != null) {
            Matcher matcher = KEY_MODEL.matcher(ddl);
            if (matcher.find()) {
                List<String> keys = new ArrayList<>();
                for (String part : matcher.group(2).split(",")) {
                    String key = part.replace("`", "").replace("\"", "").trim();
                    if (!key.isEmpty()) {
                        keys.add(key);
                    }
                }
                return new TableMeta(matcher.group(1).toUpperCase(Locale.ROOT), keys);
            }
        }
        return new TableMeta(null, new ArrayList<>());
    }

    /** Doris 2.1.10 不支持 LIKE ... ESCAPE，反斜杠是 LIKE 默认转义符，_/% 仍按常规转义。 */
    static String listTablesWithPrefixSql() {
        return "SELECT table_name FROM information_schema.tables"
                + " WHERE table_schema = ? AND table_name LIKE ? ORDER BY table_name";
    }

    static String likePrefix(String prefix) {
        return prefix.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%";
    }

    /** 平台 Doris 中指定前缀的表名（用于保存画布时对账清理 dm_mid_*）。 */
    public List<String> listTablesWithPrefix(String prefix) {
        String sql = listTablesWithPrefixSql();
        String escaped = likePrefix(prefix);
        List<String> tables = new java.util.ArrayList<>();
        try (Connection c = open(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, props.getSchema());
            ps.setString(2, escaped);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    tables.add(rs.getString(1));
                }
            }
            return tables;
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "查询 Doris 表清单失败：" + safeMessage(e));
        }
    }

    public String schema() {
        return props.getSchema();
    }

    public void execute(String sql) {
        execute(platformEndpoint(), sql);
    }

    public void execute(DorisEndpoint endpoint, String sql) {
        try (Connection c = open(endpoint); Statement st = c.createStatement()) {
            st.setQueryTimeout(props.getTimeoutSeconds());
            st.execute(sql);
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED, "Doris 执行失败：" + safeMessage(e));
        }
    }

    public void executePrepared(String sql, List<Object> params) {
        try (Connection c = open(); PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setQueryTimeout(props.getTimeoutSeconds());
            for (int i = 0; i < params.size(); i++) {
                ps.setObject(i + 1, params.get(i));
            }
            ps.execute();
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED, "Doris 执行失败：" + safeMessage(e));
        }
    }

    public long queryLong(String sql) {
        try (Connection c = open(); Statement st = c.createStatement()) {
            st.setQueryTimeout(props.getTimeoutSeconds());
            try (ResultSet rs = st.executeQuery(sql)) {
                return rs.next() ? rs.getLong(1) : 0L;
            }
        } catch (SQLException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED, "Doris 查询失败：" + safeMessage(e));
        }
    }

    public void truncate(String table) {
        truncate(platformEndpoint(), table);
    }

    public void truncate(DorisEndpoint endpoint, String table) {
        execute(endpoint, "TRUNCATE TABLE " + qualifiedQuoted(endpoint, table));
    }

    public void dropTable(String table) {
        execute("DROP TABLE IF EXISTS " + qualified(table));
    }

    /**
     * CREATE TABLE，撞「已存在」时说明 information_schema 可见性与物理元数据漂移，
     * DROP TABLE IF EXISTS 后重试一次；其他错误原样抛出。
     */
    public void createTable(String ddl, String table) {
        try {
            execute(ddl);
        } catch (BizException e) {
            if (!isTableAlreadyExists(e)) {
                throw e;
            }
            log.warn("CREATE TABLE 命中已存在（元数据竞态），DROP 后重试一次 table={}", table);
            dropTable(table);
            sleepQuietly(300L);
            execute(ddl);
        }
    }

    static boolean isTableAlreadyExists(BizException e) {
        String message = e.getMessage() == null ? "" : e.getMessage().toLowerCase(Locale.ROOT);
        return message.contains("already exists") || message.contains("已存在");
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public long tableRowCount(String table) {
        return queryLong("SELECT COUNT(*) FROM " + qualified(table));
    }

    /**
     * 单批 Stream Load。返回 Success / Publish Timeout / Label Already Exists 均视为幂等成功。
     */
    public StreamLoadResult streamLoad(String table, byte[] body, String label,
                                       List<String> jsonPaths, int timeoutSeconds) {
        return streamLoad(platformEndpoint(), table, body, label, jsonPaths, timeoutSeconds);
    }

    private static final int MAX_REDIRECTS = 3;

    public StreamLoadResult streamLoad(DorisEndpoint endpoint, String table, byte[] body,
                                       String label, List<String> jsonPaths, int timeoutSeconds) {
        requireConfigured();
        long start = System.currentTimeMillis();
        String initialUrl = "http://" + endpoint.getHost() + ":" + endpoint.getHttpPort()
                + "/api/" + endpoint.getDatabase() + "/" + table + "/_stream_load";
        String basicAuthToken = basicAuth(endpoint);
        log.info("[STREAM_LOAD-DEBUG] endpoint={} url={} bodyBytes={} label={}",
                endpoint.describe(), initialUrl, body.length, label);
        return doStreamLoadWithRedirect(initialUrl, basicAuthToken, body, label, jsonPaths,
                timeoutSeconds, start, 0);
    }

    /**
     * 手动跟随 FE 的 307 重定向。
     * JDK HttpURLConnection 默认不自动跟随 PUT 方法的 307/302/303，
     * 但 Doris FE 对 Stream Load 统一返回 307 让客户端转向某个 BE，
     * 必须自己处理，否则写到一半被 FE 断连抛 IOException。
     */
    /**
     * 清洗 Doris FE 返回的 Location：
     * 1. 剥掉内嵌的 userinfo（Doris 有些版本会把 Basic Auth 嵌进重定向 URL）
     *    http://root:pass@be:8040/api/... → http://be:8040/api/...
     * 2. 去掉末尾多余的空查询串（? 但后面没参数）
     *    http://be:8040/api/...?_ → http://be:8040/api/...
     */
    private static String sanitizeRedirectUrl(String raw) {
        if (raw == null || raw.isEmpty()) {
            return raw;
        }
        try {
            java.net.URL u = new java.net.URL(raw);
            String protocol = u.getProtocol();
            String host = u.getHost();
            int port = u.getPort();
            String path = u.getPath();
            // Doris FE 有时会带一个空的 query（"?"），跳过
            String query = u.getQuery();
            StringBuilder sb = new StringBuilder(protocol).append("://").append(host);
            if (port > 0) {
                sb.append(':').append(port);
            }
            if (path != null && !path.isEmpty()) {
                sb.append(path);
            }
            if (query != null && !query.isEmpty()) {
                sb.append('?').append(query);
            }
            return sb.toString();
        } catch (Exception e) {
            log.warn("[STREAM_LOAD-REDIR] URL 清洗失败，使用原值：{} err={}", raw, e.getMessage());
            return raw;
        }
    }

    private StreamLoadResult doStreamLoadWithRedirect(String url, String basicAuthToken,
                                                      byte[] body, String label,
                                                      List<String> jsonPaths, int timeoutSeconds,
                                                      long start, int redirectCount) {
        if (redirectCount > MAX_REDIRECTS) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "Stream Load 重定向次数过多（超过 " + MAX_REDIRECTS + " 次）");
        }
        HttpURLConnection conn = null;
        try {
            conn = (HttpURLConnection) new URL(url).openConnection();
            conn.setRequestMethod("PUT");
            conn.setDoOutput(true);
            conn.setConnectTimeout(10000);
            conn.setReadTimeout(Math.max(30, timeoutSeconds) * 1000);
            conn.setRequestProperty("Authorization", "Basic " + basicAuthToken);
            conn.setRequestProperty("format", "json");
            conn.setRequestProperty("read_json_by_line", "true");
            conn.setRequestProperty("jsonpaths", objectMapper.writeValueAsString(jsonPaths));
            conn.setRequestProperty("max_filter_ratio", "0");
            conn.setRequestProperty("strict_mode", "true");
            conn.setRequestProperty("timeout", String.valueOf(timeoutSeconds));
            conn.setRequestProperty("label", label);
            conn.setRequestProperty("Expect", "100-continue");
            conn.setFixedLengthStreamingMode(body.length);
            try (OutputStream out = conn.getOutputStream()) {
                out.write(body);
                out.flush();
            }
            int httpCode = conn.getResponseCode();

            // FE 307 重定向到 BE（JDK 默认不跟随 PUT 的 307）
            if ((httpCode == 307 || httpCode == 302 || httpCode == 303)
                    && redirectCount < MAX_REDIRECTS) {
                String location = conn.getHeaderField("Location");
                if (location != null && !location.isEmpty()) {
                    String cleanUrl = sanitizeRedirectUrl(location);
                    log.info("[STREAM_LOAD-REDIRECT] ({}/{}) {} → {}",
                            redirectCount + 1, MAX_REDIRECTS, url, cleanUrl);
                    conn.disconnect();
                    conn = null;
                    return doStreamLoadWithRedirect(cleanUrl, basicAuthToken, body, label,
                            jsonPaths, timeoutSeconds, start, redirectCount + 1);
                }
            }

            String response = readBody(httpCode >= 400 ? conn.getErrorStream() : conn.getInputStream());
            return parseResponse(httpCode, response, start);
        } catch (IOException e) {
            // 兜底：某些 FE 版本在返回 307 时会直接断开连接，
            // 导致 getOutputStream() 抛 IOException，此时尝试从异常信息或重连探测
            if (redirectCount < MAX_REDIRECTS) {
                String location = probeRedirectLocation(url, basicAuthToken, body.length,
                        label, jsonPaths, timeoutSeconds);
                if (location != null) {
                    String cleanUrl = sanitizeRedirectUrl(location);
                    log.info("[STREAM_LOAD-REDIRECT-PROBE] ({}/{}) {} → {}",
                            redirectCount + 1, MAX_REDIRECTS, url, cleanUrl);
                    if (conn != null) {
                        conn.disconnect();
                        conn = null;
                    }
                    return doStreamLoadWithRedirect(cleanUrl, basicAuthToken, body, label,
                            jsonPaths, timeoutSeconds, start, redirectCount + 1);
                }
            }
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED, "Stream Load 请求失败：" + safeMessage(e));
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    /**
     * 轻量探测：发一个带完整 headers、Content-Length=0 的 PUT，
     * 让 FE 有机会返回 307 Location，而不写实际 body。
     * 返回 BE 地址或 null（非重定向/探测失败）。
     */
    private String probeRedirectLocation(String url, String basicAuthToken, int bodyLen,
                                          String label, List<String> jsonPaths,
                                          int timeoutSeconds) {
        HttpURLConnection probe = null;
        try {
            probe = (HttpURLConnection) new URL(url).openConnection();
            probe.setRequestMethod("PUT");
            probe.setDoOutput(true);
            probe.setConnectTimeout(10000);
            probe.setReadTimeout(Math.max(30, timeoutSeconds) * 1000);
            probe.setRequestProperty("Authorization", "Basic " + basicAuthToken);
            probe.setRequestProperty("format", "json");
            probe.setRequestProperty("read_json_by_line", "true");
            probe.setRequestProperty("jsonpaths", objectMapper.writeValueAsString(jsonPaths));
            probe.setRequestProperty("label", label);
            probe.setRequestProperty("Expect", "100-continue");
            probe.setFixedLengthStreamingMode(0);
            try (OutputStream out = probe.getOutputStream()) {
                // 写 0 字节，只是让 JDK 发完整请求头
            } catch (IOException ignored) {
                // FE 可能在看到 Content-Length:0 时直接回 307 并关连接，
                // 这时 IOException 是预期行为，继续尝试读 response
            }
            int code;
            try {
                code = probe.getResponseCode();
            } catch (IOException e) {
                return null;
            }
            if (code == 307 || code == 302 || code == 303) {
                String location = probe.getHeaderField("Location");
                return (location != null && !location.isEmpty()) ? location : null;
            }
            return null;
        } catch (IOException e) {
            return null;
        } finally {
            if (probe != null) {
                probe.disconnect();
            }
        }
    }

    /**
     * Group Commit（async_mode）Stream Load：每条日志一次请求、不指定 label，
     * 由 Doris 按表属性 group_commit_interval_ms 合并提交；成功即可返回，数据稍后可见。
     */
    public StreamLoadResult streamLoadGroupCommit(String table, byte[] body,
                                                  List<String> jsonPaths, int timeoutSeconds) {
        requireConfigured();
        long start = System.currentTimeMillis();
        DorisEndpoint endpoint = platformEndpoint();
        String initialUrl = "http://" + endpoint.getHost() + ":" + endpoint.getHttpPort()
                + "/api/" + endpoint.getDatabase() + "/" + table + "/_stream_load";
        String basicAuthToken = basicAuth(endpoint);
        log.info("[STREAM_LOAD-GC-DEBUG] endpoint={} url={} bodyBytes={}",
                endpoint.describe(), initialUrl, body.length);
        return doGroupCommitWithRedirect(initialUrl, basicAuthToken, body, jsonPaths,
                timeoutSeconds, start, 0);
    }

    private StreamLoadResult doGroupCommitWithRedirect(String url, String basicAuthToken,
                                                       byte[] body, List<String> jsonPaths,
                                                       int timeoutSeconds, long start,
                                                       int redirectCount) {
        if (redirectCount > MAX_REDIRECTS) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "Stream Load(group commit) 重定向次数过多");
        }
        HttpURLConnection conn = null;
        try {
            conn = (HttpURLConnection) new URL(url).openConnection();
            conn.setRequestMethod("PUT");
            conn.setDoOutput(true);
            conn.setConnectTimeout(10000);
            conn.setReadTimeout(Math.max(30, timeoutSeconds) * 1000);
            conn.setRequestProperty("Authorization", "Basic " + basicAuthToken);
            conn.setRequestProperty("format", "json");
            conn.setRequestProperty("read_json_by_line", "true");
            conn.setRequestProperty("jsonpaths", objectMapper.writeValueAsString(jsonPaths));
            conn.setRequestProperty("group_commit", "async_mode");
            conn.setRequestProperty("timeout", String.valueOf(timeoutSeconds));
            conn.setRequestProperty("Expect", "100-continue");
            conn.setFixedLengthStreamingMode(body.length);
            try (OutputStream out = conn.getOutputStream()) {
                out.write(body);
                out.flush();
            }
            int httpCode = conn.getResponseCode();
            if ((httpCode == 307 || httpCode == 302 || httpCode == 303)
                    && redirectCount < MAX_REDIRECTS) {
                String location = conn.getHeaderField("Location");
                if (location != null && !location.isEmpty()) {
                    String cleanUrl = sanitizeRedirectUrl(location);
                    log.info("[STREAM_LOAD-GC-REDIRECT] ({}/{}) {} → {}",
                            redirectCount + 1, MAX_REDIRECTS, url, cleanUrl);
                    conn.disconnect();
                    conn = null;
                    return doGroupCommitWithRedirect(cleanUrl, basicAuthToken, body, jsonPaths,
                            timeoutSeconds, start, redirectCount + 1);
                }
            }
            String response = readBody(httpCode >= 400 ? conn.getErrorStream() : conn.getInputStream());
            return parseResponse(httpCode, response, start);
        } catch (IOException e) {
            if (redirectCount < MAX_REDIRECTS) {
                String location = probeRedirectLocation(url, basicAuthToken, body.length,
                        "group_commit", jsonPaths, timeoutSeconds);
                if (location != null) {
                    String cleanUrl = sanitizeRedirectUrl(location);
                    log.info("[STREAM_LOAD-GC-REDIRECT-PROBE] ({}/{}) {} → {}",
                            redirectCount + 1, MAX_REDIRECTS, url, cleanUrl);
                    if (conn != null) {
                        conn.disconnect();
                        conn = null;
                    }
                    return doGroupCommitWithRedirect(cleanUrl, basicAuthToken, body, jsonPaths,
                            timeoutSeconds, start, redirectCount + 1);
                }
            }
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "Stream Load(group commit) 请求失败：" + safeMessage(e));
        } finally {
            if (conn != null) {
                conn.disconnect();
            }
        }
    }

    private StreamLoadResult parseResponse(int httpCode, String response, long start) {
        long cost = System.currentTimeMillis() - start;
        try {
            String safeResponse = (response == null || response.isEmpty()) ? "<empty>" : response;
            JsonNode json = objectMapper.readTree(response == null ? "{}" : response);
            String status = json.path("Status").asText("");
            String message = json.path("Message").asText("");
            long loaded = json.path("NumberLoadedRows").asLong(0);
            long loadMs = json.path("LoadTimeMs").asLong(cost);
            boolean success = "Success".equalsIgnoreCase(status)
                    || "Publish Timeout".equalsIgnoreCase(status)
                    || message.contains("Label Already Exists");
            if (!success) {
                String errorUrl = json.path("ErrorURL").asText("");
                String detail = "Stream Load HTTP " + httpCode + " Status=" + status
                        + " Message=" + message
                        + (errorUrl.isEmpty() ? "" : " ErrorURL=" + errorUrl)
                        + " body=" + (safeResponse.length() > 500
                        ? safeResponse.substring(0, 500) + "..." : safeResponse);
                throw new StreamLoadException(detail, httpCode, response,
                        status, message, errorUrl);
            }
            return new StreamLoadResult(true, loaded, status, message, loadMs);
        } catch (IOException e) {
            throw new BizException(ErrorCode.DORIS_EXEC_FAILED,
                    "Stream Load 响应解析失败（HTTP " + httpCode + "）：" + safeMessage(e));
        }
    }

    private String basicAuth(DorisEndpoint endpoint) {
        String token = endpoint.getUser() + ":" + endpoint.getPassword();
        return Base64.getEncoder().encodeToString(token.getBytes(StandardCharsets.UTF_8));
    }

    private static String readBody(InputStream in) throws IOException {
        if (in == null) {
            return "";
        }
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = in.read(buf)) >= 0) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    private static String safeMessage(Exception e) {
        String m = e.getMessage();
        if (m == null) {
            return e.getClass().getSimpleName();
        }
        return m.length() > 500 ? m.substring(0, 500) : m;
    }
}
