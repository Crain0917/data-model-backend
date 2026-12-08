package com.datamodel.service.connector;

import com.datamodel.common.JsonUtils;
import com.datamodel.domain.DataSourceEntity;
import com.fasterxml.jackson.core.type.TypeReference;

import java.util.Locale;
import java.util.Map;

/**
 * 源表 SQL 的 schema 解析。MySQL/Doris/DM8 沿用 default_db；
 * Oracle 的 dbName 是 service_name，不能当 schema：extraParams.schema 优先，其次 username 大写。
 */
public final class SourceSchemaResolver {

    private SourceSchemaResolver() {
    }

    public static String resolve(DataSourceEntity ds) {
        if (ds == null) {
            return null;
        }
        String type = ds.getType() == null ? "" : ds.getType().trim().toUpperCase(Locale.ROOT);
        if ("ORACLE".equals(type)) {
            String explicit = extraParam(ds.getExtraParams(), "schema");
            if (explicit != null && !explicit.trim().isEmpty()) {
                return explicit.trim();
            }
            String username = ds.getUsername();
            return username == null || username.trim().isEmpty()
                    ? null : username.trim().toUpperCase(Locale.ROOT);
        }
        return ds.getDefaultDb();
    }

    static String extraParam(String json, String name) {
        if (json == null || json.trim().isEmpty()) {
            return null;
        }
        try {
            Map<String, Object> params = JsonUtils.parse(json,
                    new TypeReference<Map<String, Object>>() {
                    });
            Object value = params == null ? null : params.get(name);
            return value == null ? null : String.valueOf(value);
        } catch (RuntimeException e) {
            return null;
        }
    }
}
