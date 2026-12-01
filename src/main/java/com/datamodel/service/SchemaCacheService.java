package com.datamodel.service;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.datamodel.common.BizException;
import com.datamodel.common.ErrorCode;
import com.datamodel.common.JsonUtils;
import com.datamodel.config.AppProperties;
import com.datamodel.domain.SchemaCacheEntity;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.mapper.SchemaCacheMapper;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;

@Service
public class SchemaCacheService {

    /**
     * 缓存专用序列化：comment 无论是否有值都写入，
     * 这样「缺 comment 键」只可能来自本次改造前的旧缓存。
     */
    private static final ObjectMapper CACHE_MAPPER = JsonUtils.mapper().copy()
            .addMixIn(ColumnInfo.class, ColumnInfoCacheMixin.class);

    private final SchemaCacheMapper schemaCacheMapper;
    private final AppProperties appProperties;

    public SchemaCacheService(SchemaCacheMapper schemaCacheMapper, AppProperties appProperties) {
        this.schemaCacheMapper = schemaCacheMapper;
        this.appProperties = appProperties;
    }

    public List<ColumnInfo> get(Long dataSourceId, String tableName) {
        SchemaCacheEntity entity = find(dataSourceId, tableName);
        if (entity == null || entity.getUpdateTime() == null || entity.getFieldsJson() == null) {
            return null;
        }
        long ttl = appProperties.getSchemaCache().getTtlSeconds();
        if (entity.getUpdateTime().plusSeconds(ttl).isBefore(LocalDateTime.now())) {
            return null;
        }
        if (isLegacyCache(entity.getFieldsJson())) {
            // 旧缓存没有 comment 字段，按未命中处理并回源重读。
            return null;
        }
        return JsonUtils.parse(entity.getFieldsJson(), new TypeReference<List<ColumnInfo>>() {
        });
    }

    private static boolean isLegacyCache(String json) {
        try {
            JsonNode node = CACHE_MAPPER.readTree(json);
            if (node == null || !node.isArray()) {
                return true;
            }
            for (JsonNode item : node) {
                if (!item.isObject() || !item.has("comment")) {
                    return true;
                }
            }
            return false;
        } catch (Exception e) {
            return true;
        }
    }

    private static String toCacheJson(List<ColumnInfo> columns) {
        try {
            return CACHE_MAPPER.writeValueAsString(columns);
        } catch (Exception e) {
            throw new BizException(ErrorCode.INTERNAL_ERROR, "字段缓存序列化失败");
        }
    }

    private abstract static class ColumnInfoCacheMixin {
        @JsonInclude(JsonInclude.Include.ALWAYS)
        public abstract String getComment();
    }

    public void put(Long dataSourceId, String dbName, String tableName, List<ColumnInfo> columns) {
        LocalDateTime now = LocalDateTime.now();
        SchemaCacheEntity existing = find(dataSourceId, tableName);
        if (existing == null) {
            SchemaCacheEntity entity = new SchemaCacheEntity();
            entity.setDataSourceId(dataSourceId);
            entity.setDbName(dbName);
            entity.setTableName(tableName);
            entity.setFieldsJson(toCacheJson(columns));
            entity.setCreateTime(now);
            entity.setUpdateTime(now);
            schemaCacheMapper.insert(entity);
        } else {
            existing.setDbName(dbName);
            existing.setFieldsJson(toCacheJson(columns));
            existing.setUpdateTime(now);
            schemaCacheMapper.updateById(existing);
        }
    }

    public void evict(Long dataSourceId) {
        schemaCacheMapper.delete(new LambdaQueryWrapper<SchemaCacheEntity>()
                .eq(SchemaCacheEntity::getDataSourceId, dataSourceId));
    }

    private SchemaCacheEntity find(Long dataSourceId, String tableName) {
        return schemaCacheMapper.selectOne(new LambdaQueryWrapper<SchemaCacheEntity>()
                .eq(SchemaCacheEntity::getDataSourceId, dataSourceId)
                .eq(SchemaCacheEntity::getTableName, tableName));
    }
}
