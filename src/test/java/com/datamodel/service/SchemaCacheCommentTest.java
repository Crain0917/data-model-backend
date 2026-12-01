package com.datamodel.service;

import com.datamodel.config.AppProperties;
import com.datamodel.domain.SchemaCacheEntity;
import com.datamodel.dto.ColumnInfo;
import com.datamodel.mapper.SchemaCacheMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SchemaCacheCommentTest {

    private final SchemaCacheMapper mapper = mock(SchemaCacheMapper.class);
    private final SchemaCacheService service =
            new SchemaCacheService(mapper, new AppProperties());

    @Test
    void newCacheAlwaysContainsCommentKey() {
        when(mapper.selectOne(any())).thenReturn(null);
        List<ColumnInfo> columns = Arrays.asList(
                new ColumnInfo("id", "BIGINT", "bigint", "主键"),
                new ColumnInfo("name", "STRING", "varchar"));
        service.put(1L, "demo", "orders", columns);

        ArgumentCaptor<SchemaCacheEntity> captor = ArgumentCaptor.forClass(SchemaCacheEntity.class);
        verify(mapper).insert(captor.capture());
        String json = captor.getValue().getFieldsJson();
        assertTrue(json.contains("\"comment\":\"主键\""), json);
        assertTrue(json.contains("\"comment\":null"), json);
    }

    @Test
    void legacyCacheWithoutCommentKeyIsMiss() {
        SchemaCacheEntity entity = new SchemaCacheEntity();
        entity.setFieldsJson("[{\"name\":\"id\",\"type\":\"BIGINT\"}]");
        entity.setUpdateTime(LocalDateTime.now());
        when(mapper.selectOne(any())).thenReturn(entity);

        assertNull(service.get(1L, "orders"));
    }

    @Test
    void currentCacheKeepsComment() {
        SchemaCacheEntity entity = new SchemaCacheEntity();
        entity.setFieldsJson("[{\"name\":\"id\",\"type\":\"BIGINT\",\"sourceType\":\"bigint\","
                + "\"comment\":\"主键\"},{\"name\":\"name\",\"type\":\"STRING\",\"comment\":null}]");
        entity.setUpdateTime(LocalDateTime.now());
        when(mapper.selectOne(any())).thenReturn(entity);

        List<ColumnInfo> columns = service.get(1L, "orders");
        assertEquals(2, columns.size());
        assertEquals("主键", columns.get(0).getComment());
        assertNull(columns.get(1).getComment());
    }
}
