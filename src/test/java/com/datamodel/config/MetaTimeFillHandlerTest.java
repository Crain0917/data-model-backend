package com.datamodel.config;

import com.datamodel.domain.FlowEntity;
import org.apache.ibatis.reflection.MetaObject;
import org.apache.ibatis.reflection.SystemMetaObject;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaTimeFillHandlerTest {

    private final MetaTimeFillHandler handler = new MetaTimeFillHandler();

    private static MetaObject meta(Object entity) {
        return SystemMetaObject.forObject(entity);
    }

    @Test
    void insertFillsCreateAndUpdateTime() {
        FlowEntity entity = new FlowEntity();
        handler.insertFill(meta(entity));

        assertNotNull(entity.getCreateTime());
        assertNotNull(entity.getUpdateTime());
    }

    @Test
    void insertKeepsExplicitCreateTimeButForcesUpdateTime() {
        FlowEntity entity = new FlowEntity();
        LocalDateTime explicit = LocalDateTime.of(2020, 1, 1, 0, 0);
        entity.setCreateTime(explicit);
        entity.setUpdateTime(LocalDateTime.of(2000, 1, 1, 0, 0));

        handler.insertFill(meta(entity));

        assertEquals(explicit, entity.getCreateTime());
        assertTrue(entity.getUpdateTime().isAfter(explicit));
    }

    @Test
    void updateAlwaysOverridesStaleValue() {
        FlowEntity entity = new FlowEntity();
        LocalDateTime stale = LocalDateTime.of(2000, 1, 1, 0, 0);
        entity.setUpdateTime(stale);

        handler.updateFill(meta(entity));

        assertNotNull(entity.getUpdateTime());
        assertTrue(entity.getUpdateTime().isAfter(stale));
    }

    @Test
    void entitiesWithoutUpdateTimeAreIgnored() {
        Object withoutTime = new Object() {
            public String getState() {
                return "x";
            }
        };
        handler.updateFill(meta(withoutTime));
    }
}
