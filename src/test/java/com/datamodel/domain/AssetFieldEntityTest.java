package com.datamodel.domain;

import com.baomidou.mybatisplus.annotation.FieldStrategy;
import com.baomidou.mybatisplus.annotation.TableField;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** 字段注释允许为 null，updateById 必须把 null 写库，否则清空/源表删注释不会生效。 */
class AssetFieldEntityTest {

    @Test
    void commentColumnsUseAlwaysUpdateStrategy() throws Exception {
        assertAlways("sourceComment");
        assertAlways("displayComment");
    }

    private static void assertAlways(String name) throws Exception {
        TableField annotation = AssetFieldEntity.class.getDeclaredField(name)
                .getAnnotation(TableField.class);
        assertEquals(FieldStrategy.ALWAYS, annotation.updateStrategy(), name);
    }
}
