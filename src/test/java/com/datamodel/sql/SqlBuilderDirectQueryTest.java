package com.datamodel.sql;

import com.datamodel.domain.DataSourceEntity;
import com.datamodel.service.DataSourceService;
import com.datamodel.service.doris.DorisNameSanitizer;
import com.datamodel.service.doris.TypeMappingRegistry;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class SqlBuilderDirectQueryTest {

    private final ObjectMapper mapper = new ObjectMapper();
    private final DataSourceService dataSourceService = mock(DataSourceService.class);
    private final SqlBuilderFactory factory = new SqlBuilderFactory(
            new DorisNameSanitizer(), null, new TypeMappingRegistry(), dataSourceService);

    private JsonNode dag(String json) throws Exception {
        return mapper.readTree(json);
    }

    @Test
    void sameClusterSourceUsesDirectSubqueryWithFieldsAndFilters() throws Exception {
        DataSourceEntity ds = new DataSourceEntity();
        ds.setId(9L);
        ds.setName("doris_demo");
        ds.setType("DORIS");
        ds.setDefaultDb("doris_demo");
        when(dataSourceService.isSameDorisCluster(9L)).thenReturn(true);
        when(dataSourceService.getEntity(9L)).thenReturn(ds);

        String nodes = "{\"id\":\"s1\",\"type\":\"source\",\"data\":{\"config\":{"
                + "\"dataSourceId\":9,\"tableName\":\"orders\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"BIGINT\"},"
                + "{\"name\":\"amount\",\"type\":\"DECIMAL\"}],"
                + "\"conditions\":[{\"logic\":\"AND\",\"left\":\"amount\",\"op\":\"GT\","
                + "\"rightType\":\"CONST\",\"right\":\"100\"}]}}},"
                + "{\"id\":\"f1\",\"type\":\"filter\",\"data\":{\"config\":{"
                + "\"alias\":\"a\",\"passthrough\":true,\"select\":[],\"conditions\":[]}}}";
        String edges = "{\"id\":\"e1\",\"source\":\"s1\",\"target\":\"f1\","
                + "\"sourceHandle\":\"out\",\"targetHandle\":\"in-0\"}";

        SqlBuildResult result = factory.build(
                dag("{\"nodes\":[" + nodes + "],\"edges\":[" + edges + "]}"), 200L, "f1");

        assertTrue(result.getSql().contains(
                "SELECT `id`, `amount` FROM `doris_demo`.`orders` WHERE (`amount` > 100)"),
                result.getSql());
        assertTrue(result.getSql().contains(") AS `a`"), result.getSql());
        assertFalse(result.getSql().contains("dm_src_direct"), result.getSql());
        assertTrue(result.getParams().isEmpty());
    }

    @Test
    void sourcePreviewShowsDirectReference() throws Exception {
        DataSourceEntity ds = new DataSourceEntity();
        ds.setId(9L);
        ds.setType("DORIS");
        ds.setDefaultDb("doris_demo");
        when(dataSourceService.isSameDorisCluster(9L)).thenReturn(true);
        when(dataSourceService.getEntity(9L)).thenReturn(ds);

        String node = "{\"id\":\"s1\",\"type\":\"source\",\"data\":{\"config\":{"
                + "\"dataSourceId\":9,\"tableName\":\"orders\","
                + "\"fields\":[{\"name\":\"id\",\"type\":\"BIGINT\"}]}}}";
        SqlBuildResult result = factory.build(
                dag("{\"nodes\":[" + node + "],\"edges\":[]}"), 200L, "s1");

        assertTrue(result.getSql().startsWith("-- 同一 Doris 集群，直接查询 doris_demo.orders，无需同步"),
                result.getSql());
        assertTrue(result.getSql().contains("FROM `doris_demo`.`orders`"), result.getSql());
    }
}
