package com.datamodel.service;

import com.datamodel.sql.Dag;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** 执行当前节点只跑目标及其全部上游（祖先），绝不触发下游节点。 */
class FlowValidationExecutionOrderTest {

    private final ObjectMapper mapper = new ObjectMapper();

    private static String node(String id, String type) {
        return "{\"id\":\"" + id + "\",\"type\":\"" + type + "\",\"data\":{\"config\":{}}}";
    }

    private static String edge(String source, String target) {
        return "{\"id\":\"e_" + source + "_" + target + "\",\"source\":\"" + source
                + "\",\"target\":\"" + target + "\",\"sourceHandle\":\"out\","
                + "\"targetHandle\":\"in-0\"}";
    }

    private Dag dag(String nodes, String edges) throws Exception {
        JsonNode json = mapper.readTree("{\"nodes\":[" + nodes + "],\"edges\":[" + edges + "]}");
        return Dag.parse(json);
    }

    @Test
    void targetNodeWithDownstreamSinkRunsOnlyAncestorsAndSelf() throws Exception {
        Dag dag = dag(
                node("s1", "source") + "," + node("f1", "formula") + "," + node("k1", "sink"),
                edge("s1", "f1") + "," + edge("f1", "k1"));

        List<String> order = FlowValidation.executionOrder(dag, "f1");

        assertEquals(List.of("s1", "f1"), order);
        assertFalse(order.contains("k1"), "下游 sink 不应进入执行范围");
    }

    @Test
    void targetNodeWithDownstreamChainRunsOnlyAncestorsAndSelf() throws Exception {
        // s1 -> f1(目标) -> f2 -> k1；另有无关分支 s2 -> x1，均不应执行。
        Dag dag = dag(
                node("s1", "source") + "," + node("f1", "formula") + "," + node("f2", "formula")
                        + "," + node("k1", "sink") + "," + node("s2", "source") + ","
                        + node("x1", "formula"),
                edge("s1", "f1") + "," + edge("f1", "f2") + "," + edge("f2", "k1") + ","
                        + edge("s2", "x1"));

        List<String> order = FlowValidation.executionOrder(dag, "f1");

        assertEquals(List.of("s1", "f1"), order);
        assertFalse(order.contains("f2"));
        assertFalse(order.contains("k1"));
        assertFalse(order.contains("s2"));
        assertFalse(order.contains("x1"));
    }

    @Test
    void allAncestorsOfJoinTargetAreIncludedInTopologicalOrder() throws Exception {
        // s1 -> f1 -> j1(目标) <- s2
        Dag dag = dag(
                node("s1", "source") + "," + node("f1", "formula") + "," + node("s2", "source")
                        + "," + node("j1", "join") + "," + node("k1", "sink"),
                edge("s1", "f1") + "," + edge("f1", "j1") + "," + edge("s2", "j1") + ","
                        + edge("j1", "k1"));

        List<String> order = FlowValidation.executionOrder(dag, "j1");

        assertEquals(4, order.size());
        assertEquals("j1", order.get(order.size() - 1), "目标节点最后执行");
        assertTrue(order.containsAll(List.of("s1", "f1", "s2")));
        assertFalse(order.contains("k1"));
    }
}
