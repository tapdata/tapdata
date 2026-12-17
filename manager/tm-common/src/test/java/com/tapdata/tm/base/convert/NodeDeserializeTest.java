package com.tapdata.tm.base.convert;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.util.JsonUtil;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class NodeDeserializeTest {

    private static Map<String, Object> unknownNode() {
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("id", "unknown-1");
        node.put("name", "dev only node");
        node.put("type", "dev_only_processor");
        node.put("catalog", "processor");
        node.put("devScript", "return record;");
        node.put("devOptions", Map.of("batch", 10, "mode", "fast"));
        node.put("devFields", List.of("a", "b"));
        return node;
    }

    private static Map<String, Object> tableNode() {
        Map<String, Object> node = new LinkedHashMap<>();
        node.put("id", "table-1");
        node.put("type", "table");
        node.put("tableName", "orders");
        node.put("connectionId", "conn-1");
        return node;
    }

    private static String dagJson() {
        return JsonUtil.toJsonUseJackson(Map.of(
                "nodes", List.of(tableNode(), unknownNode()),
                "edges", List.of(Map.of("source", "table-1", "target", "unknown-1"))));
    }

    @Test
    @DisplayName("未注册节点类型反序列化为 UnknownNode，保留原 type 与全部原始字段；已注册类型不受影响")
    void shouldKeepUnregisteredNodeAsUnknownNode() {
        Dag dag = JsonUtil.parseJsonUseJackson(dagJson(), Dag.class);

        assertNotNull(dag, "a DAG with an unregistered node type must still be parsed");
        List<Node> nodes = dag.getNodes();
        assertEquals(2, nodes.size());
        TableNode table = assertInstanceOf(TableNode.class, nodes.get(0));
        assertEquals("orders", table.getTableName());
        UnknownNode unknown = assertInstanceOf(UnknownNode.class, nodes.get(1));
        assertEquals("dev_only_processor", unknown.getType());
        assertEquals("unknown-1", unknown.getId());
        assertEquals("dev only node", unknown.getName());
        assertEquals("return record;", unknown.getUnknownProperties().get("devScript"));
        assertEquals(Map.of("batch", 10, "mode", "fast"), unknown.getUnknownProperties().get("devOptions"));
        assertEquals(List.of("a", "b"), unknown.getUnknownProperties().get("devFields"));
    }

    @Test
    @DisplayName("UnknownNode 序列化写回后，原始节点的每个字段与值保持不变")
    void shouldWriteBackUnknownNodeWithoutLosingData() {
        Dag dag = JsonUtil.parseJsonUseJackson(dagJson(), Dag.class);
        assertNotNull(dag);

        Map<String, Object> written = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(dag),
                new TypeReference<Map<String, Object>>() {
                });
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> nodes = (List<Map<String, Object>>) written.get("nodes");
        Map<String, Object> writtenUnknown = nodes.get(1);
        unknownNode().forEach((key, value) -> assertEquals(value, writtenUnknown.get(key), "field " + key));
    }

    @Test
    @DisplayName("节点经 Gson 序列化后再解析，保留字段合并回节点而不会层层嵌套")
    void shouldMergeGsonNestedPropertiesBack() {
        Dag dag = JsonUtil.parseJsonUseJackson(dagJson(), Dag.class);
        assertNotNull(dag);
        List<Map<String, Object>> gsonNodes = JsonUtil.parseJsonUseJackson(JsonUtil.toJson(dag.getNodes()),
                new TypeReference<List<Map<String, Object>>>() {
                });

        Dag reparsed = JsonUtil.parseJsonUseJackson(
                JsonUtil.toJsonUseJackson(Map.of("nodes", gsonNodes, "edges", List.of())), Dag.class);

        assertNotNull(reparsed);
        UnknownNode unknown = assertInstanceOf(UnknownNode.class, reparsed.getNodes().get(1));
        assertFalse(unknown.getUnknownProperties().containsKey(UnknownNode.GSON_PRESERVED_PROPERTIES_KEY));
        assertEquals("return record;", unknown.getUnknownProperties().get("devScript"));
        assertEquals(Map.of("batch", 10, "mode", "fast"), unknown.getUnknownProperties().get("devOptions"));
        assertEquals(List.of("a", "b"), unknown.getUnknownProperties().get("devFields"));
    }

    @Test
    @DisplayName("Jackson 树模型直转可正确还原多子类节点并忽略空项或无 type 项")
    void shouldDeserializeMultipleRegisteredNodeSubclassesDirectlyFromTree() {
        Map<String, Object> databaseNode = new LinkedHashMap<>();
        databaseNode.put("id", "db-1");
        databaseNode.put("name", "mysql source");
        databaseNode.put("type", "database");
        databaseNode.put("connectionId", "conn-db");
        databaseNode.put("tableNames", List.of("users", "orders"));

        Map<String, Object> jsNode = new LinkedHashMap<>();
        jsNode.put("id", "js-1");
        jsNode.put("name", "transform js");
        jsNode.put("type", "migrate_js_processor");
        jsNode.put("script", "function process(record){ return record; }");

        Map<String, Object> blankTypeNode = new LinkedHashMap<>();
        blankTypeNode.put("id", "blank-1");
        blankTypeNode.put("type", "  ");

        List<Object> rawNodes = new java.util.ArrayList<>();
        rawNodes.add(databaseNode);
        rawNodes.add(jsNode);
        rawNodes.add(tableNode());
        rawNodes.add(null);
        rawNodes.add(blankTypeNode);

        Dag dag = JsonUtil.parseJsonUseJackson(
                JsonUtil.toJsonUseJackson(Map.of(
                        "nodes", rawNodes,
                        "edges", List.of(
                                Map.of("source", "db-1", "target", "js-1"),
                                Map.of("source", "js-1", "target", "table-1")))),
                Dag.class);

        assertNotNull(dag);
        assertEquals(3, dag.getNodes().size());
        DatabaseNode parsedDb = assertInstanceOf(DatabaseNode.class, dag.getNodes().get(0));
        assertEquals("db-1", parsedDb.getId());
        assertEquals("conn-db", parsedDb.getConnectionId());
        assertEquals(List.of("users", "orders"), parsedDb.getTableNames());

        MigrateJsProcessorNode parsedJs = assertInstanceOf(MigrateJsProcessorNode.class, dag.getNodes().get(1));
        assertEquals("js-1", parsedJs.getId());
        assertEquals("function process(record){ return record; }", parsedJs.getScript());

        TableNode parsedTable = assertInstanceOf(TableNode.class, dag.getNodes().get(2));
        assertEquals("orders", parsedTable.getTableName());
        assertEquals("conn-1", parsedTable.getConnectionId());
    }

    @Test
    @DisplayName("已注册节点类型包含不可绑定枚举值时降级为 UnknownNode 且完整保留原始字段")
    void shouldFallbackRegisteredNodeWithInvalidEnumToUnknownNode() {
        Map<String, Object> brokenTable = new LinkedHashMap<>(tableNode());
        brokenTable.put("catalog", "future_catalog_v99");
        brokenTable.put("extraNested", Map.of("flag", true, "retries", 3));

        Dag dag = JsonUtil.parseJsonUseJackson(
                JsonUtil.toJsonUseJackson(Map.of("nodes", List.of(brokenTable), "edges", List.of())),
                Dag.class);

        assertNotNull(dag);
        assertEquals(1, dag.getNodes().size());
        UnknownNode fallback = assertInstanceOf(UnknownNode.class, dag.getNodes().get(0));
        assertEquals("table", fallback.getType());
        assertEquals("table-1", fallback.getId());
        assertEquals("future_catalog_v99", fallback.getUnknownProperties().get("catalog"));
        assertEquals("orders", fallback.getUnknownProperties().get("tableName"));
        assertEquals(Map.of("flag", true, "retries", 3), fallback.getUnknownProperties().get("extraNested"));
    }

    @Test
    @DisplayName("nodes 字段不是 JSON 数组时显式报错（不静默返回空列表）")
    void shouldRejectNonArrayNodesPayload() {
        Dag parsed = JsonUtil.parseJsonUseJackson("{\"nodes\":\"not-a-node-list\",\"edges\":[]}", Dag.class);
        org.junit.jupiter.api.Assertions.assertNull(parsed);
    }

    @Test
    @DisplayName("使用裸 ObjectMapper（默认 FAIL_ON_UNKNOWN_PROPERTIES=true）时仍使用 JsonUtil 配置绑定节点，不误降级为 UnknownNode")
    void shouldBindRegisteredNodeEvenWithPlainObjectMapperContainingUnknownProperty() throws Exception {
        ObjectMapper plainMapper = new ObjectMapper();
        Map<String, Object> tableWithFutureField = new LinkedHashMap<>(tableNode());
        tableWithFutureField.put("futureExtraProperty", "ignored-by-jsonutil-mapper");

        String json = JsonUtil.toJsonUseJackson(Map.of(
                "nodes", List.of(tableWithFutureField),
                "edges", List.of()));
        Dag dag = plainMapper.readValue(json, Dag.class);

        assertNotNull(dag);
        assertEquals(1, dag.getNodes().size());
        TableNode parsedTable = assertInstanceOf(TableNode.class, dag.getNodes().get(0));
        assertEquals("orders", parsedTable.getTableName());
        assertEquals("conn-1", parsedTable.getConnectionId());
    }

    @Test
    @DisplayName("nodes 包含非对象元素或非文本 type 时显式抛出 MismatchedInputException，不静默丢弃")
    void shouldRejectMalformedNonObjectOrNonTextTypeNodes() {
        ObjectMapper mapper = new ObjectMapper();
        org.junit.jupiter.api.Assertions.assertThrows(MismatchedInputException.class,
                () -> mapper.readValue("{\"nodes\":[123],\"edges\":[]}", Dag.class));
        org.junit.jupiter.api.Assertions.assertThrows(MismatchedInputException.class,
                () -> mapper.readValue("{\"nodes\":[{\"id\":\"n1\",\"type\":456}],\"edges\":[]}", Dag.class));
    }
}
