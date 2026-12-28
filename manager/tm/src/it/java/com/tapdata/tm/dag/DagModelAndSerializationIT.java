package com.tapdata.tm.dag;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.convert.NodeDeserialize;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataService;
import com.tapdata.tm.commons.dag.DAGNodeTypeInitializer;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.dag.vo.SyncObjects;
import com.tapdata.tm.commons.dag.vo.TableRenameTableInfo;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.JsonUtil;
import com.tapdata.tm.dag.convert.DagSerializeConvert;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.TmL1Lite;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.context.event.ContextRefreshedEvent;
import org.springframework.context.support.StaticApplicationContext;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * TM-02.1（tapdata/tapdata-baseit#7，PR 必跑，L1-lite 6 条原子用例）：
 * 37 类 {@code @NodeType} 注册与 Jackson 往返保真、注册失败禁降级守卫、不可绑定属性回退 UnknownNode、
 * Gson 嵌套展平与 WARN 去重、Mongo 写前剥离内联模型与 syncObjects 重建、UnknownNode 推演透传/排序/clone 保真。
 */
@TmL1Lite
@Timeout(30)
@DisplayName("TM-02.1 DAG 节点注册、序列化往返与 UnknownNode 模型契约（L1-lite）")
class DagModelAndSerializationIT {

    @Test
    @DisplayName("TM-02.1-01 37 类 @NodeType 全量注册与 Jackson DagSerialize/DagDeserialize 往返保真")
    void tm02_1_01_shouldRegisterAll37NodeTypesAndRoundTripFidelity() throws Exception {
        DAGNodeTypeInitializer initializer = new DAGNodeTypeInitializer();
        StaticApplicationContext context = new StaticApplicationContext();
        context.refresh();
        initializer.onApplicationEvent(new ContextRefreshedEvent(context));

        assertEquals(37, DAG.nodeMapping.size(), "启动扫描应精确注册 37 类 @NodeType 节点");
        assertFalse(DAG.nodeMapping.containsValue(UnknownNode.class), "UnknownNode 严禁注册进 nodeMapping");

        // 1. 显式按 @NodeType 注解值作为节点 type 构造全部 37 类节点，经生产 JsonUtil（TaskDto.dag 触发 DagSerialize -> DagDeserialize）往返
        for (Map.Entry<String, Class<? extends Node>> entry : DAG.nodeMapping.entrySet()) {
            String registeredType = entry.getKey();
            Class<? extends Node> nodeClass = entry.getValue();
            Node<?> node = nodeClass.getDeclaredConstructor().newInstance();
            node.setId("node-" + registeredType);
            node.setName("name-" + registeredType);
            node.setType(registeredType);

            Dag rawDag = new Dag();
            rawDag.setNodes(List.of(node));
            rawDag.setEdges(List.of());
            TaskDto holder = new TaskDto();
            holder.setDag(DAG.build(rawDag));

            String json = JsonUtil.toJsonUseJackson(holder);
            TaskDto restored = JsonUtil.parseJsonUseJackson(json, TaskDto.class);
            assertNotNull(restored.getDag(), "反序列化 DAG 不得为 null: " + registeredType);
            assertEquals(1, restored.getDag().getNodes().size(), "不得丢节点: " + registeredType);

            Node<?> restoredNode = restored.getDag().getNode("node-" + registeredType);
            assertNotNull(restoredNode, "节点 ID 应完整还原: " + registeredType);
            assertFalse(restoredNode instanceof UnknownNode, "已注册类型不得退化为 UnknownNode: " + registeredType);
            assertEquals(nodeClass, restoredNode.getClass(), "子类类型必须完全还原: " + registeredType);
            assertEquals(registeredType, restoredNode.getType(), "type 必须完全还原");
            assertEquals("name-" + registeredType, restoredNode.getName(), "name 必须完全还原");
        }

        // 2. Strict XFAIL (TM-DEF-48): 无参构造器默认 type 应与 @NodeType 一致，不调 setType 即可往返还原原类
        List<String> mismatchedCtors = new ArrayList<>();
        for (Map.Entry<String, Class<? extends Node>> entry : DAG.nodeMapping.entrySet()) {
            String registeredType = entry.getKey();
            Class<? extends Node> nodeClass = entry.getValue();
            Node<?> rawNode = nodeClass.getDeclaredConstructor().newInstance();
            rawNode.setId("ctor-" + registeredType);
            rawNode.setName("ctor-name-" + registeredType);

            Dag rawDag = new Dag();
            rawDag.setNodes(List.of(rawNode));
            rawDag.setEdges(List.of());
            TaskDto holder = new TaskDto();
            holder.setDag(DAG.build(rawDag));

            TaskDto restored = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(holder), TaskDto.class);
            Node<?> restoredNode = restored.getDag().getNode("ctor-" + registeredType);
            if (!registeredType.equals(rawNode.getType()) || !nodeClass.equals(restoredNode.getClass())) {
                mismatchedCtors.add(nodeClass.getSimpleName() + "(declared=" + registeredType
                        + ", ctorType=" + rawNode.getType()
                        + ", restored=" + restoredNode.getClass().getSimpleName() + ")");
            }
        }

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#7/TM-DEF-48",
                "PyProcessNode 默认构造器传入 NodeEnum.python_processor.getNodeName()（中文 'Python节点'）导致往返退化为 UnknownNode；"
                        + "MigrateAddDateFieldProcessorNode 默认构造器误传 migrate_field_rename_processor 导致往返变异为 MigrateFieldRenameProcessorNode",
                "无参构造器默认 type 与 @NodeType 一致",
                () -> assertTrue(mismatchedCtors.isEmpty(),
                        "所有 37 类节点无参构造器默认 type 与 @NodeType 一致且往返还原原类，实际错配: " + mismatchedCtors));
    }

    @Test
    @DisplayName("TM-02.1-02 节点类型注册失败时严禁降级为 UnknownNode（抛 IllegalStateException）")
    void tm02_1_02_shouldThrowIllegalStateInsteadOfUnknownNodeWhenRegistrationFailed() throws Exception {
        synchronized (DAG.class) {
            java.lang.reflect.Field failedTypesField = DAG.class.getDeclaredField("failedNodeTypes");
            failedTypesField.setAccessible(true);
            @SuppressWarnings("unchecked")
            Set<String> failedNodeTypes = (Set<String>) failedTypesField.get(null);

            java.lang.reflect.Field scanFailedField = DAG.class.getDeclaredField("nodeScanFailed");
            scanFailedField.setAccessible(true);

            Map<String, Class<? extends Node>> originalMapping = new ConcurrentHashMap<>(DAG.nodeMapping);
            boolean originalScanFailed = scanFailedField.getBoolean(null);
            Set<String> originalFailedTypes = new LinkedHashSet<>(failedNodeTypes);

            ObjectMapper mapper = new ObjectMapper();
            String failedType = "broken_registered_processor";
            String dagJson = JsonUtil.toJsonUseJackson(Map.of(
                    "nodes", List.of(Map.of("id", "n-fail-1", "type", failedType, "name", "broken")),
                    "edges", List.of()));
            try {
                // 场景 1: failedNodeTypes 命中
                failedNodeTypes.add(failedType);
                assertTrue(DAG.isNodeTypeRegistrationFailed(failedType));
                Throwable ex1 = assertThrows(Throwable.class, () -> mapper.readValue(dagJson, Dag.class));
                IllegalStateException ise1 = unwrapIllegalState(ex1);
                assertNotNull(ise1, "应抛出 IllegalStateException，实际=" + ex1);
                assertTrue(ise1.getMessage().contains("DAG node type registration failed"), ise1.getMessage());
                failedNodeTypes.remove(failedType);

                // 场景 2: nodeScanFailed = true
                scanFailedField.setBoolean(null, true);
                assertTrue(DAG.isNodeTypeRegistrationFailed("any_unloaded_type"));
                Throwable ex2 = assertThrows(Throwable.class, () -> mapper.readValue(dagJson, Dag.class));
                IllegalStateException ise2 = unwrapIllegalState(ex2);
                assertNotNull(ise2, "应抛出 IllegalStateException，实际=" + ex2);
                assertTrue(ise2.getMessage().contains("DAG node type registration failed"), ise2.getMessage());
                scanFailedField.setBoolean(null, false);

                // 场景 3: nodeMapping 为空
                DAG.nodeMapping.clear();
                assertTrue(DAG.isNodeTypeRegistrationFailed("table"));
                String tableDagJson = JsonUtil.toJsonUseJackson(Map.of(
                        "nodes", List.of(Map.of("id", "t-1", "type", "table", "tableName", "orders")),
                        "edges", List.of()));
                Throwable ex3 = assertThrows(Throwable.class, () -> mapper.readValue(tableDagJson, Dag.class));
                IllegalStateException ise3 = unwrapIllegalState(ex3);
                assertNotNull(ise3, "应抛出 IllegalStateException，实际=" + ex3);
                assertTrue(ise3.getMessage().contains("DAG node type registration failed"), ise3.getMessage());
            } finally {
                DAG.nodeMapping.clear();
                DAG.nodeMapping.putAll(originalMapping);
                scanFailedField.setBoolean(null, originalScanFailed);
                failedNodeTypes.clear();
                failedNodeTypes.addAll(originalFailedTypes);
            }
        }
    }

    @Test
    @DisplayName("TM-02.1-03 已注册节点携带当前版本不可读属性（非法枚举）安全回退为 UnknownNode")
    void tm02_1_03_shouldFallbackToUnknownNodeWhenRegisteredNodeHasUnbindableProperties() {
        Map<String, Object> rawJsNode = new LinkedHashMap<>();
        rawJsNode.put("id", "js-future-1");
        rawJsNode.put("name", "Future AI JS");
        rawJsNode.put("type", "js_processor");
        rawJsNode.put("catalog", "futureAiCatalogEnum");
        rawJsNode.put("script", "function process(r){ return r; }");
        rawJsNode.put("aiConfig", Map.of("model", "v9", "temperature", 0.2));
        rawJsNode.put("tags", List.of("beta", "ai"));

        String json = JsonUtil.toJsonUseJackson(Map.of("nodes", List.of(rawJsNode), "edges", List.of()));
        Dag parsed = JsonUtil.parseJsonUseJackson(json, Dag.class);
        assertNotNull(parsed);
        assertEquals(1, parsed.getNodes().size(), "不可绑定属性节点不得被丢弃");

        UnknownNode fallback = assertInstanceOf(UnknownNode.class, parsed.getNodes().get(0));
        assertAll("UnknownNode.fromRawProperties 完整保留全部原始键值",
                () -> assertEquals("js-future-1", fallback.getId()),
                () -> assertEquals("Future AI JS", fallback.getName()),
                () -> assertEquals("js_processor", fallback.getType()),
                () -> assertEquals("futureAiCatalogEnum", fallback.getUnknownProperties().get("catalog")),
                () -> assertEquals("function process(r){ return r; }", fallback.getUnknownProperties().get("script")),
                () -> assertEquals(Map.of("model", "v9", "temperature", 0.2), fallback.getUnknownProperties().get("aiConfig")),
                () -> assertEquals(List.of("beta", "ai"), fallback.getUnknownProperties().get("tags"))
        );
    }

    @Test
    @DisplayName("TM-02.1-04 UnknownNode 经 Gson 嵌套格式回读扁平化、同名属性优先级保真与 WARN 去重")
    void tm02_1_04_shouldFlattenGsonNestedUnknownNodeAndWarnOncePerType() {
        String uniqueUnknownType = "dev_gson_roundtrip_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        Map<String, Object> originalProps = new LinkedHashMap<>();
        originalProps.put("id", "unk-gson-1");
        originalProps.put("name", "Gson Unknown");
        originalProps.put("type", uniqueUnknownType);
        originalProps.put("isTransformed", true);
        originalProps.put("customKey", "original-secret-value");
        originalProps.put("nested", Map.of("k", "v"));

        // 1. 经 Jackson 解析成 UnknownNode 并校验 NodeSerialize 展平 Gson 嵌套键（无 __unknownNodePreservedProperties 残留）
        UnknownNode node = UnknownNode.fromRawProperties(originalProps);
        // 模拟 Gson 序列化产物：顶层写运行期默认值 isTransformed=false，嵌套键保存真实原始属性
        String gsonJson = JsonUtil.toJson(node);
        assertTrue(gsonJson.contains(UnknownNode.GSON_PRESERVED_PROPERTIES_KEY),
                "Gson 序列化应产生嵌套保留键: " + gsonJson);

        // 通过 Dag -> NodeSerialize 展平输出
        Dag dagForSerialize = new Dag();
        dagForSerialize.setNodes(List.of(node));
        dagForSerialize.setEdges(List.of());
        String serializedDagJson = JsonUtil.toJsonUseJackson(dagForSerialize);
        assertFalse(serializedDagJson.contains(UnknownNode.GSON_PRESERVED_PROPERTIES_KEY),
                "NodeSerialize#flattenUnknownNodes 必须移除内部嵌套键: " + serializedDagJson);
        assertTrue(serializedDagJson.contains("\"isTransformed\":true"), "原始 isTransformed=true 必须覆写运行期默认值: " + serializedDagJson);
        assertTrue(serializedDagJson.contains("\"customKey\":\"original-secret-value\""), serializedDagJson);

        // 2. 将第 1 步生成的真实 gsonJson 串联回读为 UnknownNode，再结合手工构造嵌套键前后顺序验证原始值优先
        UnknownNode roundTrippedFromGson = JsonUtil.parseJsonUseJackson(gsonJson, UnknownNode.class);
        assertAll("真实 Gson 嵌套产物经 Jackson 回读后原始属性完整保真",
                () -> assertEquals("unk-gson-1", roundTrippedFromGson.getId()),
                () -> assertEquals("Gson Unknown", roundTrippedFromGson.getName()),
                () -> assertEquals(uniqueUnknownType, roundTrippedFromGson.getType()),
                () -> assertEquals(true, roundTrippedFromGson.getUnknownProperties().get("isTransformed")),
                () -> assertEquals("original-secret-value", roundTrippedFromGson.getUnknownProperties().get("customKey")),
                () -> assertEquals(Map.of("k", "v"), roundTrippedFromGson.getUnknownProperties().get("nested")),
                () -> assertFalse(roundTrippedFromGson.getUnknownProperties().containsKey(UnknownNode.GSON_PRESERVED_PROPERTIES_KEY))
        );

        Map<String, Object> gsonNestedAfter = new LinkedHashMap<>();
        gsonNestedAfter.put("id", "unk-gson-2");
        gsonNestedAfter.put("type", uniqueUnknownType);
        gsonNestedAfter.put("name", "Gson Precedence");
        gsonNestedAfter.put("isTransformed", false);
        gsonNestedAfter.put(UnknownNode.GSON_PRESERVED_PROPERTIES_KEY, Map.of(
                "isTransformed", true,
                "customKey", "preserved-wins"));
        UnknownNode parsedAfter = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(gsonNestedAfter), UnknownNode.class);
        assertEquals(true, parsedAfter.getUnknownProperties().get("isTransformed"), "嵌套键中的原始值应覆写先前顶层值");
        assertEquals("preserved-wins", parsedAfter.getUnknownProperties().get("customKey"));

        Map<String, Object> gsonNestedBefore = new LinkedHashMap<>();
        gsonNestedBefore.put("id", "unk-gson-3");
        gsonNestedBefore.put("type", uniqueUnknownType);
        gsonNestedBefore.put(UnknownNode.GSON_PRESERVED_PROPERTIES_KEY, Map.of(
                "customKey", "preserved-first-wins"));
        gsonNestedBefore.put("customKey", "top-level-should-lose");
        UnknownNode parsedBefore = JsonUtil.parseJsonUseJackson(JsonUtil.toJsonUseJackson(gsonNestedBefore), UnknownNode.class);
        assertEquals("preserved-first-wins", parsedBefore.getUnknownProperties().get("customKey"),
                "已合并嵌套键后，后续同名顶层字段不得覆写原始值");

        // 3. 验证 WARNED_UNKNOWN_TYPES 对同一未知类型仅记 1 次 WARN
        String warnOnceType = "dev_warn_once_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String warnDagJson = JsonUtil.toJsonUseJackson(Map.of(
                "nodes", List.of(
                        Map.of("id", "w-1", "type", warnOnceType, "name", "first"),
                        Map.of("id", "w-2", "type", warnOnceType, "name", "second")),
                "edges", List.of()));
        try (LogCapture capture = LogCapture.start(NodeDeserialize.class)) {
            Dag firstRead = JsonUtil.parseJsonUseJackson(warnDagJson, Dag.class);
            Dag secondRead = JsonUtil.parseJsonUseJackson(warnDagJson, Dag.class);
            assertEquals(2, firstRead.getNodes().size());
            assertEquals(2, secondRead.getNodes().size());
            long warnCount = capture.count(e -> "WARN".equalsIgnoreCase(e.level()) && e.message().contains(warnOnceType));
            assertEquals(1L, warnCount, "同一未知节点类型重复反序列化只能记录 1 次 WARN，实际=" + warnCount);
        }
    }

    @Test
    @DisplayName("TM-02.1-05 DagSerializeConvert 剥离内存模型与 DAG#build 重建目标 syncObjects")
    void tm02_1_05_shouldStripInlineSchemaOnMongoSerializeAndBuildTargetSyncObjects() {
        // 1. 构建 source DatabaseNode -> TableRenameProcessNode -> target DatabaseNode
        DatabaseNode src = new DatabaseNode();
        src.setId("src-db");
        src.setName("src-db");
        src.setTableNames(new ArrayList<>(List.of("orders", "items")));

        TableRenameProcessNode rename = new TableRenameProcessNode();
        rename.setId("tbl-rename");
        rename.setName("tbl-rename");
        TableRenameTableInfo renameInfo = new TableRenameTableInfo();
        renameInfo.setOriginTableName("orders");
        renameInfo.setPreviousTableName("orders");
        renameInfo.setCurrentTableName("ods_orders");
        rename.setTableNames(new LinkedHashSet<>(List.of(renameInfo)));

        DatabaseNode tgt = new DatabaseNode();
        tgt.setId("tgt-db");
        tgt.setName("tgt-db");
        tgt.setTableNames(new ArrayList<>(List.of("stale_table")));

        Dag rawDag = new Dag();
        rawDag.setNodes(List.of(src, rename, tgt));
        rawDag.setEdges(List.of(new Edge("src-db", "tbl-rename"), new Edge("tbl-rename", "tgt-db")));

        DAG built = DAG.build(rawDag);
        DatabaseNode builtTarget = assertInstanceOf(DatabaseNode.class, built.getNode("tgt-db"));
        assertAll("DAG#build 重建目标 syncObjects 并置空目标 tableNames",
                () -> assertNull(builtTarget.getTableNames(), "目标 DatabaseNode.tableNames 必须被置 null"),
                () -> assertNotNull(builtTarget.getSyncObjects()),
                () -> assertEquals(1, builtTarget.getSyncObjects().size()),
                () -> {
                    SyncObjects so = builtTarget.getSyncObjects().get(0);
                    assertEquals("table", so.getType());
                    assertEquals(List.of("ods_orders", "items"), so.getObjectNames());
                    assertEquals("ods_orders", so.getTableNameRelation().get("orders"));
                    assertEquals("items", so.getTableNameRelation().get("items"));
                }
        );

        // 2. 给节点挂上内存 schema / outputSchema，经 DagSerializeConvert#convert 全部剥离置 null
        Schema dummySchema = new Schema();
        dummySchema.setName("orders");
        Field f = new Field();
        f.setFieldName("id");
        dummySchema.setFields(List.of(f));

        DatabaseNode builtSource = assertInstanceOf(DatabaseNode.class, built.getNode("src-db"));
        builtSource.setSchema(List.of(dummySchema));
        builtSource.setOutputSchema(List.of(dummySchema));
        builtTarget.setSchema(List.of(dummySchema));
        builtTarget.setOutputSchema(List.of(dummySchema));

        Document mongoDoc = new DagSerializeConvert().convert(built);
        assertAll("DagSerializeConvert 写前剥离全部节点 schema/outputSchema",
                () -> assertNull(builtSource.getSchema()),
                () -> assertNull(builtSource.getOutputSchema()),
                () -> assertNull(builtTarget.getSchema()),
                () -> assertNull(builtTarget.getOutputSchema()),
                () -> assertNotNull(mongoDoc.getList("nodes", Document.class)),
                () -> assertTrue(mongoDoc.getList("nodes", Document.class).stream()
                        .noneMatch(d -> d.containsKey("schema") || d.containsKey("outputSchema")))
        );
    }

    @Test
    @DisplayName("TM-02.1-06 UnknownNode 推演模型透传不落库、typesOf 排序去重与 DAG#clone 保真")
    void tm02_1_06_shouldPassThroughUnknownNodeSchemaSortTypesAndPreserveClone() throws Exception {
        // 1. UnknownNode#saveSchema 原样透传且不触发持久化服务调用
        UnknownNode passThroughNode = UnknownNode.fromRawProperties(Map.of(
                "id", "unk-save-1", "type", "dev_z_node", "name", "Z Node",
                "customFlag", true, "extraMap", Map.of("threshold", 42), "extraList", List.of("x", "y")));
        DAGDataService mockService = mock(DAGDataService.class);
        passThroughNode.setService(mockService);

        Schema inputSchema = new Schema();
        inputSchema.setName("orders");
        // 通过同包或子类调用受保护的 saveSchema：这里直接通过反射调用真实 UnknownNode#saveSchema（不 mock 被测类）
        java.lang.reflect.Method saveSchemaMethod = UnknownNode.class.getDeclaredMethod(
                "saveSchema", java.util.Collection.class, String.class, Schema.class, DAG.Options.class);
        saveSchemaMethod.setAccessible(true);
        Schema saved = (Schema) saveSchemaMethod.invoke(passThroughNode, List.of("src-1"), "unk-save-1", inputSchema, new DAG.Options());
        assertSame(inputSchema, saved, "UnknownNode#saveSchema 必须原样返回传入 schema");
        verifyNoInteractions(mockService);

        // 2. UnknownNode.typesOf 按字典序去重返回 TreeSet
        UnknownNode uA1 = UnknownNode.fromRawProperties(Map.of("id", "u1", "type", "alpha_node"));
        UnknownNode uZ = UnknownNode.fromRawProperties(Map.of("id", "u2", "type", "zeta_node"));
        UnknownNode uA2 = UnknownNode.fromRawProperties(Map.of("id", "u3", "type", "alpha_node"));
        UnknownNode uM = UnknownNode.fromRawProperties(Map.of("id", "u4", "type", "mid_node"));
        TableNode normalTable = new TableNode();
        normalTable.setId("t-normal");

        Set<String> sortedTypes = UnknownNode.typesOf(List.of(uZ, normalTable, uA1, uM, uA2));
        assertInstanceOf(TreeSet.class, sortedTypes, "typesOf 必须返回 TreeSet");
        assertEquals(List.of("alpha_node", "mid_node", "zeta_node"), new ArrayList<>(sortedTypes));
        assertTrue(UnknownNode.typesOf(null).isEmpty());

        // 3. 含 UnknownNode 的 DAG#clone() 经 Jackson 往返后扩展属性完整保留
        Dag rawDag = new Dag();
        rawDag.setNodes(List.of(normalTable, passThroughNode));
        rawDag.setEdges(List.of(new Edge("t-normal", "unk-save-1")));
        DAG originalDag = DAG.build(rawDag);

        DAG clonedDag = originalDag.clone();
        UnknownNode clonedUnknown = assertInstanceOf(UnknownNode.class, clonedDag.getNode("unk-save-1"));
        assertAll("DAG#clone 后未知节点全部扩展属性保真",
                () -> assertEquals("dev_z_node", clonedUnknown.getType()),
                () -> assertEquals("Z Node", clonedUnknown.getName()),
                () -> assertEquals(true, clonedUnknown.getUnknownProperties().get("customFlag")),
                () -> assertEquals(Map.of("threshold", 42), clonedUnknown.getUnknownProperties().get("extraMap")),
                () -> assertEquals(List.of("x", "y"), clonedUnknown.getUnknownProperties().get("extraList"))
        );
    }

    private static IllegalStateException unwrapIllegalState(Throwable ex) {
        Throwable cur = ex;
        while (cur != null) {
            if (cur instanceof IllegalStateException ise) {
                return ise;
            }
            cur = cur.getCause();
        }
        return null;
    }
}
