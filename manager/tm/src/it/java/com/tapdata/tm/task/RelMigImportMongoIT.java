package com.tapdata.tm.task;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.JsProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.vo.FieldChangeRule;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.vo.TestRunDto;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.group.Stage9ATm04Support;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.TaskNodeService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.service.batchin.ParseRelMig;
import com.tapdata.tm.task.service.batchin.ParseRelMigFile;
import com.tapdata.tm.task.service.batchin.entity.ParseParam;
import com.tapdata.tm.task.service.batchin.ParseBaseVersionRelMigImpl;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;

import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@Tag("tm-l1")
@DisplayName("TM-04.4 MongoDB Relmig 迁移方案文件导入解析 (L1 真 Mongo)")
class RelMigImportMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private TaskServiceImpl taskService;

    private final List<String> touchedUserIds = new ArrayList<>();

    @BeforeEach
    void setupProfile() {
        seed.forceBuildProfile("DAAS");
    }

    @AfterEach
    void cleanup() {
        for (String uid : touchedUserIds) {
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_TASK, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, TmTestData.COLL_TASK_RECORD, uid);
            Stage9ATm04Support.deleteByUserId(mongoTemplate, Stage9ATm04Support.COLL_METADATA_DEFINITION, uid);
        }
        Stage9ATm04Support.cleanupAuditByUsers(mongoTemplate, touchedUserIds);
        touchedUserIds.clear();
    }

    private UserDetail newAdmin(String tag) {
        UserDetail user = seed.seedAdminUser("ext-rm-" + tag + "-" + Stage9ATm04Support.shortTag());
        touchedUserIds.add(user.getUserId());
        return user;
    }

    private HttpResponse<String> uploadRelmig(
            String token, String fileName, String content, String importMode, String source, String sink, String listtagsJson) {
        Map<String, String> fields = new LinkedHashMap<>();
        fields.put("importMode", importMode != null ? importMode : "import_as_copy");
        fields.put("source", source != null ? source : "");
        fields.put("sink", sink != null ? sink : "");
        if (listtagsJson != null) {
            fields.put("listtags", listtagsJson);
        }
        return httpPostMultipart(
                "/api/Task/batch/import",
                "file",
                fileName,
                Stage9ATm04Support.utf8(content),
                "application/json",
                fields,
                bearerHeaders(token));
    }

    private List<Document> userTasks(UserDetail user) {
        List<Document> list = new ArrayList<>();
        mongoTemplate.getCollection(TmTestData.COLL_TASK)
                .find(new Document("user_id", user.getUserId()).append("is_deleted", new Document("$ne", true)))
                .into(list);
        return list;
    }

    private Map<String, Object> fieldDef(String srcName, String tgtName, boolean isPk, boolean included) {
        return Map.of(
                "source", Map.of("name", srcName, "isPrimaryKey", isPk),
                "target", Map.of("name", tgtName, "included", included));
    }

    private Map<String, Object> singleTableRelmig(String version, String collName, String tablePath, Map<String, Object> calculatedFields, Map<String, Object> fields) {
        Map<String, Object> mapping = new LinkedHashMap<>();
        mapping.put("collectionId", "c1");
        mapping.put("settings", Map.of("type", "NEW_DOCUMENT"));
        mapping.put("fields", fields);
        mapping.put("calculatedFields", calculatedFields != null ? calculatedFields : Map.of());
        Map<String, Object> tables = new LinkedHashMap<>();
        if ("1.3.0".equals(version)) {
            String[] parts = tablePath.split("\\.");
            tables.put("tbl-1", Map.of("path", Map.of(
                    "database", parts.length == 3 ? parts[0] : "db",
                    "schema", parts.length >= 2 ? parts[parts.length - 2] : "dbo",
                    "table", parts[parts.length - 1])));
            mapping.put("table", "tbl-1");
        } else {
            mapping.put("table", tablePath);
        }
        Map<String, Object> content = new LinkedHashMap<>();
        content.put("collections", Map.of("c1", Map.of("name", collName)));
        content.put("mappings", Map.of("m1", mapping));
        if ("1.3.0".equals(version)) {
            content.put("tables", tables);
        }
        content.put("relationships", Map.of("collections", Map.of(), "mappings", Map.of()));
        return Map.of(
                "version", version,
                "project", Map.of("content", content),
                "schema", Map.of("full", Map.of("databases", Map.of())));
    }

    private Map<String, Object> masterDetailRelmig(
            String childType, String childEmbeddedPath, String grandChildEmbeddedPath,
            boolean excludePkAndFk, boolean reverseFkOnParent) {
        Map<String, Object> parentFields = new LinkedHashMap<>();
        parentFields.put("id", fieldDef("id", "orderId", true, !excludePkAndFk));
        parentFields.put("customer_id", fieldDef("customer_id", "customerId", false, !excludePkAndFk));
        parentFields.put("amount", fieldDef("amount", "totalAmount", false, true));

        Map<String, Object> childFields = new LinkedHashMap<>();
        childFields.put("item_id", fieldDef("item_id", "itemId", true, !excludePkAndFk));
        childFields.put("order_id", fieldDef("order_id", "orderRefId", false, !excludePkAndFk));
        childFields.put("qty", fieldDef("qty", "quantity", false, true));

        Map<String, Object> grandFields = new LinkedHashMap<>();
        grandFields.put("detail_id", fieldDef("detail_id", "detailId", true, true));
        grandFields.put("item_id", fieldDef("item_id", "itemRefId", false, true));
        grandFields.put("note", fieldDef("note", "remark", false, true));

        Map<String, Object> parentCols = new LinkedHashMap<>();
        if (reverseFkOnParent) {
            parentCols.put("customer_id", Map.of("foreignKey", Map.of("table", "items", "column", "order_id")));
        }
        parentCols.put("id", Map.of());

        Map<String, Object> childCols = new LinkedHashMap<>();
        childCols.put("item_id", Map.of());
        if (!reverseFkOnParent) {
            childCols.put("order_id", Map.of("foreignKey", Map.of("table", "orders", "column", "id")));
        }

        Map<String, Object> grandCols = Map.of(
                "detail_id", Map.of(),
                "item_id", Map.of("foreignKey", Map.of("table", "items", "column", "item_id")));

        Map<String, Object> schemaTables = Map.of(
                "orders", Map.of("columns", parentCols),
                "items", Map.of("columns", childCols),
                "item_details", Map.of("columns", grandCols));

        Map<String, Object> mappings = new LinkedHashMap<>();
        mappings.put("m-parent", Map.of(
                "collectionId", "c-orders",
                "table", "app.dbo.orders",
                "settings", Map.of("type", "NEW_DOCUMENT"),
                "fields", parentFields,
                "calculatedFields", Map.of()));
        mappings.put("m-child", Map.of(
                "collectionId", "c-orders",
                "table", "app.dbo.items",
                "settings", Map.of("type", childType, "embeddedPath", childEmbeddedPath),
                "fields", childFields,
                "calculatedFields", Map.of()));
        Map<String, Object> relMappings = new LinkedHashMap<>();
        relMappings.put("m-parent", Map.of("children", List.of("m-child")));
        if (grandChildEmbeddedPath != null) {
            mappings.put("m-grand", Map.of(
                    "collectionId", "c-orders",
                    "table", "app.dbo.item_details",
                    "settings", Map.of("type", "EMBEDDED_DOCUMENT", "embeddedPath", grandChildEmbeddedPath),
                    "fields", grandFields,
                    "calculatedFields", Map.of()));
            relMappings.put("m-child", Map.of("children", List.of("m-grand")));
            relMappings.put("m-grand", Map.of("children", List.of()));
        } else {
            relMappings.put("m-child", Map.of("children", List.of()));
        }

        return Map.of(
                "version", "1.2.0",
                "project", Map.of("content", Map.of(
                        "collections", Map.of("c-orders", Map.of("name", "orders_merged")),
                        "mappings", mappings,
                        "relationships", Map.of(
                                "collections", Map.of("c-orders", Map.of("mappings", new ArrayList<>(mappings.keySet()))),
                                "mappings", relMappings))),
                "schema", Map.of("full", Map.of("databases", Map.of("app", Map.of("schemas", Map.of("dbo", Map.of("tables", schemaTables)))))));
    }

    @SuppressWarnings("unchecked")
    private List<TaskDto> parseRelmig(String fileName, String content, String source, String sink, UserDetail user) {
        ParseParam param = new ParseParam()
                .withMultipartFile(Stage9ATm04Support.multipart("file", fileName, "application/json", Stage9ATm04Support.utf8(content)))
                .withSource(source)
                .withSink(sink)
                .withUser(user);
        ParseRelMig<TaskDto> parser = (ParseRelMig<TaskDto>) ParseRelMig.redirect(param);
        return parser.parse();
    }

    @Test
    @DisplayName("TM-04.4-01 v1.2.0 单表 1/2/3 段点分路径解析生成 sync DAG 与 HTTP 导入 Task.RepeatName 缺陷")
    void shouldParseV12SingleTableWithMultiSegmentPaths() {
        UserDetail admin = newAdmin("04401");
        String token = seed.seedAccessToken(admin);
        ObjectId tagId = Stage9ATm04Support.seedTagDefinition(seed, "rm-tag-04401", List.of("task"), admin);
        String srcId = new ObjectId().toHexString();
        String sinkId = new ObjectId().toHexString();

        for (String tablePath : List.of("orders_1", "dbo.orders_2", "app.dbo.orders_3")) {
            String collName = "coll_" + tablePath.replace(".", "_");
            Map<String, Object> fields = Map.of(
                    "id", fieldDef("id", "orderId", true, true),
                    "name", fieldDef("name", "orderName", false, true));
            String json = Stage9ATm04Support.toJson(singleTableRelmig("1.2.0", collName, tablePath, Map.of(), fields));
            List<TaskDto> parsed = parseRelmig(collName + ".relmig", json, srcId, sinkId, admin);
            assertEquals(1, parsed.size());
            TaskDto dto = parsed.get(0);
            assertAll(
                    () -> assertEquals("sync", dto.getSyncType()),
                    () -> assertEquals("initial_sync+cdc", dto.getType()),
                    () -> assertEquals("edit", dto.getStatus()),
                    () -> assertNotNull(dto.getTransformTaskId()),
                    () -> assertEquals(3, dto.getDag().getNodes().size(), "应为 source -> field_rename -> target 三节点"),
                    () -> assertTrue(dto.getDag().getNodes().stream().noneMatch(n -> n instanceof MergeTableNode)),
                    () -> assertTrue(dto.getDag().getNodes().stream().anyMatch(n -> n instanceof FieldRenameProcessorNode)));
            TableNode sourceNode = (TableNode) dto.getDag().getSources().get(0);
            TableNode targetNode = (TableNode) dto.getDag().getTargets().get(0);
            String expectedTable = tablePath.contains(".")
                    ? tablePath.substring(tablePath.lastIndexOf('.') + 1)
                    : tablePath;
            assertEquals(expectedTable, sourceNode.getTableName());
            assertEquals(srcId, sourceNode.getConnectionId());
            assertEquals(sinkId, targetNode.getConnectionId());
            assertEquals("keepData", targetNode.getExistDataProcessMode());
            assertEquals(List.of("orderId"), targetNode.getUpdateConditionFields());
        }

        // 端到端 HTTP 导入合法 .relmig：因 ParseRelMigFile 赋 UUID 被 ObjectIdDeserialize 丢为 null，
        // handleImportAsCopyMode -> importEntity -> confirmById -> checkTask 查不到自身走 create 必撞 Task.RepeatName
        String sampleJson = Stage9ATm04Support.toJson(singleTableRelmig(
                "1.2.0", "coll_http_04401", "app.dbo.orders", Map.of(),
                Map.of("id", fieldDef("id", "orderId", true, true))));
        HttpResponse<String> httpResp = uploadRelmig(
                token, "http.relmig", sampleJson, "import_as_copy", srcId, sinkId, "[\"" + tagId.toHexString() + "\"]");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#23/TM-DEF-144",
                "ParseRelMigFile 生成 UUID 作为 task.id 被 ObjectIdDeserialize 转为 null，importEntity 后 confirmById->checkTask 查不到刚插入任务走 create 撞 Task.RepeatName",
                "Task.RepeatName",
                () -> Stage9ATm04Support.assertHttpOk(httpResp, "HTTP 导入 .relmig 预期成功"));
    }

    @Test
    @DisplayName("TM-04.4-02 v1.3.0 按 content.tables[id].path 解析多集合生成独立任务并 UUID 重映射")
    void shouldParseV13MultiCollectionsAndRemapIds() {
        UserDetail admin = newAdmin("04402");
        String srcId = new ObjectId().toHexString();
        String sinkId = new ObjectId().toHexString();

        Map<String, Object> relmig = Map.of(
                "version", "1.3.0",
                "project", Map.of("content", Map.of(
                        "collections", Map.of(
                                "rm-coll-a", Map.of("name", "v13_orders"),
                                "rm-coll-b", Map.of("name", "v13_users")),
                        "tables", Map.of(
                                "rm-tbl-a", Map.of("path", Map.of("database", "db1", "schema", "s1", "table", "orders")),
                                "rm-tbl-b", Map.of("path", Map.of("database", "db1", "schema", "s1", "table", "users"))),
                        "mappings", Map.of(
                                "rm-map-a", Map.of(
                                        "collectionId", "rm-coll-a",
                                        "table", "rm-tbl-a",
                                        "settings", Map.of("type", "NEW_DOCUMENT"),
                                        "fields", Map.of("id", fieldDef("id", "oid", true, true)),
                                        "calculatedFields", Map.of()),
                                "rm-map-b", Map.of(
                                        "collectionId", "rm-coll-b",
                                        "table", "rm-tbl-b",
                                        "settings", Map.of("type", "NEW_DOCUMENT"),
                                        "fields", Map.of("uid", fieldDef("uid", "userId", true, true)),
                                        "calculatedFields", Map.of())),
                        "relationships", Map.of("collections", Map.of(), "mappings", Map.of()))),
                "schema", Map.of("full", Map.of("databases", Map.of())));

        List<TaskDto> tasks = parseRelmig("v13.relmig", Stage9ATm04Support.toJson(relmig), srcId, sinkId, admin);
        assertEquals(2, tasks.size());
        java.util.Set<String> sourceTableNames = new java.util.HashSet<>();
        for (TaskDto dto : tasks) {
            sourceTableNames.add(((TableNode) dto.getDag().getSources().get(0)).getTableName());
            String joinedNodeIds = dto.getDag().getNodes().stream().map(Node::getId).reduce("", (a, b) -> a + "," + b);
            assertFalse(joinedNodeIds.contains("rm-coll-"), "原 RM 集合 ID 应替换为 UUID");
            assertFalse(joinedNodeIds.contains("rm-map-"), "原 RM 映射 ID 应替换为 UUID");
        }
        assertEquals(java.util.Set.of("orders", "users"), sourceTableNames);
    }

    @Test
    @DisplayName("TM-04.4-03 主从 EMBEDDED_DOCUMENT 多级嵌套（空/非空 embeddedPath）与双向外键 JoinKeys")
    void shouldBuildNestedEmbeddedDocumentMergeAndBidirectionalJoinKeys() {
        UserDetail admin = newAdmin("04403");

        String json1 = Stage9ATm04Support.toJson(masterDetailRelmig("EMBEDDED_DOCUMENT", "itemObj", "detailObj", false, false));
        TaskDto t1 = parseRelmig("nested1.relmig", json1, "src", "sink", admin).get(0);
        MergeTableNode merge1 = t1.getDag().getNodes().stream()
                .filter(MergeTableNode.class::isInstance).map(MergeTableNode.class::cast).findFirst().orElseThrow();
        assertEquals("main_table_first", merge1.getMergeMode());
        MergeTableProperties root1 = merge1.getMergeProperties().get(0);
        assertEquals("updateOrInsert", root1.getMergeType().name());
        assertEquals("", root1.getTargetPath());
        MergeTableProperties child1 = root1.getChildren().get(0);
        assertEquals("updateWrite", child1.getMergeType().name());
        assertEquals("itemObj", child1.getTargetPath());
        assertEquals("orderRefId", child1.getJoinKeys().get(0).get("source"));
        assertEquals("orderId", child1.getJoinKeys().get(0).get("target"));
        MergeTableProperties grand1 = child1.getChildren().get(0);
        assertEquals("itemObj.detailObj", grand1.getTargetPath());
        assertEquals("itemRefId", grand1.getJoinKeys().get(0).get("source"));
        assertEquals("itemObj.itemId", grand1.getJoinKeys().get(0).get("target"));

        String json2 = Stage9ATm04Support.toJson(masterDetailRelmig("EMBEDDED_DOCUMENT", "itemObj", "", false, true));
        TaskDto t2 = parseRelmig("nested2.relmig", json2, "src", "sink", admin).get(0);
        MergeTableNode merge2 = t2.getDag().getNodes().stream()
                .filter(MergeTableNode.class::isInstance).map(MergeTableNode.class::cast).findFirst().orElseThrow();
        MergeTableProperties child2 = merge2.getMergeProperties().get(0).getChildren().get(0);
        assertEquals("orderRefId", child2.getJoinKeys().get(0).get("source"));
        assertEquals("customerId", child2.getJoinKeys().get(0).get("target"));
        assertEquals("itemObj", child2.getChildren().get(0).getTargetPath(), "子层 embeddedPath 为空时应回落父 targetPath");
    }

    @Test
    @DisplayName("TM-04.4-04 主从 EMBEDDED_DOCUMENT_ARRAY 生成 updateIntoArray 与改名后主键 arrayKeys（含 null target 安全忽略）")
    void shouldBuildEmbeddedDocumentArrayWithRenamedArrayKeys() {
        UserDetail admin = newAdmin("04404");
        String json = Stage9ATm04Support.toJson(masterDetailRelmig("EMBEDDED_DOCUMENT_ARRAY", "itemsArr", null, false, false));
        TaskDto dto = parseRelmig("arr.relmig", json, "src", "sink", admin).get(0);
        MergeTableNode merge = dto.getDag().getNodes().stream()
                .filter(MergeTableNode.class::isInstance).map(MergeTableNode.class::cast).findFirst().orElseThrow();
        MergeTableProperties child = merge.getMergeProperties().get(0).getChildren().get(0);
        assertEquals("updateIntoArray", child.getMergeType().name());
        assertEquals("itemsArr", child.getTargetPath());
        assertEquals(List.of("itemId"), child.getArrayKeys());
        long incomingEdges = dto.getDag().getEdges().stream().map(Edge::getTarget).filter(merge.getId()::equals).count();
        assertEquals(2L, incomingEdges, "源主表与子表分支均应汇入 merge 节点");

        // 直接验证 scanAllFieldKeys 对 target==null 主键的安全忽略（注：端到端 getNewNameMap:522 对 target.name==null 无空防护）
        ParseParam param = new ParseParam().withUser(admin);
        param.setRelMigInfo(Map.of("version", "1.2.0", "project", Map.of("content", Map.of()), "schema", Map.of()));
        ParseBaseVersionRelMigImpl parser = new ParseBaseVersionRelMigImpl(param);
        Map<String, Object> childNode = new LinkedHashMap<>();
        Map<String, Object> nullTargetMap = new LinkedHashMap<>();
        nullTargetMap.put("target", null);
        parser.scanAllFieldKeys(
                Map.of("item_id", Map.of("target", "itemId"), "null_pk", nullTargetMap),
                childNode,
                Map.of(
                        "item_id", Map.of("source", Map.of("name", "item_id", "isPrimaryKey", true)),
                        "null_pk", Map.of("source", Map.of("name", "null_pk", "isPrimaryKey", true))));
        assertEquals(List.of("itemId"), childNode.get("arrayKeys"));
    }

    @Test
    @DisplayName("TM-04.4-05 合表场景排除删除的主键与 JoinKey 自动从 deleteOperations 转入 renameOperations")
    void shouldPreserveExcludedPrimaryAndJoinKeysInMergeTasks() {
        UserDetail admin = newAdmin("04405");
        String json = Stage9ATm04Support.toJson(masterDetailRelmig("EMBEDDED_DOCUMENT_ARRAY", "itemsArr", null, true, false));
        TaskDto dto = parseRelmig("preserve-keys.relmig", json, "src", "sink", admin).get(0);
        for (Node<?> node : dto.getDag().getNodes()) {
            if (node instanceof FieldAddDelProcessorNode delNode && delNode.getOperations() != null) {
                for (FieldProcessorNode.Operation op : delNode.getOperations()) {
                    assertNotEquals("id", op.getField(), "主键 id 不得留在 deleteOperations");
                    assertNotEquals("item_id", op.getField(), "子表主键 item_id 不得留在 deleteOperations");
                    assertNotEquals("order_id", op.getField(), "外键 order_id 不得留在 deleteOperations");
                }
            }
        }
        boolean hasRenamedOrderId = dto.getDag().getNodes().stream()
                .filter(FieldRenameProcessorNode.class::isInstance)
                .map(FieldRenameProcessorNode.class::cast)
                .flatMap(n -> n.getOperations().stream())
                .anyMatch(op -> "order_id".equals(op.getField()) && "orderRefId".equals(op.getOperand()));
        assertTrue(hasRenamedOrderId, "被排除的 JoinKey 应自动转入 renameOperations");
    }

    @Test
    @DisplayName("TM-04.4-06 calculatedFields 生成 js_processor 并触发 testRunJsNodeRPC(version=3L, rows=1)")
    void shouldGenerateJsProcessorAndInvokeTestRunRpc() throws Exception {
        UserDetail admin = newAdmin("04406");
        TaskNodeService mockNodeService = mock(TaskNodeService.class);
        when(mockNodeService.testRunJsNodeRPC(any(), any(), eq(1))).thenReturn(Map.of());

        try (AutoCloseable ignored = Stage9ATm04Support.replaceField(taskService, "taskNodeService", mockNodeService)) {
            Map<String, Object> calc = Map.of("calc-1", Map.of(
                    "name", "fullName",
                    "expression", "columns[\"first\"] + ' ' + columns[\"last\"]"));
            String withJs = Stage9ATm04Support.toJson(singleTableRelmig(
                    "1.2.0", "with_js", "app.dbo.people", calc,
                    Map.of("id", fieldDef("id", "id", true, true))));
            TaskDto withJsDto = parseRelmig("with_js.relmig", withJs, "s", "t", admin).get(0);
            withJsDto.setId(new ObjectId());
            JsProcessorNode jsNode = withJsDto.getDag().getNodes().stream()
                    .filter(JsProcessorNode.class::isInstance).map(JsProcessorNode.class::cast).findFirst().orElseThrow();
            assertEquals(1, jsNode.getJsType());
            assertTrue(jsNode.getScript().contains("function process(record)"));
            assertTrue(jsNode.getScript().contains("record[\"first\"]"));
            assertFalse(jsNode.getScript().contains("columns["));

            taskService.checkJsProcessorTestRun(admin, List.of(withJsDto));
            ArgumentCaptor<TestRunDto> captor = ArgumentCaptor.forClass(TestRunDto.class);
            verify(mockNodeService, times(1)).testRunJsNodeRPC(captor.capture(), any(UserDetail.class), eq(1));
            assertEquals(3L, captor.getValue().getVersion());
            assertEquals(1, captor.getValue().getRows());

            String noJs = Stage9ATm04Support.toJson(singleTableRelmig(
                    "1.2.0", "no_js", "app.dbo.plain", Map.of(),
                    Map.of("id", fieldDef("id", "id", true, true))));
            TaskDto noJsDto = parseRelmig("no_js.relmig", noJs, "s", "t", admin).get(0);
            assertTrue(noJsDto.getDag().getNodes().stream().noneMatch(JsProcessorNode.class::isInstance));
        }
    }

    @Test
    @DisplayName("TM-04.4-07 objectArrayAsNormalArray 原始类型数组脚本生成与缺 NEW_DOCUMENT 安全跳过")
    void shouldGeneratePrimitiveArrayScriptAndSkipMissingNewDocumentRoot() {
        UserDetail admin = newAdmin("04407");
        ParseParam param = new ParseParam().withUser(admin);
        param.setRelMigInfo(Map.of("version", "1.2.0", "project", Map.of("content", Map.of()), "schema", Map.of()));
        ParseBaseVersionRelMigImpl parser = new ParseBaseVersionRelMigImpl(param);

        StringBuilder sb = new StringBuilder();
        Map<String, Object> mappingOn = Map.of("settings", Map.of("primitive", true, "embeddedPath", "tags"));
        Map<String, Object> includedFields = Map.of("f1", fieldDef("tagName", "tagName", false, true));
        parser.objectArrayAsNormalArray(sb, mappingOn, includedFields);
        assertTrue(sb.toString().contains("let newArr_tags = [];"));
        assertTrue(sb.toString().contains("record[\"tags\"] = newArr_tags;"));

        StringBuilder sbOff = new StringBuilder();
        parser.objectArrayAsNormalArray(sbOff, Map.of("settings", Map.of("primitive", false, "embeddedPath", "tags")), includedFields);
        assertEquals("", sbOff.toString());

        StringBuilder sbExcluded = new StringBuilder();
        parser.objectArrayAsNormalArray(sbExcluded, mappingOn, Map.of("f1", fieldDef("tagName", "tagName", false, false)));
        assertEquals("", sbExcluded.toString());

        String token = seed.seedAccessToken(admin);
        Map<String, Object> noRoot = Map.of(
                "version", "1.2.0",
                "project", Map.of("content", Map.of(
                        "collections", Map.of("c1", Map.of("name", "orphan_coll")),
                        "mappings", Map.of("m1", Map.of(
                                "collectionId", "c1",
                                "table", "app.dbo.sub_only",
                                "settings", Map.of("type", "EMBEDDED_DOCUMENT", "embeddedPath", "sub"),
                                "fields", Map.of("id", fieldDef("id", "id", true, true)),
                                "calculatedFields", Map.of())),
                        "relationships", Map.of("collections", Map.of(), "mappings", Map.of()))),
                "schema", Map.of("full", Map.of("databases", Map.of())));
        Stage9ATm04Support.assertHttpOk(
                uploadRelmig(token, "no-root.relmig", Stage9ATm04Support.toJson(noRoot), "import_as_copy", "s", "t", null),
                "缺 NEW_DOCUMENT 根节点");
        assertTrue(userTasks(admin).isEmpty(), "缺 NEW_DOCUMENT 根节点时不应写入残缺任务");
    }

    @Test
    @DisplayName("TM-04.4-08 .relmig 重复导入模式（import_as_copy / replace / dont_import）与租户隔离")
    void shouldHandleDuplicateRelmigModesTenantIsolationAndExposeDontImportFallback() {
        UserDetail tenantA = newAdmin("04408-a");
        UserDetail tenantB = newAdmin("04408-b");

        String content = Stage9ATm04Support.toJson(singleTableRelmig(
                "1.2.0", "rm_dup_task", "app.dbo.orders", Map.of(),
                Map.of("id", fieldDef("id", "orderId", true, true))));
        TaskDto first = parseRelmig("dup.relmig", content, "s", "t", tenantA).get(0);
        first.setId(new ObjectId());
        taskService.batchImport(List.of(first), tenantA, com.tapdata.tm.commons.task.dto.ImportModeEnum.IMPORT_AS_COPY,
                List.of(), Map.of(), new HashMap<>(), new HashMap<>(), List.of());
        ObjectId firstTaskId = userTasks(tenantA).get(0).getObjectId("_id");

        TaskDto copy = parseRelmig("dup.relmig", content, "s", "t", tenantA).get(0);
        copy.setId(new ObjectId());
        taskService.batchImport(List.of(copy), tenantA, com.tapdata.tm.commons.task.dto.ImportModeEnum.IMPORT_AS_COPY,
                List.of(), Map.of(), new HashMap<>(), new HashMap<>(), List.of());
        assertEquals(2, userTasks(tenantA).size());

        TaskDto replace = parseRelmig("dup.relmig", content, "s2", "t2", tenantA).get(0);
        replace.setId(new ObjectId());
        taskService.batchImport(List.of(replace), tenantA, com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE,
                List.of(), Map.of(), new HashMap<>(), new HashMap<>(), List.of());
        assertEquals(2, userTasks(tenantA).size());
        TaskDto replaced = taskService.findById(firstTaskId, tenantA);
        assertEquals("s2", ((TableNode) replaced.getDag().getSources().get(0)).getConnectionId());

        TaskDto tenantBDto = parseRelmig("dup.relmig", content, "sb", "tb", tenantB).get(0);
        tenantBDto.setId(new ObjectId());
        taskService.batchImport(List.of(tenantBDto), tenantB, com.tapdata.tm.commons.task.dto.ImportModeEnum.REPLACE,
                List.of(), Map.of(), new HashMap<>(), new HashMap<>(), List.of());
        assertEquals("s2", ((TableNode) taskService.findById(firstTaskId, tenantA).getDag().getSources().get(0)).getConnectionId(),
                "租户 B 导入不得污染租户 A 任务");
        assertEquals(1, userTasks(tenantB).size());

        int beforeDontImport = userTasks(tenantA).size();
        TaskDto dontImportDto = parseRelmig("dup.relmig", content, "s3", "t3", tenantA).get(0);
        dontImportDto.setId(new ObjectId());
        taskService.batchImport(List.of(dontImportDto), tenantA,
                com.tapdata.tm.commons.task.dto.ImportModeEnum.fromValue("dont_import"),
                List.of(), Map.of(), new HashMap<>(), new HashMap<>(), List.of());
        int afterDontImport = userTasks(tenantA).size();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#23/TM-DEF-149",
                "ImportModeEnum 缺少 dont_import，fromValue 静默回落为 IMPORT_AS_COPY 导致新建副本任务",
                "expected: <" + beforeDontImport + "> but was: <" + (beforeDontImport + 1) + ">",
                () -> assertEquals(beforeDontImport, afterDontImport));
    }

    @Test
    @DisplayName("TM-04.4-09 未知或缺失版本号 .relmig 抛 relMig.parse.unSupport 且零落库")
    void shouldRejectUnsupportedOrMissingRelmigVersion() {
        UserDetail admin = newAdmin("04409");
        String token = seed.seedAccessToken(admin);

        for (String payload : List.of(
                "{\"version\":\"2.0.0\"}",
                "{\"version\":\"1.1.0\"}",
                "{\"project\":{}}")) {
            HttpResponse<String> resp = uploadRelmig(token, "bad-ver.relmig", payload, "import_as_copy", "s", "t", null);
            assertEquals("relMig.parse.unSupport", Stage9ATm04Support.extractCode(resp), "payload=" + payload);
            assertTrue(resp.body().contains("1.2.0") && resp.body().contains("1.3.0"), "应回显支持版本清单: " + resp.body());
        }
        assertTrue(userTasks(admin).isEmpty());
    }

    @Test
    @DisplayName("TM-04.4-10 损坏/非 JSON/结构破损 .relmig 抛 relMig.parse.failed 与非 .relmig 后缀零写入")
    void shouldRejectCorruptRelmigAndIgnoreUnsupportedSuffix() {
        UserDetail admin = newAdmin("04410");
        String token = seed.seedAccessToken(admin);

        for (String badBody : List.of("", "{not-json")) {
            HttpResponse<String> resp = uploadRelmig(token, "corrupt.relmig", badBody, "import_as_copy", "s", "t", null);
            assertEquals("relMig.parse.failed", Stage9ATm04Support.extractCode(resp), "body=" + badBody);
        }

        // 合法 JSON 但映射字段 target 缺 name -> ParseBaseVersionRelMigImpl#parse catch 包装为 relMig.parse.failed
        String brokenMapping = Stage9ATm04Support.toJson(singleTableRelmig(
                "1.2.0", "broken_map", "app.dbo.orders", Map.of(),
                Map.of("id", Map.of("source", Map.of("name", "id", "isPrimaryKey", true), "target", Map.of("included", true)))));
        HttpResponse<String> brokenMapResp = uploadRelmig(token, "broken-map.relmig", brokenMapping, "import_as_copy", "s", "t", null);
        assertEquals("relMig.parse.failed", Stage9ATm04Support.extractCode(brokenMapResp));
        assertTrue(userTasks(admin).isEmpty());

        // ParseRelMigFile#parseMap 对非 Map 字段容忍返回空 Map，合法 JSON 但 project 结构破损返回 ok 且零写入
        HttpResponse<String> brokenProjectResp = uploadRelmig(
                token, "broken-proj.relmig", "{\"version\":\"1.2.0\",\"project\":\"broken\"}", "import_as_copy", "s", "t", null);
        Stage9ATm04Support.assertHttpOk(brokenProjectResp, "project 非 Map 时 parseMap 容错空返回");

        HttpResponse<String> ignoredResp = uploadRelmig(
                token, "notes.txt", "{\"version\":\"1.2.0\"}", "import_as_copy", "s", "t", null);
        Stage9ATm04Support.assertHttpOk(ignoredResp, "非 relmig/json.gz 后缀应忽略");
        assertTrue(userTasks(admin).isEmpty());
    }
}
