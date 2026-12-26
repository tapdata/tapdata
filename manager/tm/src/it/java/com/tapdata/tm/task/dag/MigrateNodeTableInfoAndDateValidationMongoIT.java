package com.tapdata.tm.task.dag;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MigrateDateProcessorNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.DateNodeService;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.TmMongoL1;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.test.web.servlet.MvcResult;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * TM-02.4（tapdata/tapdata-baseit#10，PR 必跑，L1 真 Mongo 2 条原子用例）：
 * 迁移字段编辑节点 getNodeTableInfo 按表名/子串搜索严格去重（TAP-12572），
 * 以及 DateNodeServiceImpl#checkTaskDateNode 迁移日期非法类型拒收与放行边界。
 */
@TmMongoL1
@Tag(ItTags.PR_REQUIRED)
@DisplayName("TM-02.4 getNodeTableInfo 搜索去重与迁移日期节点校验（L1 真 Mongo）")
class MigrateNodeTableInfoAndDateValidationMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private DateNodeService dateNodeService;

    private MultiTenantAuthFixture.Identity adminId;

    @BeforeEach
    void setUpUser() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm024-" + new ObjectId().toHexString().substring(16));
    }

    // ==================== TM-01-12 ====================

    @Test
    @DisplayName("TM-01-12 迁移字段编辑节点 getNodeTableInfo 按无条件/子串/精确表名搜索严格去重（TAP-12572）")
    void tm01_12_getNodeTableInfoShouldDeduplicateAcrossSearchModes() throws Exception {
        ObjectId srcConnId = seed.seedConnection(seed.uniqueName("g82-src"), "Mysql", "mysql-g82", Map.of(), adminId.user());
        ObjectId tgtConnId = seed.seedConnection(seed.uniqueName("g82-tgt"), "Mysql", "mysql-g82", Map.of(), adminId.user());

        List<String> sourceTables = Arrays.asList("orders", "orders_archive", "customers");
        for (String table : sourceTables) {
            seedPhysicalSourceMetadata(srcConnId, table);
        }

        // 构造含 TableRenameProcessNode + MigrateFieldRenameProcessorNode 的完整迁移 DAG
        String srcNodeId = "src-" + shortId();
        String renameNodeId = "tr-" + shortId();
        String fieldEditNodeId = "fe-" + shortId();
        String tgtNodeId = "tgt-" + shortId();

        Document srcNode = new Document("id", srcNodeId)
                .append("type", "database")
                .append("name", "src-db")
                .append("connectionId", srcConnId.toHexString())
                .append("databaseType", "Mysql")
                .append("migrateTableSelectType", "custom")
                .append("tableNames", sourceTables);
        Document tableRenameNode = new Document("id", renameNodeId)
                .append("type", "table_rename_processor")
                .append("name", "table-rename")
                .append("prefix", "ods_");
        Document fieldEditNode = new Document("id", fieldEditNodeId)
                .append("type", "migrate_field_rename_processor")
                .append("name", "field-edit");
        Document tgtNode = new Document("id", tgtNodeId)
                .append("type", "database")
                .append("name", "tgt-db")
                .append("connectionId", tgtConnId.toHexString())
                .append("databaseType", "Mysql");

        Document dagDoc = new Document("nodes", Arrays.asList(srcNode, tableRenameNode, fieldEditNode, tgtNode))
                .append("edges", Arrays.asList(
                        new Document("source", srcNodeId).append("target", renameNodeId),
                        new Document("source", renameNodeId).append("target", fieldEditNodeId),
                        new Document("source", fieldEditNodeId).append("target", tgtNodeId)
                ));

        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm0112-dedup"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", true)
                .append("dag", dagDoc)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));

        // 为字段编辑节点播种已推演逻辑表元数据
        for (String table : sourceTables) {
            seedNodeVirtualMetadata(taskId, fieldEditNodeId, srcConnId, table, "ods_" + table);
        }

        // 1. 无 searchTable：返回全部 3 张表，每表严格 1 条无重复
        List<String> allTables = queryNodeTableNames(taskId, fieldEditNodeId, null);
        assertEquals(3, allTables.size(), "无 searchTable 应返回 3 条记录: " + allTables);
        assertEquals(Set.of("orders", "orders_archive", "customers"), new HashSet<>(allTables));

        // 2. 子串搜索 "orders"（大小写不敏感）：严格命中 orders 与 orders_archive，各 1 条无重复
        List<String> subTables = queryNodeTableNames(taskId, fieldEditNodeId, "ORDERS");
        assertEquals(2, subTables.size(), "子串搜索 ORDERS 应严格返回 2 条无重复: " + subTables);
        assertEquals(Set.of("orders", "orders_archive"), new HashSet<>(subTables));

        // 3. 精确表名搜索 "ods_customers" 与 "ods_orders_archive"（TAP-12572 核心回归点：绝不重复注入 searchTable 本身）
        List<String> exactCustomers = queryNodeTableNames(taskId, fieldEditNodeId, "ods_customers");
        assertEquals(Collections.singletonList("customers"), exactCustomers,
                "精确搜索改名后表名 ods_customers 必须严格仅返回 1 条无重复: " + exactCustomers);
        List<String> exactArchive = queryNodeTableNames(taskId, fieldEditNodeId, "ods_orders_archive");
        assertEquals(Collections.singletonList("orders_archive"), exactArchive,
                "精确搜索改名后表名 ods_orders_archive 必须严格仅返回 1 条无重复: " + exactArchive);

        // 4. 不含 TableRename 的任务精确搜索原表名 "customers"：严格 1 条无重复；不命中关键词返回空列表
        ObjectId plainTaskId = seedPlainFieldEditTask(srcConnId, tgtConnId, sourceTables);
        String plainFieldNodeId = "plain-fe";
        for (String table : sourceTables) {
            seedNodeVirtualMetadata(plainTaskId, plainFieldNodeId, srcConnId, table, table);
        }
        assertEquals(Collections.singletonList("customers"),
                queryNodeTableNames(plainTaskId, plainFieldNodeId, "customers"),
                "无表改名节点精确搜索 customers 必须严格返回 1 条无重复");
        assertTrue(queryNodeTableNames(plainTaskId, plainFieldNodeId, "non_existent_table_xyz").isEmpty(),
                "无匹配关键词必须返回空列表而不报错");
    }

    // ==================== TM-02.4-15 ====================

    @Test
    @DisplayName("TM-02.4-15 DateNodeServiceImpl#checkTaskDateNode 迁移日期非法类型拒收与合法/非迁移放行")
    void tm02_4_15_checkTaskDateNodeRejectsInvalidTypesAndAllowsValidOrNonMigrate() {
        String dbType = "MysqlDateCheck_" + shortId();
        String pdkHash = "pdk-date-" + shortId();
        String expressionJson = """
                {
                  "DATETIME": {"to": "TapDateTime"},
                  "TIMESTAMP": {"to": "TapDateTime"},
                  "DATE": {"to": "TapDate"}
                }
                """;
        ObjectId dbTypeId = seed.seedDatabaseType("mysql-date-" + shortId(), pdkHash, dbType, expressionJson);
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", dbTypeId), new Document("$set", new Document("scope", "public")));
        seed.evictAllCaches();
        ObjectId validConnId = seed.seedConnection(seed.uniqueName("date-valid-src"), dbType, pdkHash, Map.of(), adminId.user());
        ObjectId tgtConnId = seed.seedConnection(seed.uniqueName("date-tgt"), dbType, pdkHash, Map.of(), adminId.user());

        // 1. syncType=migrate 且包含源连接 expression 映射中不存在的类型 -> 抛 BizException("Task.DateProcessConfigInvalid")
        TaskDto invalidTask = buildMigrateDateTask(validConnId.toHexString(), tgtConnId.toHexString(),
                Arrays.asList("DATETIME", "ILLEGAL_DATE_TYPE"));
        BizException ex = assertThrows(BizException.class,
                () -> dateNodeService.checkTaskDateNode(invalidTask, adminId.user()));
        assertEquals("Task.DateProcessConfigInvalid", ex.getErrorCode());

        // 2. syncType=migrate 且全部类型均存在于 expression 映射 -> 放行不抛异常
        TaskDto validTask = buildMigrateDateTask(validConnId.toHexString(), tgtConnId.toHexString(),
                Arrays.asList("DATETIME", "TIMESTAMP"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(validTask, adminId.user()));

        // 3. syncType=sync -> 即使配置非法类型也直接放行
        TaskDto syncTask = new TaskDto();
        syncTask.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        TableNode syncSrc = new TableNode();
        syncSrc.setId("s1");
        syncSrc.setConnectionId(validConnId.toHexString());
        syncSrc.setTableName("t1");
        MigrateDateProcessorNode syncDate = new MigrateDateProcessorNode();
        syncDate.setId("d1");
        syncDate.setDataTypes(Collections.singletonList("ILLEGAL_DATE_TYPE"));
        Dag syncRaw = new Dag();
        syncRaw.setNodes(Arrays.asList(syncSrc, syncDate));
        syncRaw.setEdges(Collections.singletonList(new Edge("s1", "d1")));
        syncTask.setDag(DAG.build(syncRaw));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(syncTask, adminId.user()));

        // 4. 源连接不存在 -> 放行不抛异常
        TaskDto missingConnTask = buildMigrateDateTask(new ObjectId().toHexString(), tgtConnId.toHexString(),
                Collections.singletonList("ILLEGAL_DATE_TYPE"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(missingConnTask, adminId.user()));

        // 5. 源连接存在但 DatabaseTypes 定义不存在 -> 放行不抛异常
        ObjectId noDefConnId = seed.seedConnection(seed.uniqueName("date-nodef-src"), "UnknownDbType_" + shortId(),
                "pdk-unknown", Map.of(), adminId.user());
        TaskDto missingDefTask = buildMigrateDateTask(noDefConnId.toHexString(), tgtConnId.toHexString(),
                Collections.singletonList("ILLEGAL_DATE_TYPE"));
        assertDoesNotThrow(() -> dateNodeService.checkTaskDateNode(missingDefTask, adminId.user()));
    }

    private ObjectId seedPlainFieldEditTask(ObjectId srcConnId, ObjectId tgtConnId, List<String> tables) {
        Document srcNode = new Document("id", "plain-src")
                .append("type", "database")
                .append("name", "src")
                .append("connectionId", srcConnId.toHexString())
                .append("databaseType", "Mysql")
                .append("migrateTableSelectType", "custom")
                .append("tableNames", tables);
        Document feNode = new Document("id", "plain-fe")
                .append("type", "migrate_field_rename_processor")
                .append("name", "fe");
        Document tgtNode = new Document("id", "plain-tgt")
                .append("type", "database")
                .append("name", "tgt")
                .append("connectionId", tgtConnId.toHexString())
                .append("databaseType", "Mysql");
        Document dagDoc = new Document("nodes", Arrays.asList(srcNode, feNode, tgtNode))
                .append("edges", Arrays.asList(
                        new Document("source", "plain-src").append("target", "plain-fe"),
                        new Document("source", "plain-fe").append("target", "plain-tgt")));
        return seed.seedTask(new Document()
                .append("name", seed.uniqueName("tm0112-plain"))
                .append("syncType", TaskDto.SYNC_TYPE_MIGRATE)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_EDIT)
                .append("transformed", true)
                .append("dag", dagDoc)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private List<String> queryNodeTableNames(ObjectId taskId, String nodeId, String searchTable) throws Exception {
        var req = get("/api/Task/getNodeTableInfo")
                .param("taskId", taskId.toHexString())
                .param("nodeId", nodeId)
                .param("page", "1")
                .param("pageSize", "20");
        if (searchTable != null) {
            req.param("searchTable", searchTable);
        }
        MvcResult result = mockMvc.perform(asUser(req, adminId.user()))
                .andExpect(status().isOk())
                .andReturn();
        JsonNode root = MAPPER.readTree(result.getResponse().getContentAsString());
        assertEquals("ok", root.path("code").asText(), "接口返回异常: " + root);
        JsonNode items = root.path("data").path("items");
        List<String> names = new ArrayList<>();
        if (items.isArray()) {
            for (JsonNode item : items) {
                names.add(item.path("sourceObjectName").asText());
            }
        }
        return names;
    }

    private void seedPhysicalSourceMetadata(ObjectId connId, String tableName) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("ancestorsName", tableName)
                .append("meta_type", "table")
                .append("sourceType", "SOURCE")
                .append("qualified_name", "T_" + connId.toHexString() + "_" + tableName)
                .append("source", new Document("_id", connId.toHexString()).append("database_type", "Mysql"))
                .append("fields", List.of(
                        new Document("field_name", "id")
                                .append("original_field_name", "id")
                                .append("previousFieldName", "id")
                                .append("data_type", "bigint")
                                .append("primary_key_position", 1)
                                .append("primaryKey", true)
                                .append("columnPosition", 1)
                                .append("useDefaultValue", false),
                        new Document("field_name", "name")
                                .append("original_field_name", "name")
                                .append("previousFieldName", "name")
                                .append("data_type", "varchar(64)")
                                .append("primary_key_position", 0)
                                .append("primaryKey", false)
                                .append("columnPosition", 2)
                                .append("useDefaultValue", false)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void seedNodeVirtualMetadata(ObjectId taskId, String nodeId, ObjectId connId, String ancestorsName, String currentName) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document doc = new Document("_id", id)
                .append("taskId", taskId.toHexString())
                .append("nodeId", nodeId)
                .append("original_name", currentName)
                .append("name", currentName)
                .append("ancestorsName", ancestorsName)
                .append("meta_type", "processor_node")
                .append("sourceType", "VIRTUAL")
                .append("qualified_name", "PN_" + nodeId + "_" + currentName + "_" + taskId.toHexString())
                .append("source", new Document("_id", connId.toHexString()).append("database_type", "Mysql"))
                .append("fields", List.of(
                        new Document("field_name", "id")
                                .append("original_field_name", "id")
                                .append("previousFieldName", "id")
                                .append("data_type", "bigint")
                                .append("primary_key_position", 1)
                                .append("primaryKey", true)
                                .append("columnPosition", 1)
                                .append("useDefaultValue", false),
                        new Document("field_name", "name")
                                .append("original_field_name", "name")
                                .append("previousFieldName", "name")
                                .append("data_type", "varchar(64)")
                                .append("primary_key_position", 0)
                                .append("primaryKey", false)
                                .append("columnPosition", 2)
                                .append("useDefaultValue", false)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private static TaskDto buildMigrateDateTask(String srcConnId, String tgtConnId, List<String> dateTypes) {
        DatabaseNode src = new DatabaseNode();
        src.setId("src-1");
        src.setConnectionId(srcConnId);
        src.setTableNames(Collections.singletonList("orders"));

        MigrateDateProcessorNode dateNode = new MigrateDateProcessorNode();
        dateNode.setId("date-1");
        dateNode.setDataTypes(dateTypes);

        DatabaseNode tgt = new DatabaseNode();
        tgt.setId("tgt-1");
        tgt.setConnectionId(tgtConnId);

        Dag raw = new Dag();
        raw.setNodes(Arrays.asList(src, dateNode, tgt));
        raw.setEdges(Arrays.asList(new Edge("src-1", "date-1"), new Edge("date-1", "tgt-1")));

        TaskDto task = new TaskDto();
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        task.setDag(DAG.build(raw));
        return task;
    }

    private static String shortId() {
        return new ObjectId().toHexString().substring(16);
    }
}
