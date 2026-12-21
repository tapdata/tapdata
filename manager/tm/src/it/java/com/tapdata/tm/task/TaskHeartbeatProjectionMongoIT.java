package com.tapdata.tm.task;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.DefaultMongoConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.IDataPermissionHelper;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.user.service.UserService;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.convert.DefaultDbRefResolver;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoCustomConversions;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 真实隔离 MongoDB 下验证心跳投影更新保留完整大 DAG、NodeDeserialize 多子类/UnknownNode 往返保真，以及 MeasureAOP 精简投影真库反序列化（L1）。
 */
@Timeout(60)
class TaskHeartbeatProjectionMongoIT {

    private static MongoTemplate createProductionMongoTemplate(MongoClient client, String databaseName) {
        MongoDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, databaseName);
        MongoCustomConversions conversions = new DefaultMongoConfig().mongoCustomConversions();
        MongoMappingContext mappingContext = new MongoMappingContext();
        mappingContext.setSimpleTypeHolder(conversions.getSimpleTypeHolder());
        mappingContext.afterPropertiesSet();
        MappingMongoConverter converter = new MappingMongoConverter(new DefaultDbRefResolver(factory), mappingContext);
        converter.setCustomConversions(conversions);
        converter.afterPropertiesSet();
        return new MongoTemplate(factory, converter);
    }

    @Test
    @DisplayName("L1：真实 MongoDB 下心跳更新仅投影最小字段、库中大 DAG 完整无损，且精简投影与完整 DAG 反序列化均保真")
    void heartbeatUpdatePreservesLargeDagAndProjectedReadSkipsDagOnRealMongo() throws Exception {
        String mongoUri = System.getenv("TAPDATA_TEST_MONGO_URI");
        Assumptions.assumeTrue(mongoUri != null && !mongoUri.isBlank(),
                "TAPDATA_TEST_MONGO_URI must point to an isolated Mongo database for this integration test");
        Assumptions.assumeTrue("true".equalsIgnoreCase(System.getenv("TAPDATA_TEST_MONGO_ALLOW_TEMP_DATABASE")),
                "TAPDATA_TEST_MONGO_ALLOW_TEMP_DATABASE=true is required because the test creates and drops a random database");

        MongoClient client = MongoClients.create(mongoUri);
        String databaseName = "tap13499_task_projection_" + UUID.randomUUID().toString().replace("-", "");
        MongoTemplate mongoTemplate = createProductionMongoTemplate(client, databaseName);
        Throwable failure = null;
        try {
            TaskRepository taskRepository = new TaskRepository(mongoTemplate);
            TaskServiceImpl taskService = new TaskServiceImpl(taskRepository);
            UserService userService = mock(UserService.class);

            ObjectId taskId = new ObjectId();
            ObjectId userId = new ObjectId();
            UserDetail owner = mock(UserDetail.class);
            when(owner.getUserId()).thenReturn(userId.toHexString());
            when(owner.isRoot()).thenReturn(true);
            when(userService.loadUserById(userId)).thenReturn(owner);

            // 构造包含 60 个节点（含大 schema、DatabaseNode、MigrateJsProcessorNode、TableNode 与 UnknownNode）的真实 Task 文档
            List<Document> nodes = new ArrayList<>();
            List<Document> edges = new ArrayList<>();
            nodes.add(new Document("id", "src-db")
                    .append("type", "database")
                    .append("name", "mysql-source")
                    .append("connectionId", "66337fb973828322f83f7075")
                    .append("tableNames", List.of("orders", "customers")));
            nodes.add(new Document("id", "proc-js")
                    .append("type", "migrate_js_processor")
                    .append("name", "enrich-js")
                    .append("script", "function process(r){ return r; }"));
            nodes.add(new Document("id", "unk-future")
                    .append("type", "future_v99_processor")
                    .append("name", "future-node")
                    .append("customParam", Map.of("batch", 128)));
            for (int i = 0; i < 57; i++) {
                nodes.add(new Document("id", "tbl-" + i)
                        .append("type", "table")
                        .append("name", "table-" + i)
                        .append("tableName", "t_" + i)
                        .append("connectionId", "66337fb973828322f83f7076")
                        .append("attrs", new Document("largeSchemaHint", "payload-" + i + "-" + "x".repeat(256))));
            }
            edges.add(new Document("source", "src-db").append("target", "proc-js"));
            edges.add(new Document("source", "proc-js").append("target", "tbl-0"));

            Document rawTask = new Document("_id", taskId)
                    .append("name", "large-dag-task")
                    .append("user_id", userId.toHexString())
                    .append("status", TaskDto.STATUS_RUNNING)
                    .append("pingTime", 100L)
                    .append("is_deleted", false)
                    .append("dag", new Document("nodes", nodes).append("edges", edges));
            mongoTemplate.getCollection("Task").insertOne(rawTask);

            // 1. 验证投影查询确实不拉取 DAG
            TaskDto projected = taskService.findByTaskId(taskId, "_id", "user_id", "name");
            assertNotNull(projected);
            assertEquals("large-dag-task", projected.getName());
            assertEquals(userId.toHexString(), projected.getUserId());
            assertNull(projected.getDag(), "projection query must not load DAG");

            // 2. 通过真实 TaskController.updateByWhere 执行心跳更新
            TaskController controller = new TaskController();
            controller.setTaskService(taskService);
            controller.setUserService(userService);
            long before = System.currentTimeMillis();
            Object previousHelper = org.springframework.test.util.ReflectionTestUtils.getField(DataPermissionHelper.class, "iDataPermissionHelper");
            org.springframework.test.util.ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", mock(IDataPermissionHelper.class));
            var response = (com.tapdata.tm.base.dto.ResponseMessage<Map<String, Long>>) null;
            try {
                response = controller.updateByWhere(
                        "{\"_id\":\"" + taskId.toHexString() + "\"}",
                        "{\"$set\":{\"pingTime\":1}}");
            } finally {
                org.springframework.test.util.ReflectionTestUtils.setField(DataPermissionHelper.class, "iDataPermissionHelper", previousHelper);
            }
            assertEquals(1L, response.getData().get("count"));

            // 3. 回查真实 MongoDB：pingTime 已更新，且原始 60 节点大 DAG 与多子类/UnknownNode 100% 无损
            Document rawAfter = mongoTemplate.getCollection("Task").find(new Document("_id", taskId)).first();
            assertNotNull(rawAfter);
            assertTrue(rawAfter.getLong("pingTime") >= before);
            Document rawDagAfter = rawAfter.get("dag", Document.class);
            assertEquals(60, rawDagAfter.getList("nodes", Document.class).size());
            assertEquals(2, rawDagAfter.getList("edges", Document.class).size());

            TaskEntity fullReloaded = mongoTemplate.findOne(Query.query(Criteria.where("_id").is(taskId)), TaskEntity.class, "Task");
            assertNotNull(fullReloaded);
            assertEquals(60, fullReloaded.getDag().getNodes().size());
            assertInstanceOf(DatabaseNode.class, fullReloaded.getDag().getNode("src-db"));
            assertInstanceOf(MigrateJsProcessorNode.class, fullReloaded.getDag().getNode("proc-js"));
            assertInstanceOf(TableNode.class, fullReloaded.getDag().getNode("tbl-0"));
            UnknownNode reloadedUnknown = assertInstanceOf(UnknownNode.class, fullReloaded.getDag().getNode("unk-future"));
            assertEquals("future_v99_processor", reloadedUnknown.getType());
            assertEquals(Map.of("batch", 128), reloadedUnknown.getUnknownProperties().get("customParam"));

            // 4. 验证 MeasureAOP 的精简 DAG 投影在真实 MongoDB 下可正常反序列化出源节点与边，且大 attrs 字段未被拉回
            Query measureProjectionQuery = Query.query(Criteria.where("_id").is(taskId));
            measureProjectionQuery.fields().include(
                    "_id", "user_id", "name", "status",
                    "dag.edges", "dag.nodes.id", "dag.nodes.type", "dag.nodes.name",
                    "dag.nodes.connectionId", "dag.nodes.alarmRules", "dag.nodes.alarmSettings");
            TaskEntity projectedForMeasure = mongoTemplate.findOne(measureProjectionQuery, TaskEntity.class, "Task");
            assertNotNull(projectedForMeasure);
            assertNotNull(projectedForMeasure.getDag());
            assertEquals(60, projectedForMeasure.getDag().getNodes().size());
            assertEquals(2, projectedForMeasure.getDag().getEdges().size());
            DatabaseNode projectedSrc = assertInstanceOf(DatabaseNode.class, projectedForMeasure.getDag().getNode("src-db"));
            assertEquals("66337fb973828322f83f7075", projectedSrc.getConnectionId());
            TableNode projectedTbl = assertInstanceOf(TableNode.class, projectedForMeasure.getDag().getNode("tbl-0"));
            assertNull(projectedTbl.getAttrs(), "projected DAG node must exclude unprojected heavy attrs");
        } catch (Exception | Error e) {
            failure = e;
            throw e;
        } finally {
            try {
                mongoTemplate.getDb().drop();
            } catch (RuntimeException | Error cleanupError) {
                if (failure == null) {
                    failure = cleanupError;
                } else {
                    failure.addSuppressed(cleanupError);
                }
            }
            try {
                client.close();
            } catch (RuntimeException | Error cleanupError) {
                if (failure == null) {
                    failure = cleanupError;
                } else {
                    failure.addSuppressed(cleanupError);
                }
            }
            if (failure instanceof Exception ex) {
                throw ex;
            }
            if (failure instanceof Error err) {
                throw err;
            }
        }
    }
}
