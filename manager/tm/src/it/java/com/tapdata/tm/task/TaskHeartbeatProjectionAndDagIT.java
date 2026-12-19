package com.tapdata.tm.task;

import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.Settings.service.AlarmSettingService;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.base.aop.MeasureAOP;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.UnknownNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MigrateJsProcessorNode;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingDto;
import com.tapdata.tm.config.DefaultMongoConfig;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.common.sample.request.SampleRequest;
import org.aspectj.lang.JoinPoint;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.support.PersistenceExceptionTranslator;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.convert.DefaultDbRefResolver;
import org.springframework.data.mongodb.core.convert.MappingMongoConverter;
import org.springframework.data.mongodb.core.convert.MongoCustomConversions;
import org.springframework.data.mongodb.core.mapping.MongoMappingContext;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 生产 Mongo 转换器（DagDeserializeConvert / NodeDeserialize）与 TaskController 心跳投影、MeasureAOP 批量精简投影的集成验证（无外置依赖，CI 与本地必执行）。
 */
@Timeout(30)
class TaskHeartbeatProjectionAndDagIT {

    private static MappingMongoConverter productionConverter() {
        MongoCustomConversions conversions = new DefaultMongoConfig().mongoCustomConversions();
        MongoMappingContext mappingContext = new MongoMappingContext();
        mappingContext.setSimpleTypeHolder(conversions.getSimpleTypeHolder());
        mappingContext.afterPropertiesSet();
        MongoDatabaseFactory databaseFactory = mock(MongoDatabaseFactory.class);
        when(databaseFactory.getExceptionTranslator()).thenReturn(mock(PersistenceExceptionTranslator.class));
        MappingMongoConverter converter = new MappingMongoConverter(new DefaultDbRefResolver(databaseFactory), mappingContext);
        converter.setCustomConversions(conversions);
        converter.afterPropertiesSet();
        return converter;
    }

    @Test
    @DisplayName("L2：生产 Mongo 转换器下 NodeDeserialize（Jackson 树模型直转）对多子类节点、UnknownNode 与损坏 nodes 的合同保持完整")
    void productionMongoConverterRoundTripsSubclassesAndUnknownNodesWithoutGson() {
        MappingMongoConverter converter = productionConverter();

        Document dbNode = new Document("id", "db-1")
                .append("type", "database")
                .append("name", "mysql-src")
                .append("connectionId", "66337fb973828322f83f7075")
                .append("tableNames", List.of("orders", "items"));
        Document jsNode = new Document("id", "js-1")
                .append("type", "migrate_js_processor")
                .append("name", "transform")
                .append("script", "function process(r){ return r; }");
        Document tableNode = new Document("id", "tbl-1")
                .append("type", "table")
                .append("name", "target-orders")
                .append("tableName", "orders_dst")
                .append("connectionId", "66337fb973828322f83f7076");
        Document unknownNode = new Document("id", "unk-1")
                .append("type", "future_ai_node")
                .append("name", "ai-node")
                .append("customCfg", new Document("level", 2));
        Document invalidEnumRegistered = new Document("id", "bad-enum-1")
                .append("type", "table")
                .append("catalog", "future_catalog_v99")
                .append("tableName", "broken_orders");

        Document taskDoc = new Document("_id", new ObjectId())
                .append("name", "multi-node-task")
                .append("dag", new Document("nodes", List.of(dbNode, jsNode, tableNode, unknownNode, invalidEnumRegistered))
                        .append("edges", List.of(
                                new Document("source", "db-1").append("target", "js-1"),
                                new Document("source", "js-1").append("target", "tbl-1"))));

        TaskEntity entity = converter.read(TaskEntity.class, taskDoc);
        assertNotNull(entity.getDag());
        assertEquals(5, entity.getDag().getNodes().size());
        DatabaseNode parsedDb = assertInstanceOf(DatabaseNode.class, entity.getDag().getNode("db-1"));
        assertEquals(List.of("orders", "items"), parsedDb.getTableNames());
        MigrateJsProcessorNode parsedJs = assertInstanceOf(MigrateJsProcessorNode.class, entity.getDag().getNode("js-1"));
        assertEquals("function process(r){ return r; }", parsedJs.getScript());
        TableNode parsedTable = assertInstanceOf(TableNode.class, entity.getDag().getNode("tbl-1"));
        assertEquals("orders_dst", parsedTable.getTableName());
        assertInstanceOf(UnknownNode.class, entity.getDag().getNode("unk-1"));
        UnknownNode fallback = assertInstanceOf(UnknownNode.class, entity.getDag().getNode("bad-enum-1"));
        assertEquals("future_catalog_v99", fallback.getUnknownProperties().get("catalog"));
        assertEquals("broken_orders", fallback.getUnknownProperties().get("tableName"));

        // 写回 Mongo Document 后节点内容无损
        Document written = new Document();
        converter.write(entity, written);
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> writtenNodes = (List<Map<String, Object>>) ((Map<String, Object>) written.get("dag")).get("nodes");
        assertEquals(5, writtenNodes.size());

        // 损坏的非数组 nodes 仍明确抛异常，不静默变空 DAG
        Document corrupted = new Document("_id", new ObjectId())
                .append("dag", new Document("nodes", "corrupted-payload"));
        org.springframework.core.convert.ConversionFailedException ex = assertThrows(
                org.springframework.core.convert.ConversionFailedException.class,
                () -> converter.read(TaskEntity.class, corrupted));
        IllegalStateException cause = assertInstanceOf(IllegalStateException.class, ex.getCause());
        assertTrue(cause.getMessage().contains("Unable to deserialize task DAG"));
    }

    @Test
    @DisplayName("L2：心跳更新最小投影与 MeasureAOP 精简投影经生产 Mongo 转换器后完整支撑节点告警且纯 task 样本不拉 DAG")
    void heartbeatUpdateProjectsMinimalFieldsAndMeasureAopBatchesAndProjectsSafely() {
        MappingMongoConverter converter = productionConverter();
        ObjectId taskId1 = new ObjectId();
        ObjectId taskId2 = new ObjectId();
        ObjectId userId = new ObjectId();
        String sourceConnId = "66337fb973828322f83f7075";

        // 1. TaskController.updateByWhere 心跳路径仅投影 _id/user_id/name
        TaskService taskService = mock(TaskService.class);
        UserService userService = mock(UserService.class);
        UserDetail owner = mock(UserDetail.class);
        when(owner.getUserId()).thenReturn(userId.toHexString());
        when(userService.loadUserById(userId)).thenReturn(owner);

        TaskDto minimalTask = new TaskDto();
        minimalTask.setId(taskId1);
        minimalTask.setUserId(userId.toHexString());
        minimalTask.setName("heartbeat-task");
        when(taskService.findByTaskId(taskId1, "_id", "user_id", "name")).thenReturn(minimalTask);
        when(taskService.updateByWhere(any(Where.class), any(Document.class), eq(owner))).thenReturn(1L);

        TaskController controller = new TaskController();
        controller.setTaskService(taskService);
        controller.setUserService(userService);

        controller.updateByWhere("{\"_id\":\"" + taskId1.toHexString() + "\"}", "{\"$set\":{\"pingTime\":1}}");

        verify(taskService, times(1)).findByTaskId(taskId1, "_id", "user_id", "name");
        verify(taskService, never()).findById(any(ObjectId.class));
        assertNull(minimalTask.getDag(), "心跳路径不应反序列化 DAG");

        // 2. 模拟 MongoDB 对 NODE_SAMPLE_TASK_FIELDS 的真实精简投影文档（去掉了 schema 等重字段），经生产转换器反序列化
        Document projectedNodeTaskDoc = new Document("_id", taskId2)
                .append("user_id", userId.toHexString())
                .append("name", "node-metric-task")
                .append("status", TaskDto.STATUS_RUNNING)
                .append("dag", new Document("edges", List.of(new Document("source", "src-1").append("target", "dst-1")))
                        .append("nodes", List.of(
                                new Document("id", "src-1").append("type", "database").append("name", "mysql-src")
                                        .append("connectionId", sourceConnId),
                                new Document("id", "dst-1").append("type", "table").append("name", "mysql-dst")
                                        .append("connectionId", "66337fb973828322f83f7076"))));
        TaskEntity projectedEntity = converter.read(TaskEntity.class, projectedNodeTaskDoc);
        assertNotNull(projectedEntity.getDag());
        List<Node> sources = projectedEntity.getDag().getSources();
        assertEquals(1, sources.size());
        assertEquals("src-1", sources.get(0).getId());
        assertEquals(sourceConnId, assertInstanceOf(DatabaseNode.class, sources.get(0)).getConnectionId());

        TaskDto nodeTaskDto = new TaskDto();
        nodeTaskDto.setId(taskId2);
        nodeTaskDto.setUserId(userId.toHexString());
        nodeTaskDto.setName("node-metric-task");
        nodeTaskDto.setStatus(TaskDto.STATUS_RUNNING);
        nodeTaskDto.setDag(projectedEntity.getDag());

        TaskDto taskOnlyDto = new TaskDto();
        taskOnlyDto.setId(taskId1);
        taskOnlyDto.setUserId(userId.toHexString());
        taskOnlyDto.setName("heartbeat-task");
        taskOnlyDto.setStatus(TaskDto.STATUS_RUNNING);

        AlarmService alarmService = mock(AlarmService.class);
        AlarmSettingService alarmSettingService = mock(AlarmSettingService.class);
        DataSourceService dataSourceService = mock(DataSourceService.class);
        List<AlarmSettingDto> settings = Collections.singletonList(new AlarmSettingDto());
        when(alarmSettingService.findAllAlarmSetting(owner)).thenReturn(settings);
        when(alarmService.getAlarmRuleDtos(any(TaskDto.class))).thenAnswer(invocation -> {
            // 验证类似企业版 AlarmServiceImpl 无条件访问 taskDto.getDag().getNodes() 时不会 NPE
            TaskDto arg = invocation.getArgument(0);
            assertNotNull(arg.getDag());
            assertNotNull(arg.getDag().getNodes());
            return Collections.emptyMap();
        });
        when(alarmService.checkOpen(any(TaskDto.class), isNull(), eq(AlarmKeyEnum.TASK_FULL_COMPLETE), isNull(), same(settings)))
                .thenReturn(false);
        DataSourceConnectionDto conn = new DataSourceConnectionDto();
        conn.setHeartbeatEnable(true);
        when(dataSourceService.findById(new ObjectId(sourceConnId), "heartbeatEnable")).thenReturn(conn);
        UpdateResult updateResult = mock(UpdateResult.class);
        when(updateResult.getMatchedCount()).thenReturn(1L);
        when(taskService.update(any(Query.class), any(Update.class))).thenReturn(updateResult);
        when(taskService.findAll(any(Query.class))).thenReturn(List.of(taskOnlyDto, nodeTaskDto));

        SampleRequest taskSample = new SampleRequest();
        taskSample.setTags(Map.of(MetricCons.Tags.F_TYPE, "task", MetricCons.Tags.F_TASK_ID, taskId1.toHexString()));
        Sample s1 = new Sample();
        s1.setVs(new HashMap<>(Map.of("snapshotStartAt", 1000L, "snapshotDoneAt", 2000L)));
        taskSample.setSample(s1);

        SampleRequest nodeSample = new SampleRequest();
        nodeSample.setTags(Map.of(MetricCons.Tags.F_TYPE, "node", MetricCons.Tags.F_TASK_ID, taskId2.toHexString(),
                MetricCons.Tags.F_NODE_ID, "src-1"));
        Sample s2 = new Sample();
        s2.setVs(new HashMap<>(Map.of("currentEventTimestamp", 9000L)));
        nodeSample.setSample(s2);

        JoinPoint jp = mock(JoinPoint.class);
        when(jp.getArgs()).thenReturn(new Object[]{List.of(taskSample, nodeSample)});

        MeasureAOP measureAOP = new MeasureAOP(taskService, alarmService, userService, alarmSettingService, dataSourceService);
        measureAOP.addAgentMeasurement(jp);

        ArgumentCaptor<Query> queryCaptor = ArgumentCaptor.forClass(Query.class);
        verify(taskService, times(1)).findAll(queryCaptor.capture());
        Document projectedFields = queryCaptor.getValue().getFieldsObject();
        assertFalse(projectedFields.containsKey("dag"));
        assertTrue(projectedFields.containsKey("dag.edges"));
        assertTrue(projectedFields.containsKey("dag.nodes.alarmSettings"));
        assertTrue(projectedFields.containsKey("dag.nodes.alarmRules"));
        assertFalse(projectedFields.containsKey("dag.nodes.schema"));
        verify(userService, times(2)).loadUserById(userId); // 1 次来自 controller，1 次来自 MeasureAOP（两个任务共用 1 个 userId 去重）
        verify(alarmSettingService, times(1)).findAllAlarmSetting(owner);
        verify(alarmService, times(1)).checkOpen(eq(taskOnlyDto), isNull(), eq(AlarmKeyEnum.TASK_FULL_COMPLETE), isNull(), same(settings));
        verify(alarmService, never()).checkOpen(any(TaskDto.class), any(), any(), any(), any(UserDetail.class));
        assertEquals(9000L, nodeTaskDto.getNodeCurrentEventTimestamp().get("src-1"));
    }
}
