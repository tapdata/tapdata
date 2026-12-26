package com.tapdata.tm.task.dag;

import com.tapdata.tm.cluster.dto.ComponentStoppedRequest;
import com.tapdata.tm.cluster.service.ClusterComponentStopService;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.dynamic.CouplingLocation;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.dag.vo.FieldChangeRule;
import com.tapdata.tm.commons.schema.DifferenceTypeEnum;
import com.tapdata.tm.commons.schema.MetadataInstancesCompareDto;
import com.tapdata.tm.commons.schema.TransformerWsMessageDto;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.MetaDataBuilderUtils;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TaskRestartSchedule;
import com.tapdata.tm.schedule.service.ScheduleService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TransformSchemaService;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * TM-02.5（tapdata/tapdata-baseit#11，PR 改动触发，L2 跨组件 4 条原子用例）：
 * 动态表名重启/故障转移前重算防重复拼接、getTransformParam 规则/差异字段/表改名装载、
 * join_processor 场景 DAG 回写，以及 ScheduleService / TaskRestartSchedule / ClusterComponentStopService 三入口协同。
 */
@Tag(ItTags.TM_L2)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("TM-02.5 动态表名重启重算与 getTransformParam 跨组件协同（L2 真 Mongo）")
class DynamicTableAndTransformParamCrossComponentMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_METADATA_COMPARE = "MetadataInstancesCompare";
    private static final String COLL_METADATA_TRANSFORMER = "MetadataTransformer";
    private static final String COLL_METADATA_TRANSFORMER_ITEM = "MetadataTransformerItem";
    private static final String LOCK_RESTART_TASK = "restartTask_lock";
    private static final String MYSQL_EXPRESSION = """
            {
              "bigint": {"to": "TapNumber"},
              "int": {"to": "TapNumber"},
              "varchar($byte)": {"byte": 65535, "to": "TapString"}
            }
            """;

    @Autowired
    private TransformSchemaService transformSchemaService;

    @Autowired
    private TaskService taskService;

    @Autowired
    private ScheduleService scheduleService;

    @Autowired
    private TaskRestartSchedule taskRestartSchedule;

    @Autowired
    private ClusterComponentStopService clusterComponentStopService;

    private MultiTenantAuthFixture.Identity adminId;
    private String dbType;
    private String pdkId;
    private String pdkHash;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> trackedTaskIds = new ArrayList<>();
    private final List<String> trackedAgentIds = new ArrayList<>();

    @BeforeEach
    void setUpBaseMetadata() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm025-" + shortId());
        dbType = "MysqlDyn_" + shortId();
        pdkId = "mysql-dyn-" + shortId();
        pdkHash = "pdk-dyn-" + shortId();
        ObjectId dbTypeId = seed.seedDatabaseType(pdkId, pdkHash, dbType, MYSQL_EXPRESSION);
        mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).updateOne(
                new Document("_id", dbTypeId), new Document("$set", new Document("scope", "public")));
        seed.evictAllCaches();
        srcConnId = seedPdkConnection(seed.uniqueName("dyn-src"), dbType, pdkId, pdkHash);
        tgtConnId = seedPdkConnection(seed.uniqueName("dyn-tgt"), dbType, pdkId, pdkHash);
        seedDatabaseMeta(srcConnId);
        seedDatabaseMeta(tgtConnId);
    }

    @AfterEach
    void tearDownSideEffects() {
        for (String tid : trackedTaskIds) {
            mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER).deleteMany(new Document("dataFlowId", tid));
            mongoTemplate.getCollection(COLL_METADATA_TRANSFORMER_ITEM).deleteMany(new Document("dataFlowId", tid));
            mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("$or", Arrays.asList(
                    new Document("data.taskId", tid),
                    new Document("data.dataFlowId", tid),
                    new Document("data.id", tid))));
        }
        trackedTaskIds.clear();
        for (String agentId : trackedAgentIds) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("$or", Arrays.asList(
                    new Document("receiver", agentId),
                    new Document("sender", agentId))));
        }
        trackedAgentIds.clear();
        seed.clearScheduleLock(LOCK_RESTART_TASK);
    }

    private ObjectId seedPdkConnection(String name, String type, String pdkIdVal, String hash) {
        ObjectId id = seed.seedConnection(name, type, hash, Map.of("host", "127.0.0.1"), adminId.user());
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).updateOne(
                new Document("_id", id),
                new Document("$set", new Document("definitionPdkId", pdkIdVal)
                        .append("definitionGroup", "tapdata")
                        .append("definitionVersion", "1.0-SNAPSHOT")));
        return id;
    }

    // ==================== TM-01-23 ====================

    @Test
    @DisplayName("TM-01-23 动态表名任务启动/重启/故障转移前自动模型推演防重复拼接及 migrate/关闭开关守卫")
    void tm01_23_dynamicTableNameTransformPreventsDuplicateSuffixAndGuardsMigrateOrDisabled() {
        String today = new SimpleDateFormat("yyyy_MM_dd").format(new Date());
        seedSourceTableMeta(srcConnId, "orders");

        // 1. sync + needDynamicTableName=true：首次推演生成 orders_yyyy_MM_dd，连续 3 次重算均不重复拼接后缀
        ObjectId dynTaskId = seedDynamicSyncTask("tm0123-dyn", "orders", "orders", true, false, TaskDto.STATUS_STOP, null);
        TaskDto dynTask = taskService.findById(dynTaskId, adminId.user());

        transformSchemaService.transformSchemaBeforeDynamicTableName(dynTask, adminId.user());
        String firstUuid = seed.findTaskDoc(dynTaskId).getString("transformUuid");
        assertNotNull(firstUuid, "首次动态表名推演必须写入 transformUuid");
        Document firstTargetMeta = findTargetNodeMeta(dynTaskId, "tgt-node");
        assertNotNull(firstTargetMeta, "首次推演后必须在 MetadataInstances 落库目标虚拟表");
        assertEquals("orders_" + today, firstTargetMeta.getString("original_name"));
        assertEquals("orders", firstTargetMeta.getString("beforeDynamicTableName"));
        assertEquals("orders_" + today, firstTargetMeta.getString("afterDynamicTableName"));

        // 模拟重启/故障转移再次触发（传入已改名后的 DAG 节点）
        TaskDto afterFirst = taskService.findById(dynTaskId, adminId.user());
        transformSchemaService.transformSchemaBeforeDynamicTableName(afterFirst, adminId.user());
        TaskDto afterSecond = taskService.findById(dynTaskId, adminId.user());
        transformSchemaService.transformSchemaBeforeDynamicTableName(afterSecond, adminId.user());

        Document thirdTargetMeta = findTargetNodeMeta(dynTaskId, "tgt-node");
        assertNotNull(thirdTargetMeta);
        assertEquals("orders_" + today, thirdTargetMeta.getString("original_name"),
                "多次触发动态表名重算绝不可重复拼接日期后缀");
        assertEquals("orders", thirdTargetMeta.getString("beforeDynamicTableName"));
        assertEquals("orders_" + today, thirdTargetMeta.getString("afterDynamicTableName"));

        // 2. needDynamicTableName=false -> 不误触推演
        ObjectId offTaskId = seedDynamicSyncTask("tm0123-off", "orders", "orders", false, false, TaskDto.STATUS_STOP, null);
        TaskDto offTask = taskService.findById(offTaskId, adminId.user());
        transformSchemaService.transformSchemaBeforeDynamicTableName(offTask, adminId.user());
        assertNull(seed.findTaskDoc(offTaskId).getString("transformUuid"), "关闭动态表名开关时不得触发推演");
        assertNull(findTargetNodeMeta(offTaskId, "tgt-node"));

        // 3. syncType=migrate -> 不误触推演
        ObjectId migTaskId = seed.seedMigrateTask(seed.uniqueName("tm0123-mig"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, Collections.singletonList("orders"), adminId.user());
        trackedTaskIds.add(migTaskId.toHexString());
        TaskDto migTask = taskService.findById(migTaskId, adminId.user());
        transformSchemaService.transformSchemaBeforeDynamicTableName(migTask, adminId.user());
        assertNull(seed.findTaskDoc(migTaskId).getString("transformUuid"), "migrate 任务不得误触动态表名推演");
    }

    // ==================== TM-02.5-13 ====================

    @Test
    @DisplayName("TM-02.5-13 getTransformParam 装载 FieldChangeRuleGroup、dropTable 跳过差异字段与多表改名覆盖")
    void tm02_5_13_getTransformParamLoadsRulesSkipsDifferenceFieldsOnDropTableAndLastRenameWins() {
        seedSourceTableMeta(srcConnId, "orders");

        // 1. 验证 TableNode 目标 existDataProcessMode=keepData 加载差异字段，dropTable 跳过加载差异字段，并按 nodeId 注入 fieldChangeRules
        String tableTargetNodeId = "tgt-tbl-" + shortId();
        String diffQn = "T_" + tgtConnId.toHexString() + "_orders";
        seedApplyCompareRecord(tableTargetNodeId, diffQn, "extra_col");

        TaskDto keepDataTask = buildSyncParamTask(tableTargetNodeId, "keepData", true);
        TransformerWsMessageDto keepParam = transformSchemaService.getTransformParam(keepDataTask, adminId.user());
        assertNotNull(keepParam.getOptions().getFieldChangeRules(), "必须装载 DataParentNode.fieldChangeRules");
        assertTrue(keepParam.getOptions().getFieldChangeRules().getRules().containsKey(tableTargetNodeId));
        assertNotNull(keepParam.getOptions().getDifferenceFields(), "keepData 模式必须加载 differenceFields");
        assertTrue(keepParam.getOptions().getDifferenceFields().containsKey(diffQn));

        TaskDto removeDataTask = buildSyncParamTask(tableTargetNodeId, "removeData", false);
        TransformerWsMessageDto removeParam = transformSchemaService.getTransformParam(removeDataTask, adminId.user());
        assertNotNull(removeParam.getOptions().getDifferenceFields(), "removeData 模式必须加载 differenceFields");
        assertTrue(removeParam.getOptions().getDifferenceFields().containsKey(diffQn));

        TaskDto dropTableTask = buildSyncParamTask(tableTargetNodeId, "dropTable", false);
        TransformerWsMessageDto dropParam = transformSchemaService.getTransformParam(dropTableTask, adminId.user());
        assertNull(dropParam.getOptions().getDifferenceFields(), "TableNode existDataProcessMode=dropTable 必须跳过加载 differenceFields");

        // 2. 验证 DatabaseNode 目标 dropTable 跳过差异字段、keepData 正常加载，且多 TableRenameProcessNode 最后一个覆盖
        String dbTargetNodeId = "tgt-db-" + shortId();
        seedApplyCompareRecord(dbTargetNodeId, diffQn, "db_extra_col");

        TaskDto migKeepTask = buildMigrateMultiRenameTask(dbTargetNodeId, "keepData");
        TransformerWsMessageDto migKeepParam = transformSchemaService.getTransformParam(migKeepTask, adminId.user());
        assertNotNull(migKeepParam.getOptions().getDifferenceFields(), "DatabaseNode keepData 必须加载 differenceFields");
        assertEquals(Map.of("orders", "second_orders"), migKeepParam.getOptions().getTableRenameRelationMap(),
                "存在多个 TableRenameProcessNode 时 options.tableRenameRelationMap 必须被最后一个节点覆盖");

        TaskDto migDropTask = buildMigrateMultiRenameTask(dbTargetNodeId, "dropTable");
        TransformerWsMessageDto migDropParam = transformSchemaService.getTransformParam(migDropTask, adminId.user());
        assertNull(migDropParam.getOptions().getDifferenceFields(), "DatabaseNode dropTable 必须跳过加载 differenceFields");
    }

    // ==================== TM-02.5-14 ====================

    @Test
    @DisplayName("TM-02.5-14 含 join_processor 的动态表名同步任务触发 transformSchemaAndUpdateTask 回写 DAG")
    void tm02_5_14_joinProcessorDynamicSyncPersistsUpdatedDagWhileNonJoinDoesNot() {
        seedSourceTableMeta(srcConnId, "orders");
        seedSourceTableMeta(srcConnId, "customers");

        // 1. 含 join_processor 的本地动态表名同步任务：Join 推演主键并持久化到 MongoDB
        ObjectId joinTaskId = seedDynamicSyncTask("tm02514-join", "orders", "joined_out", true, true, TaskDto.STATUS_STOP, null);
        TaskDto joinTask = taskService.findById(joinTaskId, adminId.user());
        transformSchemaService.transformSchemaBeforeDynamicTableName(joinTask, adminId.user());

        TaskDto persistedJoin = taskService.findById(joinTaskId, adminId.user());
        JoinProcessorNode persistedJoinNode = (JoinProcessorNode) persistedJoin.getDag().getNode("join-node");
        assertNotNull(persistedJoinNode);
        assertEquals(Collections.singletonList("id"), persistedJoinNode.getLeftPrimaryKeys(),
                "Join 推演出的左表主键必须通过 DAG 回写持久化到 MongoDB");
        assertEquals(Collections.singletonList("id"), persistedJoinNode.getRightPrimaryKeys(),
                "Join 推演出的右表主键必须通过 DAG 回写持久化到 MongoDB");

        // 2. 走异步脚本路由（sendTransformer 不落本地 persistTransformResult）精准区分 transformSchemaAndUpdateTask 的 count != 0 分支：
        //    含 join_processor 时额外调用 taskService.updateById 回写 DAG；不含 join_processor 时绝不执行该回写
        ObjectId asyncJoinTaskId = seedDynamicSyncTaskWithJs("tm02514-async-join", true);
        TaskDto asyncJoinTask = taskService.findById(asyncJoinTaskId, adminId.user());
        ((TableNode) asyncJoinTask.getDag().getNode("tgt-node")).setName("sentinel-updated-by-join-writeback");
        transformSchemaService.transformSchemaBeforeDynamicTableName(asyncJoinTask, adminId.user());

        TaskDto persistedAsyncJoin = taskService.findById(asyncJoinTaskId, adminId.user());
        assertEquals("sentinel-updated-by-join-writeback", persistedAsyncJoin.getDag().getNode("tgt-node").getName(),
                "含 join_processor 时 transformSchemaAndUpdateTask 必须额外调用 taskService.updateById 持久化 DAG");

        ObjectId asyncPlainTaskId = seedDynamicSyncTaskWithJs("tm02514-async-plain", false);
        TaskDto asyncPlainTask = taskService.findById(asyncPlainTaskId, adminId.user());
        ((TableNode) asyncPlainTask.getDag().getNode("tgt-node")).setName("sentinel-should-not-writeback");
        transformSchemaService.transformSchemaBeforeDynamicTableName(asyncPlainTask, adminId.user());

        TaskDto persistedAsyncPlain = taskService.findById(asyncPlainTaskId, adminId.user());
        assertEquals("tgt-table", persistedAsyncPlain.getDag().getNode("tgt-node").getName(),
                "不含 join_processor 时 transformSchemaAndUpdateTask 不得额外调用 taskService.updateById 覆盖 DAG");
    }

    // ==================== TM-02.5-15 ====================

    @Test
    @DisplayName("TM-02.5-15 调度/重启/组件停机 3 个入口协同触发动态表名重算及 syncType 守卫")
    void tm02_5_15_scheduleRestartAndComponentStopTriggersDynamicTableNameAndGuards() {
        String today = new SimpleDateFormat("yyyy_MM_dd").format(new Date());
        seedSourceTableMeta(srcConnId, "orders");

        String engineCron = "agent-dyn-cron-" + shortId();
        String engineA = "agent-dyn-a-" + shortId();
        String engineB = "agent-dyn-b-" + shortId();
        trackedAgentIds.addAll(Arrays.asList(engineCron, engineA, engineB));
        seed.seedOnlineWorker(engineCron, adminId.user());
        seed.seedOnlineWorker(engineA, adminId.user());
        seed.seedOnlineWorker(engineB, adminId.user());

        // 入口 1: ScheduleService#executeTask（全量定时调度到点触发 L102 transformSchemaBeforeDynamicTableName）
        ObjectId cronTaskId = seedDynamicSyncTask("tm02515-cron", "orders", "cron_out", true, false, TaskDto.STATUS_WAIT_START, null);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", cronTaskId),
                new Document("$set", new Document()
                        .append("type", TaskDto.TYPE_INITIAL_SYNC)
                        .append("accessNodeType", "MANUALLY_SPECIFIED_BY_THE_USER")
                        .append("accessNodeProcessIdList", Collections.singletonList(engineCron))
                        .append("crontabExpressionFlag", true)
                        .append("crontabExpression", "0 0 1 * * ?")
                        .append("scheduleDate", System.currentTimeMillis() - 60_000L)));
        TaskDto cronTask = taskService.findById(cronTaskId, adminId.user());
        scheduleService.executeTask(cronTask);

        Document cronMeta = findTargetNodeMeta(cronTaskId, "tgt-node");
        assertNotNull(cronMeta, "ScheduleService#executeTask 必须触发动态表名模型推演");
        assertEquals("cron_out_" + today, cronMeta.getString("original_name"));

        // 入口 2: ClusterComponentStopService#componentStopped（引擎停机故障转移触发 L207 transformSchemaBeforeDynamicTableName）
        String clusterUuid = "cluster-dyn-" + shortId();
        seed.seedClusterState(clusterUuid, engineA, "running", new Date(System.currentTimeMillis() + 60_000L),
                "running", "running", "running");
        ObjectId failoverTaskId = seedDynamicSyncTask("tm02515-failover", "orders", "failover_out", true, false,
                TaskDto.STATUS_RUNNING, engineA);
        ComponentStoppedRequest stopReq = new ComponentStoppedRequest();
        stopReq.setUuid(clusterUuid);
        stopReq.setComponent(ComponentStoppedRequest.COMPONENT_ENGINE);
        stopReq.setProcessId(engineA);
        Map<String, Object> stopRes = clusterComponentStopService.componentStopped(stopReq, adminId.user());
        assertEquals(1, stopRes.get("taskRescheduled"));

        Document failoverMeta = findTargetNodeMeta(failoverTaskId, "tgt-node");
        assertNotNull(failoverMeta, "ClusterComponentStopService 故障转移必须触发动态表名模型推演");
        assertEquals("failover_out_" + today, failoverMeta.getString("original_name"));

        // 入口 3a: TaskRestartSchedule#reDispatchSchedulingTasksOf（L430 scheduleTaskSafely 触发动态表名推演）
        ObjectId redispatchTaskId = seedDynamicSyncTask("tm02515-redispatch", "orders", "redispatch_out", true, false,
                TaskDto.STATUS_SCHEDULING, engineB);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", redispatchTaskId),
                new Document("$set", new Document("pingTime", 0L)));
        int redispatched = taskRestartSchedule.reDispatchSchedulingTasksOf(engineB);
        assertTrue(redispatched >= 1, "TaskRestartSchedule#reDispatchSchedulingTasksOf 应重新调度处于 SCHEDULING 的任务");

        Document redispatchMeta = findTargetNodeMeta(redispatchTaskId, "tgt-node");
        assertNotNull(redispatchMeta, "TaskRestartSchedule L430 补调度必须触发动态表名模型推演");
        assertEquals("redispatch_out_" + today, redispatchMeta.getString("original_name"));

        // 入口 3b: TaskRestartSchedule#restartTask（L86 仅投影 _id 与 restartUserId 导致 L93 transformSchemaBeforeDynamicTableName 恒空转）
        // 模拟真实跨日重启场景：任务前一天已推演过（transformed=true，旧表名 restart_out_2020_01_01），今日触发重启
        ObjectId restartTaskId = seedDynamicSyncTask("tm02515-restart", "orders", "restart_out_2020_01_01", true, false,
                TaskDto.STATUS_STOP, null);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", restartTaskId),
                new Document("$set", new Document("restartFlag", true)
                        .append("transformed", true)
                        .append("transformUuid", "1000000000001")
                        .append("restartUserId", adminId.user().getUserId())));
        ObjectId oldTargetMetaId = new ObjectId();
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(new Document("_id", oldTargetMetaId)
                .append("taskId", restartTaskId.toHexString())
                .append("nodeId", "tgt-node")
                .append("original_name", "restart_out_2020_01_01")
                .append("name", "restart_out_2020_01_01")
                .append("beforeDynamicTableName", "restart_out")
                .append("afterDynamicTableName", "restart_out_2020_01_01")
                .append("meta_type", "table")
                .append("sourceType", "VIRTUAL")
                .append("qualified_name", MetaDataBuilderUtils.generatePdkQualifiedName(
                        "table", tgtConnId.toHexString(), "restart_out_2020_01_01", pdkId, "tapdata", "1.0-SNAPSHOT", restartTaskId.toHexString()))
                .append("lastUpdate", System.currentTimeMillis())
                .append("fields", List.of(new Document("field_name", "id").append("original_field_name", "id")
                        .append("data_type", "bigint").append("primaryKey", true).append("primary_key_position", 1).append("columnPosition", 1)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        seed.track(TmTestData.COLL_METADATA_INSTANCES, oldTargetMetaId);

        seed.clearScheduleLock("restartTask_lock");
        taskRestartSchedule.restartTask();

        // 前置哨兵：restartTask 已真正捞取并启动该任务（状态不再是 stop）
        Document restartedDoc = seed.findTaskDoc(restartTaskId);
        assertNotEquals(TaskDto.STATUS_STOP, restartedDoc.getString("status"),
                "前置哨兵：restartTask 必须确实执行到该重启任务并推进状态");

        // 真生产缺陷（TM-DEF-58）：TaskRestartSchedule#restartTask:L86 query.fields().include("_id", "restartUserId")
        // 漏投影 syncType 与 dag，导致 L93 transformSchemaBeforeDynamicTableName 因 syncType==null 静默返回，跨日重启后目标表名仍停留在旧日期
        Document restartMeta = findTargetNodeMeta(restartTaskId, "tgt-node");
        assertNotNull(restartMeta, "前置哨兵：目标虚拟表元数据存在");
        String actualRestartTableName = restartMeta.getString("original_name");
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#11/TM-DEF-58",
                "TaskRestartSchedule#restartTask:L86 漏投影 syncType/dag 导致 L93 transformSchemaBeforeDynamicTableName 恒静默跳过",
                "跨日重启后目标表名必须刷新为今日动态表名",
                () -> assertEquals("restart_out_" + today, actualRestartTableName,
                        "跨日重启后目标表名必须刷新为今日动态表名，但实际仍停留在 " + actualRestartTableName));

        // 守卫验证：migrate 任务与 needDynamicTableName=null 任务通过 reDispatch 绝不误触动态表名推演
        ObjectId migTaskId = seed.seedMigrateTask(seed.uniqueName("tm02515-mig-guard"), TaskDto.STATUS_SCHEDULING,
                srcConnId, tgtConnId, Collections.singletonList("orders"), adminId.user());
        trackedTaskIds.add(migTaskId.toHexString());
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", migTaskId),
                new Document("$set", new Document("agentId", engineB).append("pingTime", 0L)));
        ObjectId nullSwitchTaskId = seedDynamicSyncTask("tm02515-null-guard", "orders", "null_out", null, false,
                TaskDto.STATUS_SCHEDULING, engineB);
        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", nullSwitchTaskId),
                new Document("$set", new Document("pingTime", 0L)));

        taskRestartSchedule.reDispatchSchedulingTasksOf(engineB);
        assertNull(seed.findTaskDoc(migTaskId).getString("transformUuid"), "migrate 任务不应被动态表名逻辑触发推演");
        assertNull(seed.findTaskDoc(nullSwitchTaskId).getString("transformUuid"), "needDynamicTableName=null 任务不应被触发推演");
    }

    private ObjectId seedDynamicSyncTaskWithJs(String prefix, boolean withJoin) {
        Document srcNode = new Document("id", "src-node").append("type", "table").append("name", "src-table")
                .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType).append("tableName", "orders");
        Document jsNode = new Document("id", "js-node").append("type", "js_processor").append("name", "js-node")
                .append("script", "function process(r){ return r; }");
        Document tgtNode = new Document("id", "tgt-node").append("type", "table").append("name", "tgt-table")
                .append("connectionId", tgtConnId.toHexString()).append("databaseType", dbType).append("tableName", "async_out")
                .append("needDynamicTableName", true)
                .append("dynamicTableRule", new Document("ruleType", "default")
                        .append("couplingSymbols", "_")
                        .append("couplingLocation", CouplingLocation.SUFFIX.name()));

        List<Document> nodes;
        List<Document> edges;
        if (withJoin) {
            Document rightNode = new Document("id", "src-right").append("type", "table").append("name", "src-customers")
                    .append("connectionId", srcConnId.toHexString()).append("databaseType", dbType).append("tableName", "customers");
            Document joinNode = new Document("id", "join-node").append("type", "join_processor").append("name", "join-node")
                    .append("joinType", JoinProcessorNode.JOIN_TYPE_LEFT)
                    .append("leftNodeId", "src-node").append("rightNodeId", "src-right").append("embeddedMode", false)
                    .append("joinExpressions", List.of(new Document("expression", "=").append("left", "id").append("right", "id")));
            nodes = Arrays.asList(srcNode, rightNode, joinNode, jsNode, tgtNode);
            edges = Arrays.asList(
                    new Document("source", "src-node").append("target", "join-node"),
                    new Document("source", "src-right").append("target", "join-node"),
                    new Document("source", "join-node").append("target", "js-node"),
                    new Document("source", "js-node").append("target", "tgt-node"));
        } else {
            nodes = Arrays.asList(srcNode, jsNode, tgtNode);
            edges = Arrays.asList(
                    new Document("source", "src-node").append("target", "js-node"),
                    new Document("source", "js-node").append("target", "tgt-node"));
        }
        ObjectId taskId = seed.seedTask(new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", TaskDto.STATUS_STOP)
                .append("transformed", false)
                .append("dag", new Document("nodes", nodes).append("edges", edges))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
        trackedTaskIds.add(taskId.toHexString());
        return taskId;
    }

    private ObjectId seedDynamicSyncTask(
            String prefix,
            String srcTable,
            String tgtTable,
            Boolean needDynamicTableName,
            boolean withJoin,
            String status,
            String agentId) {
        List<Document> nodes;
        List<Document> edges;

        Document srcNode = new Document("id", "src-node")
                .append("type", "table")
                .append("name", "src-table")
                .append("connectionId", srcConnId.toHexString())
                .append("databaseType", dbType)
                .append("tableName", srcTable);

        Document tgtNode = new Document("id", "tgt-node")
                .append("type", "table")
                .append("name", "tgt-table")
                .append("connectionId", tgtConnId.toHexString())
                .append("databaseType", dbType)
                .append("tableName", tgtTable);
        if (needDynamicTableName != null) {
            tgtNode.append("needDynamicTableName", needDynamicTableName);
            if (Boolean.TRUE.equals(needDynamicTableName)) {
                tgtNode.append("dynamicTableRule", new Document("ruleType", "default")
                        .append("couplingSymbols", "_")
                        .append("couplingLocation", CouplingLocation.SUFFIX.name()));
            }
        }

        if (withJoin) {
            Document rightNode = new Document("id", "src-right")
                    .append("type", "table")
                    .append("name", "src-customers")
                    .append("connectionId", srcConnId.toHexString())
                    .append("databaseType", dbType)
                    .append("tableName", "customers");
            Document joinNode = new Document("id", "join-node")
                    .append("type", "join_processor")
                    .append("name", "join-orders-customers")
                    .append("joinType", JoinProcessorNode.JOIN_TYPE_LEFT)
                    .append("leftNodeId", "src-node")
                    .append("rightNodeId", "src-right")
                    .append("embeddedMode", false)
                    .append("joinExpressions", List.of(new Document("expression", "=")
                            .append("left", "id").append("right", "id")));
            nodes = Arrays.asList(srcNode, rightNode, joinNode, tgtNode);
            edges = Arrays.asList(
                    new Document("source", "src-node").append("target", "join-node"),
                    new Document("source", "src-right").append("target", "join-node"),
                    new Document("source", "join-node").append("target", "tgt-node"));
        } else {
            nodes = Arrays.asList(srcNode, tgtNode);
            edges = Collections.singletonList(new Document("source", "src-node").append("target", "tgt-node"));
        }

        Document taskDoc = new Document()
                .append("name", seed.uniqueName(prefix))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", status)
                .append("transformed", false)
                .append("dag", new Document("nodes", nodes).append("edges", edges))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername());
        if (agentId != null) {
            taskDoc.append("agentId", agentId);
        }
        ObjectId taskId = seed.seedTask(taskDoc);
        trackedTaskIds.add(taskId.toHexString());
        return taskId;
    }

    private TaskDto buildSyncParamTask(String targetNodeId, String existDataProcessMode, boolean withChangeRule) {
        TableNode src = new TableNode();
        src.setId("src-" + shortId());
        src.setName("src");
        src.setConnectionId(srcConnId.toHexString());
        src.setDatabaseType(dbType);
        src.setTableName("orders");

        TableNode tgt = new TableNode();
        tgt.setId(targetNodeId);
        tgt.setName("tgt");
        tgt.setConnectionId(tgtConnId.toHexString());
        tgt.setDatabaseType(dbType);
        tgt.setTableName("orders");
        tgt.setExistDataProcessMode(existDataProcessMode);
        if (withChangeRule) {
            FieldChangeRule rule = new FieldChangeRule();
            rule.setId("r1");
            rule.setScope(FieldChangeRule.Scope.Node);
            rule.setType(FieldChangeRule.Type.DataType);
            rule.setAccept("varchar(64)");
            rule.setResult(Map.of("dataType", "varchar(128)"));
            tgt.setFieldChangeRules(Collections.singletonList(rule));
        }

        Dag raw = new Dag();
        raw.setNodes(Arrays.asList(src, tgt));
        raw.setEdges(Collections.singletonList(new Edge(src.getId(), tgt.getId())));

        TaskDto task = new TaskDto();
        ObjectId taskId = new ObjectId();
        task.setId(taskId);
        trackedTaskIds.add(taskId.toHexString());
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setDag(DAG.build(raw));
        return task;
    }

    private TaskDto buildMigrateMultiRenameTask(String dbTargetNodeId, String existDataProcessMode) {
        DatabaseNode src = new DatabaseNode();
        src.setId("msrc-" + shortId());
        src.setName("msrc");
        src.setConnectionId(srcConnId.toHexString());
        src.setDatabaseType(dbType);
        src.setTableNames(Collections.singletonList("orders"));

        TableRenameProcessNode rename1 = new TableRenameProcessNode();
        rename1.setId("tr1-" + shortId());
        rename1.setPrefix("first_");

        TableRenameProcessNode rename2 = new TableRenameProcessNode();
        rename2.setId("tr2-" + shortId());
        rename2.setPrefix("second_");

        DatabaseNode tgt = new DatabaseNode();
        tgt.setId(dbTargetNodeId);
        tgt.setName("mtgt");
        tgt.setConnectionId(tgtConnId.toHexString());
        tgt.setDatabaseType(dbType);
        tgt.setExistDataProcessMode(existDataProcessMode);

        Dag raw = new Dag();
        raw.setNodes(Arrays.asList(src, rename1, rename2, tgt));
        raw.setEdges(Arrays.asList(
                new Edge(src.getId(), rename1.getId()),
                new Edge(rename1.getId(), rename2.getId()),
                new Edge(rename2.getId(), tgt.getId())));

        TaskDto task = new TaskDto();
        ObjectId taskId = new ObjectId();
        task.setId(taskId);
        trackedTaskIds.add(taskId.toHexString());
        task.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        task.setDag(DAG.build(raw));
        return task;
    }

    private void seedApplyCompareRecord(String nodeId, String qualifiedName, String columnName) {
        ObjectId id = new ObjectId();
        Document doc = new Document("_id", id)
                .append("nodeId", nodeId)
                .append("qualifiedName", qualifiedName)
                .append("tableName", "orders")
                .append("type", MetadataInstancesCompareDto.TYPE_APPLY)
                .append("differenceFieldList", List.of(new Document("columnName", columnName)
                        .append("type", DifferenceTypeEnum.Additional.name())))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date());
        mongoTemplate.getCollection(COLL_METADATA_COMPARE).insertOne(doc);
        seed.track(COLL_METADATA_COMPARE, id);
    }

    private void seedDatabaseMeta(ObjectId connId) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document connDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        String connName = connDoc.getString("name");
        String qn = MetaDataBuilderUtils.generatePdkQualifiedName(
                "database", connId.toHexString(), null, pdkId, "tapdata", "1.0-SNAPSHOT", null);
        Document doc = new Document("_id", id)
                .append("original_name", connName)
                .append("name", connName)
                .append("meta_type", "database")
                .append("sourceType", "SOURCE")
                .append("qualified_name", qn)
                .append("lastUpdate", System.currentTimeMillis())
                .append("source", new Document("_id", connId.toHexString())
                        .append("name", connName)
                        .append("database_type", dbType))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private void seedSourceTableMeta(ObjectId connId, String tableName) {
        ObjectId id = new ObjectId();
        Date now = new Date();
        Document connDoc = seed.findDocById(TmTestData.COLL_CONNECTIONS, connId);
        String connName = connDoc.getString("name");
        String qn = MetaDataBuilderUtils.generatePdkQualifiedName(
                "table", connId.toHexString(), tableName, pdkId, "tapdata", "1.0-SNAPSHOT", null);
        Document doc = new Document("_id", id)
                .append("original_name", tableName)
                .append("name", tableName)
                .append("ancestorsName", tableName)
                .append("meta_type", "table")
                .append("sourceType", "SOURCE")
                .append("qualified_name", qn)
                .append("lastUpdate", System.currentTimeMillis())
                .append("source", new Document("_id", connId.toHexString())
                        .append("name", connName)
                        .append("database_type", dbType))
                .append("fields", List.of(
                        new Document("field_name", "id")
                                .append("original_field_name", "id")
                                .append("previousFieldName", "id")
                                .append("data_type", "bigint")
                                .append("primary_key_position", 1)
                                .append("primaryKey", true)
                                .append("columnPosition", 1),
                        new Document("field_name", "title")
                                .append("original_field_name", "title")
                                .append("previousFieldName", "title")
                                .append("data_type", "varchar(64)")
                                .append("primary_key_position", 0)
                                .append("primaryKey", false)
                                .append("columnPosition", 2)))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", now)
                .append("last_updated", now);
        mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES).insertOne(doc);
        seed.track(TmTestData.COLL_METADATA_INSTANCES, id);
    }

    private Document findTargetNodeMeta(ObjectId taskId, String nodeId) {
        return mongoTemplate.getCollection(TmTestData.COLL_METADATA_INSTANCES)
                .find(new Document("taskId", taskId.toHexString())
                        .append("nodeId", nodeId)
                        .append("is_deleted", new Document("$ne", true)))
                .first();
    }

    private static String shortId() {
        return new ObjectId().toHexString().substring(16);
    }
}
