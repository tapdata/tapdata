package com.tapdata.tm.task;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.schema.DataSourceDefinitionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import com.tapdata.tm.commons.util.CapabilityEnum;
import com.tapdata.tm.commons.util.ConnHeartbeatUtils;
import com.tapdata.tm.commons.util.CreateTypeEnum;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MinimalEngineClient;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.service.LogCollectorService;
import com.tapdata.tm.task.service.TaskResetLogService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.task.vo.RelationTaskRequest;
import io.tapdata.pdk.apis.entity.Capability;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Proxy;
import java.net.URLEncoder;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-01.6（tapdata/tapdata-baseit#6，PR 改动触发，12 条原子用例：8 L1 真 Mongo + 4 L2 跨组件）：
 * 心跳任务类型与连接能力门控、同连接/同 multiConnectionInstanceId 复用去重、活跃心跳防重复 start（TAP-12977）、
 * 关联任务停止退订与归零暂停、heartbeatTaskRunning 一票否决投影、连接查询与控制台正反向关联、
 * 关开关/删数据源级联清理与保护、系统 Dummy 建连与心跳调度、异常降级不阻断、运行中心跳 pause->stopping->stop->remove 闭环（TAP-12016）及 startFlag/OSS 边界。
 */
@Tag("tm-l2")
@DisplayName("TM-01.6 心跳打点任务（connHeartbeat）自动建删与级联清理（L1/L2 真 Mongo）")
class TaskConnHeartbeatLifecycleMongoIT extends AbstractTmIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String COLL_MONITORING_LOGS = "monitoringLogs";
    private static final String COLL_TASK_RESET_LOGS = "TaskResetLogs";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private DataSourceService dataSourceService;

    @Autowired
    private LogCollectorService logCollectorService;

    @Autowired
    private TaskResetLogService taskResetLogService;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<String> extraTaskIdsToClean = new ArrayList<>();
    private final List<String> mqReceiversToClean = new ArrayList<>();
    private final List<ObjectId> extraConnIdsToClean = new ArrayList<>();
    private final List<Document> removedDummyDefsToRestore = new ArrayList<>();

    @BeforeEach
    void setUpIdentity() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm016-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("tm016-src"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("tm016-tgt"), "Mysql", "mysql-hash", Map.of("host", "127.0.0.1"), adminId.user());
    }

    @AfterEach
    void tearDownExtraData() {
        for (String tid : extraTaskIdsToClean) {
            mongoTemplate.getCollection(COLL_MONITORING_LOGS).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(COLL_TASK_RESET_LOGS).deleteMany(new Document("taskId", tid));
            mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD).deleteMany(new Document("taskId", tid));
            if (ObjectId.isValid(tid)) {
                mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteOne(new Document("_id", new ObjectId(tid)));
            }
        }
        extraTaskIdsToClean.clear();
        for (String receiver : mqReceiversToClean) {
            mongoTemplate.getCollection(TmTestData.COLL_MESSAGE_QUEUE).deleteMany(new Document("receiver", receiver));
        }
        mqReceiversToClean.clear();
        for (ObjectId cid : extraConnIdsToClean) {
            mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).deleteOne(new Document("_id", cid));
        }
        extraConnIdsToClean.clear();
        // 清理测试中可能动态生成的系统 Dummy 连接与心跳任务（严格限定当前租户 customId）
        mongoTemplate.getCollection(TmTestData.COLL_CONNECTIONS).deleteMany(new Document("customId", adminId.tenantId())
                .append("name", ConnHeartbeatUtils.CONNECTION_NAME));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteMany(new Document("customId", adminId.tenantId())
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT));
        // 若用例曾临时移除全局 pdkId=dummy 定义，100% 恢复原文档防止串扰同 JVM 其他用例
        if (!removedDummyDefsToRestore.isEmpty()) {
            for (Document doc : removedDummyDefsToRestore) {
                Object id = doc.get("_id");
                if (mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).countDocuments(new Document("_id", id)) == 0L) {
                    mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES).insertOne(doc);
                }
            }
            removedDummyDefsToRestore.clear();
        }
    }

    // ==================== TM-01.6-01 ====================

    @Test
    @DisplayName("TM-01.6-01 任务类型与同步模式门控过滤（仅白名单 syncType 且含增量模式放行）")
    void tm01_6_01_shouldGateHeartbeatEligibilityBySyncTypeAndIncrementalType() {
        // 1. 4 种白名单 syncType + initial_sync+cdc / cdc 全部放行
        for (String syncType : List.of(
                TaskDto.SYNC_TYPE_MIGRATE,
                TaskDto.SYNC_TYPE_SYNC,
                TaskDto.SYNC_TYPE_LOG_COLLECTOR,
                TaskDto.SYNC_TYPE_MEM_CACHE)) {
            assertTrue(ConnHeartbeatUtils.checkTask(TaskDto.TYPE_INITIAL_SYNC_CDC, syncType),
                    syncType + " + initial_sync+cdc 应放行");
            assertTrue(ConnHeartbeatUtils.checkTask(TaskDto.TYPE_CDC, syncType),
                    syncType + " + cdc 应放行");
            assertFalse(ConnHeartbeatUtils.checkTask(TaskDto.TYPE_INITIAL_SYNC, syncType),
                    syncType + " + 纯全量 initial_sync 必须拦截");
        }

        // 2. 非白名单 syncType（connHeartbeat / deduceSchema / testRun）全部拦截
        for (String blockedSyncType : List.of(
                TaskDto.SYNC_TYPE_CONN_HEARTBEAT,
                TaskDto.SYNC_TYPE_DEDUCE_SCHEMA,
                TaskDto.SYNC_TYPE_TEST_RUN)) {
            assertFalse(ConnHeartbeatUtils.checkTask(TaskDto.TYPE_INITIAL_SYNC_CDC, blockedSyncType),
                    "非白名单 " + blockedSyncType + " 必须拦截");
            assertFalse(ConnHeartbeatUtils.checkTask(TaskDto.TYPE_CDC, blockedSyncType),
                    "非白名单 " + blockedSyncType + " 必须拦截");
        }

        // 3. 真 Mongo 校验：对纯全量任务调用 startConnHeartbeat 后真库中绝不生成 connHeartbeat 文档
        ObjectId fullOnlyTaskId = seed.seedMigrateTask(seed.uniqueName("tm01601-full"), TaskDto.STATUS_WAIT_START, srcConnId, tgtConnId, List.of("orders"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(fullOnlyTaskId)),
                Update.update("type", TaskDto.TYPE_INITIAL_SYNC), TmTestData.COLL_TASK);
        TaskDto fullOnlyDto = taskService.findById(fullOnlyTaskId, adminId.user());
        logCollectorService.startConnHeartbeat(adminId.user(), fullOnlyDto);

        long createdHbCount = countActiveHeartbeatsByConn(srcConnId.toHexString());
        assertEquals(0L, createdHbCount, "纯全量任务绝不能生成 syncType=connHeartbeat 文档");
    }

    // ==================== TM-01.6-02 ====================

    @Test
    @DisplayName("TM-01.6-02 源连接心跳开关、Dummy/单向连接、NoHeartbeat 标签与三能力矩阵门控拦截")
    void tm01_6_02_shouldGateHeartbeatConnectionBySwitchTagAndThreeCapabilities() {
        // 1. 全满足（CREATE_TABLE_FUNCTION 与 CREATE_TABLE_V2_FUNCTION 均可放行）
        DataSourceConnectionDto validV1 = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        DataSourceConnectionDto validV2 = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_V2_FUNCTION);
        assertAll("全满足条件（V1/V2 建表能力）均放行",
                () -> assertTrue(ConnHeartbeatUtils.checkConnection(validV1)),
                () -> assertTrue(ConnHeartbeatUtils.checkConnection(validV2)),
                () -> assertFalse(ConnHeartbeatUtils.hasNoHeartbeatTag(validV1))
        );

        // 2. heartbeatEnable != true（false / null）
        DataSourceConnectionDto disabled = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        disabled.setHeartbeatEnable(false);
        DataSourceConnectionDto nullEnable = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        nullEnable.setHeartbeatEnable(null);

        // 3. database_type = Dummy
        DataSourceConnectionDto dummy = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        dummy.setDatabase_type(ConnHeartbeatUtils.PDK_NAME);

        // 4. 纯 source / 纯 target
        DataSourceConnectionDto pureSource = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        pureSource.setConnection_type("source");
        DataSourceConnectionDto pureTarget = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        pureTarget.setConnection_type("target");

        // 5. definitionTags 含 NoHeartbeat
        DataSourceConnectionDto noHbTag = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        noHbTag.setDefinitionTags(List.of("Relational", ConnHeartbeatUtils.CONNECTOR_TAGS_NO_HEARTBEAT));

        // 6. 缺失三能力之一（缺 STREAM_READ / 缺 CREATE_TABLE / 缺 WRITE_RECORD / capabilities=null）
        DataSourceConnectionDto noStream = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        noStream.setCapabilities(List.of(cap(CapabilityEnum.CREATE_TABLE_FUNCTION), cap(CapabilityEnum.WRITE_RECORD_FUNCTION)));
        DataSourceConnectionDto noCreate = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        noCreate.setCapabilities(List.of(cap(CapabilityEnum.STREAM_READ_FUNCTION), cap(CapabilityEnum.WRITE_RECORD_FUNCTION)));
        DataSourceConnectionDto noWrite = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        noWrite.setCapabilities(List.of(cap(CapabilityEnum.STREAM_READ_FUNCTION), cap(CapabilityEnum.CREATE_TABLE_V2_FUNCTION)));
        DataSourceConnectionDto nullCaps = buildEligibleHeartbeatConn(CapabilityEnum.CREATE_TABLE_FUNCTION);
        nullCaps.setCapabilities(null);

        assertAll("所有不满足门控条件均精确拦截返回 false",
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(disabled)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(nullEnable)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(dummy)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(pureSource)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(pureTarget)),
                () -> assertTrue(ConnHeartbeatUtils.hasNoHeartbeatTag(noHbTag)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(noHbTag)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(noStream)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(noCreate)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(noWrite)),
                () -> assertFalse(ConnHeartbeatUtils.checkConnection(nullCaps))
        );
    }

    // ==================== TM-01.6-03 ====================

    @Test
    @DisplayName("TM-01.6-03 同连接及同 multiConnectionInstanceId 多任务复用单心跳去重")
    void tm01_6_03_shouldReuseSingleHeartbeatAcrossSameConnectionAndMultiInstanceGroup() {
        String sharedInstanceId = "mysql-inst-" + shortTag();
        ObjectId connA = seedHeartbeatCapableConn("hb-grp-a", sharedInstanceId);
        ObjectId connB = seedHeartbeatCapableConn("hb-grp-b", sharedInstanceId);

        ObjectId task1Id = seed.seedMigrateTask(seed.uniqueName("tm01603-t1"), TaskDto.STATUS_WAIT_START, connA, tgtConnId, List.of("orders"), adminId.user());
        ObjectId task2Id = seed.seedMigrateTask(seed.uniqueName("tm01603-t2"), TaskDto.STATUS_WAIT_START, connA, tgtConnId, List.of("items"), adminId.user());
        ObjectId task3Id = seed.seedMigrateTask(seed.uniqueName("tm01603-t3"), TaskDto.STATUS_WAIT_START, connB, tgtConnId, List.of("users"), adminId.user());

        // 预置 1 条指向 connA 的运行中心跳任务（含 task1Id）
        ObjectId existingHbId = seedHeartbeatTask(seed.uniqueName("hb-reuse"), TaskDto.STATUS_RUNNING, connA.toHexString(), List.of(task1Id.toHexString()));

        if (isEnterpriseRuntime()) {
            // 1. 正例哨兵：同连接 connA 的 task2 必须复用 existingHbId 并追加 task2Id（不依赖 multiConnectionInstanceId）
            logCollectorService.startConnHeartbeat(adminId.user(), taskService.findById(task2Id, adminId.user()));
            List<String> linkedAfterSameConn = seed.findTaskDoc(existingHbId).getList("heartbeatTasks", String.class);
            assertTrue(linkedAfterSameConn.containsAll(List.of(task1Id.toHexString(), task2Id.toHexString())),
                    "前置哨兵：同连接多任务必须复用同一心跳并追加 task2Id: " + linkedAfterSameConn);

            // 2. 同 multiConnectionInstanceId 的异连接 connB task3（锁闭源缺陷 TM-DEF-47：
            // tm-enterprise LogCollectorServiceImpl:L1780,L1846 仅投影 uniqueName 漏投影 multiConnectionInstanceId）
            logCollectorService.startConnHeartbeat(adminId.user(), taskService.findById(task3Id, adminId.user()));
            List<String> linkedAfterGroup = seed.findTaskDoc(existingHbId).getList("heartbeatTasks", String.class);
            long groupHbCount = mongoTemplate.getCollection(TmTestData.COLL_TASK).countDocuments(new Document()
                    .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                    .append("is_deleted", false)
                    .append("dag.nodes.connectionId", new Document("$in", List.of(connA.toHexString(), connB.toHexString()))));
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#6/TM-DEF-47",
                    "tm-enterprise LogCollectorServiceImpl#getConnectionIds:L1780 与 getConnectionByDag:L1846 漏投影 multiConnectionInstanceId，导致同实例异连接无法复用单心跳",
                    "同 multiConnectionInstanceId 多连接必须复用同一单心跳",
                    () -> assertAll("同 multiConnectionInstanceId 多连接必须复用同一单心跳",
                            () -> assertTrue(linkedAfterGroup.contains(task3Id.toHexString()),
                                    "同 multiConnectionInstanceId 的 task3 必须合入既有心跳 heartbeatTasks: " + linkedAfterGroup),
                            () -> assertEquals(1L, groupHbCount,
                                    "connA + connB 组下真 Mongo 严格仅允许 1 条未删心跳文档，实际=" + groupHbCount)));
        } else {
            // OSS：验证同组连接严格 1 条心跳任务、heartbeatTasks 集合追加去重落库与按组查询一致，且 OSS 空实现不重复创建心跳
            assertFalse(isFromEnterpriseJar(logCollectorService.getClass()));
            logCollectorService.startConnHeartbeat(adminId.user(), taskService.findById(task2Id, adminId.user()));
            logCollectorService.startConnHeartbeat(adminId.user(), taskService.findById(task3Id, adminId.user()));

            Set<String> mergedRefs = new HashSet<>(List.of(task1Id.toHexString(), task2Id.toHexString(), task3Id.toHexString()));
            taskService.update(Query.query(Criteria.where("_id").is(existingHbId)),
                    Update.update(ConnHeartbeatUtils.TASK_RELATION_FIELD, mergedRefs), adminId.user());
            assertEquals(existingHbId, taskService.findHeartbeatByTaskId(task2Id.toHexString()).getId());
            assertEquals(existingHbId, taskService.findHeartbeatByTaskId(task3Id.toHexString()).getId());

            long groupHbCount = mongoTemplate.getCollection(TmTestData.COLL_TASK).countDocuments(new Document()
                    .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                    .append("is_deleted", false)
                    .append("dag.nodes.connectionId", new Document("$in", List.of(connA.toHexString(), connB.toHexString()))));
            assertEquals(1L, groupHbCount, "同连接及同 multiConnectionInstanceId 组下真 Mongo 严格仅允许 1 条未删心跳文档");
        }
    }

    // ==================== TM-01.6-04 ====================

    @Test
    @DisplayName("TM-01.6-04 心跳任务运行/启动态不重复 start 防 Task.StartStatusInvalid，停机态可重新拉起（TAP-12977）")
    void tm01_6_04_shouldGuardAgainstRestartingActiveHeartbeatAndAllowRestartFromStopped() {
        // 1. 精确核验 ConnHeartbeatUtils.isTaskRunningStatus 覆盖 3 个活跃态 vs 停机/异常态
        assertAll("活跃心跳状态判定矩阵",
                () -> assertTrue(ConnHeartbeatUtils.isTaskRunningStatus(TaskDto.STATUS_SCHEDULING)),
                () -> assertTrue(ConnHeartbeatUtils.isTaskRunningStatus(TaskDto.STATUS_WAIT_RUN)),
                () -> assertTrue(ConnHeartbeatUtils.isTaskRunningStatus(TaskDto.STATUS_RUNNING)),
                () -> assertFalse(ConnHeartbeatUtils.isTaskRunningStatus(TaskDto.STATUS_STOP)),
                () -> assertFalse(ConnHeartbeatUtils.isTaskRunningStatus(TaskDto.STATUS_ERROR)),
                () -> assertFalse(ConnHeartbeatUtils.isTaskRunningStatus(TaskDto.STATUS_WAIT_START))
        );

        ObjectId connCap = seedHeartbeatCapableConn("hb-12977", null);
        ObjectId bizTaskId = seed.seedMigrateTask(seed.uniqueName("tm01604-biz"), TaskDto.STATUS_WAIT_START, connCap, tgtConnId, List.of("orders"), adminId.user());

        // 2. 活跃态（scheduling / wait_run / running）直接二次调用 taskService.start 必然抛 Task.StartStatusInvalid
        for (String activeStatus : List.of(TaskDto.STATUS_SCHEDULING, TaskDto.STATUS_WAIT_RUN, TaskDto.STATUS_RUNNING)) {
            ObjectId activeHbId = seedHeartbeatTask(seed.uniqueName("hb-act-" + activeStatus), activeStatus, connCap.toHexString(), List.of("prev-task"));
            TaskDto activeDto = taskService.findById(activeHbId, adminId.user());
            BizException err = assertThrows(BizException.class, () -> taskService.start(activeDto, adminId.user(), "00"));
            assertEquals("Task.StartStatusInvalid", err.getErrorCode(),
                    activeStatus + " 态心跳任务重复 start 必须抛 Task.StartStatusInvalid");
            if (isEnterpriseRuntime()) {
                assertDoesNotThrow(() -> logCollectorService.startConnHeartbeat(adminId.user(), taskService.findById(bizTaskId, adminId.user())));
                assertTrue(seed.findTaskDoc(activeHbId).getList("heartbeatTasks", String.class).contains(bizTaskId.toHexString()));
            }
            // 软删本轮活跃心跳，避免干扰下一轮状态测试
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(activeHbId)), Update.update("is_deleted", true), TmTestData.COLL_TASK);
        }

        // 3. 非运行态（stop）心跳任务在有在线 Agent 时可被重新 start 拉起推进状态
        String agentId = "agent-hb-restart-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        mqReceiversToClean.add(agentId);
        ObjectId stoppedHbId = seedHeartbeatTask(seed.uniqueName("hb-stopped"), TaskDto.STATUS_STOP, connCap.toHexString(), List.of(bizTaskId.toHexString()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(stoppedHbId)),
                new Update().set("transformed", true).set("agentId", agentId), TmTestData.COLL_TASK);

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, adminId.user().getExternalUserId())) {
            if (isEnterpriseRuntime()) {
                logCollectorService.startConnHeartbeat(adminId.user(), taskService.findById(bizTaskId, adminId.user()));
            } else {
                taskService.start(stoppedHbId, adminId.user());
            }
            awaitUntil(Duration.ofSeconds(10), () -> {
                String st = seed.findTaskDoc(stoppedHbId).getString("status");
                return ConnHeartbeatUtils.isTaskRunningStatus(st);
            }, "stop 态心跳任务必须可重新拉起进入 scheduling/wait_run/running");
            assertNotNull(engine.receivedMessages());
        }
    }

    // ==================== TM-01.6-05 ====================

    @Test
    @DisplayName("TM-01.6-05 关联任务停止引用退订与末任务归零自动暂停心跳及安全跳过")
    void tm01_6_05_shouldUnsubscribeHeartbeatRefOnStopAndPauseOnlyWhenLastRefRemoved() {
        ObjectId connCap = seedHeartbeatCapableConn("hb-unsub", null);
        ObjectId task1Id = seed.seedMigrateTask(seed.uniqueName("tm01605-t1"), TaskDto.STATUS_STOPPING, connCap, tgtConnId, List.of("t1"), adminId.user());
        ObjectId task2Id = seed.seedMigrateTask(seed.uniqueName("tm01605-t2"), TaskDto.STATUS_STOPPING, connCap, tgtConnId, List.of("t2"), adminId.user());
        ObjectId fullOnlyId = seed.seedMigrateTask(seed.uniqueName("tm01605-full"), TaskDto.STATUS_STOPPING, connCap, tgtConnId, List.of("t3"), adminId.user());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(fullOnlyId)),
                new Update().set("type", TaskDto.TYPE_INITIAL_SYNC).set("stopedDate", System.currentTimeMillis()), TmTestData.COLL_TASK);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(task1Id)), Update.update("stopedDate", System.currentTimeMillis()), TmTestData.COLL_TASK);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(task2Id)), Update.update("stopedDate", System.currentTimeMillis()), TmTestData.COLL_TASK);

        ObjectId hbId = seedHeartbeatTask(seed.uniqueName("hb-shared"), TaskDto.STATUS_RUNNING, connCap.toHexString(),
                List.of(task1Id.toHexString(), task2Id.toHexString()));

        // 无论 OSS 或 Enterprise，均挂轻量委托观察器捕获 TaskServiceImpl#stoppedInternal 实际传给 endConnHeartbeat 的 TaskDto
        List<TaskDto> capturedEndDtos = new CopyOnWriteArrayList<>();
        LogCollectorService originalLc = (LogCollectorService) ReflectionTestUtils.getField(taskService, "logCollectorService");
        LogCollectorService observeDelegate = wrapLogCollectorHook(originalLc, null, (u, dto) -> {
            if (dto != null) {
                capturedEndDtos.add(dto);
            }
        });
        ReflectionTestUtils.setField(taskService, "logCollectorService", observeDelegate);
        try {
            // 1. 前置哨兵：停 task1、纯全量任务与 task2 均正确切入 stop，触发 endConnHeartbeat 且纯全量不抛 NPE
            taskService.stopped(task1Id, adminId.user());
            assertEquals(TaskDto.STATUS_STOP, seed.findTaskDoc(task1Id).getString("status"), "前置哨兵：task1 必须流转至 stop");
            assertDoesNotThrow(() -> taskService.stopped(fullOnlyId, adminId.user()));
            assertEquals(TaskDto.STATUS_STOP, seed.findTaskDoc(fullOnlyId).getString("status"));
            taskService.stopped(task2Id, adminId.user());
            assertEquals(TaskDto.STATUS_STOP, seed.findTaskDoc(task2Id).getString("status"), "前置哨兵：task2 必须流转至 stop");
        } finally {
            ReflectionTestUtils.setField(taskService, "logCollectorService", originalLc);
        }

        TaskDto capturedT1 = capturedEndDtos.stream().filter(d -> task1Id.equals(d.getId())).findFirst().orElse(null);
        TaskDto capturedT2 = capturedEndDtos.stream().filter(d -> task2Id.equals(d.getId())).findFirst().orElse(null);
        assertNotNull(capturedT1, "前置哨兵：stopped(task1) 必须调用 endConnHeartbeat 并传入非空 TaskDto");
        assertNotNull(capturedT1.getDag(), "前置哨兵：stopped(task1) 传入的 TaskDto 必须已投影 dag");
        assertNotNull(capturedT2, "前置哨兵：stopped(task2) 必须调用 endConnHeartbeat 并传入非空 TaskDto");

        // 2. Strict XFAIL 锁开源生产缺陷 TM-DEF-46：
        // TaskServiceImpl#stoppedInternal:L5916 投影漏 "type" 与 "syncType"，致 L5946 传入 endConnHeartbeat 的 TaskDto
        // syncType/type 恒为 null，ConnHeartbeatUtils.checkTask 恒返 false，任务停止永远无法退订心跳引用和归零暂停心跳！
        Document hbFinal = seed.findTaskDoc(hbId);
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#6/TM-DEF-46",
                "TaskServiceImpl#stoppedInternal:L5916 checkExistById 投影漏 \"type\" 与 \"syncType\"，致 L5946 endConnHeartbeat 的 ConnHeartbeatUtils.checkTask 恒返 false，业务任务停止永不退订或暂停心跳",
                "stopped 传入 endConnHeartbeat 的 TaskDto 必须投影 type/syncType 并通过 checkTask",
                () -> {
                    if (isEnterpriseRuntime()) {
                        assertAll("stopped 传入 endConnHeartbeat 的 TaskDto 必须投影 type/syncType 并通过 checkTask",
                                () -> assertNotNull(capturedT1.getType(), "TaskDto.type 不得为 null"),
                                () -> assertNotNull(capturedT1.getSyncType(), "TaskDto.syncType 不得为 null"),
                                () -> assertTrue(ConnHeartbeatUtils.checkTask(capturedT1.getType(), capturedT1.getSyncType()),
                                        "ConnHeartbeatUtils.checkTask 必须返回 true"),
                                () -> assertTrue(hbFinal.getList("heartbeatTasks", String.class).isEmpty(),
                                        "末任务停止后 heartbeatTasks 必须归空: " + hbFinal.getList("heartbeatTasks", String.class)),
                                () -> assertTrue(List.of(TaskDto.STATUS_STOPPING, TaskDto.STATUS_STOP).contains(hbFinal.getString("status")),
                                        "归零后心跳任务必须被 pause 停止，实际=" + hbFinal.getString("status")));
                    } else {
                        assertAll("stopped 传入 endConnHeartbeat 的 TaskDto 必须投影 type/syncType 并通过 checkTask",
                                () -> assertNotNull(capturedT1.getType(), "TaskDto.type 不得为 null"),
                                () -> assertNotNull(capturedT1.getSyncType(), "TaskDto.syncType 不得为 null"),
                                () -> assertTrue(ConnHeartbeatUtils.checkTask(capturedT1.getType(), capturedT1.getSyncType()),
                                        "ConnHeartbeatUtils.checkTask 必须返回 true"));
                    }
                });
    }

    // ==================== TM-01.6-06 ====================

    @Test
    @DisplayName("TM-01.6-06 heartbeatTaskRunning 健康投影（find/findById/findTaskDetailById）与多源一票否决聚合")
    void tm01_6_06_shouldProjectHeartbeatTaskRunningAndVetoWhenAnySourceHeartbeatStopped() throws Exception {
        ObjectId taskRunId = seed.seedMigrateTask(seed.uniqueName("tm01606-run"), TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        ObjectId taskVetoId = seed.seedMigrateTask(seed.uniqueName("tm01606-veto"), TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("t2"), adminId.user());
        ObjectId taskNoneId = seed.seedMigrateTask(seed.uniqueName("tm01606-none"), TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("t3"), adminId.user());

        // taskRunId 关联 wait_run + running 心跳 → true
        seedHeartbeatTask(seed.uniqueName("hb-wr"), TaskDto.STATUS_WAIT_RUN, srcConnId.toHexString(), List.of(taskRunId.toHexString()));
        seedHeartbeatTask(seed.uniqueName("hb-rn"), TaskDto.STATUS_RUNNING, tgtConnId.toHexString(), List.of(taskRunId.toHexString()));

        // taskVetoId 关联 1 个 error + 1 个 running（后插入的 running 严禁覆盖 error 的 false！）
        seedHeartbeatTask(seed.uniqueName("hb-err"), TaskDto.STATUS_ERROR, srcConnId.toHexString(), List.of(taskVetoId.toHexString()));
        seedHeartbeatTask(seed.uniqueName("hb-ok-after"), TaskDto.STATUS_RUNNING, tgtConnId.toHexString(), List.of(taskVetoId.toHexString()));

        // taskNoneId 仅关联软删（is_deleted=true）心跳 → null
        ObjectId delHbId = seedHeartbeatTask(seed.uniqueName("hb-softdel"), TaskDto.STATUS_RUNNING, srcConnId.toHexString(), List.of(taskNoneId.toHexString()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(delHbId)), Update.update("is_deleted", true), TmTestData.COLL_TASK);

        // 1. TaskController#find（列表查询批量回填）
        String filterJson = MAPPER.writeValueAsString(Map.of(
                "where", Map.of("_id", Map.of("$in", List.of(taskRunId.toHexString(), taskVetoId.toHexString(), taskNoneId.toHexString())))));
        HttpResponse<String> listResp = httpGet(
                "/api/Task?filter=" + URLEncoder.encode(filterJson, StandardCharsets.UTF_8),
                adminId.bearerHeaders());
        assertEquals(200, listResp.statusCode(), listResp.body());
        Map<String, JsonNode> byId = new LinkedHashMap<>();
        MAPPER.readTree(listResp.body()).path("data").path("items").forEach(n -> byId.put(n.path("id").asText(), n));
        assertAll("GET /api/Task 列表投影 heartbeatTaskRunning",
                () -> assertTrue(byId.get(taskRunId.toHexString()).path("heartbeatTaskRunning").asBoolean(false)),
                () -> assertFalse(byId.get(taskVetoId.toHexString()).path("heartbeatTaskRunning").asBoolean(true)),
                () -> assertTrue(byId.get(taskNoneId.toHexString()).path("heartbeatTaskRunning").isNull()
                        || byId.get(taskNoneId.toHexString()).path("heartbeatTaskRunning").isMissingNode())
        );

        // 2. TaskController#findById（GET /api/Task/{id}）
        JsonNode byIdRun = MAPPER.readTree(httpGet("/api/Task/" + taskRunId.toHexString(), adminId.bearerHeaders()).body()).path("data");
        JsonNode byIdVeto = MAPPER.readTree(httpGet("/api/Task/" + taskVetoId.toHexString(), adminId.bearerHeaders()).body()).path("data");
        JsonNode byIdNone = MAPPER.readTree(httpGet("/api/Task/" + taskNoneId.toHexString(), adminId.bearerHeaders()).body()).path("data");
        assertAll("GET /api/Task/{id} 回填 heartbeatTaskRunning",
                () -> assertTrue(byIdRun.path("heartbeatTaskRunning").asBoolean(false)),
                () -> assertFalse(byIdVeto.path("heartbeatTaskRunning").asBoolean(true)),
                () -> assertTrue(byIdNone.path("heartbeatTaskRunning").isNull() || byIdNone.path("heartbeatTaskRunning").isMissingNode())
        );

        // 3. TaskController#findTaskDetailById（GET /api/Task/findTaskDetailById/{id}）
        JsonNode detailRun = MAPPER.readTree(httpGet("/api/Task/findTaskDetailById/" + taskRunId.toHexString(), adminId.bearerHeaders()).body()).path("data");
        JsonNode detailVeto = MAPPER.readTree(httpGet("/api/Task/findTaskDetailById/" + taskVetoId.toHexString(), adminId.bearerHeaders()).body()).path("data");
        assertAll("GET /api/Task/findTaskDetailById/{id} 回填 heartbeatTaskRunning",
                () -> assertTrue(detailRun.path("heartbeatTaskRunning").asBoolean(false)),
                () -> assertFalse(detailVeto.path("heartbeatTaskRunning").asBoolean(true))
        );
    }

    // ==================== TM-01.6-07 ====================

    @Test
    @DisplayName("TM-01.6-07 GET /api/Connections/{id}/heartbeat-task 过滤删除态与控制台正反向关联视图")
    void tm01_6_07_shouldFilterDeletedHeartbeatTasksAndExposeConsoleBidirectionalRelations() throws Exception {
        ObjectId biz1 = seed.seedMigrateTask(seed.uniqueName("tm01607-b1"), TaskDto.STATUS_RUNNING, srcConnId, tgtConnId, List.of("t1"), adminId.user());
        ObjectId biz2 = seed.seedMigrateTask(seed.uniqueName("tm01607-b2"), TaskDto.STATUS_STOP, srcConnId, tgtConnId, List.of("t2"), adminId.user());

        ObjectId activeHb = seedHeartbeatTask(seed.uniqueName("hb-active"), TaskDto.STATUS_RUNNING, srcConnId.toHexString(),
                List.of(biz1.toHexString(), biz2.toHexString()));
        ObjectId softDeletedHb = seedHeartbeatTask(seed.uniqueName("hb-softdel"), TaskDto.STATUS_RUNNING, srcConnId.toHexString(), List.of(biz1.toHexString()));
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(softDeletedHb)), Update.update("is_deleted", true), TmTestData.COLL_TASK);
        ObjectId deletingHb = seedHeartbeatTask(seed.uniqueName("hb-deleting"), TaskDto.STATUS_DELETING, srcConnId.toHexString(), List.of());
        ObjectId delFailedHb = seedHeartbeatTask(seed.uniqueName("hb-delfail"), TaskDto.STATUS_DELETE_FAILED, srcConnId.toHexString(), List.of());

        // 1. GET /api/Connections/{id}/heartbeat-task 仅返回活跃心跳，排除 is_deleted=true / deleting / delete_failed
        HttpResponse<String> connHbResp = httpGet("/api/Connections/" + srcConnId.toHexString() + "/heartbeat-task", adminId.bearerHeaders());
        assertEquals(200, connHbResp.statusCode(), connHbResp.body());
        Set<String> returnedIds = new HashSet<>();
        MAPPER.readTree(connHbResp.body()).path("data").forEach(n -> returnedIds.add(n.asText()));
        assertEquals(Set.of(activeHb.toHexString()), returnedIds,
                "必须排除 softDeleted/deleting/delete_failed 心跳，实际=" + returnedIds + " (excluded=" + softDeletedHb + "," + deletingHb + "," + delFailedHb + ")");

        // 2. 控制台正向：从业务任务 biz1 查到 activeHb
        HttpResponse<String> fwdResp = httpPostJson("/api/task-console/relations",
                MAPPER.writeValueAsString(Map.of("taskId", biz1.toHexString(), "type", RelationTaskRequest.type_ConnHeartbeat)),
                adminId.bearerHeaders());
        assertEquals(200, fwdResp.statusCode());
        List<String> fwdIds = extractRelationIds(MAPPER.readTree(fwdResp.body()).path("data"));
        assertEquals(List.of(activeHb.toHexString()), fwdIds);

        // 3. 控制台反向：从 activeHb 查出 heartbeatTasks 中全部业务任务 [biz1, biz2]
        HttpResponse<String> revResp = httpPostJson("/api/task-console/relations",
                MAPPER.writeValueAsString(Map.of("taskId", activeHb.toHexString(), "type", RelationTaskRequest.type_ConnHeartbeat)),
                adminId.bearerHeaders());
        assertEquals(200, revResp.statusCode());
        Set<String> revIds = new HashSet<>(extractRelationIds(MAPPER.readTree(revResp.body()).path("data")));
        assertEquals(Set.of(biz1.toHexString(), biz2.toHexString()), revIds);
    }

    // ==================== TM-01.6-08 ====================

    @Test
    @DisplayName("TM-01.6-08 关闭心跳开关与删数据源级联清理及 isInit/跨租户连接保护")
    void tm01_6_08_shouldCascadeDeleteHeartbeatOnDisableOrDeleteWhileGuardingInitAndCrossTenant() throws Exception {
        // 1. PATCH /api/Connections/{id}：heartbeatEnable=true 或 null 不误删；显式 false 级联软删心跳任务
        ObjectId connPatch = seedHeartbeatCapableConn("hb-patch", null);
        ObjectId hbPatchId = seedHeartbeatTask(seed.uniqueName("hb-for-patch"), TaskDto.STATUS_STOP, connPatch.toHexString(), List.of());

        HttpResponse<String> patchNull = httpPatchJson("/api/Connections/" + connPatch.toHexString(),
                MAPPER.writeValueAsString(Map.of("name", seed.uniqueName("hb-patch-ren1"))), adminId.bearerHeaders());
        assertEquals("ok", MAPPER.readTree(patchNull.body()).path("code").asText(), patchNull.body());
        assertFalse(Boolean.TRUE.equals(seed.findTaskDoc(hbPatchId).getBoolean("is_deleted")), "heartbeatEnable=null 不得误删心跳");

        HttpResponse<String> patchTrue = httpPatchJson("/api/Connections/" + connPatch.toHexString(),
                MAPPER.writeValueAsString(Map.of("heartbeatEnable", true)), adminId.bearerHeaders());
        assertEquals("ok", MAPPER.readTree(patchTrue.body()).path("code").asText(), patchTrue.body());
        assertFalse(Boolean.TRUE.equals(seed.findTaskDoc(hbPatchId).getBoolean("is_deleted")), "heartbeatEnable=true 不得误删心跳");

        HttpResponse<String> patchFalse = httpPatchJson("/api/Connections/" + connPatch.toHexString(),
                MAPPER.writeValueAsString(Map.of("heartbeatEnable", false)), adminId.bearerHeaders());
        assertEquals("ok", MAPPER.readTree(patchFalse.body()).path("code").asText(), patchFalse.body());
        assertTrue(Boolean.TRUE.equals(seed.findTaskDoc(hbPatchId).getBoolean("is_deleted")), "heartbeatEnable=false 必须级联软删心跳任务");

        // 2. DELETE /api/Connections/{id}：正常数据源级联清理其心跳任务
        ObjectId connDel = seedHeartbeatCapableConn("hb-del", null);
        ObjectId hbDelId = seedHeartbeatTask(seed.uniqueName("hb-for-del"), TaskDto.STATUS_STOP, connDel.toHexString(), List.of());
        HttpResponse<String> delOkResp = httpRequest("DELETE", "/api/Connections/" + connDel.toHexString(), null, adminId.bearerHeaders());
        assertEquals(200, delOkResp.statusCode(), delOkResp.body());
        assertEquals("ok", MAPPER.readTree(delOkResp.body()).path("code").asText(), delOkResp.body());
        assertTrue(Boolean.TRUE.equals(seed.findTaskDoc(hbDelId).getBoolean("is_deleted")), "删除数据源必须级联清理心跳任务");

        // 3. isInit=true 数据源 → 抛 Datasource.IsInit 且绝不清理心跳任务
        ObjectId initConn = seedHeartbeatCapableConn("hb-init", null);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(initConn)), Update.update("isInit", true), TmTestData.COLL_CONNECTIONS);
        ObjectId hbInitId = seedHeartbeatTask(seed.uniqueName("hb-for-init"), TaskDto.STATUS_STOP, initConn.toHexString(), List.of());
        HttpResponse<String> delInitResp = httpRequest("DELETE", "/api/Connections/" + initConn.toHexString(), null, adminId.bearerHeaders());
        assertEquals("Datasource.IsInit", MAPPER.readTree(delInitResp.body()).path("code").asText(), delInitResp.body());
        assertFalse(Boolean.TRUE.equals(seed.findTaskDoc(hbInitId).getBoolean("is_deleted")), "isInit 连接被拦截时绝不能清理其心跳任务");

        // 4. 跨租户用户尝试删除他人数据源 → 抛 Datasource.NotFound 且绝不清理他人心跳任务
        MultiTenantAuthFixture.Identity otherTenant = auth.admin("other-hb-tenant-" + shortTag());
        ObjectId victimConn = seedHeartbeatCapableConn("hb-victim", null);
        ObjectId victimHbId = seedHeartbeatTask(seed.uniqueName("hb-victim"), TaskDto.STATUS_STOP, victimConn.toHexString(), List.of());
        HttpResponse<String> crossTenantDel = httpRequest("DELETE", "/api/Connections/" + victimConn.toHexString(), null, otherTenant.bearerHeaders());
        assertEquals("Datasource.NotFound", MAPPER.readTree(crossTenantDel.body()).path("code").asText(), crossTenantDel.body());
        assertFalse(Boolean.TRUE.equals(seed.findTaskDoc(victimHbId).getBoolean("is_deleted")), "跨租户越权删连接绝不能清理他人心跳任务");
    }

    // ==================== TM-01.6-09 ====================

    @Test
    @DisplayName("TM-01.6-09 首次启动自动创建系统 Dummy 连接经 WS 加载心跳表元数据并拉起心跳任务")
    void tm01_6_09_shouldGenerateSystemDummyConnectionAndHeartbeatTaskAndScheduleViaWs() {
        String dummyPdkHash = "pdk-dummy-hb-" + shortTag();
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", ConnHeartbeatUtils.PDK_ID)
                .append("pdkHash", dummyPdkHash)
                .append("pdkType", "pdk")
                .append("pdkAPIBuildNumber", 1)
                .append("type", ConnHeartbeatUtils.PDK_NAME)
                .append("name", ConnHeartbeatUtils.PDK_NAME)
                .append("scope", "public")
                .append("is_deleted", false)
                .append("properties", "{\"connection\":{\"properties\":{}}}")
                .append("expression", "{}")
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        DataSourceDefinitionDto dummyDef = new DataSourceDefinitionDto();
        dummyDef.setType(ConnHeartbeatUtils.PDK_NAME);
        dummyDef.setPdkHash(dummyPdkHash);

        String agentId = "agent-hb-dummy-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        mqReceiversToClean.add(agentId);

        ObjectId bizSrcConn = seedHeartbeatCapableConn("hb-biz-src", null);
        String bizSrcName = seed.findDocById(TmTestData.COLL_CONNECTIONS, bizSrcConn).getString("name");
        ObjectId bizTaskId = seed.seedMigrateTask(seed.uniqueName("tm01609-biz"), TaskDto.STATUS_WAIT_START, bizSrcConn, tgtConnId, List.of("orders"), adminId.user());

        // 1. 验证 ConnHeartbeatUtils.generateConnections & generateTask 核心契约
        DataSourceConnectionDto generatedDummy = ConnHeartbeatUtils.generateConnections(bizSrcConn.toHexString(), dummyDef);
        assertAll("系统 Dummy 连接构造契约",
                () -> assertEquals(ConnHeartbeatUtils.CONNECTION_NAME, generatedDummy.getName()),
                () -> assertEquals(CreateTypeEnum.System, generatedDummy.getCreateType()),
                () -> assertEquals(ConnHeartbeatUtils.MODE, generatedDummy.getConfig().get("mode")),
                () -> assertEquals(ConnHeartbeatUtils.TABLE_NAME, generatedDummy.getConfig().get("table_name"))
        );

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, adminId.user().getExternalUserId())) {
            engine.stubTestConnection(true, null);

            // 2. 真库持久化系统 Dummy 连接 + 播种 _tapdata_heartbeat_table 元数据，并经 create -> confirmById -> start 调度拉起心跳任务
            DataSourceConnectionDto savedDummy = dataSourceService.add(generatedDummy, adminId.user());
            assertNotNull(savedDummy.getId());
            extraConnIdsToClean.add(savedDummy.getId());
            seed.seedMetadataTable(savedDummy.getId(), ConnHeartbeatUtils.TABLE_NAME, "id", List.of("ts"), adminId.user());

            TaskDto generatedHb = ConnHeartbeatUtils.generateTask(
                    bizTaskId.toHexString(),
                    bizSrcConn.toHexString(), bizSrcName, "Mysql", "mysql-hash",
                    savedDummy.getId().toHexString(), savedDummy.getDatabase_type(), savedDummy.getPdkHash());
            assertAll("心跳任务 DAG 与配置构造契约",
                    () -> assertEquals("Heartbeat-" + bizSrcName, generatedHb.getName()),
                    () -> assertEquals(TaskDto.SYNC_TYPE_CONN_HEARTBEAT, generatedHb.getSyncType()),
                    () -> assertEquals(TaskDto.TYPE_INITIAL_SYNC_CDC, generatedHb.getType()),
                    () -> assertTrue(generatedHb.getHeartbeatTasks().contains(bizTaskId.toHexString()))
            );
            TableNode tgtNode = (TableNode) generatedHb.getDag().getTargets().stream().findFirst().orElseThrow();
            assertEquals(List.of("id"), tgtNode.getUpdateConditionFields(), "目标心跳表 updateConditionFields 必须为 [\"id\"]");

            TaskDto createdHb = taskService.create(generatedHb, adminId.user());
            extraTaskIdsToClean.add(createdHb.getId().toHexString());
            TaskDto confirmedHb = taskService.confirmById(createdHb, adminId.user(), true);
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(confirmedHb.getId())),
                    Update.update("transformed", true), TmTestData.COLL_TASK);
            taskService.start(confirmedHb.getId(), adminId.user());

            awaitUntil(Duration.ofSeconds(10), () -> {
                Document hbDoc = seed.findTaskDoc(confirmedHb.getId());
                return hbDoc != null && ConnHeartbeatUtils.isTaskRunningStatus(hbDoc.getString("status"));
            }, "生成并确认的心跳任务经 start 必须进入 scheduling/wait_run/running 调度态");
            assertEquals(TaskDto.SYNC_TYPE_CONN_HEARTBEAT, seed.findTaskDoc(confirmedHb.getId()).getString("syncType"));
        }
    }

    // ==================== TM-01.6-10 ====================

    @Test
    @DisplayName("TM-01.6-10 缺失 Dummy 定义或心跳异常降级写 WARN 日志且绝不阻断主任务启动")
    void tm01_6_10_shouldNotBlockMainTaskStartWhenDummyMissingOrHeartbeatAbnormal() {
        String agentId = "agent-hb-degrade-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        mqReceiversToClean.add(agentId);

        ObjectId bizSrcConn = seedHeartbeatCapableConn("hb-degrade-src", null);
        ObjectId mainTaskId = seed.seedMigrateTask(seed.uniqueName("tm01610-main"), TaskDto.STATUS_WAIT_START, bizSrcConn, tgtConnId, List.of("orders"), adminId.user());
        extraTaskIdsToClean.add(mainTaskId.toHexString());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(mainTaskId)),
                new Update().set("transformed", true).set("agentId", agentId), TmTestData.COLL_TASK);

        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, adminId.user().getExternalUserId())) {
            if (isEnterpriseRuntime()) {
                // 场景 A：隔离并移除全局 pdkId=dummy 定义（@AfterEach 自动恢复），验证 getSystemDummyConnection 返回 null 静默早返不阻塞主任务
                mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                        .find(new Document("pdkId", ConnHeartbeatUtils.PDK_ID))
                        .into(removedDummyDefsToRestore);
                mongoTemplate.getCollection(TmTestData.COLL_DATABASE_TYPES)
                        .deleteMany(new Document("pdkId", ConnHeartbeatUtils.PDK_ID));
                assertDoesNotThrow(() -> taskService.start(taskService.findById(mainTaskId, adminId.user()), adminId.user(), "01"));

                // 场景 B：预置系统 Dummy 连接 + 心跳表元数据，但预占重名任务 Heartbeat-<connName> 使心跳创建抛 Task.RepeatName
                // 触发真实 startConnHeartbeat catch 写 Level.WARN 日志且绝不阻断第二主任务启动
                String dummyHash = "pdk-dummy-catch-" + shortTag();
                seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                        .append("pdkId", ConnHeartbeatUtils.PDK_ID)
                        .append("pdkHash", dummyHash)
                        .append("pdkType", "pdk")
                        .append("pdkAPIBuildNumber", 1)
                        .append("type", ConnHeartbeatUtils.PDK_NAME)
                        .append("name", ConnHeartbeatUtils.PDK_NAME)
                        .append("scope", "public")
                        .append("is_deleted", false)
                        .append("properties", "{\"connection\":{\"properties\":{}}}")
                        .append("expression", "{}")
                        .append("user_id", adminId.user().getUserId())
                        .append("customId", adminId.user().getCustomerId())
                        .append("createTime", new Date())
                        .append("last_updated", new Date()));
                DataSourceDefinitionDto dummyDef = new DataSourceDefinitionDto();
                dummyDef.setType(ConnHeartbeatUtils.PDK_NAME);
                dummyDef.setPdkHash(dummyHash);
                DataSourceConnectionDto savedDummy = dataSourceService.add(
                        ConnHeartbeatUtils.generateConnections(bizSrcConn.toHexString(), dummyDef), adminId.user());
                extraConnIdsToClean.add(savedDummy.getId());
                seed.seedMetadataTable(savedDummy.getId(), ConnHeartbeatUtils.TABLE_NAME, "id", List.of("ts"), adminId.user());

                String srcConnName = seed.findDocById(TmTestData.COLL_CONNECTIONS, bizSrcConn).getString("name");
                ObjectId collidingNameTaskId = seed.seedMigrateTask("Heartbeat-" + srcConnName, TaskDto.STATUS_EDIT, srcConnId, tgtConnId, List.of("orders"), adminId.user());
                extraTaskIdsToClean.add(collidingNameTaskId.toHexString());

                ObjectId mainTaskBId = seed.seedMigrateTask(seed.uniqueName("tm01610-main-b"), TaskDto.STATUS_WAIT_START, bizSrcConn, tgtConnId, List.of("orders"), adminId.user());
                extraTaskIdsToClean.add(mainTaskBId.toHexString());
                mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(mainTaskBId)),
                        new Update().set("transformed", true).set("agentId", agentId), TmTestData.COLL_TASK);

                assertDoesNotThrow(() -> taskService.start(taskService.findById(mainTaskBId, adminId.user()), adminId.user(), "01"));
                long warnLogCount = mongoTemplate.getCollection(COLL_MONITORING_LOGS).countDocuments(
                        new Document("taskId", mainTaskBId.toHexString()).append("level", "WARN"));
                assertTrue(warnLogCount >= 1L, "Enterprise startConnHeartbeat 异常降级必须在 monitoringLogs 中记录 Level.WARN 启动日志");
                awaitUntil(Duration.ofSeconds(10), () -> {
                    Document docB = seed.findTaskDoc(mainTaskBId);
                    return docB != null && ConnHeartbeatUtils.isTaskRunningStatus(docB.getString("status"));
                }, "心跳异常降级绝不能阻断主同步任务 B 调度");
            } else {
                // OSS：诚实通过轻量探针确认 start(..., "01") 触发 tm-oss startConnHeartbeat 钩子（空实现），且主任务顺利完成调度进入活跃态
                List<String> invokedForTasks = new CopyOnWriteArrayList<>();
                LogCollectorService originalLc = (LogCollectorService) ReflectionTestUtils.getField(taskService, "logCollectorService");
                LogCollectorService probeHook = wrapLogCollectorHook(originalLc, (u, dto) -> {
                    if (dto != null && dto.getId() != null) {
                        invokedForTasks.add(dto.getId().toHexString());
                    }
                }, null);
                ReflectionTestUtils.setField(taskService, "logCollectorService", probeHook);
                try {
                    assertDoesNotThrow(() -> taskService.start(taskService.findById(mainTaskId, adminId.user()), adminId.user(), "01"));
                } finally {
                    ReflectionTestUtils.setField(taskService, "logCollectorService", originalLc);
                }
                assertTrue(invokedForTasks.contains(mainTaskId.toHexString()), "start(..., \"01\") 必须调用 startConnHeartbeat 钩子");
                assertEquals(0L, countActiveHeartbeatsByConn(bizSrcConn.toHexString()), "OSS 空实现不得生成心跳任务文档");
            }

            awaitUntil(Duration.ofSeconds(10), () -> {
                Document mainDoc = seed.findTaskDoc(mainTaskId);
                return mainDoc != null && ConnHeartbeatUtils.isTaskRunningStatus(mainDoc.getString("status"));
            }, "心跳降级或空实现绝不能阻断主同步任务完成调度");
            assertNotNull(engine.receivedMessages());
        }
    }

    // ==================== TM-01.6-11 ====================

    @Test
    @DisplayName("TM-01.6-11 运行中心跳任务级联删除 pause->stopping->stop->remove 轮询闭环（TAP-12016）")
    void tm01_6_11_shouldPollPauseToStopAndRemoveRunningHeartbeatTaskOnDeleteByConnId() throws Exception {
        String agentId = "agent-hb-12016-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        mqReceiversToClean.add(agentId);

        ObjectId targetConn = seedHeartbeatCapableConn("hb-12016-conn", null);
        ObjectId runningHbId = seedHeartbeatTask(seed.uniqueName("hb-12016-run"), TaskDto.STATUS_RUNNING, targetConn.toHexString(), List.of());
        extraTaskIdsToClean.add(runningHbId.toHexString());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(runningHbId)),
                Update.update("agentId", agentId), TmTestData.COLL_TASK);

        ExecutorService pool = Executors.newSingleThreadExecutor(r -> new Thread(r, "tm01611-engine-cb"));
        List<String> observedTransitions = new CopyOnWriteArrayList<>();
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, adminId.user().getExternalUserId())) {
            // 异步模拟真实引擎状态回执：
            // 1) 观察到 pause 切入 stopping -> 经 taskService.stopped 推进到 stop（解除 500ms 轮询阻塞）
            // 2) 观察到 remove 切入 deleting -> 经 taskResetLogService.save(TASK_SUCCEED) 完成 afterRemove 软删
            Future<?> engineCallbackFuture = pool.submit(() -> {
                awaitUntil(Duration.ofSeconds(10),
                        () -> TaskDto.STATUS_STOPPING.equals(seed.findTaskDoc(runningHbId).getString("status")),
                        "deleteHeartbeatByConnId 必须先 pause 将运行中心跳切入 stopping");
                observedTransitions.add(TaskDto.STATUS_STOPPING);
                taskService.stopped(runningHbId, adminId.user());
                observedTransitions.add(TaskDto.STATUS_STOP);

                awaitUntil(Duration.ofSeconds(10), () -> {
                    Document doc = seed.findTaskDoc(runningHbId);
                    return TaskDto.STATUS_DELETING.equals(doc.getString("status"))
                            || Boolean.TRUE.equals(doc.getBoolean("is_deleted"));
                }, "心跳停止后 deleteHeartbeatByConnId 必须触发 remove");

                Document afterRemoveCall = seed.findTaskDoc(runningHbId);
                if (!Boolean.TRUE.equals(afterRemoveCall.getBoolean("is_deleted"))) {
                    observedTransitions.add(TaskDto.STATUS_DELETING);
                    TaskResetEventDto doneEvent = new TaskResetEventDto();
                    doneEvent.setTaskId(runningHbId.toHexString());
                    doneEvent.setStatus(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED);
                    doneEvent.setLevel(com.tapdata.tm.commons.task.constant.Level.INFO);
                    taskResetLogService.save(doneEvent, adminId.user());
                }
            });

            int deletedCount = taskService.deleteHeartbeatByConnId(adminId.user(), targetConn.toHexString());
            engineCallbackFuture.get(15, TimeUnit.SECONDS);

            Document finalDoc = seed.findTaskDoc(runningHbId);
            assertAll("TAP-12016 pause->stopping->stop->remove 完整闭环校验",
                    () -> assertEquals(1, deletedCount),
                    () -> assertTrue(observedTransitions.contains(TaskDto.STATUS_STOPPING), "必须经过 stopping 阶段，严禁跳过停机直接硬删"),
                    () -> assertTrue(observedTransitions.contains(TaskDto.STATUS_STOP)),
                    () -> assertTrue(Boolean.TRUE.equals(finalDoc.getBoolean("is_deleted")), "最终心跳文档必须已软删: " + finalDoc)
            );
            assertNotNull(engine.receivedMessages());
        } finally {
            pool.shutdownNow();
        }
    }

    // ==================== TM-01.6-12 ====================

    @Test
    @DisplayName("TM-01.6-12 主任务启停全链路联动心跳状态一致性、startFlag 防重入与 OSS 空实现边界")
    void tm01_6_12_shouldSyncHeartbeatLifecycleWithStartFlagGuardAndOssNoOpBoundary() {
        String agentId = "agent-hb-sync-" + shortTag();
        seed.seedOnlineWorker(agentId, adminId.user());
        mqReceiversToClean.add(agentId);

        ObjectId bizSrcConn = seedHeartbeatCapableConn("hb-flag-src", null);
        ObjectId taskFlag0Id = seed.seedMigrateTask(seed.uniqueName("tm01612-flag0"), TaskDto.STATUS_WAIT_START, bizSrcConn, tgtConnId, List.of("orders"), adminId.user());
        ObjectId taskFlag1Id = seed.seedMigrateTask(seed.uniqueName("tm01612-flag1"), TaskDto.STATUS_WAIT_START, bizSrcConn, tgtConnId, List.of("orders"), adminId.user());
        extraTaskIdsToClean.add(taskFlag0Id.toHexString());
        extraTaskIdsToClean.add(taskFlag1Id.toHexString());
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskFlag0Id)),
                new Update().set("transformed", true).set("agentId", agentId), TmTestData.COLL_TASK);
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskFlag1Id)),
                new Update().set("transformed", true).set("agentId", agentId), TmTestData.COLL_TASK);

        List<String> startedHbForTasks = new CopyOnWriteArrayList<>();
        List<String> endedHbForTasks = new CopyOnWriteArrayList<>();
        LogCollectorService originalLc = (LogCollectorService) ReflectionTestUtils.getField(taskService, "logCollectorService");

        // 1. 显式验证 OSS 边界：非企业运行时 logCollectorService 必为 tm-oss 空实现，不创建心跳任务
        if (!isEnterpriseRuntime()) {
            assertFalse(isFromEnterpriseJar(originalLc.getClass()), "OSS 运行时应装配 tm-oss 空实现");
            long before = countActiveHeartbeatsByConn(bizSrcConn.toHexString());
            originalLc.startConnHeartbeat(adminId.user(), taskService.findById(taskFlag1Id, adminId.user()));
            assertEquals(before, countActiveHeartbeatsByConn(bizSrcConn.toHexString()), "OSS 空实现不得创建心跳文档");
        }

        // 2. 挂委托探针验证 startFlag[1]=='0' 不触发 startConnHeartbeat，startFlag[1]=='1' 触发，stopped 触发 endConnHeartbeat，并验证状态投影联动
        // 预先在 bizSrcConn 播种 1 条 running 心跳（heartbeatTasks=[]），避免 Enterprise 下 start("01") 自动另建心跳与手工播种冲突
        ObjectId hbId = seedHeartbeatTask(seed.uniqueName("hb-lifecycle"), TaskDto.STATUS_RUNNING, bizSrcConn.toHexString(), List.of());
        LogCollectorService probeLc = wrapLogCollectorHook(
                originalLc,
                (u, dto) -> startedHbForTasks.add(dto.getId().toHexString()),
                (u, dto) -> endedHbForTasks.add(dto.getId().toHexString()));
        ReflectionTestUtils.setField(taskService, "logCollectorService", probeLc);
        try (MinimalEngineClient engine = MinimalEngineClient.connect(localPort, agentId, adminId.user().getExternalUserId())) {
            // 2a. startFlag="00" (charAt(1)=='0') → 防重入，严禁调用 startConnHeartbeat
            taskService.start(taskService.findById(taskFlag0Id, adminId.user()), adminId.user(), "00");
            assertFalse(startedHbForTasks.contains(taskFlag0Id.toHexString()), "startFlag[1]=='0' 严禁重复触发 startConnHeartbeat");

            // 2b. startFlag="01" (charAt(1)=='1') → 必须触发 startConnHeartbeat
            taskService.start(taskService.findById(taskFlag1Id, adminId.user()), adminId.user(), "01");
            assertTrue(startedHbForTasks.contains(taskFlag1Id.toHexString()), "startFlag[1]=='1' 必须触发 startConnHeartbeat");

            // 2c. 联动心跳状态投影：Enterprise 已由 startConnHeartbeat 自动追加 taskFlag1Id；OSS 手工补齐关联后验证投影随状态同步变化
            if (!isEnterpriseRuntime()) {
                taskService.update(Query.query(Criteria.where("_id").is(hbId)),
                        Update.update(ConnHeartbeatUtils.TASK_RELATION_FIELD, List.of(taskFlag1Id.toHexString())), adminId.user());
            }
            assertEquals(Boolean.TRUE, taskService.getHeartbeatTaskRunningByTaskId(taskFlag1Id.toHexString()));

            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskFlag1Id)),
                    new Update().set("status", TaskDto.STATUS_STOPPING).set("stopedDate", System.currentTimeMillis()), TmTestData.COLL_TASK);
            taskService.stopped(taskFlag1Id, adminId.user());
            assertTrue(endedHbForTasks.contains(taskFlag1Id.toHexString()), "主任务 stopped 回调必须触发 endConnHeartbeat");

            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(hbId)),
                    Update.update("status", TaskDto.STATUS_STOP), TmTestData.COLL_TASK);
            assertEquals(Boolean.FALSE, taskService.getHeartbeatTaskRunningByTaskId(taskFlag1Id.toHexString()),
                    "心跳停止上报 stop 后主任务 heartbeatTaskRunning 必须实时变为 false");
            assertNotNull(engine.receivedMessages());
        } finally {
            ReflectionTestUtils.setField(taskService, "logCollectorService", originalLc);
        }
    }

    // ==================== 内部辅助方法 ====================

    private ObjectId seedHeartbeatCapableConn(String prefix, String multiInstanceId) {
        String pdkHash = "mysql-hb-hash-" + shortTag();
        List<Document> caps = List.of(
                new Document("_id", CapabilityEnum.STREAM_READ_FUNCTION.getId()).append("id", CapabilityEnum.STREAM_READ_FUNCTION.getId()),
                new Document("_id", CapabilityEnum.CREATE_TABLE_FUNCTION.getId()).append("id", CapabilityEnum.CREATE_TABLE_FUNCTION.getId()),
                new Document("_id", CapabilityEnum.WRITE_RECORD_FUNCTION.getId()).append("id", CapabilityEnum.WRITE_RECORD_FUNCTION.getId()));
        seed.seedRawBson(TmTestData.COLL_DATABASE_TYPES, new Document()
                .append("pdkId", "mysql")
                .append("pdkHash", pdkHash)
                .append("pdkType", "pdk")
                .append("pdkAPIBuildNumber", 1)
                .append("type", "Mysql")
                .append("name", "Mysql")
                .append("scope", "public")
                .append("is_deleted", false)
                .append("properties", "{\"connection\":{\"properties\":{}}}")
                .append("capabilities", caps)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createTime", new Date())
                .append("last_updated", new Date()));
        ObjectId connId = seed.seedConnection(seed.uniqueName(prefix), "Mysql", pdkHash, Map.of("host", "127.0.0.1"), adminId.user());
        Update update = new Update()
                .set("heartbeatEnable", true)
                .set("connection_type", "source_target")
                .set("capabilities", caps);
        if (multiInstanceId != null) {
            update.set("uniqueName", multiInstanceId);
            update.set("multiConnectionInstanceId", multiInstanceId);
        }
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(connId)), update, TmTestData.COLL_CONNECTIONS);
        return connId;
    }

    private ObjectId seedHeartbeatTask(String name, String status, String targetConnId, List<String> linkedTaskIds) {
        String sId = "hb-src-" + shortTag();
        String tId = "hb-tgt-" + shortTag();
        return seed.seedTask(new Document()
                .append("name", name)
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("type", TaskDto.TYPE_INITIAL_SYNC_CDC)
                .append("status", status)
                .append("heartbeatTasks", new ArrayList<>(linkedTaskIds))
                .append("startTime", new Date())
                .append("dag", new Document("nodes", List.of(
                        new Document("id", sId).append("type", "table").append("name", ConnHeartbeatUtils.TABLE_NAME)
                                .append("connectionId", new ObjectId().toHexString()).append("tableName", ConnHeartbeatUtils.TABLE_NAME),
                        new Document("id", tId).append("type", "table").append("name", ConnHeartbeatUtils.TABLE_NAME)
                                .append("connectionId", targetConnId).append("tableName", ConnHeartbeatUtils.TABLE_NAME)))
                        .append("edges", List.of(new Document("source", sId).append("target", tId))))
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("createUser", adminId.user().getUsername()));
    }

    private long countActiveHeartbeatsByConn(String connId) {
        return mongoTemplate.getCollection(TmTestData.COLL_TASK).countDocuments(new Document()
                .append("syncType", TaskDto.SYNC_TYPE_CONN_HEARTBEAT)
                .append("is_deleted", false)
                .append("dag.nodes.connectionId", connId));
    }

    private static DataSourceConnectionDto buildEligibleHeartbeatConn(CapabilityEnum createTableCap) {
        DataSourceConnectionDto dto = new DataSourceConnectionDto();
        dto.setHeartbeatEnable(true);
        dto.setDatabase_type("Mysql");
        dto.setConnection_type("source_target");
        dto.setCapabilities(List.of(
                cap(CapabilityEnum.STREAM_READ_FUNCTION),
                cap(createTableCap),
                cap(CapabilityEnum.WRITE_RECORD_FUNCTION)));
        return dto;
    }

    private static Capability cap(CapabilityEnum e) {
        return Capability.create(e.getId());
    }

    private static List<String> extractRelationIds(JsonNode dataArray) {
        List<String> ids = new ArrayList<>();
        if (dataArray != null && dataArray.isArray()) {
            dataArray.forEach(n -> ids.add(n.path("id").asText()));
        }
        return ids;
    }

    @FunctionalInterface
    private interface HeartbeatHook {
        void accept(UserDetail user, TaskDto taskDto);
    }

    private static LogCollectorService wrapLogCollectorHook(
            LogCollectorService delegate, HeartbeatHook onStart, HeartbeatHook onEnd) {
        return (LogCollectorService) Proxy.newProxyInstance(
                LogCollectorService.class.getClassLoader(),
                new Class<?>[]{LogCollectorService.class},
                (proxy, method, args) -> {
                    if ("startConnHeartbeat".equals(method.getName()) && onStart != null) {
                        onStart.accept((UserDetail) args[0], (TaskDto) args[1]);
                    } else if ("endConnHeartbeat".equals(method.getName()) && onEnd != null) {
                        onEnd.accept((UserDetail) args[0], (TaskDto) args[1]);
                    }
                    return method.invoke(delegate, args);
                });
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 8);
    }
}
