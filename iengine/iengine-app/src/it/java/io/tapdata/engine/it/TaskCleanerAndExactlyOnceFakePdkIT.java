package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import io.tapdata.aspect.TaskResetAspect;
import io.tapdata.entity.aspect.Aspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.cleaner.CleanService;
import io.tapdata.flow.engine.V2.entity.PdkStateMap;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleaner;
import io.tapdata.flow.engine.V2.exactlyonce.write.ExactlyOnceWriteCleanerEntity;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.OpType;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.cleaner.NodeResetDesc;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerContext;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerException;
import io.tapdata.flow.engine.V2.task.cleaner.TaskCleanerService;
import io.tapdata.flow.engine.V2.task.cleaner.TaskDeleteCleaner;
import io.tapdata.flow.engine.V2.task.cleaner.TaskResetCleaner;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskClient;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.observable.logging.appender.AppenderFactory;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-01.4 {@link TaskCleanerService} 入参/运行态拒收守卫、{@link TaskResetCleaner} PDK 外部资源与状态清理、
 * 单节点异常隔离与 {@link TaskDeleteCleaner} 日志缓存删除容错，以及 {@link CleanService} / {@link ExactlyOnceWriteCleaner}（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#114} 4 条 Fake-PDK 用例：
 * {@code ENG-01.4-01}、{@code ENG-01.4-02}、{@code ENG-01.4-03}、{@code ENG-01.4-04}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.4 TaskCleanerService 清理守卫、外部资源释放与 ExactlyOnceWriteCleaner（Fake-PDK）")
class TaskCleanerAndExactlyOnceFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
        Stage6ALifecycleSupport.registerCleanerSyntheticPdk(harness.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-01.4-01 TaskCleanerService 非法入参与运行中任务清理拒收守卫")
    void eng01_4_01_invalidParamsAndRunningTaskGuardRejectCleanWithoutWritingLogs() {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);

        // 1. 非法入参矩阵：空 opType、未知 opType、空 taskId、null operator 均抛 TaskCleanerException(cause=IllegalArgumentException)
        TaskCleanerException blankOp = assertThrows(TaskCleanerException.class,
                () -> TaskCleanerService.clean(new TaskCleanerContext(harness.newObjectIdHex(), operator), "  "));
        assertInstanceOf(IllegalArgumentException.class, blankOp.getCause());
        assertTrue(blankOp.getCause().getMessage().contains("Op type cannot be empty"));

        TaskCleanerException badOp = assertThrows(TaskCleanerException.class,
                () -> TaskCleanerService.clean(new TaskCleanerContext(harness.newObjectIdHex(), operator), "unknown_op"));
        assertInstanceOf(IllegalArgumentException.class, badOp.getCause());
        assertTrue(badOp.getCause().getMessage().contains("Op type is invalid"));

        TaskCleanerException blankTaskId = assertThrows(TaskCleanerException.class,
                () -> TaskCleanerService.clean(new TaskCleanerContext("", operator), OpType.RESET.getOp()));
        assertInstanceOf(IllegalArgumentException.class, blankTaskId.getCause());
        assertTrue(blankTaskId.getCause().getMessage().contains("Task id cannot be empty"));

        TaskCleanerException nullOperator = assertThrows(TaskCleanerException.class,
                () -> TaskCleanerService.clean(new TaskCleanerContext(harness.newObjectIdHex(), null), OpType.RESET.getOp()));
        assertInstanceOf(IllegalArgumentException.class, nullOperator.getCause());
        assertTrue(nullOperator.getCause().getMessage().contains("Client operator cannot be null"));

        // 2. 运行中普通 TaskClient 拒收：异常消息含 status 且严禁写 TaskResetLogs
        String runningId = harness.newObjectIdHex();
        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> mockClient = mock(TaskClient.class);
        when(mockClient.getStatus()).thenReturn("running");
        scheduler.getTaskClientMap().put(runningId, mockClient);
        try {
            TaskCleanerException ex = assertThrows(TaskCleanerException.class,
                    () -> TaskCleanerService.clean(new TaskCleanerContext(runningId, operator), OpType.RESET.getOp()));
            assertTrue(ex.getMessage().contains("current status: running"),
                    "普通 TaskClient 拒收消息必须包含当前状态，实际=" + ex.getMessage());
            assertTrue(findResetLogs(runningId).isEmpty(), "运行中任务被拒收时严禁写入 TaskResetLogs");
        } finally {
            scheduler.getTaskClientMap().remove(runningId);
        }

        // 3. 运行中 HazelcastTaskClient 拒收：消息同时包含 current status 与 jet job status
        String hzRunningId = harness.newObjectIdHex();
        HazelcastTaskClient hzClient = mock(HazelcastTaskClient.class);
        when(hzClient.getStatus()).thenReturn("stopping");
        when(hzClient.getJetStatus()).thenReturn(com.hazelcast.jet.core.JobStatus.RUNNING);
        scheduler.getTaskClientMap().put(hzRunningId, hzClient);
        try {
            TaskCleanerException ex = assertThrows(TaskCleanerException.class,
                    () -> TaskCleanerService.clean(new TaskCleanerContext(hzRunningId, operator), OpType.DELETE.getOp()));
            assertTrue(ex.getMessage().contains("current status: stopping"),
                    "HazelcastTaskClient 拒收消息必须包含 current status，实际=" + ex.getMessage());
            assertTrue(ex.getMessage().contains("jet job status: RUNNING"),
                    "HazelcastTaskClient 拒收消息必须同时包含 jet job status，实际=" + ex.getMessage());
            assertTrue(findResetLogs(hzRunningId).isEmpty(), "运行中任务被拒收时严禁写入 TaskResetLogs");
        } finally {
            scheduler.getTaskClientMap().remove(hzRunningId);
        }
    }

    @Test
    @DisplayName("ENG-01.4-02 TaskResetCleaner 清理 PDK 外部资源、触发 TaskResetAspect、清零 PdkStateMap 与重试 associateId")
    void eng01_4_02_taskResetCleanerReleasesExternalTriggersAspectClearsStateAndWritesExactLogs() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);
        String taskId = harness.newObjectIdHex();
        String connId = harness.newObjectIdHex();
        String nodeId = "clean-node-" + taskId.substring(16);

        try (Stage6ALifecycleSupport.CleanerEndpoint ep = Stage6ALifecycleSupport.CleanerEndpoint.create("reset_ok")) {
            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), connId, "cleaner-conn-ok",
                    Stage6ALifecycleSupport.CLEANER_PDK_ID, Stage6ALifecycleSupport.CLEANER_PDK_HASH, ep.hubKey());

            TableNode tableNode = new TableNode();
            tableNode.setId(nodeId);
            tableNode.setName("orders_table");
            tableNode.setTableName("orders_table");
            tableNode.setConnectionId(connId);
            tableNode.setDatabaseType(Stage6ALifecycleSupport.CLEANER_PDK_ID);

            TaskDto task = new TaskDto();
            task.setId(new ObjectId(taskId));
            task.setName("it-eng014-02-reset-clean");
            task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
            task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            task.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(tableNode))));

            Map<String, Object> doc = harness.runtime().toMap(task);
            doc.put("_id", taskId);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);

            // 预写入 PdkStateMap 哨兵数据
            PdkStateMap stateMap = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), tableNode);
            stateMap.put("slot_cursor", "lsn_999");
            assertEquals("lsn_999", stateMap.get("slot_cursor"));

            // 监听 TaskResetAspect 切面是否真实触发
            AtomicBoolean resetAspectFired = new AtomicBoolean(false);
            AspectObserver<Aspect> observer = aspect -> {
                if (aspect instanceof TaskResetAspect ra && ra.getTask() != null
                        && taskId.equals(ra.getTask().getId().toHexString())) {
                    resetAspectFired.set(true);
                }
            };
            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            aspectManager.registerObserver(TaskResetAspect.class, 100, observer, true);

            try {
                // 通过 TaskCleanerService.clean(..., "reset") 反射路由至 TaskResetCleaner
                TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.RESET.getOp());

                assertEquals(1, ep.releaseCalls(), "必须经 PDKMethod.RELEASE_EXTERNAL 调用 1 次释放外部资源");
                assertTrue(resetAspectFired.get(), "清理数据节点后必须触发 TaskResetAspect");
                assertNull(new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), tableNode).get("slot_cursor"),
                        "清理后 PdkStateMap 必须已清零");

                // 校验 associateId 在 finally 中已释放（二次清理可正常重建并再次执行释放外部资源）
                TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.RESET.getOp());
                assertEquals(2, ep.releaseCalls(),
                        "finally 释放 associateId 后二次清理必须正常重建并执行释放外部资源");

                // 校验首次清理 TaskResetLogs 严格序列与计数器：START -> external(SUCCEED) -> state(SUCCEED) -> TASK_SUCCEED(2,2,0)
                List<Map<String, Object>> logs = findResetLogs(taskId).subList(0, 4);
                assertEquals(4, logs.size(), "TaskResetLogs 应恰好 4 条记录，实际=" + logs);
                assertEquals(TaskResetEventDto.ResetStatusEnum.START.name(), logs.get(0).get("status"));
                assertEquals(NodeResetDesc.task_reset_pdk_node_external_resource.name(), logs.get(1).get("describe"));
                assertEquals(TaskResetEventDto.ResetStatusEnum.SUCCEED.name(), logs.get(1).get("status"));
                assertEquals(NodeResetDesc.task_reset_pdk_node_state.name(), logs.get(2).get("describe"));
                assertEquals(TaskResetEventDto.ResetStatusEnum.SUCCEED.name(), logs.get(2).get("status"));
                assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(), logs.get(3).get("status"));
                assertEquals(2, ((Number) logs.get(3).get("totalEvent")).intValue());
                assertEquals(2, ((Number) logs.get(3).get("succeedEvent")).intValue());
                assertEquals(0, ((Number) logs.get(3).get("failedEvent")).intValue());
            } finally {
                aspectManager.unregisterObserver(TaskResetAspect.class, observer);
                harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-01.4-03 单节点清理异常隔离上报 TASK_FAILED 与 TaskDeleteCleaner 删除日志缓存容错")
    void eng01_4_03_singleNodeFailureIsolationReportsTaskFailedAndDeleteCacheErrorIsTolerated() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);

        // 场景 (1)：节点 A ReleaseExternalFunction 抛异常，不得中断同任务节点 A 的 stateMap 及节点 B 的状态清理，终态必报 TASK_FAILED
        String failTaskId = harness.newObjectIdHex();
        String badConnId = harness.newObjectIdHex();
        String okConnId = harness.newObjectIdHex();
        String badNodeId = "bad-node-" + failTaskId.substring(16);
        String okNodeId = "ok-node-" + failTaskId.substring(16);

        try (Stage6ALifecycleSupport.CleanerEndpoint badEp = Stage6ALifecycleSupport.CleanerEndpoint.create("rel_fail")
                .setReleaseError(new IllegalStateException("pg_slot_drop_permission_denied"));
             Stage6ALifecycleSupport.CleanerEndpoint okEp = Stage6ALifecycleSupport.CleanerEndpoint.create("rel_ok")) {

            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), badConnId, "bad-conn",
                    Stage6ALifecycleSupport.CLEANER_PDK_ID, Stage6ALifecycleSupport.CLEANER_PDK_HASH, badEp.hubKey());
            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), okConnId, "ok-conn",
                    Stage6ALifecycleSupport.CLEANER_PDK_ID, Stage6ALifecycleSupport.CLEANER_PDK_HASH, okEp.hubKey());

            TableNode badNode = new TableNode();
            badNode.setId(badNodeId);
            badNode.setName("bad_src");
            badNode.setTableName("t_bad");
            badNode.setConnectionId(badConnId);
            badNode.setDatabaseType(Stage6ALifecycleSupport.CLEANER_PDK_ID);

            TableNode okNode = new TableNode();
            okNode.setId(okNodeId);
            okNode.setName("ok_tgt");
            okNode.setTableName("t_ok");
            okNode.setConnectionId(okConnId);
            okNode.setDatabaseType(Stage6ALifecycleSupport.CLEANER_PDK_ID);

            TaskDto failTask = new TaskDto();
            failTask.setId(new ObjectId(failTaskId));
            failTask.setName("it-eng014-03-partial-fail");
            failTask.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(badNode, okNode))));
            Map<String, Object> failDoc = harness.runtime().toMap(failTask);
            failDoc.put("_id", failTaskId);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, failDoc);

            PdkStateMap okStateMap = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), okNode);
            okStateMap.put("keep_flag", "dirty");

            try {
                TaskCleanerService.clean(new TaskCleanerContext(failTaskId, operator), OpType.RESET.getOp());

                // 后续节点 okNode 必须继续完成外部资源释放与 stateMap 清理
                assertEquals(1, okEp.releaseCalls(), "首个节点释槽失败不得中断后续节点释放外部资源");
                assertNull(new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), okNode).get("keep_flag"),
                        "后续节点 PdkStateMap 必须继续被清零");

                List<Map<String, Object>> logs = findResetLogs(failTaskId);
                Map<String, Object> failedExternalLog = logs.stream()
                        .filter(l -> NodeResetDesc.task_reset_pdk_node_external_resource.name().equals(l.get("describe"))
                                && TaskResetEventDto.ResetStatusEnum.FAILED.name().equals(l.get("status")))
                        .findFirst().orElse(null);
                assertNotNull(failedExternalLog, "释放异常节点必须记录 FAILED 事件，实际=" + logs);
                assertTrue(String.valueOf(failedExternalLog.get("errorMsg")).contains("pg_slot_drop_permission_denied"),
                        "FAILED 日志 errorMsg 必须包含原始释放异常消息，实际=" + failedExternalLog);
                assertTrue(String.valueOf(failedExternalLog.get("errorStack")).contains(TaskCleanerException.class.getName()),
                        "FAILED 日志 errorStack 必须包装 TaskCleanerException，实际=" + failedExternalLog);
                // 同步校验 TaskCleanerException canRetry=true 构造语义
                assertTrue(new TaskCleanerException("probe", new RuntimeException("io"), true).canRetry());

                Map<String, Object> endLog = logs.get(logs.size() - 1);
                assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_FAILED.name(), endLog.get("status"),
                        "存在节点失败时终态必须上报 TASK_FAILED（严禁假报 TASK_SUCCEED）");
                assertTrue(((Number) endLog.get("failedEvent")).intValue() >= 1);
            } finally {
                harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, failTaskId);
            }
        }

        // 场景 (2)：TaskDeleteCleaner#beforeEndClean 在 DAG 为空时也调用 deleteTaskCache，且异常仅打 warn 仍报 TASK_SUCCEED
        String emptyDagTaskId = harness.newObjectIdHex();
        TaskDto emptyDagTask = new TaskDto();
        emptyDagTask.setId(new ObjectId(emptyDagTaskId));
        emptyDagTask.setName("it-eng014-03-empty-dag-del");
        emptyDagTask.setDag(null);
        Map<String, Object> emptyDoc = harness.runtime().toMap(emptyDagTask);
        emptyDoc.put("_id", emptyDagTaskId);
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, emptyDoc);

        AppenderFactory mockAppenderFactory = mock(AppenderFactory.class);
        doThrow(new RuntimeException("cache_observe_log_delete_boom"))
                .when(mockAppenderFactory).deleteTaskCache(emptyDagTaskId);
        try (MockedStatic<AppenderFactory> mocked = mockStatic(AppenderFactory.class)) {
            mocked.when(AppenderFactory::getInstance).thenReturn(mockAppenderFactory);

            TaskCleanerService.clean(new TaskCleanerContext(emptyDagTaskId, operator), OpType.DELETE.getOp());

            verify(mockAppenderFactory).deleteTaskCache(emptyDagTaskId);
            List<Map<String, Object>> delLogs = findResetLogs(emptyDagTaskId);
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(),
                    delLogs.get(delLogs.size() - 1).get("status"),
                    "deleteTaskCache 抛 RuntimeException 容错后终态仍应上报 TASK_SUCCEED");
        } finally {
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, emptyDagTaskId);
        }
    }

    @Test
    @DisplayName("ENG-01.4-04 CleanService 非法类型拦截与 ExactlyOnceWriteCleaner 注册/更新窗口/扫描删过期/注销")
    void eng01_4_04_cleanServiceInvalidTypeAndExactlyOnceWriteCleanerLifecycle() throws Exception {
        // 1. CleanService#cleanTaskNode 非法 type 抛 IllegalArgumentException("Nonsupport cleaner type: ...")
        CleanService cleanService = new CleanService();
        IllegalArgumentException badType = assertThrows(IllegalArgumentException.class,
                () -> cleanService.cleanTaskNode(harness.newObjectIdHex(), "node-x", "UNKNOWN_CLEAN_TYPE"));
        assertTrue(badType.getMessage().contains("Nonsupport cleaner type: UNKNOWN_CLEAN_TYPE"),
                "非法清理类型应抛出精准消息，实际=" + badType.getMessage());

        // 2. ExactlyOnceWriteCleaner 注册、同 identity 更新 timeWindowDay、扫描按 lt(ts, now - window) + BATCH_SIZE=100 删过期、
        //    缺函数连接器 warn 跳过不崩线程、unregisterCleaner 立即移除
        String connId = harness.newObjectIdHex();
        String noopConnId = harness.newObjectIdHex();
        try (Stage6ALifecycleSupport.CleanerEndpoint ep = Stage6ALifecycleSupport.CleanerEndpoint.create("eo_clean")) {
            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), connId, "eo-conn",
                    Stage6ALifecycleSupport.CLEANER_PDK_ID, Stage6ALifecycleSupport.CLEANER_PDK_HASH, ep.hubKey());
            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), noopConnId, "eo-noop-conn",
                    Stage6ALifecycleSupport.NOOP_CLEANER_PDK_ID, Stage6ALifecycleSupport.NOOP_CLEANER_PDK_HASH, "noop");

            long now = System.currentTimeMillis();
            long expiredTs = now - TimeUnit.DAYS.toMillis(5);
            long freshTs = now - TimeUnit.HOURS.toMillis(2);
            ep.addCacheRow(Map.of("id", "expired_1", ExactlyOnceUtil.TIMESTAMP_COL_NAME, expiredTs, ExactlyOnceUtil.TABLE_NAME_COL_NAME, "t1"));
            ep.addCacheRow(Map.of("id", "fresh_1", ExactlyOnceUtil.TIMESTAMP_COL_NAME, freshTs, ExactlyOnceUtil.TABLE_NAME_COL_NAME, "t1"));

            ExactlyOnceWriteCleaner cleaner = ExactlyOnceWriteCleaner.getInstance();
            @SuppressWarnings("unchecked")
            ConcurrentHashMap<String, ExactlyOnceWriteCleanerEntity> entityMap =
                    (ConcurrentHashMap<String, ExactlyOnceWriteCleanerEntity>) ReflectionTestUtils.getField(cleaner, "cleanerEntityMap");
            assertNotNull(entityMap);

            ExactlyOnceWriteCleanerEntity first = new ExactlyOnceWriteCleanerEntity("t1", "node-eo-1", 10, connId);
            ExactlyOnceWriteCleanerEntity updatedWindow = new ExactlyOnceWriteCleanerEntity("t1", "node-eo-1", 2, connId);
            ExactlyOnceWriteCleanerEntity noopEntity = new ExactlyOnceWriteCleanerEntity("t2", "node-eo-noop", 1, noopConnId);

            cleaner.registerCleaner(first);
            cleaner.registerCleaner(updatedWindow);
            cleaner.registerCleaner(noopEntity);

            try (LogCapture logs = LogCapture.start(ExactlyOnceWriteCleaner.class)) {
                // 同 identity 注册更新 timeWindowDay 为 2 天
                assertEquals(2, entityMap.get(first.identity()).getTimeWindowDay(),
                        "同 identity 再次注册必须更新 timeWindowDay");

                // 主动同步执行一次 ExactlyOnceWriteCleaner 定时扫描逻辑
                invokeCleanerSweepOnce();

                // 断言下发了 BATCH_SIZE=100 与 QueryOperator.lt(ts, ...) 且仅过期记录被删、窗口内记录完好
                assertTrue(ep.queryBatchSizes().contains(ExactlyOnceWriteCleaner.BATCH_SIZE),
                        "查询必须使用 BATCH_SIZE=100，实际=" + ep.queryBatchSizes());
                assertTrue(ep.queryOps().stream().anyMatch(op ->
                                ExactlyOnceUtil.TIMESTAMP_COL_NAME.equals(op.get("key"))),
                        "查询必须按 TIMESTAMP_COL_NAME 过滤，实际=" + ep.queryOps());
                assertEquals(1, ep.deletedRows().size(), "应仅下发 1 条过期记录删除事件");
                assertEquals("expired_1", ep.deletedRows().get(0).get("id"));
                assertEquals(1, ep.cacheRows().size(), "窗口内记录必须完好保留");
                assertEquals("fresh_1", ep.cacheRows().get(0).get("id"));

                // 缺查询/写函数的 noop 连接器仅打 warn 跳过不崩线程
                assertTrue(logs.contains("WARN", "write records or query by advance filter function is null"),
                        "缺查询或写函数时必须打 warn 跳过，实际日志=" + logs.events());
            } finally {
                cleaner.unregisterCleaner(updatedWindow);
                cleaner.unregisterCleaner(noopEntity);
            }

            assertFalse(entityMap.containsKey(first.identity()), "unregisterCleaner 后必须立即从 cleanerEntityMap 移除");
            assertFalse(entityMap.containsKey(noopEntity.identity()));
        }
    }

    private static void invokeCleanerSweepOnce() throws Exception {
        ExactlyOnceWriteCleaner cleaner = ExactlyOnceWriteCleaner.getInstance();
        java.lang.reflect.Method sweepMethod = null;
        for (java.lang.reflect.Method m : ExactlyOnceWriteCleaner.class.getDeclaredMethods()) {
            if (m.getName().startsWith("lambda$new$") && m.getParameterCount() == 0) {
                sweepMethod = m;
                break;
            }
        }
        assertNotNull(sweepMethod, "未找到 ExactlyOnceWriteCleaner 定时扫描方法");
        sweepMethod.setAccessible(true);
        sweepMethod.invoke(cleaner);
    }

    private List<Map<String, Object>> findResetLogs(String taskId) {
        List<Map<String, Object>> all = harness.tm().find(ConnectorConstant.TASK_RESET_LOGS_COLLECTION);
        return all.stream()
                .filter(d -> taskId.equals(String.valueOf(d.get("taskId"))))
                .toList();
    }
}
