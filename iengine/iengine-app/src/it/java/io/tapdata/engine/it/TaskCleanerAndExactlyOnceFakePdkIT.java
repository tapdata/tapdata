package io.tapdata.engine.it;

import com.tapdata.constant.ConnectorConstant;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import io.tapdata.aspect.TaskResetAspect;
import io.tapdata.entity.aspect.Aspect;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.utils.DataMap;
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
import io.tapdata.flow.engine.V2.task.cleaner.TaskResetCleaner;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskClient;
import io.tapdata.flow.engine.V2.task.impl.HazelcastTaskService;
import io.tapdata.observable.logging.appender.AppenderFactory;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.schema.PdkTableMap;
import io.tapdata.schema.TapTableMap;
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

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
 * 单节点异常隔离与 {@link io.tapdata.flow.engine.V2.task.cleaner.TaskDeleteCleaner} 日志缓存删除容错，以及
 * {@link CleanService} / {@link ExactlyOnceWriteCleaner}（Fake-PDK 零外库）。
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
        String suffix = taskId.substring(16);
        String tableNodeId = "clean-tbl-" + suffix;
        String dbNodeId = "clean-db-" + suffix;
        String lcNodeId = "clean-lc-" + suffix;
        String preOccupiedAssociateId = TaskResetCleaner.class.getSimpleName() + "-" + tableNodeId;

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (Stage6ALifecycleSupport.CleanerEndpoint ep = Stage6ALifecycleSupport.CleanerEndpoint.create("reset_ok")) {
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, connId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId));
            cleanup.register(() -> PDKIntegration.releaseAssociateId(preOccupiedAssociateId));

            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), connId, "cleaner-conn-ok",
                    Stage6ALifecycleSupport.CLEANER_PDK_ID, Stage6ALifecycleSupport.CLEANER_PDK_HASH, ep.hubKey());

            // 覆盖全部三类数据节点：TableNode + DatabaseNode + LogCollectorNode
            TableNode tableNode = new TableNode();
            tableNode.setId(tableNodeId);
            tableNode.setName("orders_table");
            tableNode.setTableName("orders_table");
            tableNode.setConnectionId(connId);
            tableNode.setDatabaseType(Stage6ALifecycleSupport.CLEANER_PDK_ID);

            DatabaseNode dbNode = new DatabaseNode();
            dbNode.setId(dbNodeId);
            dbNode.setName("orders_db");
            dbNode.setConnectionId(connId);
            dbNode.setDatabaseType(Stage6ALifecycleSupport.CLEANER_PDK_ID);

            LogCollectorNode lcNode = new LogCollectorNode();
            lcNode.setId(lcNodeId);
            lcNode.setName("orders_log_collector");
            lcNode.setConnectionIds(List.of(connId));
            lcNode.setDatabaseType(Stage6ALifecycleSupport.CLEANER_PDK_ID);

            TaskDto task = new TaskDto();
            task.setId(new ObjectId(taskId));
            task.setName("it-eng014-02-reset-clean");
            task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
            task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            task.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(tableNode, dbNode, lcNode))));

            Map<String, Object> doc = harness.runtime().toMap(task);
            doc.put("_id", taskId);
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);

            // 为三类节点预写入 PdkStateMap 哨兵数据并在清理窗口内注册兜底释放
            PdkStateMap tblState = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), tableNode);
            PdkStateMap dbState = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), dbNode);
            PdkStateMap lcState = new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), lcNode);
            cleanup.register(() -> { tblState.clear(); tblState.reset(); });
            cleanup.register(() -> { dbState.clear(); dbState.reset(); });
            cleanup.register(() -> { lcState.clear(); lcState.reset(); });
            tblState.put("slot_cursor", "lsn_tbl");
            dbState.put("slot_cursor", "lsn_db");
            lcState.put("slot_cursor", "lsn_lc");

            // 先占住 tableNode 的 associateId，真实触发 TaskCleaner#dataNodeDestroy L198-L202 首次 build 失败 -> releaseAssociateId -> 二次 build 成功！
            PDKIntegration.createConnectorBuilder()
                    .withDagId(taskId)
                    .withAssociateId(preOccupiedAssociateId)
                    .withConnectionConfig(DataMap.create().kv("hubKey", ep.hubKey()))
                    .withGroup("io.tapdata")
                    .withVersion("1.0-SNAPSHOT")
                    .withPdkId(Stage6ALifecycleSupport.CLEANER_PDK_ID)
                    .withTableMap(new PdkTableMap(TapTableMap.create(tableNodeId)))
                    .withStateMap(tblState)
                    .withGlobalStateMap(PdkStateMap.globalStateMap(HazelcastTaskService.getHazelcastInstance()))
                    .build();

            AtomicInteger resetAspectCount = new AtomicInteger(0);
            AspectObserver<Aspect> observer = aspect -> {
                if (aspect instanceof TaskResetAspect ra && ra.getTask() != null
                        && taskId.equals(ra.getTask().getId().toHexString())) {
                    resetAspectCount.incrementAndGet();
                }
            };
            AspectManager aspectManager = InstanceFactory.instance(AspectManager.class);
            aspectManager.registerObserver(TaskResetAspect.class, 100, observer, true);
            cleanup.register(() -> aspectManager.unregisterObserver(TaskResetAspect.class, observer));

            // 1. 首次清理（覆盖 TableNode(含首次 associateId 冲突自动释放重试) + DatabaseNode + LogCollectorNode）
            TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.RESET.getOp());

            assertEquals(3, ep.releaseCalls(), "三类数据节点均须调用 PDKMethod.RELEASE_EXTERNAL 释放外部资源");
            assertEquals(3, resetAspectCount.get(), "每个数据节点清理后均须触发 TaskResetAspect");
            assertNull(new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), tableNode).get("slot_cursor"),
                    "TableNode PdkStateMap 必须已清零");
            assertNull(new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), dbNode).get("slot_cursor"),
                    "DatabaseNode PdkStateMap 必须已清零");
            assertNull(new PdkStateMap(HazelcastTaskService.getHazelcastInstance(), lcNode).get("slot_cursor"),
                    "LogCollectorNode PdkStateMap 必须已清零");

            // 在二次清理前校验首次清理完整 TaskResetLogs（禁止 subList 掩盖额外日志）：
            // START + 3 节点 * (external SUCCEED + state SUCCEED) + TASK_SUCCEED = 恰好 8 条！
            List<Map<String, Object>> firstCleanLogs = findResetLogs(taskId);
            assertEquals(8, firstCleanLogs.size(), "首次 3 节点清理 TaskResetLogs 应恰好 8 条，实际=" + firstCleanLogs);
            assertEquals(TaskResetEventDto.ResetStatusEnum.START.name(), firstCleanLogs.get(0).get("status"));
            for (int n = 0; n < 3; n++) {
                int extIdx = 1 + n * 2;
                int stateIdx = 2 + n * 2;
                assertEquals(NodeResetDesc.task_reset_pdk_node_external_resource.name(), firstCleanLogs.get(extIdx).get("describe"));
                assertEquals(TaskResetEventDto.ResetStatusEnum.SUCCEED.name(), firstCleanLogs.get(extIdx).get("status"));
                assertEquals(NodeResetDesc.task_reset_pdk_node_state.name(), firstCleanLogs.get(stateIdx).get("describe"));
                assertEquals(TaskResetEventDto.ResetStatusEnum.SUCCEED.name(), firstCleanLogs.get(stateIdx).get("status"));
            }
            Map<String, Object> firstEnd = firstCleanLogs.get(7);
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED.name(), firstEnd.get("status"));
            assertEquals(6, ((Number) firstEnd.get("totalEvent")).intValue());
            assertEquals(6, ((Number) firstEnd.get("succeedEvent")).intValue());
            assertEquals(0, ((Number) firstEnd.get("failedEvent")).intValue());

            // 2. 验证 finally 已释放 associateId：再次执行清理可无冲突重建并再释放 3 次
            TaskCleanerService.clean(new TaskCleanerContext(taskId, operator), OpType.RESET.getOp());
            assertEquals(6, ep.releaseCalls(),
                    "finally 释放 associateId 后二次清理必须正常重建并再执行 3 次释放外部资源");
            assertEquals(16, findResetLogs(taskId).size(), "两次完整清理累计应恰好 16 条 TaskResetLogs");
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-01.4-03 单节点清理异常隔离上报 TASK_FAILED 与 TaskDeleteCleaner 删除日志缓存容错")
    void eng01_4_03_singleNodeFailureIsolationReportsTaskFailedAndDeleteCacheErrorIsTolerated() throws Exception {
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);

        // 场景 (1)：节点 A ReleaseExternalFunction 抛异常，不得中断同任务节点 B 清理，且捕获生产真实创建的 TaskCleanerException 核验 canRetry()==true
        String failTaskId = harness.newObjectIdHex();
        String badConnId = harness.newObjectIdHex();
        String okConnId = harness.newObjectIdHex();
        String badNodeId = "bad-node-" + failTaskId.substring(16);
        String okNodeId = "ok-node-" + failTaskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup1 = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary1 = null;
        try (Stage6ALifecycleSupport.CleanerEndpoint badEp = Stage6ALifecycleSupport.CleanerEndpoint.create("rel_fail")
                .setReleaseError(new IllegalStateException("pg_slot_drop_permission_denied"));
             Stage6ALifecycleSupport.CleanerEndpoint okEp = Stage6ALifecycleSupport.CleanerEndpoint.create("rel_ok")) {

            cleanup1.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, badConnId));
            cleanup1.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, okConnId));
            cleanup1.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, failTaskId));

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
            cleanup1.register(() -> { okStateMap.clear(); okStateMap.reset(); });
            okStateMap.put("keep_flag", "dirty");

            // 捕获生产 TaskCleaner#dataNodeDestroy 传入 failed(...) 的真实异常对象以校验 canRetry()
            List<Throwable> capturedFailures = new CopyOnWriteArrayList<>();
            TaskResetCleaner capturingCleaner = new TaskResetCleaner(new TaskCleanerContext(failTaskId, operator)) {
                @Override
                protected TaskResetEventDto failed(Node node, NodeResetDesc nodeResetDesc, Long elapsedTime, Throwable throwable) {
                    capturedFailures.add(throwable);
                    return super.failed(node, nodeResetDesc, elapsedTime, throwable);
                }
            };
            capturingCleaner.clean();

            assertEquals(1, capturedFailures.size(), "生产代码必须恰好产生 1 个节点失败异常");
            TaskCleanerException prodFailure = assertInstanceOf(TaskCleanerException.class, capturedFailures.get(0),
                    "生产失败对象必须是 TaskCleanerException");
            assertTrue(prodFailure.canRetry(), "生产创建的释槽失败 TaskCleanerException 必须标记 canRetry=true");
            assertTrue(prodFailure.getMessage().contains("pg_slot_drop_permission_denied"),
                    "生产异常消息必须透出原始释槽错误");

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

            Map<String, Object> endLog = logs.get(logs.size() - 1);
            assertEquals(TaskResetEventDto.ResetStatusEnum.TASK_FAILED.name(), endLog.get("status"),
                    "存在节点失败时终态必须上报 TASK_FAILED（严禁假报 TASK_SUCCEED）");
            assertTrue(((Number) endLog.get("failedEvent")).intValue() >= 1);
        } catch (Throwable t) {
            primary1 = t;
            throw t;
        } finally {
            cleanup1.closeAll(primary1);
        }

        // 场景 (2)：TaskDeleteCleaner#beforeEndClean 在 DAG 为空时也调用 deleteTaskCache，且异常仅打 warn 仍报 TASK_SUCCEED
        String emptyDagTaskId = harness.newObjectIdHex();
        Stage6ALifecycleSupport.CleanupScope cleanup2 = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary2 = null;
        try {
            cleanup2.register(() -> harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, emptyDagTaskId));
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
            }
        } catch (Throwable t) {
            primary2 = t;
            throw t;
        } finally {
            cleanup2.closeAll(primary2);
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

        // 2. ExactlyOnceWriteCleaner 注册、同 identity 更新 timeWindowDay=2、按精确批次 100 + LT + (now - 2d) 删过期、缺函数 warn 跳过、注销移除
        String connId = harness.newObjectIdHex();
        String noopConnId = harness.newObjectIdHex();
        ExactlyOnceWriteCleaner cleaner = ExactlyOnceWriteCleaner.getInstance();
        ExactlyOnceWriteCleanerEntity first = new ExactlyOnceWriteCleanerEntity("t1", "node-eo-1", 10, connId);
        ExactlyOnceWriteCleanerEntity updatedWindow = new ExactlyOnceWriteCleanerEntity("t1", "node-eo-1", 2, connId);
        ExactlyOnceWriteCleanerEntity noopEntity = new ExactlyOnceWriteCleanerEntity("t2", "node-eo-noop", 1, noopConnId);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        Throwable primary = null;
        try (Stage6ALifecycleSupport.CleanerEndpoint ep = Stage6ALifecycleSupport.CleanerEndpoint.create("eo_clean")) {
            cleanup.register(() -> cleaner.unregisterCleaner(updatedWindow));
            cleanup.register(() -> cleaner.unregisterCleaner(noopEntity));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, connId));
            cleanup.register(() -> harness.tm().deleteById(ConnectorConstant.CONNECTION_COLLECTION, noopConnId));

            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), connId, "eo-conn",
                    Stage6ALifecycleSupport.CLEANER_PDK_ID, Stage6ALifecycleSupport.CLEANER_PDK_HASH, ep.hubKey());
            Stage6ALifecycleSupport.registerCleanerConnection(
                    harness.tm(), noopConnId, "eo-noop-conn",
                    Stage6ALifecycleSupport.NOOP_CLEANER_PDK_ID, Stage6ALifecycleSupport.NOOP_CLEANER_PDK_HASH, "noop");

            long now = System.currentTimeMillis();
            long twoDaysMs = TimeUnit.DAYS.toMillis(2);
            long expiredTs = now - twoDaysMs - TimeUnit.MINUTES.toMillis(1);
            long freshTs = now - twoDaysMs + TimeUnit.MINUTES.toMillis(10);
            ep.addCacheRow(Map.of("id", "expired_1", ExactlyOnceUtil.TIMESTAMP_COL_NAME, expiredTs, ExactlyOnceUtil.TABLE_NAME_COL_NAME, "t1"));
            ep.addCacheRow(Map.of("id", "fresh_1", ExactlyOnceUtil.TIMESTAMP_COL_NAME, freshTs, ExactlyOnceUtil.TABLE_NAME_COL_NAME, "t1"));

            @SuppressWarnings("unchecked")
            ConcurrentHashMap<String, ExactlyOnceWriteCleanerEntity> entityMap =
                    (ConcurrentHashMap<String, ExactlyOnceWriteCleanerEntity>) ReflectionTestUtils.getField(cleaner, "cleanerEntityMap");
            assertNotNull(entityMap);

            cleaner.registerCleaner(first);
            cleaner.registerCleaner(updatedWindow);
            cleaner.registerCleaner(noopEntity);

            try (LogCapture logs = LogCapture.start(ExactlyOnceWriteCleaner.class)) {
                assertEquals(2, entityMap.get(first.identity()).getTimeWindowDay(),
                        "同 identity 再次注册必须更新 timeWindowDay 为 2 天");

                long beforeSweepMs = System.currentTimeMillis();
                invokeCleanerSweepOnce();
                long afterSweepMs = System.currentTimeMillis();

                // 直接校验连接器实际收到的固定批量 100（字面量，不拿被测常量自证）、LT 操作符及精确时间边界 (now - 2 days)
                assertTrue(ep.queryBatchSizes().contains(100),
                        "查询必须显式使用固定批量 100，实际=" + ep.queryBatchSizes());
                Map<String, Object> tsOp = ep.queryOps().stream()
                        .filter(op -> ExactlyOnceUtil.TIMESTAMP_COL_NAME.equals(op.get("key")))
                        .findFirst().orElse(null);
                assertNotNull(tsOp, "查询必须包含 TIMESTAMP_COL_NAME 条件，实际=" + ep.queryOps());
                assertEquals(QueryOperator.LT, tsOp.get("op"),
                        "时间过滤操作符必须为 QueryOperator.LT，实际=" + tsOp);
                assertInstanceOf(Number.class, tsOp.get("value"), "LT 阈值必须为时间戳数值，实际=" + tsOp);
                long threshold = ((Number) tsOp.get("value")).longValue();
                long expectedLow = beforeSweepMs - twoDaysMs - 1000L;
                long expectedHigh = afterSweepMs - twoDaysMs + 1000L;
                assertTrue(threshold >= expectedLow && threshold <= expectedHigh,
                        "LT 阈值必须落在 [beforeSweep-2d, afterSweep-2d] 区间 [" + expectedLow + ", " + expectedHigh + "]，实际=" + threshold);

                assertEquals(1, ep.deletedRows().size(), "应仅下发 1 条过期记录删除事件");
                assertEquals("expired_1", ep.deletedRows().get(0).get("id"));
                assertEquals(1, ep.cacheRows().size(), "窗口内记录必须完好保留");
                assertEquals("fresh_1", ep.cacheRows().get(0).get("id"));

                assertTrue(logs.contains("WARN", "write records or query by advance filter function is null"),
                        "缺查询或写函数时必须打 warn 跳过，实际日志=" + logs.events());
            }

            cleaner.unregisterCleaner(updatedWindow);
            cleaner.unregisterCleaner(noopEntity);
            assertFalse(entityMap.containsKey(first.identity()), "unregisterCleaner 后必须立即从 cleanerEntityMap 移除");
            assertFalse(entityMap.containsKey(noopEntity.identity()));
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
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
        List<Map<String, Object>> matched = new ArrayList<>();
        for (Map<String, Object> d : all) {
            if (taskId.equals(String.valueOf(d.get("taskId")))) {
                matched.add(d);
            }
        }
        return matched;
    }
}
