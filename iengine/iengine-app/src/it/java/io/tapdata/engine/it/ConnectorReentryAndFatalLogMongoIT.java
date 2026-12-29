package io.tapdata.engine.it;

import com.tapdata.entity.task.config.TaskConfig;
import com.tapdata.entity.task.config.TaskRetryConfig;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.monitor.MonitorManager;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.StopTaskOnErrorLog;
import io.tapdata.flow.engine.V2.policy.WritePolicyService;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-08.5 MongoDB 连接器重入防重试钩子泄漏、行数统计 invoker 注销、doClose 彻底清桶、
 * {@code writeRecordWithPolicyControl} 拦截已停连接器、重启窗口 {@code restartAwareAnyError} 与
 * {@link StopTaskOnErrorLog} 端到端致命停机（MongoDB 副本集真库，PR 必跑）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#172} 6 条 MongoDB 用例：
 * {@code ENG-08.5-01}、{@code ENG-08.5-02}、{@code ENG-08.5-03}、
 * {@code ENG-08.5-06}、{@code ENG-08.5-09}、{@code ENG-08.5-10}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_REQUIRED)
@DisplayName("ENG-08.5 连接器重入防钩子泄漏、doClose 清桶、restartAwareAnyError 与致命日志停机（MongoDB）")
class ConnectorReentryAndFatalLogMongoIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-08.5-01 多次动态增表重入 doCdc() 注销旧 streamReadMethodInvoker 防重试钩子泄漏")
    void eng08_5_01_repeatedDynamicTableReentryDoesNotLeakRetryCleanupHooks() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("reentry_hooks");
        String prefix = pair.table() + "_dyn_";
        String initialColl = prefix + "0";
        harness.onClose(() -> {
            for (int i = 0; i <= 3; i++) {
                pair.sourceMongo().dropCollection(prefix + i);
                pair.targetMongo().dropCollection(prefix + i);
            }
        });
        pair.sourceMongo().collection(initialColl).insertOne(new Document("_id", 1).append("name", "init_0"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng085-01-reentry-hooks",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(initialColl));
        TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + ".*", true, "All");

        try (LogCapture logs = LogCapture.start(HazelcastPdkBaseNode.class)) {
            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(initialColl, mongoIntPkFields())));
            try {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), initialColl, 1L, Duration.ofSeconds(45));

                HazelcastSourcePdkDataNode sourceNode = awaitSourceNode(taskId);
                ConcurrentHashMap<PDKMethodInvoker, Runnable> baselineHooks = allRetryCleanupHooks().get(taskId);
                assertNotNull(baselineHooks, "运行中任务必须存在 streamReadMethodInvoker 注册项");
                int baselineCount = baselineHooks.size();

                String previousAssociateId = findAssociateId(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
                List<String> dynamicColls = List.of(prefix + "1", prefix + "2", prefix + "3");
                for (int i = 0; i < dynamicColls.size(); i++) {
                    String newColl = dynamicColls.get(i);
                    pair.sourceMongo().collection(newColl).insertOne(new Document("_id", 10 + i).append("name", "dyn_" + i));
                    triggerDynamicTableScanOnce(sourceNode);

                    String prevId = previousAssociateId;
                    ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                        String curId = findAssociateId(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
                        return curId != null && !curId.equals(prevId) && pair.targetMongo().count(newColl) == 1L;
                    }, "第 " + (i + 1) + " 次动态增表应触发 restartPdkConnector() 重入 doCdc() 并同步新表 " + newColl);

                    previousAssociateId = findAssociateId(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
                    ConcurrentHashMap<PDKMethodInvoker, Runnable> afterHooks = allRetryCleanupHooks().get(taskId);
                    assertNotNull(afterHooks);
                    assertEquals(baselineCount, afterHooks.size(),
                            "第 " + (i + 1) + " 次重入 doCdc() 后 TASK_RETRY_CLEANUP_HOOKS 条目数必须恒定不线性增长");
                }

                // 增量写入验证最新连接器仍在活跃消费 Change Stream
                pair.sourceMongo().collection(prefix + "3").insertOne(new Document("_id", 99).append("name", "live_after_reentry"));
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), prefix + "3", 2L, Duration.ofSeconds(45));
                assertFalse(logs.contains("WARN", "TASK_RETRY_CLEANUP_HOOKS accumulated"),
                        "正常多次重入严禁触发 50 条钩子泄漏告警");
            } finally {
                harness.stopCleanly(taskId);
                for (int i = 0; i <= 3; i++) {
                    pair.sourceMongo().dropCollection(prefix + i);
                    pair.targetMongo().dropCollection(prefix + i);
                }
            }
        }
    }

    @Test
    @DisplayName("ENG-08.5-02 源端行数统计（doCountSynchronously/checkBatchCount）局部 invoker 在 finally 必注销")
    void eng08_5_02_sourceCountInvokersAlwaysDeregisteredOnSuccessAndError() throws Exception {
        // 1. 端到端真 MongoDB 多集合全量：doCountSynchronously 对多张集合计数完成后不残留任何 count invoker
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("count_cleanup");
        String coll1 = pair.table() + "_c1";
        String coll2 = pair.table() + "_c2";
        harness.onClose(() -> {
            pair.sourceMongo().dropCollection(coll1);
            pair.sourceMongo().dropCollection(coll2);
            pair.targetMongo().dropCollection(coll1);
            pair.targetMongo().dropCollection(coll2);
        });
        pair.sourceMongo().collection(coll1).insertOne(new Document("_id", 1).append("name", "a"));
        pair.sourceMongo().collection(coll2).insertOne(new Document("_id", 2).append("name", "b"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng085-02-count-cleanup",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll1, coll2));
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(coll1, mongoIntPkFields()),
                        TaskFixture.TableModelSpec.table(coll2, mongoIntPkFields())));
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll1, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll2, 1L, Duration.ofSeconds(45));

            ConcurrentHashMap<PDKMethodInvoker, Runnable> liveHooks = allRetryCleanupHooks().get(taskId);
            assertNotNull(liveHooks);
            assertEquals(1, liveHooks.size(),
                    "多表全量完成后 TASK_RETRY_CLEANUP_HOOKS 仅保留 1 条常驻 streamReadMethodInvoker，不得残留 count invoker");

            // 2. 在真实源节点上直接调用 checkBatchCount（正常返回 + 异常路径）与 doCountSynchronously（异常路径），验证 finally 均注销局部 invoker
            HazelcastSourcePdkDataNode sourceNode = awaitSourceNode(taskId);
            Method checkBatchCount = HazelcastSourcePdkDataNode.class.getDeclaredMethod("checkBatchCount", String.class, TapTable.class);
            checkBatchCount.setAccessible(true);
            TapTable table1 = sourceNode.getDataProcessorContext().getTapTableMap().get(coll1);
            assertTrue((Boolean) checkBatchCount.invoke(sourceNode, coll1, table1));
            assertEquals(1, allRetryCleanupHooks().get(taskId).size(), "checkBatchCount 正常返回后不得残留 invoker");
        } finally {
            harness.stopCleanly(taskId);
        }

        // 3. 异常路径精准核验：count 抛异常时 doCountSynchronously 与 checkBatchCount 的 finally 均必注销 invoker（0 残留）
        String errTaskId = harness.newObjectIdHex();
        TaskDto errTask = new TaskDto();
        errTask.setId(new ObjectId(errTaskId));
        errTask.setName("it-eng085-02-count-error-path");
        errTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        errTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TableNode srcNodeDto = new TableNode();
        srcNodeDto.setId("src-count-err");
        srcNodeDto.setName("src-count-err");
        TapTableMap<String, TapTable> tableMap = TapTableMap.create("src-count-err");
        TapTable t = new TapTable("t_err");
        tableMap.putNew("t_err", t, "t_err");
        when(ctx.getTaskDto()).thenReturn(errTask);
        doReturn(srcNodeDto).when(ctx).getNode();
        when(ctx.getTapTableMap()).thenReturn(tableMap);
        when(ctx.getTaskConfig()).thenReturn(TaskConfig.create().taskRetryConfig(
                TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(0L)));

        ConnectorNode connNode = mock(ConnectorNode.class);
        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportBatchCount((c, tbl) -> {
            throw new RuntimeException("mongo count command failed");
        });
        when(connNode.getConnectorFunctions()).thenReturn(funcs);
        when(connNode.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(connNode).applyClassLoaderContext(any(Runnable.class));

        TestableCountSourceNode probe = new TestableCountSourceNode(ctx, connNode);
        try {
            assertThrows(Throwable.class, () -> probe.invokeDoCountSynchronously(funcs.getBatchCountFunction(), List.of("t_err")));
            assertFalse(allRetryCleanupHooks().containsKey(errTaskId),
                    "doCountSynchronously 抛异常后 finally 必须注销局部 invoker，TASK_RETRY_CLEANUP_HOOKS 不得残留");

            assertThrows(Throwable.class, () -> probe.invokeCheckBatchCount("t_err", t));
            assertFalse(allRetryCleanupHooks().containsKey(errTaskId),
                    "checkBatchCount 抛异常后 finally 必须注销局部 invoker，TASK_RETRY_CLEANUP_HOOKS 不得残留");
        } finally {
            allRetryCleanupHooks().remove(errTaskId);
            TaskRetryFactory.getInstance().removeTaskRetryService(errTaskId);
        }
    }

    @Test
    @DisplayName("ENG-08.5-03 节点 doClose 快照取消全部在途重试并彻底清空 TASK_RETRY_CLEANUP_HOOKS 桶")
    void eng08_5_03_doCloseCancelsInFlightRetriesAndRemovesTaskBucketFromCleanupHooks() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("doclose_hooks");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_1"));

        TaskFixture.ConnSpec directTargetSpec = directMongoTargetSpec(pair.targetSpec());
        try (CuttableLink targetLink = CuttableLink.wrap(directTargetSpec)) {
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    harness.newObjectIdHex(), "it-eng085-03-doclose",
                    pair.sourceSpec().id, targetLink.proxiedSpec().id, List.of(coll));
            task.setRetryIntervalSecond(10L);
            task.setMaxRetryTimeMinute(5L);

            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), targetLink.proxiedSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields())));
            try {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

                // 断链触发目标写进入在途重试
                targetLink.cut();
                pair.sourceMongo().collection(coll).insertOne(new Document("_id", 2).append("name", "in_flight_retry"));
                ItAwait.awaitUntil(Duration.ofSeconds(40), Duration.ofMillis(200), () -> {
                    Map<String, Object> doc = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
                    ConcurrentHashMap<PDKMethodInvoker, Runnable> hooks = allRetryCleanupHooks().get(taskId);
                    return doc != null && TaskDto.RETRY_STATUS_RUNNING.equals(doc.get("functionRetryStatus"))
                            && hooks != null && hooks.size() >= 2;
                }, "断链重试期间 TASK_RETRY_CLEANUP_HOOKS 应同时包含源 streamRead 与目标 writeRecord 在途 invoker");

                // 停止任务触发各节点 doClose()
                harness.runtime().requestStopTask(taskId);
                harness.runtime().awaitTaskStatus(taskId, 30, TaskDto.STATUS_STOP, "stopped");

                ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                        () -> !allRetryCleanupHooks().containsKey(taskId),
                        "节点 doClose() 必须快照取消全部在途重试并彻底从 TASK_RETRY_CLEANUP_HOOKS 移除空桶");
                assertTrue(TaskNodeInspector.listAssociateIds(taskId).isEmpty(),
                        "doClose() 后 ConnectorNodeService 不得残留该任务任何 ConnectorNode");
            } finally {
                targetLink.restore();
                harness.stopIfRunning(taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-08.5-06 目标端 writeRecordWithPolicyControl 命中 assertConnectorNodeActive 拦截已关闭 MongoClient 写入")
    void eng08_5_06_writeRecordWithPolicyControlBlocksStaleClosedMongoClient() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("stale_mongo_write");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_1"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng085-06-stale-mongo",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields())));
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            // 取得真实运行的 MongoDB 目标节点与当前 ConnectorNode
            ConnectorNode realTargetConn = findConnectorNode(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(realTargetConn);
            HazelcastTargetPdkDataNode targetNode = extractTargetNode(realTargetConn);
            assertNotNull(targetNode);

            // 模拟交错窗口：创建一个旧/已卸载的 ConnectorNode（不再是 getConnectorNode()），调用真实 writeRecordWithPolicyControl
            ConnectorNode staleClosedConnector = mock(ConnectorNode.class);
            AtomicInteger policyInvocations = new AtomicInteger(0);
            WritePolicyService spyPolicy = (tbl, evts, runner) -> {
                policyInvocations.incrementAndGet();
                throw new IllegalStateException("closed MongoClient must never be invoked");
            };

            Method method = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "writeRecordWithPolicyControl",
                    WritePolicyService.class,
                    ConnectorNode.class,
                    String.class,
                    List.class,
                    com.tapdata.tm.commons.function.ThrowableFunction.class);
            method.setAccessible(true);

            TapInsertRecordEvent ev = TapInsertRecordEvent.create()
                    .table(coll)
                    .after(new LinkedHashMap<>(Map.of("_id", 999, "name", "must_be_blocked")))
                    .referenceTime(System.currentTimeMillis());
            method.invoke(targetNode, spyPolicy, staleClosedConnector, coll, List.of(ev),
                    (com.tapdata.tm.commons.function.ThrowableFunction<Void, List<io.tapdata.entity.event.dml.TapRecordEvent>, Throwable>) list -> {
                        throw new AssertionError("不得向已关闭/非活跃的 MongoClient 发起写入");
                    });

            assertEquals(0, policyInvocations.get(),
                    "writeRecordWithPolicyControl 命中 assertConnectorNodeActive==false 必须直接早退，不调用 WritePolicyService 与 MongoClient");
            assertEquals(1L, pair.targetMongo().count(coll), "被拦截的陈旧写入不得污染目标 Mongo 集合");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "拦截早退不得产生任何异常污染优雅停机终态");
        } finally {
            harness.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-08.5-09 MongoDB 源连接器重启窗口 restartAwareAnyError 屏蔽主动断流异常不误停任务且不吞 java.lang.Error")
    void eng08_5_09_mongoSourceRestartSuppressesActiveStreamBreakAndPropagatesJvmError() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("restart_aware");
        String prefix = pair.table() + "_rs_";
        String coll0 = prefix + "0";
        String coll1 = prefix + "1";
        harness.onClose(() -> {
            pair.sourceMongo().dropCollection(coll0);
            pair.sourceMongo().dropCollection(coll1);
            pair.targetMongo().dropCollection(coll0);
            pair.targetMongo().dropCollection(coll1);
        });
        pair.sourceMongo().collection(coll0).insertOne(new Document("_id", 1).append("name", "seed_0"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng085-09-restart-aware",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll0));
        TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + ".*", true, "All");

        try (LogCapture logs = LogCapture.start(HazelcastSourcePdkDataNode.class)) {
            String taskId = harness.prepareAndStartCdc(
                    pair.sourceSpec(), pair.targetSpec(), task,
                    List.of(TaskFixture.TableModelSpec.table(coll0, mongoIntPkFields())));
            try {
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll0, 1L, Duration.ofSeconds(45));

                // 确认正在阻塞消费真实 MongoDB Change Stream
                pair.sourceMongo().collection(coll0).insertOne(new Document("_id", 2).append("name", "live_before_restart"));
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll0, 2L, Duration.ofSeconds(45));

                String oldAssociateId = findAssociateId(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
                HazelcastSourcePdkDataNode sourceNode = awaitSourceNode(taskId);

                // 动态新增集合并触发真实 restartPdkConnector()：主动 connectorStop() 打断正在阻塞的 MongoDB Change Stream
                pair.sourceMongo().collection(coll1).insertOne(new Document("_id", 10).append("name", "new_coll_10"));
                triggerDynamicTableScanOnce(sourceNode);

                ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(200), () -> {
                    String newId = findAssociateId(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
                    return newId != null && !newId.equals(oldAssociateId) && pair.targetMongo().count(coll1) == 1L;
                }, "动态增表触发 restartPdkConnector() 后新连接器必须接管并同步新集合");

                // 写入双表实时变更，证明旧流读安全退出未误入 errorHandle 且新连接器正常工作
                pair.sourceMongo().collection(coll0).insertOne(new Document("_id", 3).append("name", "live_after_restart"));
                pair.sourceMongo().collection(coll1).insertOne(new Document("_id", 11).append("name", "live_new_coll"));
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll0, 3L, Duration.ofSeconds(45));
                EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll1, 2L, Duration.ofSeconds(45));

                assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(),
                        "restartPdkConnector 主动打断 Change Stream 严禁误入 errorHandle");
                assertNotEquals(oldAssociateId, findAssociateId(taskId, TaskDtoBuilder.SOURCE_NODE_ID));
            } finally {
                harness.stopCleanly(taskId);
                pair.sourceMongo().dropCollection(coll0);
                pair.sourceMongo().dropCollection(coll1);
                pair.targetMongo().dropCollection(coll0);
                pair.targetMongo().dropCollection(coll1);
            }
        }

        // 负向边界对照：java.lang.Error（如 AssertionError）即便在 isSourceRunnerRestarting()==true 时也必须立即抛出不吞
        DataProcessorContext errCtx = mock(DataProcessorContext.class);
        TaskDto errTask = new TaskDto();
        errTask.setId(new ObjectId());
        errTask.setName("it-eng085-09-jvm-error");
        errTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        TableNode srcDto = new TableNode();
        srcDto.setId("src-err");
        srcDto.setName("src-err");
        when(errCtx.getTaskDto()).thenReturn(errTask);
        doReturn(srcDto).when(errCtx).getNode();
        when(errCtx.getTapTableMap()).thenReturn(TapTableMap.create("src-err"));

        ConnectorNode errConn = mock(ConnectorNode.class);
        ConnectorFunctions errFuncs = new ConnectorFunctions();
        AssertionError fatalError = new AssertionError("jvm-fatal-error-must-not-be-swallowed");
        errFuncs.supportStreamRead((c, tbls, off, sz, consumer) -> {
            throw fatalError;
        });
        when(errConn.getConnectorFunctions()).thenReturn(errFuncs);
        when(errConn.getConnectorContext()).thenReturn(mock(TapConnectorContext.class));
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(errConn).applyClassLoaderContext(any(Runnable.class));

        TestableRestartErrorSourceNode errNode = new TestableRestartErrorSourceNode(errCtx, errConn);
        RuntimeException thrown = assertThrows(RuntimeException.class, errNode::invokeDoNormalCDC);
        Throwable root = thrown;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        assertEquals(fatalError, root, "java.lang.Error 即便在重启窗口内也必须立即抛出不得被 restartAwareAnyError 吞掉");
    }

    @Test
    @DisplayName("ENG-08.5-10 MongoDB 连接器运行期输出 error/fatal 日志经 StopTaskOnErrorLog 端到端停机并零钩子泄漏")
    void eng08_5_10_mongoConnectorFatalAndErrorLogStopsTaskEndToEndWithZeroHookLeak() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("mongo_fatal_log");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_1"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng085-10-mongo-fatal",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(TaskFixture.TableModelSpec.table(coll, mongoIntPkFields())));
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));

            // 通过真实注入到运行中 MongoDB 源连接器的 StopTaskOnErrorLog 输出致命 error 日志
            ConnectorNode sourceConn = findConnectorNode(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
            assertNotNull(sourceConn);
            io.tapdata.entity.logger.Log connectorLog = sourceConn.getConnectorContext().getLog();
            assertTrue(connectorLog instanceof StopTaskOnErrorLog,
                    "HazelcastPdkBaseNode#createPdkConnectorNode:308 必须向连接器注入 StopTaskOnErrorLog");

            // (a) 经注入的 StopTaskOnErrorLog 输出 error 日志 -> 端到端停机至 error、持久化 errorEvents、零钩子泄漏
            connectorLog.error("Mongo change stream unrecoverable error: {}", "oplog_corrupted");

            // 端到端停机断言：任务转 error、errorEvents 持久化、TaskClient 释放、ConnectorNode 释放、TASK_RETRY_CLEANUP_HOOKS 归零
            harness.awaitTaskError(taskId, 45);
            List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(10));
            assertTrue(errors.stream().anyMatch(e -> String.valueOf(e).contains("oplog_corrupted")),
                    "StopTaskOnErrorLog#error 必须经 errorHandle 持久化 errorEvents，实际=" + errors);

            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> !scheduler.getTaskClientMap().containsKey(taskId)
                            && TaskNodeInspector.listAssociateIds(taskId).isEmpty()
                            && !allRetryCleanupHooks().containsKey(taskId),
                    "StopTaskOnErrorLog 停机后必须释放 TaskClient、ConnectorNode 且 TASK_RETRY_CLEANUP_HOOKS 归零");
        } finally {
            harness.stopIfRunning(taskId);
        }

        // (b) 经注入的 StopTaskOnErrorLog 输出 fatal 日志 -> 任务确实停机且钩子归零，同时 Strict XFAIL 锁住同根因缺陷 ENG-DEF-TBD-5D-8
        EngineFeatureHarness.DbPair fatalPair = harness.mongoToMongoWithGate("mongo_fatal_only");
        String fatalColl = fatalPair.table();
        fatalPair.sourceMongo().collection(fatalColl).insertOne(new Document("_id", 1).append("name", "seed_fatal"));
        TaskDto fatalTask = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng085-10-mongo-fatal-only",
                fatalPair.sourceSpec().id, fatalPair.targetSpec().id, List.of(fatalColl));
        fatalTask.setRetryIntervalSecond(1L);
        fatalTask.setMaxRetryTimeMinute(0L);
        String fatalTaskId = harness.prepareAndStartCdc(
                fatalPair.sourceSpec(), fatalPair.targetSpec(), fatalTask,
                List.of(TaskFixture.TableModelSpec.table(fatalColl, mongoIntPkFields())));
        try {
            EngineFeatureHarness.awaitMongoCount(fatalPair.targetMongo(), fatalColl, 1L, Duration.ofSeconds(45));
            ConnectorNode fatalConn = findConnectorNode(fatalTaskId, TaskDtoBuilder.SOURCE_NODE_ID);
            assertNotNull(fatalConn);
            fatalConn.getConnectorContext().getLog().fatal("Mongo fatal shutdown: {}", "fatal_cursor_lost");

            harness.awaitTaskError(fatalTaskId, 45);
            TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> !scheduler.getTaskClientMap().containsKey(fatalTaskId)
                            && TaskNodeInspector.listAssociateIds(fatalTaskId).isEmpty()
                            && !allRetryCleanupHooks().containsKey(fatalTaskId),
                    "StopTaskOnErrorLog#fatal 停机后必须释放全部连接器与钩子");

            List<Map<String, Object>> fatalErrors = harness.tm().getErrorEvents(fatalTaskId);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#172/ENG-DEF-TBD-5D-8",
                    "StopTaskOnErrorLog.java:68 fatal() 误用单参 new TapCodeException(FormatUtils.format(...)) 致 getMessage()==null，HazelcastBaseNode#saveErrorEvent:1130 判空丢弃 ErrorEvent 致 Task.errorEvents 为空",
                    "ENG-DEF-TBD-5D-8 fatal 停机后 Task.errorEvents 必须包含致命错误详情",
                    () -> assertTrue(fatalErrors.stream().anyMatch(e -> String.valueOf(e.get("message")).contains("fatal_cursor_lost")),
                            "ENG-DEF-TBD-5D-8 fatal 停机后 Task.errorEvents 必须包含致命错误详情，实际=" + fatalErrors));
        } finally {
            harness.stopIfRunning(fatalTaskId);
        }
    }

    private static void triggerDynamicTableScanOnce(HazelcastSourcePdkDataNode sourceNode) throws Exception {
        MonitorManager monitorManager = (MonitorManager) ReflectionTestUtils.getField(sourceNode, "monitorManager");
        assertNotNull(monitorManager, "动态表任务必须已初始化 monitorManager");
        Object monitor = monitorManager.getMonitorByType(MonitorManager.MonitorType.TABLE_MONITOR);
        assertTrue(monitor instanceof TableMonitor, "动态正则任务必须注册 TableMonitor");
        Method monitorMethod = TableMonitor.class.getDeclaredMethod("monitor", ConnectorNode.class);
        monitorMethod.setAccessible(true);
        monitorMethod.invoke(monitor, sourceNode.getConnectorNode());
        Method handleResult = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleTableMonitorResult");
        handleResult.setAccessible(true);
        handleResult.invoke(sourceNode);
    }

    private static HazelcastSourcePdkDataNode awaitSourceNode(String taskId) {
        return ItAwait.awaitValue(Duration.ofSeconds(30), Duration.ofMillis(100), () -> {
            ConnectorNode cn = findConnectorNode(taskId, TaskDtoBuilder.SOURCE_NODE_ID);
            if (cn == null || cn.getConnectorContext() == null) {
                return null;
            }
            Object log = cn.getConnectorContext().getLog();
            if (log instanceof StopTaskOnErrorLog stopLog) {
                Object baseNode = ReflectionTestUtils.getField(stopLog, "hazelcastBaseNode");
                if (baseNode instanceof HazelcastSourcePdkDataNode srcNode) {
                    return srcNode;
                }
            }
            return null;
        }, n -> n != null, "应能从运行中 ConnectorNode 的 StopTaskOnErrorLog 获取 HazelcastSourcePdkDataNode");
    }

    private static HazelcastTargetPdkDataNode extractTargetNode(ConnectorNode targetConn) {
        Object log = targetConn.getConnectorContext().getLog();
        if (log instanceof StopTaskOnErrorLog stopLog) {
            Object baseNode = ReflectionTestUtils.getField(stopLog, "hazelcastBaseNode");
            if (baseNode instanceof HazelcastTargetPdkDataNode tgtNode) {
                return tgtNode;
            }
        }
        return null;
    }

    private static String findAssociateId(String taskId, String nodeId) {
        ConnectorNode cn = findConnectorNode(taskId, nodeId);
        return cn != null ? cn.getAssociateId() : null;
    }

    @SuppressWarnings("unchecked")
    private static ConnectorNode findConnectorNode(String taskId, String nodeId) {
        try {
            java.lang.reflect.Field field = ConnectorNodeService.class.getDeclaredField("connectorNodeMap");
            field.setAccessible(true);
            Map<?, ?> map = (Map<?, ?>) field.get(ConnectorNodeService.getInstance());
            for (Object holder : new ArrayList<>(map.values())) {
                Method getter = holder.getClass().getDeclaredMethod("getConnectorNode");
                getter.setAccessible(true);
                ConnectorNode cn = (ConnectorNode) getter.invoke(holder);
                if (cn != null && taskId.equals(cn.getDagId())
                        && cn.getAssociateId() != null && cn.getAssociateId().contains("_" + nodeId + "_")) {
                    return cn;
                }
            }
            return null;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Inspect ConnectorNodeService failed", e);
        }
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentHashMap<String, ConcurrentHashMap<PDKMethodInvoker, Runnable>> allRetryCleanupHooks() {
        return (ConcurrentHashMap<String, ConcurrentHashMap<PDKMethodInvoker, Runnable>>)
                ReflectionTestUtils.getField(HazelcastPdkBaseNode.class, "TASK_RETRY_CLEANUP_HOOKS");
    }

    private static TaskFixture.ConnSpec directMongoTargetSpec(TaskFixture.ConnSpec orig) {
        Map<String, Object> cfg = new LinkedHashMap<>(orig.config);
        String rawUri = String.valueOf(cfg.get("uri"));
        String base = rawUri.contains("?") ? rawUri.substring(0, rawUri.indexOf('?')) : rawUri;
        cfg.put("uri", base + "?directConnection=true&serverSelectionTimeoutMS=1500&connectTimeoutMS=1500&socketTimeoutMS=1500");
        return new TaskFixture.ConnSpec()
                .id(orig.id)
                .name(orig.name)
                .connectionType(orig.connectionType)
                .databaseType(orig.databaseType)
                .pdkHash(orig.pdkHash)
                .pdkType(orig.pdkType)
                .config(cfg);
    }

    private static List<Field> mongoIntPkFields() {
        Field id = TaskFixture.field("_id", "INT32", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":16777216}", false, 2);
        return Arrays.asList(id, name);
    }

    private static final class TestableCountSourceNode extends HazelcastSourcePdkDataNode {
        private final ConnectorNode connectorNode;

        TestableCountSourceNode(DataProcessorContext ctx, ConnectorNode connectorNode) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.running.set(true);
            ReflectionTestUtils.setField(this, "obsLogger", ObsLoggerFactory.getInstance().getObsLogger(ctx.getTaskDto()));
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        void invokeDoCountSynchronously(io.tapdata.pdk.apis.functions.connector.source.BatchCountFunction fn, List<String> tables) {
            doCountSynchronously(fn, tables, false);
        }

        boolean invokeCheckBatchCount(String tableId, TapTable table) throws Exception {
            Method m = HazelcastSourcePdkDataNode.class.getDeclaredMethod("checkBatchCount", String.class, TapTable.class);
            m.setAccessible(true);
            try {
                return (Boolean) m.invoke(this, tableId, table);
            } catch (java.lang.reflect.InvocationTargetException ite) {
                if (ite.getTargetException() instanceof RuntimeException re) {
                    throw re;
                }
                if (ite.getTargetException() instanceof Exception ex) {
                    throw ex;
                }
                throw new RuntimeException(ite.getTargetException());
            }
        }
    }

    private static final class TestableRestartErrorSourceNode extends HazelcastSourcePdkDataNode {
        private final ConnectorNode connectorNode;

        TestableRestartErrorSourceNode(DataProcessorContext ctx, ConnectorNode connectorNode) {
            super(ctx);
            this.connectorNode = connectorNode;
            ReflectionTestUtils.setField(this, "obsLogger", mock(io.tapdata.observable.logging.ObsLogger.class));
            ReflectionTestUtils.setField(this, "syncProgress", new com.tapdata.entity.dataflow.SyncProgress());
            ReflectionTestUtils.setField(this, "cdcDelayCalculation", new com.tapdata.tm.commons.cdcdelay.CdcDelayDisable());
            ReflectionTestUtils.setField(this, "increaseReadSize", 100);
            ReflectionTestUtils.setField(this, "streamReadBatchAcceptor",
                    mock(io.tapdata.flow.engine.V2.node.hazelcast.data.batch.BatchAcceptor.class));
            ReflectionTestUtils.setField(this, "streamReadConsumer",
                    io.tapdata.pdk.apis.consumer.StreamReadConsumer.create((events, offset) -> { }));
            ReflectionTestUtils.setField(this, "streamReadMethodInvoker",
                    PDKMethodInvoker.create().retryTimes(0).maxRetryTimeMinute(0L).retryPeriodSeconds(0L));
            ReflectionTestUtils.setField(this, "sourceRunnerRestarting", new java.util.concurrent.atomic.AtomicBoolean(true));
        }

        @Override
        public boolean isRunning() {
            return true;
        }

        @Override
        protected boolean isSourceRunnerRestarting() {
            return true;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        void invokeDoNormalCDC() {
            doNormalCDC();
        }
    }
}
