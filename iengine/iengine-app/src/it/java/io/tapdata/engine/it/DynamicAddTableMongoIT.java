package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.2 MongoDB 运行中动态新增集合、重启窗口容错与门控反例")
class DynamicAddTableMongoIT {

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
    @DisplayName("ENG-04.2-11 MongoDB 正则选表 CDC 期动态新建匹配集合补全量与增量")
    void eng04_2_11_mongoDynamicAddMatchingCollectionFullAndCdc() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("add11");
        String prefix = "add11_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initCol = prefix + "_base";
        String matchCol = prefix + "_new";
        String skipCol = "nomatch_" + prefix;
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgadd11-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), initCol, matchCol, skipCol));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), initCol, matchCol, skipCol));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 1).append("name", "base_1"));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng042-11",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initCol));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), initCol, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            String assocBefore = Stage7ADynTableSupport.extractAssociateId(srcNode);

            pair.sourceMongo().collection(matchCol).insertOne(new Document("_id", 101).append("name", "snap_1"));
            pair.sourceMongo().collection(matchCol).insertOne(new Document("_id", 102).append("name", "snap_2"));
            pair.sourceMongo().collection(skipCol).insertOne(new Document("_id", 999).append("name", "skip"));

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), matchCol, 2L, Duration.ofSeconds(60));
            assertNotEquals(assocBefore, Stage7ADynTableSupport.extractAssociateId(srcNode),
                    "动态新建匹配集合后必须触发 restartPdkConnector 更新 associateId");

            pair.sourceMongo().collection(matchCol).insertOne(new Document("_id", 103).append("name", "cdc_3"));
            pair.sourceMongo().collection(matchCol).updateOne(new Document("_id", 101), new Document("$set", new Document("name", "upd_1")));
            pair.sourceMongo().collection(matchCol).deleteOne(new Document("_id", 102));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(250),
                    () -> pair.targetMongo().count(matchCol) == 2L
                            && "upd_1".equals(pair.targetMongo().findFirstByField(matchCol, "_id", 101).getString("name"))
                            && pair.targetMongo().findFirstByField(matchCol, "_id", 102) == null
                            && pair.targetMongo().findFirstByField(matchCol, "_id", 103) != null,
                    "动态新增 MongoDB 集合应完整同步 I/U/D");
            assertEquals(0L, pair.targetMongo().count(skipCol), "不匹配正则集合不得创建到目标库");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-12 MongoDB restartPdkConnector 窗口内并发元数据扫描异常忽略")
    void eng04_2_12_mongoRestartWindowConcurrentMetadataErrorIgnored() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("add12");
        String prefix = "add12_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initCol = prefix + "_base";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgadd12-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), initCol));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), initCol));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 1).append("name", "base"));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng042-12",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initCol));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            TableMonitor monitor = Stage7ADynTableSupport.getTableMonitor(srcNode);
            assertNotNull(monitor);
            String assocId = Stage7ADynTableSupport.extractAssociateId(srcNode);
            AtomicBoolean restarting = (AtomicBoolean) ReflectionTestUtils.getField(srcNode, "sourceRunnerRestarting");
            assertNotNull(restarting);
            try {
                restarting.set(true);
                // 在重启窗口内实际触发一次 TableMonitor 扫描，验证 start() 跳过且不写入 metadataFailure
                java.util.function.BooleanSupplier origRestarting =
                        (java.util.function.BooleanSupplier) ReflectionTestUtils.getField(monitor, "connectorRestarting");
                java.util.concurrent.atomic.AtomicInteger restartChecks = new java.util.concurrent.atomic.AtomicInteger(0);
                monitor.setConnectorRestarting(() -> {
                    restartChecks.incrementAndGet();
                    return restarting.get();
                });
                try {
                    ScheduledExecutorService oldPool = (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "threadPool");
                    if (oldPool != null) {
                        oldPool.shutdownNow();
                    }
                    ReflectionTestUtils.setField(monitor, "threadPool", new java.util.concurrent.ScheduledThreadPoolExecutor(1));
                    monitor.start();
                    ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                            () -> restartChecks.get() >= 1,
                            "Mongo 重启窗口内调度线程必须实际检查 isConnectorRestarting()");
                } finally {
                    monitor.setConnectorRestarting(origRestarting);
                }
                assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"), "重启窗口扫描不得写入 metadataFailure");
                TableMonitor.MetadataQueryException err = new TableMonitor.MetadataQueryException(
                        new TapCodeException("MONGO_RESTART_META", "old assoc invalid"));
                ReflectionTestUtils.setField(monitor, "metadataFailure", err);
                ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", assocId);
                AtomicBoolean consumed = new AtomicBoolean(false);
                monitor.consume(r -> consumed.set(true));
                assertFalse(consumed.get(), "restart 窗口内 consume 必须直接跳过");
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty(), "restart 窗口内不得上报错误事件");
                ReflectionTestUtils.setField(monitor, "metadataFailure", null);
                ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", null);
            } finally {
                restarting.set(false);
            }
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-13 MongoDB 非重启窗口元数据查询失败进重试与 acknowledgeMetadataFailure 恢复")
    void eng04_2_13_mongoNonRestartMetadataFailureRetryAndAcknowledge() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("add13");
        String prefix = "add13_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initCol = prefix + "_base";
        String newCol = prefix + "_after";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mgadd13-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), initCol, newCol));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), initCol, newCol));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 1).append("name", "base"));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng042-13",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initCol));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            task.setRetryIntervalSecond(1L);
            task.setMaxRetryTimeMinute(1L);
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            TableMonitor monitor = Stage7ADynTableSupport.getTableMonitor(srcNode);
            assertNotNull(monitor);
            String assocId = Stage7ADynTableSupport.extractAssociateId(srcNode);

            TableMonitor.MetadataQueryException failure = new TableMonitor.MetadataQueryException(
                    new TapCodeException("MONGO_META_FAIL_13", "simulated mongo meta failure"));
            ReflectionTestUtils.setField(monitor, "metadataFailure", failure);
            ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", assocId);

            Stage7ADynTableSupport.triggerHandleTableMonitorResult(srcNode);
            assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"),
                    "handleTableMonitorResult 处理完成后必须通过 acknowledgeMetadataFailure 清空故障");
            // 配置了重试窗口后，等待引擎重试拉起新的运行态节点（associateId 变更且 connectorNode 非空），绝不命中停机前旧状态
            HazelcastSourcePdkDataNode recoveredNode = ItAwait.awaitValue(Duration.ofSeconds(60), Duration.ofMillis(200), () -> {
                if (!TaskDto.STATUS_RUNNING.equals(harness.runtime().getTaskStatus(taskId))) {
                    return null;
                }
                io.tapdata.pdk.core.api.ConnectorNode cn = Stage7ADynTableSupport.findConnectorNode(taskId, srcNodeId);
                if (cn == null || assocId.equals(cn.getAssociateId()) || cn.getConnectorContext() == null) {
                    return null;
                }
                if (cn.getConnectorContext().getLog() instanceof io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.StopTaskOnErrorLog stopLog) {
                    Object baseNode = ReflectionTestUtils.getField(stopLog, "hazelcastBaseNode");
                    if (baseNode instanceof HazelcastSourcePdkDataNode node && node.getConnectorNode() != null) {
                        return node;
                    }
                }
                return null;
            }, n -> n != null, "等待任务重试拉起新的运行态源节点与非空 connectorNode");
            pair.sourceMongo().collection(newCol).insertOne(new Document("_id", 2).append("name", "after_ack"));
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(recoveredNode);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), newCol, 1L, Duration.ofSeconds(60));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.2-14 MongoDB 纯全量任务与关闭动态表开关时不启动 TableMonitor")
    void eng04_2_14_mongoInitialSyncAndDisabledDynamicDoNotStartMonitor() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("add14");
        String prefix = "add14_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initCol = prefix + "_base";
        String newCol = prefix + "_new";
        String fullTaskId = harness.newObjectIdHex();
        String offTaskId = harness.newObjectIdHex();
        String offSrcNode = "mgadd14-off-" + offTaskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), initCol, newCol));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), initCol, newCol));
        cleanup.register(() -> harness.stopIfRunning(offTaskId));
        cleanup.register(() -> harness.stopIfRunning(fullTaskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 1).append("name", "base"));

            // 1. 纯全量正则任务正常进入 complete
            TaskDto fullTask = TaskDtoBuilder.buildFullSyncTask(fullTaskId, "it-eng042-14-full",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initCol));
            TaskDtoBuilder.configureDynamicExpressionTable(fullTask, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.stampTaskForMetrics(fullTask);
            TaskFixture.prepareCustom(harness.runtime(), fullTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(initCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(fullTaskId);
            harness.runtime().submitTask(fullTask);
            harness.runtime().awaitTaskStatus(fullTaskId, 90, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, pair.targetMongo().count(initCol));

            // 2. enableDynamicTable=false 的全量+增量正则任务不启动 TableMonitor
            TaskDto offTask = TaskDtoBuilder.buildMigrateTask(offTaskId, "it-eng042-14-off",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initCol));
            TaskDtoBuilder.configureDynamicExpressionTable(offTask, "^" + prefix + "_.*", false, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(offTask, offSrcNode);
            Stage7ADynTableSupport.stampTaskForMetrics(offTask);
            TaskFixture.prepareCustom(harness.runtime(), offTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(offSrcNode, List.of(TaskFixture.TableModelSpec.table(initCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            harness.trackTask(offTaskId);
            harness.runtime().submitTask(offTask);
            harness.runtime().awaitTaskStatus(offTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(offTaskId, "CDC", 120);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(offTaskId, offSrcNode, Duration.ofSeconds(30));
            assertNull(Stage7ADynTableSupport.getTableMonitor(srcNode), "enableDynamicTable=false 时不得启动 TableMonitor");
            ScheduledExecutorService handler = (ScheduledExecutorService) ReflectionTestUtils.getField(srcNode, "tableMonitorResultHandler");
            assertNull(handler, "enableDynamicTable=false 时不得创建 tableMonitorResultHandler 线程");

            pair.sourceMongo().collection(newCol).insertOne(new Document("_id", 2).append("name", "should_not_sync"));
            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 3).append("name", "existing_ok"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), initCol, 2L, Duration.ofSeconds(45));
            assertEquals(0L, pair.targetMongo().count(newCol), "关闭动态表开关后目标库不得出现新集合");
            harness.stopCleanly(offTaskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }
}
