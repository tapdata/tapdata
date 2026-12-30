package io.tapdata.engine.it;

import com.tapdata.tm.commons.task.dto.TaskDto;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.1 MongoDB 动态表监控正则含/排除与幂等保活")
class DynamicTableMonitorMongoIT {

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
    @DisplayName("ENG-04.1-09 MongoDB 副本集正则包含与排除动态新增集合端到端同步")
    void eng04_1_09_mongoIncludeExcludeDynamicAddCollection() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("m09");
        String prefix = "dyn_col_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initCol = prefix + "_init";
        String matchCol = prefix + "_a";
        String exclCol = prefix + "_tmp_1";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mg09-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), initCol, matchCol, exclCol));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), initCol, matchCol, exclCol));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 1).append("name", "base"));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(initCol));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initCol, Stage7ADynTableSupport.mongoIntPkFields()))));
            Stage7ADynTableSupport.patchConnectionTableFilters(harness.tm(), pair.sourceSpec().id, prefix + "_*", prefix + "_tmp_*");
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 120);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), initCol, 1L, Duration.ofSeconds(45));

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            pair.sourceMongo().collection(matchCol).insertOne(new Document("_id", 10).append("name", "match_init"));
            pair.sourceMongo().collection(exclCol).insertOne(new Document("_id", 20).append("name", "excluded"));

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), matchCol, 1L, Duration.ofSeconds(60));

            pair.sourceMongo().collection(matchCol).insertOne(new Document("_id", 11).append("name", "match_cdc"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), matchCol, 2L, Duration.ofSeconds(45));
            assertEquals(0L, pair.targetMongo().count(exclCol), "排除规则命中集合不得出现在目标 MongoDB");
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-14 重复扫描已有集合幂等不误重启及消费端异常上报失败保活定时任务")
    void eng04_1_14_idempotentRescanAndKeepSchedulerAliveOnReportingFailure() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("m14");
        String prefix = "dyn_idemp_" + pair.table().substring(Math.max(0, pair.table().length() - 6));
        String initCol = prefix + "_init";
        String autoNewCol = prefix + "_auto_alive";
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "mg14-src-" + taskId.substring(16);

        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.targetMongo(), initCol, autoNewCol));
        cleanup.register(() -> Stage7ADynTableSupport.dropMongoCollectionsStrict(pair.sourceMongo(), initCol, autoNewCol));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 1).append("name", "init"));
            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-14",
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
            for (int i = 0; i < 3; i++) {
                Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            }
            assertEquals(assocBefore, Stage7ADynTableSupport.extractAssociateId(srcNode),
                    "重复扫描已有集合必须幂等，不得重复触发 restartPdkConnector");

            // 真正注入错误上报链路异常（临时替换 obsLogger 使 errorHandle:776 obsLogger.error(...) 抛错并包装为 ErrorHandleException），
            // 由 tableMonitorResultHandler 周期线程自动触发并命中 L1188-L1192 外层 catch 而不取消 ScheduledFuture 或停任务
            TableMonitor monitor = Stage7ADynTableSupport.getTableMonitor(srcNode);
            assertNotNull(monitor);
            Object savedObsLogger = ReflectionTestUtils.getField(srcNode, "obsLogger");
            assertNotNull(savedObsLogger);
            io.tapdata.observable.logging.ObsLogger failingObsLogger = org.mockito.Mockito.mock(
                    io.tapdata.observable.logging.ObsLogger.class,
                    inv -> {
                        if ("error".equals(inv.getMethod().getName())) {
                            throw new RuntimeException("obs_report_boom_injected");
                        }
                        if (inv.getMethod().getReturnType().equals(boolean.class)) {
                            return false;
                        }
                        return null;
                    });
            TableMonitor.MetadataQueryException fakeErr =
                    new TableMonitor.MetadataQueryException(new RuntimeException("report_boom"));
            try (io.tapdata.testsupport.LogCapture logs = io.tapdata.testsupport.LogCapture.start(
                    io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode.class)) {
                try {
                    ReflectionTestUtils.setField(srcNode, "obsLogger", failingObsLogger);
                    ReflectionTestUtils.setField(monitor, "metadataFailure", fakeErr);
                    ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", assocBefore);
                    ItAwait.awaitUntil(Duration.ofSeconds(25), Duration.ofMillis(200),
                            () -> logs.contains("Failed to report table monitor error"),
                            "tableMonitorResultHandler 周期线程应捕获上报异常并记录 'Failed to report table monitor error'");
                } finally {
                    ReflectionTestUtils.setField(srcNode, "obsLogger", savedObsLogger);
                    ReflectionTestUtils.setField(srcNode, "error", null);
                    monitor.acknowledgeMetadataFailure(fakeErr);
                }
            }

            // 恢复故障后仅触发 monitor 扫描写入 tableResult（不手调 handleTableMonitorResult），
            // 由 tableMonitorResultHandler 周期线程自动消费完成新集合建表与数据同步，实证 ScheduledFuture 仍存活
            pair.sourceMongo().collection(autoNewCol).insertOne(new Document("_id", 10).append("name", "auto_consumed"));
            Stage7ADynTableSupport.triggerMonitorScanOnly(monitor, srcNode.getConnectorNode());
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), autoNewCol, 1L, Duration.ofSeconds(45));

            pair.sourceMongo().collection(initCol).insertOne(new Document("_id", 2).append("name", "still_alive"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), initCol, 2L, Duration.ofSeconds(45));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }
}
