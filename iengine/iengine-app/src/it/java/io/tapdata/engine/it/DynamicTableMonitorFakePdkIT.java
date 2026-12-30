package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.MetaType;
import com.tapdata.tm.commons.util.NoPrimaryKeyTableSelectType;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.monitor.impl.TableMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag(ItTags.ENGINE_FAKE_PDK)
@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-04.1 / ENG-04.3 动态表监控门控、元数据容错、视图边界与分批发现（Fake-PDK）")
class DynamicTableMonitorFakePdkIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
        Stage7ADynTableSupport.registerSyntheticPdks(harness.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-04.1-05 门控 4 反例：源连接器缺少 GetTableNamesFunction 时禁启与 verify 守卫")
    void eng04_1_05_missingGetTableNamesFunctionGuards() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        String taskId = harness.newObjectIdHex();
        String srcConnId = harness.newObjectIdHex();
        String tgtConnId = harness.newObjectIdHex();
        String noGetAssoc = "noget-verify-" + taskId.substring(16);
        String dynAssoc = "dyn-missing-fn-" + taskId.substring(16);
        Stage7ADynTableSupport.DynEndpoint srcEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_noget_src");
        Stage7ADynTableSupport.DynEndpoint tgtEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_noget_tgt");
        cleanup.register(srcEp::close);
        cleanup.register(tgtEp::close);
        cleanup.register(() -> PDKIntegration.releaseAssociateId(noGetAssoc));
        cleanup.register(() -> PDKIntegration.releaseAssociateId(dynAssoc));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            String initTable = harness.uniqueTable("noget");
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(initTable, true, false, "table"));
            srcEp.seedRow(initTable, Map.of("id", 1, "name", "init"));

            TaskFixture.ConnSpec srcSpec = Stage7ADynTableSupport.noGetConnSpec(srcConnId, "noget-src", srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7ADynTableSupport.dynConnSpec(tgtConnId, "noget-tgt", tgtEp.hubKey());
            Stage7ADynTableSupport.registerConnectionDoc(harness.tm(), srcSpec);
            Stage7ADynTableSupport.registerConnectionDoc(harness.tm(), tgtSpec);

            // 1. 直接构建无 GetTableNamesFunction 的 ConnectorNode，断言 TableMonitor#verify 抛 RuntimeException
            DatabaseNode node = new DatabaseNode();
            node.setId("noget-node-" + taskId.substring(16));
            node.setConnectionId(srcConnId);
            TapTableMap<String, TapTable> tableMap = TapTableMap.create(node.getId());
            ConnectorNode noGetCn = Stage7ADynTableSupport.buildDynConnectorNode(
                    harness, taskId, noGetAssoc,
                    Stage7ADynTableSupport.DYN_NOGET_PDK_ID, Stage7ADynTableSupport.DYN_NOGET_PDK_HASH,
                    Stage7ADynTableSupport.DYN_NOGET_JAR_NAME, srcEp.hubKey(), node, tableMap);
            com.tapdata.entity.Connections connections = new com.tapdata.entity.Connections();
            TaskDto dummyTask = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-05-verify", srcConnId, tgtConnId, List.of(initTable));
            Stage7ADynTableSupport.stampTaskForMetrics(dummyTask);
            io.tapdata.node.pdk.ConnectorNodeService.getInstance().putConnectorNode(noGetCn);
            try {
                RuntimeException ex = assertThrows(RuntimeException.class,
                        () -> new TableMonitor(tableMap, noGetAssoc, dummyTask, connections, t -> true));
                assertTrue(String.valueOf(ex.getMessage()).contains("unsupported getTableNamesFunction"),
                        "TableMonitor#verify 必须抛出含 unsupported getTableNamesFunction 的异常，实际=" + ex.getMessage());
            } finally {
                io.tapdata.node.pdk.ConnectorNodeService.getInstance().removeConnectorNode(noGetAssoc);
            }

            // 2. 运行期函数缺失：用支持 GetTableNamesFunction 的节点创建 TableMonitor，随后以无函数节点调 monitor()，断言主动 close() 停线程池
            ConnectorNode dynCn = Stage7ADynTableSupport.buildDynConnectorNode(
                    harness, taskId, dynAssoc,
                    Stage7ADynTableSupport.DYN_PDK_ID, Stage7ADynTableSupport.DYN_PDK_HASH,
                    Stage7ADynTableSupport.DYN_JAR_NAME, srcEp.hubKey(), node, tableMap);
            io.tapdata.node.pdk.ConnectorNodeService.getInstance().putConnectorNode(dynCn);
            TableMonitor monitor;
            try {
                monitor = new TableMonitor(tableMap, dynAssoc, dummyTask, connections, t -> true);
                Stage7ADynTableSupport.triggerMonitorScanOnly(monitor, noGetCn);
                ScheduledExecutorService pool = (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "threadPool");
                assertNotNull(pool);
                assertTrue(pool.isShutdown(), "运行期缺少 GetTableNamesFunction 时 monitor() 必须主动调用 close() 停止定时线程池");
            } finally {
                io.tapdata.node.pdk.ConnectorNodeService.getInstance().removeConnectorNode(dynAssoc);
            }

            // 3. 真实端到端任务：直接使用无 GetTableNamesFunction 的 noGetConnSpec 提交 INITIAL_SYNC_CDC 正则动态表任务，走真实 initTableMonitor 门控
            String e2eTaskId = harness.newObjectIdHex();
            String e2eSrcNode = "e2e-noget-" + e2eTaskId.substring(16);
            cleanup.register(() -> harness.stopIfRunning(e2eTaskId));
            TaskDto e2eTask = TaskDtoBuilder.buildMigrateTask(e2eTaskId, "it-eng041-05-gate", srcConnId, tgtConnId, List.of(initTable));
            TaskDtoBuilder.configureDynamicExpressionTable(e2eTask, "^" + initTable + ".*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(e2eTask, e2eSrcNode);
            Stage7ADynTableSupport.stampTaskForMetrics(e2eTask);
            TaskFixture.prepareCustom(harness.runtime(), e2eTask, List.of(srcSpec, tgtSpec),
                    Map.of(e2eSrcNode, List.of(TaskFixture.TableModelSpec.table(initTable, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.registerSyntheticPdks(harness.tm());
            harness.trackTask(e2eTaskId);
            harness.runtime().submitTask(e2eTask);
            harness.runtime().awaitTaskStatus(e2eTaskId, 60, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(e2eTaskId, "CDC", 60);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(e2eTaskId, e2eSrcNode, Duration.ofSeconds(30));
            assertEquals(Boolean.FALSE, ReflectionTestUtils.invokeMethod(srcNode, "needDynamicTable"),
                    "缺少 GetTableNamesFunction 时 needDynamicTable() 必须返回 false");
            assertNull(Stage7ADynTableSupport.getTableMonitor(srcNode),
                    "无 GetTableNamesFunction 源连接器不得启动 TableMonitor");
            assertNull(ReflectionTestUtils.getField(srcNode, "tableMonitorResultHandler"),
                    "无 GetTableNamesFunction 源连接器不得创建 tableMonitorResultHandler 线程");
            harness.stopCleanly(e2eTaskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-10 元数据查询抛 TapCodeException 包装为 MetadataQueryException 进入任务重试与 acknowledge")
    void eng04_1_10_metadataTapCodeExceptionRetryAndAcknowledge() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "meta-src-" + taskId.substring(16);
        String prefix = harness.uniqueTable("m10");
        String initTable = prefix + "_base";
        String newTable = prefix + "_new";
        Stage7ADynTableSupport.DynEndpoint srcEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_m10_src");
        Stage7ADynTableSupport.DynEndpoint tgtEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_m10_tgt");
        cleanup.register(srcEp::close);
        cleanup.register(tgtEp::close);
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(initTable, true, false, "table"));
            srcEp.seedRow(initTable, Map.of("id", 1, "name", "ok"));
            TaskFixture.ConnSpec srcSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "m10-src", srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "m10-tgt", tgtEp.hubKey());

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-10", srcSpec.id, tgtSpec.id, List.of(initTable));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTable, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.registerSyntheticPdks(harness.tm());
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            TableMonitor monitor = Stage7ADynTableSupport.getTableMonitor(srcNode);
            assertNotNull(monitor);

            // 使用真实 TableMonitor#start() 调度捕获带原始错误码与动态参数的 TapCodeException
            TapCodeException origin = new TapCodeException("CUSTOM_META_7A_10", "meta query boom")
                    .dynamicDescriptionParameters("tbl_p1");
            srcEp.injectGetTableNamesErrorOnce(origin);
            AtomicReference<Throwable> captured = new AtomicReference<>();
            Method startMethod = TableMonitor.class.getDeclaredMethod("start");
            assertNotNull(startMethod);
            // 通过真实 start() 触发单次扫描：先停旧池再以注入异常端点启动一次扫描线程或通过独立 monitor.start()
            ScheduledExecutorService oldPool = (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "threadPool");
            assertNotNull(oldPool);
            oldPool.shutdownNow();
            ReflectionTestUtils.setField(monitor, "threadPool", new java.util.concurrent.ScheduledThreadPoolExecutor(1));
            monitor.start();

            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                    () -> ReflectionTestUtils.getField(monitor, "metadataFailure") != null,
                    "TableMonitor#start 必须捕获 TapCodeException 并写入 metadataFailure");

            Object rawFailure = ReflectionTestUtils.getField(monitor, "metadataFailure");
            assertTrue(rawFailure instanceof TableMonitor.MetadataQueryException, "必须包装为 MetadataQueryException");
            TableMonitor.MetadataQueryException mqe = (TableMonitor.MetadataQueryException) rawFailure;
            assertEquals("CUSTOM_META_7A_10", mqe.getCode(), "必须保留原始 TapCodeException 错误码");
            assertNotNull(mqe.getDynamicDescriptionParameters());
            assertEquals("tbl_p1", mqe.getDynamicDescriptionParameters()[0], "必须保留 dynamicDescriptionParameters");

            // 验证 consume 抛出的正是同一对象引用，且 acknowledge 仅在引用相等时清空
            try {
                monitor.consume(r -> {});
            } catch (Throwable t) {
                captured.set(t);
            }
            assertSame(mqe, captured.get(), "consume() 必须抛出记录的 MetadataQueryException 引用");

            monitor.acknowledgeMetadataFailure(new TableMonitor.MetadataQueryException(new RuntimeException("other")));
            assertSame(mqe, ReflectionTestUtils.getField(monitor, "metadataFailure"), "非同一对象引用不得清空 metadataFailure");

            // 经真实 handleTableMonitorResult() 消费触发 errorHandle 与 acknowledge
            Stage7ADynTableSupport.triggerHandleTableMonitorResult(srcNode);
            assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"),
                    "handleTableMonitorResult 完成后必须 acknowledgeMetadataFailure 清空故障");

            // 恢复正常查询后可继续发现新表
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(newTable, true, false, "table"));
            srcEp.seedRow(newTable, Map.of("id", 2, "name", "after_recover"));
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> tgtEp.createdTables().contains(newTable),
                    "恢复后动态表扫描应继续发现并创建新表 " + newTable);
            harness.stopIfRunning(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-11 元数据扫描遇非 TapCodeException 瞬态异常不中断调度且不误停任务")
    void eng04_1_11_nonTapCodeRuntimeExceptionDoesNotStopScheduler() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "meta11-src-" + taskId.substring(16);
        String prefix = harness.uniqueTable("m11");
        String initTable = prefix + "_base";
        String newTable = prefix + "_new";
        Stage7ADynTableSupport.DynEndpoint srcEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_m11_src");
        Stage7ADynTableSupport.DynEndpoint tgtEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_m11_tgt");
        cleanup.register(srcEp::close);
        cleanup.register(tgtEp::close);
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(initTable, true, false, "table"));
            srcEp.seedRow(initTable, Map.of("id", 1, "name", "ok"));
            TaskFixture.ConnSpec srcSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "m11-src", srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "m11-tgt", tgtEp.hubKey());

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-11", srcSpec.id, tgtSpec.id, List.of(initTable));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTable, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.registerSyntheticPdks(harness.tm());
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            TableMonitor monitor = Stage7ADynTableSupport.getTableMonitor(srcNode);
            assertNotNull(monitor);

            String origAssociateId = (String) ReflectionTestUtils.getField(monitor, "associateId");
            assertNotNull(origAssociateId);
            ScheduledExecutorService oldPool = (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "threadPool");
            assertNotNull(oldPool);
            oldPool.shutdownNow();
            ScheduledExecutorService freshPool = new java.util.concurrent.ScheduledThreadPoolExecutor(1);
            ReflectionTestUtils.setField(monitor, "threadPool", freshPool);

            try (io.tapdata.testsupport.LogCapture tmLogs =
                         io.tapdata.testsupport.LogCapture.startByNames("job-file-log-" + taskId)) {
                monitor.setAssociateId("missing-assoc-eng04111");
                try {
                    monitor.start();
                    ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                            () -> tmLogs.contains("Table monitor scan failed:")
                                    && tmLogs.contains("Source connector node is unavailable: missing-assoc-eng04111"),
                            "TableMonitor#start 应命中 L249-250 非 TapCodeException 分支并记录 warn 日志");
                } finally {
                    monitor.setAssociateId(origAssociateId);
                }
            }

            assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"),
                    "非 TapCodeException 瞬态异常不得设置 metadataFailure");
            assertFalse(freshPool.isShutdown(), "非 TapCodeException 不得中断定时调度线程");
            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId), "任务必须保持 running");
            String errors = String.valueOf(harness.tm().getErrorEvents(taskId));
            assertFalse(errors.contains(TaskProcessorExCode_11.UNKNOWN_ERROR),
                    "不得上报 TaskProcessorExCode_11.UNKNOWN_ERROR，实际=" + errors);

            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(newTable, true, false, "table"));
            srcEp.seedRow(newTable, Map.of("id", 2, "name", "recovered"));
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> tgtEp.createdTables().contains(newTable),
                    "后续扫描必须正常发现新增表 " + newTable);

            // 边界实证：GetTableNamesFunction 自身抛出的普通 RuntimeException 会被 PDKInvocationMonitor:190 包装为
            // TapPdkRunnerUnknownException (extends TapCodeException)，从而命中 TableMonitor:254 设置 metadataFailure。
            srcEp.injectGetTableNamesErrorOnce(new RuntimeException("plain transient error"));
            ScheduledExecutorService prevPool = (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "threadPool");
            if (prevPool != null) {
                prevPool.shutdownNow();
            }
            ScheduledExecutorService wrapPool = new java.util.concurrent.ScheduledThreadPoolExecutor(1);
            ReflectionTestUtils.setField(monitor, "threadPool", wrapPool);
            monitor.start();
            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                    () -> ReflectionTestUtils.getField(monitor, "metadataFailure") != null,
                    "PDKInvocationMonitor:190 将 RuntimeException 包装为 TapPdkRunnerUnknownException 后应设置 metadataFailure");
            TableMonitor.MetadataQueryException wrapped =
                    (TableMonitor.MetadataQueryException) ReflectionTestUtils.getField(monitor, "metadataFailure");
            assertNotNull(wrapped);
            assertTrue(wrapped.getCause() instanceof io.tapdata.pdk.core.error.TapPdkRunnerUnknownException,
                    "预期 cause 为 TapPdkRunnerUnknownException，实际=" + wrapped.getCause());
            monitor.acknowledgeMetadataFailure(wrapped);
            assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.1-12 连接器重启窗口（connectorRestarting=true）跳过扫描并忽略在途瞬态元数据错")
    void eng04_1_12_connectorRestartingWindowSkipsScanAndIgnoresError() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "meta12-src-" + taskId.substring(16);
        String prefix = harness.uniqueTable("m12");
        String initTable = prefix + "_base";
        String newTable = prefix + "_new";
        Stage7ADynTableSupport.DynEndpoint srcEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_m12_src");
        Stage7ADynTableSupport.DynEndpoint tgtEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_m12_tgt");
        cleanup.register(srcEp::close);
        cleanup.register(tgtEp::close);
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(initTable, true, false, "table"));
            srcEp.seedRow(initTable, Map.of("id", 1, "name", "ok"));
            TaskFixture.ConnSpec srcSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "m12-src", srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "m12-tgt", tgtEp.hubKey());

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng041-12", srcSpec.id, tgtSpec.id, List.of(initTable));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, "All");
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTable, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.registerSyntheticPdks(harness.tm());
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            TableMonitor monitor = Stage7ADynTableSupport.getTableMonitor(srcNode);
            assertNotNull(monitor);
            java.util.concurrent.atomic.AtomicBoolean restarting =
                    (java.util.concurrent.atomic.AtomicBoolean) ReflectionTestUtils.getField(srcNode, "sourceRunnerRestarting");
            assertNotNull(restarting);
            String assocId = Stage7ADynTableSupport.extractAssociateId(srcNode);

            java.util.function.BooleanSupplier origRestarting =
                    (java.util.function.BooleanSupplier) ReflectionTestUtils.getField(monitor, "connectorRestarting");
            try {
                // 1. restarting=true 时 start() 跳过扫描，等待调度线程实际调用 isConnectorRestarting() 后再断言未扫描
                restarting.set(true);
                java.util.concurrent.atomic.AtomicInteger restartChecks = new java.util.concurrent.atomic.AtomicInteger(0);
                monitor.setConnectorRestarting(() -> {
                    restartChecks.incrementAndGet();
                    return restarting.get();
                });
                int callsBefore = srcEp.getTableNamesCalls();
                ScheduledExecutorService oldPool = (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "threadPool");
                assertNotNull(oldPool);
                oldPool.shutdownNow();
                ReflectionTestUtils.setField(monitor, "threadPool", new java.util.concurrent.ScheduledThreadPoolExecutor(1));
                monitor.start();
                ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                        () -> restartChecks.get() >= 1,
                        "调度线程必须实际检查过 isConnectorRestarting()");
                assertEquals(callsBefore, srcEp.getTableNamesCalls(), "restarting=true 期间不得发起新的 getTableNames 扫描");

                // 2. 在途 getTableNames 执行期间进入重启窗口并抛 TapCodeException，验证 TableMonitor#start:L253-L259 忽略不落 metadataFailure
                restarting.set(false);
                int callsBeforeInflight = srcEp.getTableNamesCalls();
                srcEp.injectGetTableNamesHookOnce(() -> restarting.set(true));
                srcEp.injectGetTableNamesErrorOnce(new TapCodeException("INFLIGHT_RESTART_ERR", "conn stopped mid-scan"));
                ScheduledExecutorService oldPool2 = (ScheduledExecutorService) ReflectionTestUtils.getField(monitor, "threadPool");
                assertNotNull(oldPool2);
                oldPool2.shutdownNow();
                ReflectionTestUtils.setField(monitor, "threadPool", new java.util.concurrent.ScheduledThreadPoolExecutor(1));
                monitor.start();
                ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                        () -> srcEp.getTableNamesCalls() > callsBeforeInflight && restarting.get(),
                        "在途扫描应实际执行并置 restarting=true 抛错");
                // 等待扫描线程退出锁后再断言 metadataFailure 为 null
                java.util.concurrent.locks.ReentrantLock lock =
                        (java.util.concurrent.locks.ReentrantLock) ReflectionTestUtils.getField(monitor, "lock");
                assertNotNull(lock);
                ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50), () -> {
                    if (lock.tryLock()) {
                        lock.unlock();
                        return true;
                    }
                    return false;
                }, "等待在途扫描线程释放 monitor 锁");
                assertNull(ReflectionTestUtils.getField(monitor, "metadataFailure"),
                        "在途扫描遇重启窗口抛出的 TapCodeException 必须被忽略不写入 metadataFailure");

                // 3. 模拟在途故障已写入，consume() 在 restarting=true 期间必须直接返回不抛异常
                TableMonitor.MetadataQueryException inFlight =
                        new TableMonitor.MetadataQueryException(new TapCodeException("RESTART_ERR", "conn stopped"));
                ReflectionTestUtils.setField(monitor, "metadataFailure", inFlight);
                ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", assocId);
                AtomicBoolean consumed = new AtomicBoolean(false);
                monitor.consume(r -> consumed.set(true));
                assertFalse(consumed.get(), "restarting=true 期间 consume() 必须直接返回跳过消费");

                ReflectionTestUtils.setField(monitor, "metadataFailure", null);
                ReflectionTestUtils.setField(monitor, "metadataFailureAssociateId", null);
            } finally {
                monitor.setConnectorRestarting(origRestarting);
                restarting.set(false);
            }

            assertEquals(TaskDto.STATUS_RUNNING, harness.runtime().getTaskStatus(taskId));
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(newTable, true, false, "table"));
            srcEp.seedRow(newTable, Map.of("id", 2, "name", "after_restart"));
            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> tgtEp.createdTables().contains(newTable),
                    "重启窗口结束后扫描应自动恢复并发现新表 " + newTable);
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-07 MetaType.isView 大小写/空白/mongo_view 边界与 NoPrimaryKeyTableSelectType.parse 容错")
    void eng04_3_07_metaTypeIsViewAndSelectTypeParseBoundaries() throws Exception {
        assertTrue(MetaType.isView("view"));
        assertTrue(MetaType.isView("VIEW"));
        assertTrue(MetaType.isView(" mongo_view "));
        assertFalse(MetaType.isView("table"));
        assertFalse(MetaType.isView(null));
        assertFalse(MetaType.isView(""));
        assertFalse(MetaType.isView("   "));

        assertEquals(NoPrimaryKeyTableSelectType.All, NoPrimaryKeyTableSelectType.parse(null));
        assertEquals(NoPrimaryKeyTableSelectType.All, NoPrimaryKeyTableSelectType.parse("UNKNOWN"));
        assertEquals(NoPrimaryKeyTableSelectType.HasKeys, NoPrimaryKeyTableSelectType.parse(" HasKeys "));
        assertEquals(NoPrimaryKeyTableSelectType.OnlyUniqueIndex, NoPrimaryKeyTableSelectType.parse("OnlyUniqueIndex"));

        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "view07-src-" + taskId.substring(16);
        String prefix = harness.uniqueTable("v07");
        String initTable = prefix + "_base";
        Stage7ADynTableSupport.DynEndpoint srcEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_v07_src");
        Stage7ADynTableSupport.DynEndpoint tgtEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_v07_tgt");
        cleanup.register(srcEp::close);
        cleanup.register(tgtEp::close);
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(initTable, true, false, "table"));
            TaskFixture.ConnSpec srcSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "v07-src", srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "v07-tgt", tgtEp.hubKey());

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng043-07", srcSpec.id, tgtSpec.id, List.of(initTable));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, NoPrimaryKeyTableSelectType.View.name());
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTable, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.registerSyntheticPdks(harness.tm());
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            Map<String, String> candidates = new LinkedHashMap<>();
            candidates.put(prefix + "_v_lower", "view");
            candidates.put(prefix + "_v_upper", "VIEW");
            candidates.put(prefix + "_v_mongo", " mongo_view ");
            candidates.put(prefix + "_t_table", "table");
            candidates.put(prefix + "_t_null", null);
            candidates.put(prefix + "_t_empty", "");
            candidates.forEach((name, type) -> srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(name, true, false, type)));

            Stage7ADynTableSupport.triggerDynamicTableScanOnce(srcNode);
            List<String> expectedPass = List.of(prefix + "_t_table", prefix + "_t_null", prefix + "_t_empty");
            ItAwait.awaitUntil(Duration.ofSeconds(20), Duration.ofMillis(200),
                    () -> tgtEp.createdTables().containsAll(expectedPass),
                    "View 模式下非视图类型必须全部放行建表，实际=" + tgtEp.createdTables());
            assertFalse(tgtEp.createdTables().contains(prefix + "_v_lower"));
            assertFalse(tgtEp.createdTables().contains(prefix + "_v_upper"));
            assertFalse(tgtEp.createdTables().contains(prefix + "_v_mongo"));
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04.3-10 超 200 张动态新表分批发现（BATCH_SIZE=200）及非 expression 模式不过滤对照")
    void eng04_3_10_batchDiscoverOver200AndNonExpressionBypass() throws Exception {
        Stage7ADynTableSupport.CleanupScope cleanup = new Stage7ADynTableSupport.CleanupScope();
        String taskId = harness.newObjectIdHex();
        String srcNodeId = "b205-src-" + taskId.substring(16);
        String prefix = harness.uniqueTable("b205");
        String initTable = prefix + "_init";
        Stage7ADynTableSupport.DynEndpoint srcEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_b205_src");
        Stage7ADynTableSupport.DynEndpoint tgtEp = Stage7ADynTableSupport.DynEndpoint.create("s7a_b205_tgt");
        cleanup.register(srcEp::close);
        cleanup.register(tgtEp::close);
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(initTable, true, false, "table"));
            TaskFixture.ConnSpec srcSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "b205-src", srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage7ADynTableSupport.dynConnSpec(harness.newObjectIdHex(), "b205-tgt", tgtEp.hubKey());

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "it-eng043-10", srcSpec.id, tgtSpec.id, List.of(initTable));
            TaskDtoBuilder.configureDynamicExpressionTable(task, "^" + prefix + "_.*", true, NoPrimaryKeyTableSelectType.HasKeys.name());
            Stage7ADynTableSupport.isolateSourceNodeId(task, srcNodeId);
            Stage7ADynTableSupport.stampTaskForMetrics(task);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(srcNodeId, List.of(TaskFixture.TableModelSpec.table(initTable, Stage7ADynTableSupport.pgIntPkFields()))));
            Stage7ADynTableSupport.registerSyntheticPdks(harness.tm());
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastSourcePdkDataNode srcNode = Stage7ADynTableSupport.awaitSourceNode(taskId, srcNodeId, Duration.ofSeconds(30));
            List<String> addList = new ArrayList<>();
            List<String> pkTables = new ArrayList<>();
            List<String> noPkTables = new ArrayList<>();
            for (int i = 0; i < 205; i++) {
                String name = prefix + "_t_" + i;
                boolean withPk = (i % 2 == 0);
                srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(name, withPk, false, "table"));
                addList.add(name);
                if (withPk) {
                    pkTables.add(name);
                } else {
                    noPkTables.add(name);
                }
            }

            srcEp.clearDiscoverBatches();
            Method handleNewTables = HazelcastSourcePdkBaseNode.class.getDeclaredMethod("handleNewTables", List.class);
            handleNewTables.setAccessible(true);
            handleNewTables.invoke(srcNode, new CopyOnWriteArrayList<>(addList));

            List<List<String>> batches = srcEp.discoverBatches();
            assertEquals(2, batches.size(), "205 张表必须按 BATCH_SIZE=200 分为 2 批调用 pdkDiscoverSchema，实际=" + batches.size());
            assertEquals(200, batches.get(0).size());
            assertEquals(5, batches.get(1).size());

            ItAwait.awaitUntil(Duration.ofSeconds(120), Duration.ofMillis(300),
                    () -> tgtEp.createdTables().containsAll(pkTables),
                    "HasKeys 模式下 103 张有主键表应全部建表，实际已建=" + tgtEp.createdTables().size());
            for (String np : noPkTables) {
                assertFalse(tgtEp.createdTables().contains(np), "HasKeys 模式下无主键表不得建表: " + np);
            }

            // 对照：migrateTableSelectType='custom' 时 filterTableByNoPrimaryKey 恒返回 false；
            // 同源覆盖 tapdata/tapdata-baseit#136/ENG-DEF-133（与 Stage 7A #130 ENG-04.3-10 合并去重）：
            // 默认 ddlConfiguration=null 下 wrapTapdataEvent 返回 null，HazelcastSourcePdkBaseNode#handleNewTables:1324-1333
            // 在判空 if (null == tapdataEvent) 之前调用 tapdataEvent.setBatchOffset(...) 触发 NullPointerException。
            DatabaseNode node = (DatabaseNode) srcNode.getNode();
            String prevSelect = node.getMigrateTableSelectType();
            List<String> bypassList = List.of(prefix + "_bypass_nopk_1", prefix + "_bypass_nopk_2");
            for (String bn : bypassList) {
                srcEp.putTable(Stage7ADynTableSupport.simpleTapTable(bn, false, false, "table"));
            }
            srcEp.clearDiscoverBatches();
            try {
                node.setMigrateTableSelectType("custom");
                Throwable thrown;
                boolean loggedIgnoreBypass;
                try (io.tapdata.testsupport.LogCapture logs = io.tapdata.testsupport.LogCapture.start(HazelcastSourcePdkBaseNode.class)) {
                    Throwable t = null;
                    try {
                        handleNewTables.invoke(srcNode, new CopyOnWriteArrayList<>(bypassList));
                    } catch (java.lang.reflect.InvocationTargetException ite) {
                        t = ite.getTargetException();
                    } catch (Throwable other) {
                        t = other;
                    }
                    thrown = t;
                    loggedIgnoreBypass = logs.contains("Ignore DDL no primary key table");
                }
                List<List<String>> bypassBatches = srcEp.discoverBatches();
                assertTrue(bypassBatches.stream().flatMap(List::stream).toList().containsAll(bypassList),
                        "custom 模式下 pdkDiscoverSchema 必须包含全部 bypassList，实际=" + bypassBatches);
                assertFalse(loggedIgnoreBypass, "非 expression 模式不得命中主键策略过滤日志");

                io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#136/ENG-DEF-133",
                        "HazelcastSourcePdkBaseNode#handleNewTables:1324-1333 在 if (null == tapdataEvent) 判空之前调用 tapdataEvent.setBatchOffset(snapshotEntireBatchOffset()) 触发 NullPointerException（同源覆盖 #130 ENG-04.3-10 与 #136）",
                        "ENG-DEF-133 handleNewTables:1324-1333 应在判空后调用 setBatchOffset，不得抛 NullPointerException",
                        () -> {
                            if (thrown instanceof NullPointerException npe
                                    && String.valueOf(npe.getMessage()).contains("setBatchOffset")
                                    && java.util.Arrays.stream(npe.getStackTrace())
                                    .anyMatch(f -> f.getClassName().endsWith("HazelcastSourcePdkBaseNode")
                                            && "handleNewTables".equals(f.getMethodName()))) {
                                org.junit.jupiter.api.Assertions.fail(
                                        "ENG-DEF-133 handleNewTables:1324-1333 应在判空后调用 setBatchOffset，不得抛 NullPointerException: " + npe.getMessage());
                            }
                            if (thrown != null) {
                                throw new AssertionError("非预期异常（非已知 NPE）", thrown);
                            }
                            // 兼容两种合法修复：errorHandle 异步落错 或 DDLFilter 返回 null 跳过 / 放行建表
                            String diag = Stage7ADynTableSupport.collectTaskDiagnostics(harness.tm(), taskId);
                            boolean errorHandled = diag.contains("Wrap create table tapdata event failed")
                                    || !harness.tm().getErrorEvents(taskId).isEmpty();
                            boolean createdAll = tgtEp.createdTables().containsAll(bypassList);
                            boolean filteredCleanly = !diag.contains("NullPointerException")
                                    && TaskDto.STATUS_RUNNING.equals(harness.runtime().getTaskStatus(taskId));
                            assertTrue(errorHandled || createdAll || filteredCleanly,
                                    "修复 L1324-L1333 判空顺序后必须无 NPE 且优雅处理 null tapdataEvent/跳过/建表，diag=" + diag);
                        });
            } finally {
                node.setMigrateTableSelectType(prevSelect);
            }
            harness.stopIfRunning(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }
}
