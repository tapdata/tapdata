package io.tapdata.engine.it;

import com.tapdata.entity.task.config.TaskConfig;
import com.tapdata.entity.task.config.TaskRetryConfig;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.mongo.ClientMongoOperator;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.PDKExCode_10;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.logger.Log;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.StopTaskOnErrorLog;
import io.tapdata.flow.engine.V2.policy.WritePolicyService;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.observable.logging.ObsLoggerFactory;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.pdk.core.entity.params.PDKMethodInvoker;
import io.tapdata.pdk.core.utils.RetryLifeCycle;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-08.5 重试钩子 50 条泄漏告警与兜底清理、目标端 {@code assertConnectorNodeActive} 取消旧连接器重试、
 * 以及 {@link StopTaskOnErrorLog} 致命日志停机（Fake-PDK 零外库，PR 必跑）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#172} 4 条 Fake-PDK 用例：
 * {@code ENG-08.5-04}、{@code ENG-08.5-05}、{@code ENG-08.5-07}、{@code ENG-08.5-08}。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_REQUIRED)
@DisplayName("ENG-08.5 重试钩子泄漏告警、assertConnectorNodeActive 与 StopTaskOnErrorLog（Fake-PDK）")
class ConnectorReentryAndFatalLogFakePdkIT {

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
    @DisplayName("ENG-08.5-04 TASK_RETRY_CLEANUP_HOOKS 50 条泄漏告警阈值与 triggerTaskRetryCleanupHooks 兜底清理")
    void eng08_5_04_cleanupHooks50ThresholdWarnAndTriggerIsolation() {
        String taskId = harness.newObjectIdHex();
        TaskDto taskDto = newTaskDto(taskId, "it-eng085-04-hooks");
        ClientMongoOperator operator = harness.runtime().getBean(ClientMongoOperator.class);

        Map<String, Object> doc = harness.runtime().toMap(taskDto);
        doc.put("_id", taskId);
        doc.put("status", TaskDto.STATUS_RUNNING);
        doc.put("functionRetryStatus", TaskDto.RETRY_STATUS_RUNNING);
        harness.tm().upsert(EngineRuntime.TASK_COLLECTION, doc);

        ProbePdkNode node = new ProbePdkNode(taskDto, operator);
        List<PDKMethodInvoker> created = new ArrayList<>();
        try (LogCapture logs = LogCapture.start(HazelcastPdkBaseNode.class)) {
            for (int i = 0; i < 49; i++) {
                created.add(node.createPdkMethodInvoker());
            }
            assertFalse(logs.contains("WARN", "TASK_RETRY_CLEANUP_HOOKS accumulated 50 entries"),
                    "未满 50 条时不得提前触发泄漏告警");

            // 第 50 个未注销 invoker 精确触发 WARN
            PDKMethodInvoker fiftieth = node.createPdkMethodInvoker();
            created.add(fiftieth);
            assertTrue(logs.contains("WARN", "TASK_RETRY_CLEANUP_HOOKS accumulated 50 entries"),
                    "累计第 50 个未注销 invoker 必须触发 WARN 泄漏告警");

            // 令第 1 个 invoker 进入 retrying 状态，并注入一个会抛异常的自定义 hook 验证异常隔离
            RetryLifeCycle rlc = created.get(0).getRetryLifeCycle();
            assertTrue(rlc instanceof HazelcastPdkBaseNode.TaskRetryLifeCycle);
            HazelcastPdkBaseNode.TaskRetryLifeCycle taskRlc = (HazelcastPdkBaseNode.TaskRetryLifeCycle) rlc;
            taskRlc.startRetry(3L, false, 1L, TimeUnit.SECONDS, "TARGET_WRITE_RECORD");
            assertTrue(taskRlc.isRetrying());

            ConcurrentHashMap<PDKMethodInvoker, Runnable> taskHooks = getTaskRetryHooks(taskId);
            assertNotNull(taskHooks);
            assertEquals(50, taskHooks.size());

            PDKMethodInvoker poisonInvoker = PDKMethodInvoker.create();
            AtomicInteger goodCustomHookRan = new AtomicInteger(0);
            PDKMethodInvoker customInvoker = PDKMethodInvoker.create();
            taskHooks.put(poisonInvoker, () -> {
                throw new RuntimeException("simulated cleanup hook failure");
            });
            taskHooks.put(customInvoker, goodCustomHookRan::incrementAndGet);

            // 触发兜底清理：poison hook 抛错被隔离，其余 hook（含重试中 TaskRetryLifeCycle.success() 与 cleanFunctionRetry）全部执行
            HazelcastPdkBaseNode.triggerTaskRetryCleanupHooks(taskId);
            assertFalse(taskRlc.isRetrying(), "triggerTaskRetryCleanupHooks 必须把重试中的 TaskRetryLifeCycle 置为 success（retrying=false）");
            assertEquals(1, goodCustomHookRan.get(), "单个 hook 抛异常不得阻断其余 hook 执行");
            Map<String, Object> updatedTask = harness.tm().findById(EngineRuntime.TASK_COLLECTION, taskId);
            assertEquals(TaskDto.RETRY_STATUS_NONE, updatedTask.get("functionRetryStatus"),
                    "triggerTaskRetryCleanupHooks 必须通过 cleanFunctionRetry 清除 functionRetryStatus");
        } finally {
            for (PDKMethodInvoker inv : created) {
                node.removePdkMethodInvoker(inv);
            }
            ConcurrentHashMap<String, ConcurrentHashMap<PDKMethodInvoker, Runnable>> allHooks = allRetryCleanupHooks();
            allHooks.remove(taskId);
            TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
            harness.tm().deleteById(EngineRuntime.TASK_COLLECTION, taskId);
        }
    }

    @Test
    @DisplayName("ENG-08.5-05 目标端 writeRecord 重试路径命中 assertConnectorNodeActive 取消旧连接器重试")
    void eng08_5_05_targetWriteRecordRetryHitsAssertConnectorNodeActiveAndCancels() {
        String taskId = harness.newObjectIdHex();
        TaskDto taskDto = newTaskDto(taskId, "it-eng085-05-active");
        String table = "t_active_guard";

        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TableNode tgtNode = new TableNode();
        tgtNode.setId("tgt-node-active");
        tgtNode.setName("tgt-node-active");
        tgtNode.setTableName(table);
        TapTableMap<String, TapTable> tableMap = TapTableMap.create("tgt-node-active");
        TapTable tapTable = new TapTable(table);
        tapTable.setAncestorsName(table);
        io.tapdata.entity.schema.TapField pk = new io.tapdata.entity.schema.TapField("id", "INT").primaryKeyPos(1);
        pk.setPrimaryKey(true);
        tapTable.add(pk);
        tapTable.add(new io.tapdata.entity.schema.TapField("name", "STRING"));
        tableMap.putNew(table, tapTable, table);

        when(ctx.getTaskDto()).thenReturn(taskDto);
        doReturn(tgtNode).when(ctx).getNode();
        when(ctx.getTapTableMap()).thenReturn(tableMap);
        when(ctx.getTaskConfig()).thenReturn(TaskConfig.create().taskRetryConfig(
                TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(60L)));

        AtomicInteger writeCalls = new AtomicInteger(0);
        AtomicReference<String> associateIdRef = new AtomicReference<>();

        ConnectorNode oldConnNode = mock(ConnectorNode.class);
        when(oldConnNode.getAssociateId()).thenReturn("it-assoc-" + taskId);
        io.tapdata.pdk.core.tapnode.TapNodeInfo nodeInfo = mock(io.tapdata.pdk.core.tapnode.TapNodeInfo.class);
        io.tapdata.pdk.apis.spec.TapNodeSpecification spec = new io.tapdata.pdk.apis.spec.TapNodeSpecification();
        spec.setId("fake-pdk");
        spec.setName("FakePDK");
        when(nodeInfo.getTapNodeSpecification()).thenReturn(spec);
        when(oldConnNode.getTapNodeInfo()).thenReturn(nodeInfo);
        TapConnectorContext mockConnCtx = mock(TapConnectorContext.class);
        when(mockConnCtx.getSpecification()).thenReturn(spec);
        ConnectorFunctions funcs = new ConnectorFunctions();
        funcs.supportWriteRecord((c, events, t, consumer) -> {
            int attempt = writeCalls.incrementAndGet();
            if (attempt == 1) {
                // 首次写入失败进入重试前，模拟连接器已从 ConnectorNodeService 移除/替换
                ConnectorNodeService.getInstance().removeConnectorNode(associateIdRef.get());
                throw new java.io.IOException("simulated transient write failure");
            }
        });
        when(oldConnNode.getConnectorFunctions()).thenReturn(funcs);
        when(oldConnNode.getConnectorContext()).thenReturn(mockConnCtx);
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(oldConnNode).applyClassLoaderContext(any(Runnable.class));

        String associateId = ConnectorNodeService.getInstance().putConnectorNode(oldConnNode);
        associateIdRef.set(associateId);

        TestableTargetWriteNode targetNode = new TestableTargetWriteNode(ctx, harness.runtime().getBean(ClientMongoOperator.class));
        ReflectionTestUtils.setField(targetNode, "associateId", associateId);
        ReflectionTestUtils.setField(targetNode, "obsLogger", ObsLoggerFactory.getInstance().getObsLogger(taskDto));
        ReflectionTestUtils.setField(targetNode, "everHandleTapTablePrimaryKeysMap", new ConcurrentHashMap<>());
        ReflectionTestUtils.setField(targetNode, "updateConditionFieldsMap", new ConcurrentHashMap<>());
        ReflectionTestUtils.setField(targetNode, "writePolicyService", (WritePolicyService) (t, evts, runner) -> runner.apply(evts));
        ReflectionTestUtils.setField(targetNode, "syncMetricCollector",
                mock(io.tapdata.metric.collector.ISyncMetricCollector.class));

        try {
            TapInsertRecordEvent ev = TapInsertRecordEvent.create().table(table).after(row(1, "v1")).referenceTime(System.currentTimeMillis());
            targetNode.invokeWriteRecord(List.of(ev), true);

            assertEquals(1, writeCalls.get(),
                    "旧连接器被移除后，第二次重试进入 writeRunnable 必须命中 assertConnectorNodeActive==false 立即 cancelRetry 并早退，不得再次调用 writeRecordFunction");
            PDKMethodInvoker captured = targetNode.lastCreatedInvoker();
            assertNotNull(captured);
            assertEquals(0L, captured.getRetryTimes(), "assertConnectorNodeActive 必须调用 pdkMethodInvoker.cancelRetry() 清零 retryTimes");
            assertEquals(0L, captured.getMaxRetryTimeMinute(), "cancelRetry() 必须清零 maxRetryTimeMinute");
            assertFalse(allRetryCleanupHooks().containsKey(taskId), "writeRecord finally 必须清理 TASK_RETRY_CLEANUP_HOOKS");
        } finally {
            ConnectorNodeService.getInstance().removeConnectorNode(associateId);
            TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
        }
    }

    @Test
    @DisplayName("ENG-08.5-07 StopTaskOnErrorLog#fatal 命中致命日志包装 TapCodeException 端到端触发 errorHandle 停机")
    void eng08_5_07_stopTaskOnErrorLogFatalStopsTaskEndToEnd() {
        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("fatal_log_stop");
        String table = pair.table();
        pair.source().seedBatchRow(table, row(1, "trigger_fatal"));
        pair.target().injectLogFatalOnWriteOnce("fatal error {}", "oom");

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng085-07-fatal-log",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        task.setRetryIntervalSecond(1L);
        task.setMaxRetryTimeMinute(0L);
        TaskFixture.prepareCustom(harness.runtime(), task,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                        TaskFixture.TableModelSpec.table(table, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)))));

        String taskId = harness.runtime().submitTask(task);
        harness.trackTask(taskId);
        try {
            harness.awaitTaskError(taskId, 45);
            // StopTaskOnErrorLog#fatal 应确保停机释放 TASK_RETRY_CLEANUP_HOOKS 与 TaskClient
            io.tapdata.testsupport.ItAwait.awaitUntil(Duration.ofSeconds(15), Duration.ofMillis(100),
                    () -> !allRetryCleanupHooks().containsKey(taskId),
                    "fatal 停机后 TASK_RETRY_CLEANUP_HOOKS 不得残留该任务条目");

            // 实证本仓生产缺陷 ENG-DEF-TBD-5D-8：StopTaskOnErrorLog.java:68 误用单参 new TapCodeException(String code)
            // 把格式化消息作为 errorCode 传入而 getMessage()==null，随后 HazelcastBaseNode#saveErrorEvent:1130
            // 因 StringUtils.isBlank(event.getMessage()) 直接丢弃 ErrorEvent，导致 Task.errorEvents 为空
            List<Map<String, Object>> errors = harness.tm().getErrorEvents(taskId);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#172/ENG-DEF-TBD-5D-8",
                    "StopTaskOnErrorLog.java:68 fatal() 误用单参 new TapCodeException(FormatUtils.format(...)) 致 getMessage()==null，HazelcastBaseNode#saveErrorEvent:1130 判空丢弃 ErrorEvent 致 Task.errorEvents 为空",
                    "ENG-DEF-TBD-5D-8 fatal 停机后 Task.errorEvents 必须包含致命错误详情",
                    () -> assertTrue(errors.stream().anyMatch(e -> String.valueOf(e.get("message")).contains("fatal error oom")),
                            "ENG-DEF-TBD-5D-8 fatal 停机后 Task.errorEvents 必须包含致命错误详情，实际=" + errors));
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-08.5-08 StopTaskOnErrorLog#error 双重载提根因停机、非错误级透传不误停及 node=null 降级")
    void eng08_5_08_stopTaskOnErrorLogOverloadsPassthroughAndNullNodeFallback() {
        Log delegate = mock(Log.class);
        HazelcastBaseNode mockNode = mock(HazelcastBaseNode.class);
        StopTaskOnErrorLog stopLog = new StopTaskOnErrorLog(delegate, mockNode);

        // (a) error(msg, arg, tapCodeEx) 提取末参 Throwable 保留原错误码调用 errorHandle(throwable, null)
        TapCodeException rootCodeEx = new TapCodeException(PDKExCode_10.CONFIG_ERROR, "bad config");
        stopLog.error("failed on {}", "step-1", rootCodeEx);
        verify(mockNode, times(1)).errorHandle(rootCodeEx, null);

        // (b) error(msg, arg) 无 Throwable 末参时格式化消息构造 RuntimeException 调 errorHandle
        AtomicReference<Throwable> capturedNoEx = new AtomicReference<>();
        doAnswer(inv -> {
            capturedNoEx.set(inv.getArgument(0));
            return null;
        }).when(mockNode).errorHandle(any(RuntimeException.class), org.mockito.ArgumentMatchers.isNull());
        stopLog.error("unexpected state {} in {}", "S1", "N2");
        assertNotNull(capturedNoEx.get());
        assertEquals(RuntimeException.class, capturedNoEx.get().getClass());
        assertEquals("unexpected state S1 in N2", capturedNoEx.get().getMessage());

        // (c) error(msg, cause) 透传 cause 与 message
        IllegalStateException cause = new IllegalStateException("explicit cause");
        stopLog.error("explicit error message", cause);
        verify(mockNode, times(1)).errorHandle(cause, "explicit error message");

        // (d) warn/info/debug/trace/alert 仅透传底层 log 绝不触发 errorHandle
        HazelcastBaseNode cleanNode = mock(HazelcastBaseNode.class);
        Log passthroughDelegate = mock(Log.class);
        StopTaskOnErrorLog passthrough = new StopTaskOnErrorLog(passthroughDelegate, cleanNode);
        passthrough.debug("d {}", 1);
        passthrough.info("i {}", 2);
        passthrough.trace("t {}", 3);
        passthrough.warn("w {}", 4);
        passthrough.alert("a {}", 5);
        Throwable alertErr = new RuntimeException("alert err");
        passthrough.alert("a2", alertErr);
        verify(cleanNode, never()).errorHandle(any(), any());
        verify(cleanNode, never()).errorHandle(any());
        verify(passthroughDelegate).debug("d {}", 1);
        verify(passthroughDelegate).info("i {}", 2);
        verify(passthroughDelegate).trace("t {}", 3);
        verify(passthroughDelegate).warn("w {}", 4);
        verify(passthroughDelegate).alert("a {}", 5);
        verify(passthroughDelegate).alert("a2", alertErr);

        // (e) hazelcastBaseNode == null 时降级写底层 log 不抛 NPE
        Log nullNodeDelegate = mock(Log.class);
        StopTaskOnErrorLog nullNodeLog = new StopTaskOnErrorLog(nullNodeDelegate, null);
        nullNodeLog.error("fallback err {}", "x");
        nullNodeLog.error("fallback err with ex", cause);
        nullNodeLog.fatal("fallback fatal {}", "y");
        verify(nullNodeDelegate).error(anyString(), any(Object[].class));
        verify(nullNodeDelegate).error("fallback err with ex", cause);
        verify(nullNodeDelegate).fatal(anyString(), any(Object[].class));
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentHashMap<String, ConcurrentHashMap<PDKMethodInvoker, Runnable>> allRetryCleanupHooks() {
        return (ConcurrentHashMap<String, ConcurrentHashMap<PDKMethodInvoker, Runnable>>)
                ReflectionTestUtils.getField(HazelcastPdkBaseNode.class, "TASK_RETRY_CLEANUP_HOOKS");
    }

    private static ConcurrentHashMap<PDKMethodInvoker, Runnable> getTaskRetryHooks(String taskId) {
        return allRetryCleanupHooks().get(taskId);
    }

    private static TaskDto newTaskDto(String idHex, String name) {
        TaskDto td = new TaskDto();
        td.setId(new ObjectId(idHex));
        td.setName(name);
        td.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        td.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        return td;
    }

    private static Map<String, Object> row(int id, String name) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", id);
        m.put("name", name);
        return m;
    }

    private static final class ProbePdkNode extends HazelcastPdkBaseNode {
        ProbePdkNode(TaskDto taskDto, ClientMongoOperator operator) {
            super(buildCtx(taskDto));
            this.clientMongoOperator = operator;
            ReflectionTestUtils.setField(this, "obsLogger", ObsLoggerFactory.getInstance().getObsLogger(taskDto));
        }

        private static DataProcessorContext buildCtx(TaskDto taskDto) {
            DataProcessorContext ctx = mock(DataProcessorContext.class);
            TableNode node = new TableNode();
            node.setId("probe-pdk");
            node.setName("probe-pdk");
            when(ctx.getTaskDto()).thenReturn(taskDto);
            doReturn(node).when(ctx).getNode();
            when(ctx.getTaskConfig()).thenReturn(TaskConfig.create().taskRetryConfig(
                    TaskRetryConfig.create().retryIntervalSecond(1L).maxRetryTimeSecond(60L)));
            return ctx;
        }
    }

    private static final class TestableTargetWriteNode extends HazelcastTargetPdkDataNode {
        private volatile PDKMethodInvoker lastInvoker;

        TestableTargetWriteNode(DataProcessorContext ctx, ClientMongoOperator operator) {
            super(ctx);
            this.clientMongoOperator = operator;
            this.running.set(true);
        }

        @Override
        public PDKMethodInvoker createPdkMethodInvoker() {
            this.lastInvoker = super.createPdkMethodInvoker();
            return this.lastInvoker;
        }

        PDKMethodInvoker lastCreatedInvoker() {
            return lastInvoker;
        }

        void invokeWriteRecord(List<io.tapdata.entity.event.TapEvent> events, boolean isRetry) {
            writeRecord(events, isRetry);
        }
    }
}
