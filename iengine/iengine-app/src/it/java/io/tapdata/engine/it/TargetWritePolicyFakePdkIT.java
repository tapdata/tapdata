package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.exception.TapPdkViolateUniqueEx;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.policy.PDkNodeInsertRecordPolicyService;
import io.tapdata.flow.engine.V2.policy.TransactionOperator;
import io.tapdata.flow.engine.V2.policy.WriteRecordTableResult;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("engine-l1-lite")
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("Stage 6C [ENG-07.1] 自适应乐观写策略与异常分支（Fake-PDK）")
class TargetWritePolicyFakePdkIT {

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.openWithoutDbForge();
        Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-07.1-01 自适应乐观写撞键切换：just_insert 遇唯一冲突自动切 update_on_exists 重试并递增计数")
    void shouldSwitchJustInsertToUpdateOnExistsOnDuplicateKey() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String table = h.uniqueTable("opt_switch");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_01").withDefaultTable(table).duplicateKeyFailRemaining(1);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_071_01").withDefaultTable(table);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-01", srcSpec.id, tgtSpec.id, List.of(table)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(pkIdField(), nameField())))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            PDkNodeInsertRecordPolicyService runtimeService = (PDkNodeInsertRecordPolicyService)
                    ReflectionTestUtils.getField(targetNode, "writePolicyService");
            assertNotNull(runtimeService, "必须直接校验运行节点的 writePolicyService");

            // 为运行节点自身 policy service 挂接 trace 日志捕获代理（不替换核心策略逻辑）
            ObsLogger originalLogger = (ObsLogger) ReflectionTestUtils.getField(runtimeService, "obsLogger");
            List<String> traceLogs = new CopyOnWriteArrayList<>();
            ObsLogger spyLogger = wrapObsLogger(originalLogger, traceLogs);
            ReflectionTestUtils.setField(runtimeService, "obsLogger", spyLogger);
            cleanup.register(() -> ReflectionTestUtils.setField(runtimeService, "obsLogger", originalLogger));

            srcEp.emitInsert(table, Stage6CWriteSupport.row("id", 1, "name", "v1"));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> tgtEp.writeCallStarts().size() >= 2 && tgtEp.writeCalls().size() >= 1,
                    "运行节点撞键重试应先失败 1 次再成功 1 次");

            List<Map<String, Object>> starts = tgtEp.writeCallStarts();
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, starts.get(0).get("insertPolicy"),
                    "首次尝试必须下发 just_insert");
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, starts.get(1).get("insertPolicy"),
                    "捕获 TapPdkViolateUniqueEx 后必须切为 update_on_exists 重试");
            assertEquals(1, tgtEp.writeFailures().size(), "应记录 1 次撞键失败");
            assertEquals(1, tgtEp.writeCalls().size(), "重试后应记录 1 次写入成功");

            WriteRecordTableResult tr = tableResultOf(runtimeService, table);
            assertNotNull(tr, "同一运行节点的 tableId 应建立独立 WriteRecordTableResult");
            assertEquals(1, tr.getDuplicateKeyErrorCounter(), "撞键重试成功后 counter 必须递增为 1");
            assertFalse(tr.getContinuousDuplicateKeyErrorOverLimit().get(), "未超阈值不得置位永久切换");
            assertTrue(traceLogs.stream().anyMatch(m -> m.contains("has duplicate key error") && m.contains("update_on_exists")),
                    "必须记录切换策略的 trace 日志，实际=" + traceLogs);
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-02 自适应乐观写连续撞键超阈值永久切换（严格大于默认阈值 10）")
    void shouldPermanentlySwitchAfterExceedingDefaultThresholdTen() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String table = h.uniqueTable("opt_threshold");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_02").withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_071_02").withDefaultTable(table);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-02", srcSpec.id, tgtSpec.id, List.of(table)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(pkIdField(), nameField())))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            assertNotNull(cn);

            PDkNodeInsertRecordPolicyService service = new PDkNodeInsertRecordPolicyService(
                    task, TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID), associateId);
            List<TapRecordEvent> batch = List.of(TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "dup")));

            try {
                for (int round = 1; round <= 11; round++) {
                    String[] firstPolicy = new String[1];
                    String[] retryPolicy = new String[1];
                    AtomicInteger calls = new AtomicInteger();
                    service.writeRecordWithPolicyControl(cn, table, batch, events -> {
                        String pol = cn.getConnectorContext().getConnectorCapabilities()
                                .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY);
                        if (calls.incrementAndGet() == 1) {
                            firstPolicy[0] = pol;
                            throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id", new IllegalStateException("dup " + pol));
                        }
                        retryPolicy[0] = pol;
                        return null;
                    });
                    assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, firstPolicy[0]);
                    assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, retryPolicy[0]);
                    WriteRecordTableResult tr = tableResultOf(service, table);
                    assertEquals(round, tr.getDuplicateKeyErrorCounter());
                    assertFalse(tr.getContinuousDuplicateKeyErrorOverLimit().get());
                }

                String[] directPolicy = new String[1];
                AtomicInteger round12Calls = new AtomicInteger();
                service.writeRecordWithPolicyControl(cn, table, batch, events -> {
                    round12Calls.incrementAndGet();
                    directPolicy[0] = cn.getConnectorContext().getConnectorCapabilities()
                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY);
                    return null;
                });
                assertEquals(1, round12Calls.get());
                assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, directPolicy[0]);
                WriteRecordTableResult tr = tableResultOf(service, table);
                assertTrue(tr.getContinuousDuplicateKeyErrorOverLimit().get());

                String[] round13Policy = new String[1];
                service.writeRecordWithPolicyControl(cn, table, batch, events -> {
                    round13Policy[0] = cn.getConnectorContext().getConnectorCapabilities()
                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY);
                    return null;
                });
                assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, round13Policy[0]);
            } catch (Throwable t) {
                throw new AssertionError("ENG-07.1-02 断言失败", t);
            }
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-03 自适应乐观写未超阈值前单次成功清零连续冲突计数")
    void shouldResetDuplicateCounterOnSuccessBeforeThreshold() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String table = h.uniqueTable("opt_reset");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_03").withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_071_03").withDefaultTable(table);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-03", srcSpec.id, tgtSpec.id, List.of(table)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(pkIdField(), nameField())))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            PDkNodeInsertRecordPolicyService service = (PDkNodeInsertRecordPolicyService)
                    ReflectionTestUtils.getField(targetNode, "writePolicyService");
            assertNotNull(service);

            // 连续 5 次真实撞键重试
            for (int i = 1; i <= 5; i++) {
                int expectedTotalOk = i;
                tgtEp.duplicateKeyFailRemaining(1);
                srcEp.emitInsert(table, Stage6CWriteSupport.row("id", 100 + i, "name", "dup_" + i));
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                        () -> tgtEp.writeCalls().size() >= expectedTotalOk && tgtEp.writeFailures().size() >= expectedTotalOk,
                        "第 " + i + " 轮撞键重试应完成");
            }
            assertEquals(5, tableResultOf(service, table).getDuplicateKeyErrorCounter());

            // 写入 1 批全新无冲突键 id=999 成功 -> 计数归零
            int beforeResetOk = tgtEp.writeCalls().size();
            tgtEp.duplicateKeyFailRemaining(0);
            srcEp.emitInsert(table, Stage6CWriteSupport.row("id", 999, "name", "clean_new_key"));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> tgtEp.writeCalls().size() > beforeResetOk,
                    "无冲突新键 id=999 应成功写入并触发 resetDuplicateKeyErrorCounter");
            assertEquals(0, tableResultOf(service, table).getDuplicateKeyErrorCounter(),
                    "单次无冲突新键成功写入必须清零 duplicateKeyErrorCounter");
            assertTrue(tgtEp.writeCalls().get(tgtEp.writeCalls().size() - 1).toString().contains("clean_new_key"));

            // 清零后再连续撞键 10 次（counter 0..9 -> 10，未严格大于 10）仍未永久切换
            int startsBeforeTen = tgtEp.writeCallStarts().size();
            for (int i = 1; i <= 10; i++) {
                int expectedOk = beforeResetOk + 1 + i;
                tgtEp.duplicateKeyFailRemaining(1);
                srcEp.emitInsert(table, Stage6CWriteSupport.row("id", 200 + i, "name", "post_reset_" + i));
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                        () -> tgtEp.writeCalls().size() >= expectedOk,
                        "重置后第 " + i + " 轮撞键重试应完成");
            }
            WriteRecordTableResult tr = tableResultOf(service, table);
            assertEquals(10, tr.getDuplicateKeyErrorCounter());
            assertFalse(tr.getContinuousDuplicateKeyErrorOverLimit().get(),
                    "重置后再连续撞键 10 次不得提前置位 continuousDuplicateKeyErrorOverLimit");
            List<Map<String, Object>> startsAfterTen = tgtEp.writeCallStarts().subList(startsBeforeTen, tgtEp.writeCallStarts().size());
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT,
                    startsAfterTen.get(startsAfterTen.size() - 2).get("insertPolicy"),
                    "第 10 轮仍应先尝试 just_insert");
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-04 自适应乐观写异常分支：transactionOperator 为空显式报错及非唯一冲突直通抛出")
    void shouldFailOnNullTransactionOperatorAndPassThroughNonUniqueError() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            String table = h.uniqueTable("opt_err");
            WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_04").withDefaultTable(table);
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_071_04").withDefaultTable(table);
            cleanup.register(tgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-04", srcSpec.id, tgtSpec.id, List.of(table)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(pkIdField(), nameField())))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            DataParentNode<?> targetNode = (DataParentNode<?>) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
            List<TapRecordEvent> batch = List.of(TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "e")));

            PDkNodeInsertRecordPolicyService nullTxService = new PDkNodeInsertRecordPolicyService(task, targetNode, associateId);
            Map<String, Boolean> txMap = new ConcurrentHashMap<>();
            txMap.put(Thread.currentThread().getName(), true);
            nullTxService.setStartTransactionMap(txMap);
            nullTxService.setTransactionOperator(null);
            RuntimeException nullTxEx = assertThrows(RuntimeException.class, () ->
                    nullTxService.writeRecordWithPolicyControl(cn, table, batch, events -> {
                        throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id", new IllegalStateException("dup-in-tx"));
                    }));
            assertTrue(nullTxEx.getMessage().contains("Transaction operator is null"));

            PDkNodeInsertRecordPolicyService nonUniqueService = new PDkNodeInsertRecordPolicyService(task, targetNode, associateId);
            AtomicInteger rollbackCalls = new AtomicInteger();
            AtomicInteger beginCalls = new AtomicInteger();
            nonUniqueService.setStartTransactionMap(txMap);
            nonUniqueService.setTransactionOperator(new TransactionOperator() {
                @Override
                public void transactionBegin() {
                    beginCalls.incrementAndGet();
                }

                @Override
                public void transactionCommit() {
                }

                @Override
                public void transactionRollback() {
                    rollbackCalls.incrementAndGet();
                }
            });
            IllegalStateException original = new IllegalStateException("non-unique-io-boom");
            AtomicInteger invokeCount = new AtomicInteger();
            IllegalStateException thrown = assertThrows(IllegalStateException.class, () ->
                    nonUniqueService.writeRecordWithPolicyControl(cn, table, batch, events -> {
                        invokeCount.incrementAndGet();
                        throw original;
                    }));
            assertSame(original, thrown);
            assertEquals(1, invokeCount.get());
            assertEquals(0, rollbackCalls.get());
            assertEquals(0, beginCalls.get());
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT,
                    cn.getConnectorContext().getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
            assertEquals(0, tableResultOf(nonUniqueService, table).getDuplicateKeyErrorCounter());
            h.stopCleanly(taskId);
        }
    }

    private static ObsLogger wrapObsLogger(ObsLogger delegate, List<String> traceLogs) {
        return Stage6CWriteSupport.wrapObsLogger(delegate, false, traceLogs, null);
    }

    private static Field pkIdField() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        return id;
    }

    private static Field nameField() {
        return TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2);
    }

    @SuppressWarnings("unchecked")
    private static WriteRecordTableResult tableResultOf(PDkNodeInsertRecordPolicyService service, String tableId) {
        Map<String, WriteRecordTableResult> map =
                (Map<String, WriteRecordTableResult>) ReflectionTestUtils.getField(service, "writeRecordTableResultMap");
        return map == null ? null : map.get(tableId);
    }
}
