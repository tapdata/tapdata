package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.exception.TapPdkViolateUniqueEx;
import io.tapdata.flow.engine.V2.policy.PDkNodeInsertRecordPolicyService;
import io.tapdata.flow.engine.V2.policy.TransactionOperator;
import io.tapdata.flow.engine.V2.policy.WriteRecordTableResult;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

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

    @Test
    @DisplayName("ENG-07.1-01 自适应乐观写撞键切换：just_insert 遇唯一冲突自动切 update_on_exists 重试并递增计数")
    void shouldSwitchJustInsertToUpdateOnExistsOnDuplicateKey() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_01")) {
            Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
            String table = h.uniqueTable("opt_switch");
            tgtEp.withDefaultTable(table).duplicateKeyFailRemaining(1);

            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_071_01").withDefaultTable(table);
            h.onClose(srcEp::close);
            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);

            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-01", srcSpec.id, tgtSpec.id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

            AtomicReference<DataProcessorContext> ctxRef = new AtomicReference<>();
            try (AutoCloseable hook = Stage6CWriteSupport.hookTargetConnectorOnInit(
                    taskId, TaskDtoBuilder.TARGET_NODE_ID,
                    cn -> {})) {
                TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                        Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table,
                                List.of(pkIdField(), nameField())))));
                h.runtime().submitTask(task);
                h.trackTask(taskId);
                h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
                h.runtime().awaitSyncStage(taskId, "CDC", 60);

                String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
                assertNotNull(associateId, "目标 ConnectorNode 必须已注册");
                ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
                assertNotNull(cn);

                srcEp.emitInsert(table, Stage6CWriteSupport.row("id", 1, "name", "v1"));
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                        () -> tgtEp.writeCalls().size() >= 2,
                        "撞键重试应产生至少 2 次 writeRecord 调用，实际=" + tgtEp.writeCalls().size());

                List<Map<String, Object>> calls = tgtEp.writeCalls();
                assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, calls.get(0).get("insertPolicy"),
                        "首次尝试必须下发 just_insert");
                assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, calls.get(1).get("insertPolicy"),
                        "捕获 TapPdkViolateUniqueEx 后必须切为 update_on_exists 重试");

                PDkNodeInsertRecordPolicyService directService = new PDkNodeInsertRecordPolicyService(
                        task, TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID), associateId);
                tgtEp.clearWriteCalls();
                tgtEp.duplicateKeyFailRemaining(1);
                List<TapRecordEvent> batch = List.of(TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 2, "name", "v2")));
                AtomicInteger secondFlowCalls = new AtomicInteger();
                try {
                    directService.writeRecordWithPolicyControl(cn, table, batch, events -> {
                        if (secondFlowCalls.incrementAndGet() == 1) {
                            throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id", new IllegalStateException("dup"));
                        }
                        return null;
                    });
                } catch (Throwable t) {
                    throw new AssertionError("撞键切 update_on_exists 重试应成功", t);
                }
                WriteRecordTableResult tr = tableResultOf(directService, table);
                assertNotNull(tr, "tableId 应建立独立 WriteRecordTableResult");
                assertEquals(1, tr.getDuplicateKeyErrorCounter(), "撞键重试成功后 counter 必须递增为 1");
                assertFalse(tr.getContinuousDuplicateKeyErrorOverLimit().get(), "未超阈值不得置位永久切换");
                assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS,
                        cn.getConnectorContext().getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                h.stopCleanly(taskId);
            }
            assertNotNull(ctxRef);
        }
    }

    @Test
    @DisplayName("ENG-07.1-02 自适应乐观写连续撞键超阈值永久切换（严格大于默认阈值 10）")
    void shouldPermanentlySwitchAfterExceedingDefaultThresholdTen() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_02")) {
            Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
            String table = h.uniqueTable("opt_threshold");
            tgtEp.withDefaultTable(table);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(),
                    registerTempFakeSource(h, table).hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);

            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-02", srcSpec.id, tgtSpec.id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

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
                            throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id", new IllegalStateException("dup " + firstPolicy[0]));
                        }
                        retryPolicy[0] = pol;
                        return null;
                    });
                    assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, firstPolicy[0],
                            "第 " + round + " 轮（counter=" + (round - 1) + "）必须仍先尝试 just_insert");
                    assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, retryPolicy[0],
                            "第 " + round + " 轮撞键后必须切 update_on_exists 重试");
                    WriteRecordTableResult tr = tableResultOf(service, table);
                    assertEquals(round, tr.getDuplicateKeyErrorCounter(), "第 " + round + " 轮后 counter 应为 " + round);
                    assertFalse(tr.getContinuousDuplicateKeyErrorOverLimit().get(),
                            "第 " + round + " 轮期间尚未触发下一批检查，overLimit 仍应为 false");
                }

                // 第 12 轮：进入时 counter == 11 > 10，CAS 置 true，直接以 update_on_exists 下发不再尝试 just_insert
                String[] directPolicy = new String[1];
                AtomicInteger round12Calls = new AtomicInteger();
                service.writeRecordWithPolicyControl(cn, table, batch, events -> {
                    round12Calls.incrementAndGet();
                    directPolicy[0] = cn.getConnectorContext().getConnectorCapabilities()
                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY);
                    return null;
                });
                assertEquals(1, round12Calls.get(), "第 12 轮应一次直通，不得先尝试 just_insert");
                assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, directPolicy[0]);
                WriteRecordTableResult tr = tableResultOf(service, table);
                assertTrue(tr.getContinuousDuplicateKeyErrorOverLimit().get(),
                        "counter 达 11（严格 >10）后 continuousDuplicateKeyErrorOverLimit 必须 CAS 置 true");
                // 即使第 12 轮成功，后续第 13 轮因 overLimit=true 仍直接走 update_on_exists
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
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_03")) {
            Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
            String table = h.uniqueTable("opt_reset");
            tgtEp.withDefaultTable(table);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(),
                    registerTempFakeSource(h, table).hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);

            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-03", srcSpec.id, tgtSpec.id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(table, List.of(pkIdField(), nameField())))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            PDkNodeInsertRecordPolicyService service = new PDkNodeInsertRecordPolicyService(
                    task, TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID), associateId);
            List<TapRecordEvent> batch = List.of(TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "x")));

            try {
                // 先连续 5 次撞键
                for (int i = 0; i < 5; i++) {
                    AtomicInteger c = new AtomicInteger();
                    service.writeRecordWithPolicyControl(cn, table, batch, events -> {
                        if (c.incrementAndGet() == 1) {
                            throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id", new IllegalStateException("dup"));
                        }
                        return null;
                    });
                }
                assertEquals(5, tableResultOf(service, table).getDuplicateKeyErrorCounter());

                // 1 次无冲突写入成功 -> 清零 counter
                service.writeRecordWithPolicyControl(cn, table, batch, events -> null);
                assertEquals(0, tableResultOf(service, table).getDuplicateKeyErrorCounter(),
                        "单次成功写入必须 resetDuplicateKeyErrorCounter() 归零");

                // 再连续撞键 10 次（counter 0..9 -> 10，未严格大于 10）仍未永久切换
                for (int i = 1; i <= 10; i++) {
                    String[] firstPol = new String[1];
                    AtomicInteger c = new AtomicInteger();
                    service.writeRecordWithPolicyControl(cn, table, batch, events -> {
                        if (c.incrementAndGet() == 1) {
                            firstPol[0] = cn.getConnectorContext().getConnectorCapabilities()
                                    .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY);
                            throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id", new IllegalStateException("dup"));
                        }
                        return null;
                    });
                    assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, firstPol[0]);
                }
                WriteRecordTableResult tr = tableResultOf(service, table);
                assertEquals(10, tr.getDuplicateKeyErrorCounter());
                assertFalse(tr.getContinuousDuplicateKeyErrorOverLimit().get(),
                        "重置后再连续撞键 10 次不得提前置位 continuousDuplicateKeyErrorOverLimit");

                // 第 11 轮仍然先尝试 just_insert（10 > 10 为 false）
                String[] round11First = new String[1];
                service.writeRecordWithPolicyControl(cn, table, batch, events -> {
                    round11First[0] = cn.getConnectorContext().getConnectorCapabilities()
                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY);
                    return null;
                });
                assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, round11First[0]);
                assertFalse(tableResultOf(service, table).getContinuousDuplicateKeyErrorOverLimit().get());
            } catch (Throwable t) {
                throw new AssertionError("ENG-07.1-03 断言失败", t);
            }
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-04 自适应乐观写异常分支：transactionOperator 为空显式报错及非唯一冲突直通抛出")
    void shouldFailOnNullTransactionOperatorAndPassThroughNonUniqueError() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             WriteEndpoint tgtEp = WriteEndpoint.create("s6c_071_04")) {
            Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
            String table = h.uniqueTable("opt_err");
            tgtEp.withDefaultTable(table);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(),
                    registerTempFakeSource(h, table).hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), tgtEp.hubKey(), null);

            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-04", srcSpec.id, tgtSpec.id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);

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

            // 负例 1：startTransactionMap 当前线程为 true 且 transactionOperator == null
            PDkNodeInsertRecordPolicyService nullTxService = new PDkNodeInsertRecordPolicyService(task, targetNode, associateId);
            Map<String, Boolean> txMap = new ConcurrentHashMap<>();
            txMap.put(Thread.currentThread().getName(), true);
            nullTxService.setStartTransactionMap(txMap);
            nullTxService.setTransactionOperator(null);
            RuntimeException nullTxEx = assertThrows(RuntimeException.class, () ->
                    nullTxService.writeRecordWithPolicyControl(cn, table, batch, events -> {
                        throw new TapPdkViolateUniqueEx("stage6cwrite", "id", null, "id", new IllegalStateException("dup-in-tx"));
                    }));
            assertTrue(nullTxEx.getMessage().contains("Transaction operator is null"),
                    "transactionOperator 为空必须显式报错，实际=" + nullTxEx.getMessage());

            // 负例 2：非 TapPdkViolateUniqueEx 异常不回滚、不切策略、不递增 counter 并原样透传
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
            assertSame(original, thrown, "非唯一冲突异常必须原样透传");
            assertEquals(1, invokeCount.get(), "非唯一冲突不得重试");
            assertEquals(0, rollbackCalls.get(), "非唯一冲突不得触发 transactionRollback");
            assertEquals(0, beginCalls.get(), "非唯一冲突不得触发 transactionBegin");
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT,
                    cn.getConnectorContext().getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY),
                    "非唯一冲突不得切换 DML_INSERT_POLICY");
            assertEquals(0, tableResultOf(nonUniqueService, table).getDuplicateKeyErrorCounter(),
                    "非唯一冲突不得递增 duplicateKeyErrorCounter");

            h.stopCleanly(taskId);
        }
    }

    private static FakePdkHub.Endpoint registerTempFakeSource(EngineFeatureHarness h, String table) {
        FakePdkHub.Endpoint src = FakePdkHub.createEndpoint("src_" + table).withDefaultTable(table);
        h.onClose(src::close);
        return src;
    }

    private static com.tapdata.tm.commons.schema.Field pkIdField() {
        com.tapdata.tm.commons.schema.Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        return id;
    }

    private static com.tapdata.tm.commons.schema.Field nameField() {
        return TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2);
    }

    @SuppressWarnings("unchecked")
    private static WriteRecordTableResult tableResultOf(PDkNodeInsertRecordPolicyService service, String tableId) {
        Map<String, WriteRecordTableResult> map =
                (Map<String, WriteRecordTableResult>) ReflectionTestUtils.getField(service, "writeRecordTableResultMap");
        return map == null ? null : map.get(tableId);
    }
}
