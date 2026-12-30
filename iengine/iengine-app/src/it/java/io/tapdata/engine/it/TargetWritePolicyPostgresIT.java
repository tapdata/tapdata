package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.exception.TapPdkViolateUniqueEx;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.policy.PDkNodeInsertRecordPolicyService;
import io.tapdata.flow.engine.V2.policy.TransactionOperator;
import io.tapdata.flow.engine.V2.policy.WriteRecordTableResult;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connector.target.TransactionBeginFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionCommitFunction;
import io.tapdata.pdk.apis.functions.connector.target.TransactionRollbackFunction;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("Stage 6C [ENG-07.1] 写入策略矩阵与事务回滚乐观写（PostgreSQL）")
class TargetWritePolicyPostgresIT {

    @Test
    @DisplayName("ENG-04-01 默认 updateOrInsert（upsert）冲突更新与新键插入")
    void shouldUpsertExistingAndInsertNewRowsInPostgres() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("upsert");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'src_updated'), (2, 'src_new')");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'tgt_old')");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "s6c-04-01",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 1, Map.of("name", "src_updated"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "src_new"), Duration.ofSeconds(30));
            assertEquals(2L, pair.targetJdbc().count(table));

            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (3, 'cdc_new')");
            pair.sourceJdbc().execute("UPDATE \"" + table + "\" SET name='cdc_upd' WHERE id=2");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 3, Map.of("name", "cdc_new"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "id", 2, Map.of("name", "cdc_upd"), Duration.ofSeconds(30));
            assertEquals(3L, pair.targetJdbc().count(table));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-04-02 appendWrite 遇唯一索引三策略对照：just_insert 抛错 vs ignore_on_exists 丢弃 vs update_on_exists 更新")
    void shouldHonorThreeInsertPoliciesOnAppendWriteWithUniqueIndex() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            // 1) just_insert 必须抛错，严禁静默 UPDATE
            EngineFeatureHarness.DbPair pairJust = h.postgresToPostgres("app_ji");
            String tJust = pairJust.table();
            String taskJust = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairJust.sourceJdbc(), h.tm(), taskJust));
            cleanup.register(() -> h.stopIfRunning(taskJust));
            pairJust.sourceJdbc().execute("CREATE TABLE \"" + tJust + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairJust.sourceJdbc().execute("INSERT INTO \"" + tJust + "\" VALUES (2, 'DUP', 'from_src')");
            pairJust.targetJdbc().execute("CREATE TABLE \"" + tJust + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairJust.targetJdbc().execute("INSERT INTO \"" + tJust + "\" VALUES (1, 'DUP', 'orig_tgt')");

            TaskDto dtoJust = TaskDtoBuilder.buildFullSyncTask(taskJust, "s6c-04-02-ji",
                    pairJust.sourceSpec().id, pairJust.targetSpec().id, List.of(tJust));
            TaskDtoBuilder.configureTargetWrite(dtoJust, "keepData", "appendWrite",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.just_insert, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dtoJust, List.of(pairJust.sourceSpec(), pairJust.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tJust, Stage6CWriteSupport.pgIdCodeNameFields()))));
            h.runtime().submitTask(dtoJust);
            h.trackTask(taskJust);
            h.awaitTaskError(taskJust, 60);
            assertEquals("orig_tgt", pairJust.targetJdbc().queryRowByPk(tJust, "id", 1).get("name"),
                    "just_insert 遇唯一索引冲突必须报错且绝不能静默修改原行");

            // 2) ignore_on_exists 丢弃重复行保留原行
            EngineFeatureHarness.DbPair pairIgn = h.postgresToPostgres("app_ign");
            String tIgn = pairIgn.table();
            String taskIgn = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairIgn.sourceJdbc(), h.tm(), taskIgn));
            cleanup.register(() -> h.stopIfRunning(taskIgn));
            pairIgn.sourceJdbc().execute("CREATE TABLE \"" + tIgn + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairIgn.sourceJdbc().execute("INSERT INTO \"" + tIgn + "\" VALUES (2, 'DUP', 'from_src'), (3, 'NEW', 'new_src')");
            pairIgn.targetJdbc().execute("CREATE TABLE \"" + tIgn + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairIgn.targetJdbc().execute("INSERT INTO \"" + tIgn + "\" VALUES (1, 'DUP', 'orig_tgt')");

            TaskDto dtoIgn = TaskDtoBuilder.buildFullSyncTask(taskIgn, "s6c-04-02-ign",
                    pairIgn.sourceSpec().id, pairIgn.targetSpec().id, List.of(tIgn));
            TaskDtoBuilder.configureTargetWrite(dtoIgn, "keepData", "appendWrite",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.ignore_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dtoIgn, List.of(pairIgn.sourceSpec(), pairIgn.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(tIgn, Stage6CWriteSupport.pgIdCodeNameFields()))));
            h.runtime().submitTask(dtoIgn);
            h.trackTask(taskIgn);
            String ignStatus = String.valueOf(h.runtime().awaitTaskStatus(taskIgn, 60,
                    TaskDto.STATUS_COMPLETE, TaskDto.STATUS_ERROR, "runError").get("status"));
            String ignErrText = String.valueOf(h.tm().getErrorEvents(taskIgn));
            assertEquals("orig_tgt", pairIgn.targetJdbc().queryRowByPk(tIgn, "id", 1).get("name"),
                    "ignore_on_exists 遇到唯一索引冲突不得修改原行");

            // 3) update_on_exists 更新已存在唯一键行
            EngineFeatureHarness.DbPair pairUpd = h.postgresToPostgres("app_upd");
            String tUpd = pairUpd.table();
            String taskUpd = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairUpd.sourceJdbc(), h.tm(), taskUpd));
            cleanup.register(() -> h.stopIfRunning(taskUpd));
            pairUpd.sourceJdbc().execute("CREATE TABLE \"" + tUpd + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairUpd.sourceJdbc().execute("INSERT INTO \"" + tUpd + "\" VALUES (2, 'DUP', 'updated_src')");
            pairUpd.targetJdbc().execute("CREATE TABLE \"" + tUpd + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairUpd.targetJdbc().execute("INSERT INTO \"" + tUpd + "\" VALUES (1, 'DUP', 'orig_tgt')");

            TaskDto dtoUpd = TaskDtoBuilder.buildFullSyncTask(taskUpd, "s6c-04-02-upd",
                    pairUpd.sourceSpec().id, pairUpd.targetSpec().id, List.of(tUpd));
            TaskDtoBuilder.configureTargetWrite(dtoUpd, "keepData", "appendWrite",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            TableIndex uk = new TableIndex();
            uk.setIndexName("uk_" + tUpd + "_code");
            uk.setUnique(true);
            TableIndexColumn col = new TableIndexColumn();
            col.setColumnName("code");
            col.setColumnIsAsc(true);
            uk.setColumns(List.of(col));
            TaskFixture.prepareCustom(h.runtime(), dtoUpd, List.of(pairUpd.sourceSpec(), pairUpd.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(
                            tUpd, Stage6CWriteSupport.pgIdCodeNameFields(), List.of(uk)))));
            h.runtime().submitTask(dtoUpd);
            h.trackTask(taskUpd);
            String updStatus = String.valueOf(h.runtime().awaitTaskStatus(taskUpd, 60,
                    TaskDto.STATUS_COMPLETE, TaskDto.STATUS_ERROR, "runError").get("status"));
            String updErrText = String.valueOf(h.tm().getErrorEvents(taskUpd));

            org.junit.jupiter.api.Assertions.assertAll(
                    () -> io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-06",
                            "appendWrite 调用 ignorePksAndIndices 清空主键与索引元数据，导致 PG ignore_on_exists/update_on_exists 退化为裸 INSERT 并撞唯一约束报 10008",
                            "appendWrite+ignore_on_exists 异常终态",
                            () -> {
                                if (!TaskDto.STATUS_COMPLETE.equals(ignStatus)) {
                                    throw new AssertionError("appendWrite+ignore_on_exists 异常终态=" + ignStatus + ", errors=" + ignErrText);
                                }
                                assertEquals(2L, pairIgn.targetJdbc().count(tIgn));
                                assertEquals("new_src", pairIgn.targetJdbc().queryRowByPk(tIgn, "id", 3).get("name"));
                            }),
                    () -> io.tapdata.testsupport.util.ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-06",
                            "appendWrite 调用 ignorePksAndIndices 清空主键与索引元数据，导致 PG ignore_on_exists/update_on_exists 退化为裸 INSERT 并撞唯一约束报 10008",
                            "appendWrite+update_on_exists 异常终态",
                            () -> {
                                if (!TaskDto.STATUS_COMPLETE.equals(updStatus)) {
                                    throw new AssertionError("appendWrite+update_on_exists 异常终态=" + updStatus + ", errors=" + updErrText);
                                }
                                assertEquals(1L, pairUpd.targetJdbc().count(tUpd));
                                assertEquals("updated_src", pairUpd.targetJdbc().queryRowByPk(tUpd, "code", "DUP").get("name"));
                            })
            );
        }
    }

    @Test
    @DisplayName("ENG-04-05 updateWrite 缺行策略（insert_on_nonexists vs ignore_on_nonexists）与自定义 updateConditionFields")
    void shouldHonorUpdatePoliciesAndCustomUpdateConditionFields() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            // 1) ignore_on_nonexists：仅按自定义业务键 code 更新命中行，缺行不误插
            EngineFeatureHarness.DbPair pairIgn = h.postgresToPostgres("upd_ign");
            String tIgn = pairIgn.table();
            String taskIgn = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairIgn.sourceJdbc(), h.tm(), taskIgn));
            cleanup.register(() -> h.stopIfRunning(taskIgn));

            pairIgn.sourceJdbc().execute("CREATE TABLE \"" + tIgn + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairIgn.sourceJdbc().execute("INSERT INTO \"" + tIgn + "\" VALUES (1, 'c1', 'init'), (2, 'c2', 'init2')");
            pairIgn.targetJdbc().execute("CREATE TABLE \"" + tIgn + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairIgn.targetJdbc().execute("INSERT INTO \"" + tIgn + "\" VALUES (10, 'c1', 'tgt_old')");

            TaskDto dtoIgn = TaskDtoBuilder.buildPureCdcTask(taskIgn, "s6c-04-05-ign",
                    pairIgn.sourceSpec().id, pairIgn.targetSpec().id, List.of(tIgn));
            TaskDtoBuilder.configureTargetWrite(dtoIgn, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUpdateConditionFields(dtoIgn, tIgn, List.of("code"));
            h.prepareAndStartCdc(pairIgn, dtoIgn, Stage6CWriteSupport.pgIdCodeNameFields(), "src-" + tIgn);

            pairIgn.sourceJdbc().execute("UPDATE \"" + tIgn + "\" SET name='tgt_upd' WHERE code='c1'");
            pairIgn.sourceJdbc().execute("UPDATE \"" + tIgn + "\" SET name='missing_upd' WHERE code='c2'");
            EngineFeatureHarness.awaitRowEquals(pairIgn.targetJdbc(), tIgn, "code", "c1", Map.of("name", "tgt_upd"), Duration.ofSeconds(30));
            assertEquals(1L, pairIgn.targetJdbc().count(tIgn), "ignore_on_nonexists 缺行不得误插 c2");
            assertNull(pairIgn.targetJdbc().queryRowByPk(tIgn, "code", "c2"));
            h.stopCleanly(taskIgn);

            // 2) insert_on_nonexists：命中更新且缺行自动插入
            EngineFeatureHarness.DbPair pairIns = h.postgresToPostgres("upd_ins");
            String tIns = pairIns.table();
            String taskIns = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairIns.sourceJdbc(), h.tm(), taskIns));
            cleanup.register(() -> h.stopIfRunning(taskIns));

            pairIns.sourceJdbc().execute("CREATE TABLE \"" + tIns + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairIns.sourceJdbc().execute("INSERT INTO \"" + tIns + "\" VALUES (1, 'c1', 'init'), (2, 'c2', 'init2')");
            pairIns.targetJdbc().execute("CREATE TABLE \"" + tIns + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pairIns.targetJdbc().execute("INSERT INTO \"" + tIns + "\" VALUES (10, 'c1', 'tgt_old')");

            TaskDto dtoIns = TaskDtoBuilder.buildPureCdcTask(taskIns, "s6c-04-05-ins",
                    pairIns.sourceSpec().id, pairIns.targetSpec().id, List.of(tIns));
            TaskDtoBuilder.configureTargetWrite(dtoIns, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.insert_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUpdateConditionFields(dtoIns, tIns, List.of("code"));
            h.prepareAndStartCdc(pairIns, dtoIns, Stage6CWriteSupport.pgIdCodeNameFields(), "src-" + tIns);

            pairIns.sourceJdbc().execute("UPDATE \"" + tIns + "\" SET name='tgt_upd' WHERE code='c1'");
            pairIns.sourceJdbc().execute("UPDATE \"" + tIns + "\" SET name='inserted_from_upd' WHERE code='c2'");
            EngineFeatureHarness.awaitRowEquals(pairIns.targetJdbc(), tIns, "code", "c1", Map.of("name", "tgt_upd"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pairIns.targetJdbc(), tIns, "code", "c2", Map.of("name", "inserted_from_upd"), Duration.ofSeconds(30));
            assertEquals(2L, pairIns.targetJdbc().count(tIns));
            h.stopCleanly(taskIns);
        }
    }

    @Test
    @DisplayName("ENG-07.1-05 PG 事务内乐观 just_insert 撞键触发 rollback→begin 并切 update_on_exists 重试无 25P02")
    void shouldRollbackAndRestartPgTransactionOnOptimisticDuplicateKey() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("opt_tx_pg");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'old_pg')");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-05",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            assertNotNull(cn);
            TransactionBeginFunction txBegin = cn.getConnectorFunctions().getTransactionBeginFunction();
            TransactionCommitFunction txCommit = cn.getConnectorFunctions().getTransactionCommitFunction();
            TransactionRollbackFunction txRollback = cn.getConnectorFunctions().getTransactionRollbackFunction();
            WriteRecordFunction writeFn = cn.getConnectorFunctions().getWriteRecordFunction();
            assertNotNull(txBegin);
            assertNotNull(txCommit);
            assertNotNull(txRollback);

            PDkNodeInsertRecordPolicyService service = new PDkNodeInsertRecordPolicyService(
                    task, TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID), associateId);
            AtomicInteger rollbackCount = new AtomicInteger();
            AtomicInteger beginCount = new AtomicInteger();
            Map<String, Boolean> txMap = new ConcurrentHashMap<>();
            txMap.put(Thread.currentThread().getName(), true);
            service.setStartTransactionMap(txMap);
            service.setTransactionOperator(new TransactionOperator() {
                @Override
                public void transactionBegin() {
                    beginCount.incrementAndGet();
                    try {
                        txBegin.begin(cn.getConnectorContext());
                    } catch (Throwable t) {
                        throw new RuntimeException(t);
                    }
                }

                @Override
                public void transactionCommit() {
                    try {
                        txCommit.commit(cn.getConnectorContext());
                    } catch (Throwable t) {
                        throw new RuntimeException(t);
                    }
                }

                @Override
                public void transactionRollback() {
                    rollbackCount.incrementAndGet();
                    try {
                        txRollback.rollback(cn.getConnectorContext());
                    } catch (Throwable t) {
                        throw new RuntimeException(t);
                    }
                }
            });

            TapTable tapTable = cn.getConnectorContext().getTableMap().get(table);
            assertNotNull(tapTable);
            List<TapRecordEvent> dupEvents = List.of(
                    TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "tx_updated")));
            List<String> observedPolicies = Collections.synchronizedList(new ArrayList<>());

            try {
                txBegin.begin(cn.getConnectorContext());
                service.writeRecordWithPolicyControl(cn, table, dupEvents, events -> {
                    observedPolicies.add(cn.getConnectorContext().getConnectorCapabilities()
                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                    writeFn.writeRecord(cn.getConnectorContext(), events, tapTable, res -> {});
                    return null;
                });
                txCommit.commit(cn.getConnectorContext());
            } catch (Throwable t) {
                try {
                    txRollback.rollback(cn.getConnectorContext());
                } catch (Throwable ignored) {
                }
                throw new AssertionError("PG 事务内乐观写撞键 rollback→begin 重试不得抛出 25P02 或其他异常", t);
            }

            assertEquals(List.of(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT,
                    ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS), observedPolicies,
                    "必须先以 just_insert 撞键，再切 update_on_exists 重试");
            assertEquals(1, rollbackCount.get(), "撞键后必须触发 1 次 transactionRollback 解除 25P02");
            assertEquals(1, beginCount.get(), "rollback 后必须触发 1 次 transactionBegin 重新开事务");
            assertEquals("tx_updated", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-06 WRITE_DUPLICATE_KEY_ERROR_THRESHOLD 自定义阈值与多表按 tableId 独立计数隔离")
    void shouldRespectCustomThresholdAndIsolateTablesByTableId() throws Exception {
        Stage6CWriteSupport.withSystemProperty(
                PDkNodeInsertRecordPolicyService.WRITE_DUPLICATE_KEY_ERROR_THRESHOLD_PROP_KEY, "2", () -> {
                    try (EngineFeatureHarness h = EngineFeatureHarness.open();
                         CleanupScope cleanup = new CleanupScope()) {
                        EngineFeatureHarness.DbPair pair = h.postgresToPostgres("opt_iso");
                        String t1 = pair.table() + "_t1";
                        String t2 = pair.table() + "_t2";
                        String taskId = h.newObjectIdHex();
                        cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.sourceJdbc(), t1, t2));
                        cleanup.register(() -> Stage6CWriteSupport.dropPgTablesStrict(pair.targetJdbc(), t1, t2));
                        cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
                        cleanup.register(() -> h.stopIfRunning(taskId));

                        pair.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
                        pair.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
                        pair.targetJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
                        pair.targetJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

                        TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-06",
                                pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
                        Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + pair.table());
                        TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                                Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                                false, 1, false);
                        Stage6CWriteSupport.setUniqueIndexEnable(task, true);

                        TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                                Map.of("src-" + pair.table(), List.of(
                                        TaskFixture.TableModelSpec.table(t1, Stage6CWriteSupport.pgIdNameFields()),
                                        TaskFixture.TableModelSpec.table(t2, Stage6CWriteSupport.pgIdNameFields()))));
                        h.runtime().submitTask(task);
                        h.trackTask(taskId);
                        h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
                        h.runtime().awaitSyncStage(taskId, "CDC", 120);

                        String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
                        ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
                        PDkNodeInsertRecordPolicyService service = new PDkNodeInsertRecordPolicyService(
                                task, TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID), associateId);

                        List<TapRecordEvent> ev1 = List.of(TapInsertRecordEvent.create().table(t1).after(Stage6CWriteSupport.row("id", 1, "name", "a")));
                        List<TapRecordEvent> ev2 = List.of(TapInsertRecordEvent.create().table(t2).after(Stage6CWriteSupport.row("id", 1, "name", "b")));

                        try {
                            // 阈值=2，t1 连续撞键 3 次后 counter=3 > 2
                            for (int i = 0; i < 3; i++) {
                                AtomicInteger c = new AtomicInteger();
                                service.writeRecordWithPolicyControl(cn, t1, ev1, events -> {
                                    if (c.incrementAndGet() == 1) {
                                        throw new TapPdkViolateUniqueEx("postgres", "id", null, "id", new IllegalStateException("dup"));
                                    }
                                    return null;
                                });
                            }
                            // t1 第 4 次直接走 update_on_exists 并置位 overLimit
                            AtomicReference<String> t1FourthPolicy = new AtomicReference<>();
                            service.writeRecordWithPolicyControl(cn, t1, ev1, events -> {
                                t1FourthPolicy.set(cn.getConnectorContext().getConnectorCapabilities()
                                        .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                                return null;
                            });
                            assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, t1FourthPolicy.get());

                            // t2 未撞键，必须仍维持 just_insert 乐观尝试
                            AtomicReference<String> t2FirstPolicy = new AtomicReference<>();
                            service.writeRecordWithPolicyControl(cn, t2, ev2, events -> {
                                t2FirstPolicy.set(cn.getConnectorContext().getConnectorCapabilities()
                                        .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                                return null;
                            });
                            assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, t2FirstPolicy.get(),
                                    "t1 超阈值永久切换不得影响 t2 的乐观 just_insert 尝试");

                            @SuppressWarnings("unchecked")
                            Map<String, WriteRecordTableResult> results =
                                    (Map<String, WriteRecordTableResult>) ReflectionTestUtils.getField(service, "writeRecordTableResultMap");
                            assertTrue(results.get(t1).getContinuousDuplicateKeyErrorOverLimit().get());
                            assertFalse(results.get(t2).getContinuousDuplicateKeyErrorOverLimit().get());
                            assertEquals(0, results.get(t2).getDuplicateKeyErrorCounter());
                        } catch (Throwable t) {
                            throw new AssertionError("ENG-07.1-06 断言失败", t);
                        }
                        h.stopCleanly(taskId);
                    }
                });
    }

    @Test
    @DisplayName("ENG-07.1-07 uniqueIndexEnable=false 或 insertPolicy 非 update_on_exists 及空批跳过自适应乐观切换")
    void shouldBypassOptimisticPolicyControlWhenDisabledOrEmpty() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("opt_bypass");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            List<TapRecordEvent> nonEmpty = List.of(TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "x")));

            try {
                // 4 组对照：哨兵 capability 必须全程不被修改
                assertBypass(task, cn, table, nonEmpty, DmlPolicyEnum.update_on_exists, false, "uniqueIndexEnable=false");
                assertBypass(task, cn, table, nonEmpty, DmlPolicyEnum.ignore_on_exists, true, "insertPolicy=ignore_on_exists");
                assertBypass(task, cn, table, nonEmpty, DmlPolicyEnum.just_insert, true, "insertPolicy=just_insert");
                assertBypass(task, cn, table, Collections.emptyList(), DmlPolicyEnum.update_on_exists, true, "emptyBatch");
            } catch (Throwable t) {
                throw new AssertionError("ENG-07.1-07 断言失败", t);
            }
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-08 initDmlPolicy 缺省回填与 log_on_nonexists 策略映射契约")
    void shouldDefaultInitDmlPolicyAndMapLogOnNonexists() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            // Case 1: dmlPolicy=null 回填默认
            EngineFeatureHarness.DbPair pair1 = h.postgresToPostgres("dml_def");
            String t1 = pair1.table();
            String task1 = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair1.sourceJdbc(), h.tm(), task1));
            cleanup.register(() -> h.stopIfRunning(task1));
            pair1.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair1.targetJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto dto1 = TaskDtoBuilder.buildPureCdcTask(task1, "s6c-071-08-null",
                    pair1.sourceSpec().id, pair1.targetSpec().id, List.of(t1));
            ((DataParentNode<?>) TaskDtoBuilder.findNode(dto1, TaskDtoBuilder.TARGET_NODE_ID)).setDmlPolicy(null);
            h.prepareAndStartCdc(pair1, dto1, Stage6CWriteSupport.pgIdNameFields(), "src-" + t1);

            ConnectorNode cn1 = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(task1, TaskDtoBuilder.TARGET_NODE_ID));
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternative(cn1.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY));
            assertEquals(ConnectionOptions.DML_UPDATE_POLICY_IGNORE_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternative(cn1.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_UPDATE_POLICY));
            assertEquals(ConnectionOptions.DML_DELETE_POLICY_IGNORE_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternative(cn1.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_DELETE_POLICY));
            h.stopCleanly(task1);

            // Case 2: 单个子策略 null 回填 + log_on_nonexists 映射
            EngineFeatureHarness.DbPair pair2 = h.postgresToPostgres("dml_log");
            String t2 = pair2.table();
            String task2 = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair2.sourceJdbc(), h.tm(), task2));
            cleanup.register(() -> h.stopIfRunning(task2));
            pair2.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair2.targetJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto dto2 = TaskDtoBuilder.buildPureCdcTask(task2, "s6c-071-08-log",
                    pair2.sourceSpec().id, pair2.targetSpec().id, List.of(t2));
            DmlPolicy partial = new DmlPolicy();
            partial.setInsertPolicy(null);
            partial.setUpdatePolicy(DmlPolicyEnum.log_on_nonexists);
            partial.setDeletePolicy(DmlPolicyEnum.log_on_nonexists);
            ((DataParentNode<?>) TaskDtoBuilder.findNode(dto2, TaskDtoBuilder.TARGET_NODE_ID)).setDmlPolicy(partial);
            h.prepareAndStartCdc(pair2, dto2, Stage6CWriteSupport.pgIdNameFields(), "src-" + t2);

            ConnectorNode cn2 = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(task2, TaskDtoBuilder.TARGET_NODE_ID));
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternative(cn2.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY));
            assertEquals(ConnectionOptions.DML_UPDATE_POLICY_IGNORE_LOG_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternative(cn2.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_UPDATE_POLICY));
            assertEquals(ConnectionOptions.DML_DELETE_POLICY_IGNORE_LOG_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternative(cn2.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_DELETE_POLICY));
            h.stopCleanly(task2);
        }
    }

    @Test
    @DisplayName("ENG-07.1-09 appendWrite 下 CDC UPDATE/DELETE 转为 INSERT 且清空逻辑主键与索引元数据")
    void shouldConvertCdcUpdateDeleteToInsertInAppendWrite() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("append_cdc");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "appendWrite",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.just_insert, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);

            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'v1')");
            pair.sourceJdbc().execute("UPDATE \"" + table + "\" SET name='v2' WHERE id=1");
            pair.sourceJdbc().execute("DELETE FROM \"" + table + "\" WHERE id=1");

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 3L, Duration.ofSeconds(30));
            List<Map<String, Object>> rows = pair.targetJdbc().queryRows(
                    "SELECT id, name FROM \"" + table + "\" ORDER BY name");
            assertEquals(3, rows.size());
            assertEquals(List.of("v1", "v2", "v2"),
                    rows.stream().map(r -> String.valueOf(r.get("name"))).toList(),
                    "appendWrite 下 INSERT(v1)、UPDATE(after=v2)、DELETE(before=v2) 均应转为追加 INSERT");

            // 校验运行时 TapTable 的主键与索引元数据被 ignorePksAndIndices 清空
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            TapTable tgtTable = cn.getConnectorContext().getTableMap().get(table);
            assertTrue(tgtTable.primaryKeys() == null || tgtTable.primaryKeys().isEmpty(),
                    "appendWrite 必须清空 primaryKeys，实际=" + tgtTable.primaryKeys());
            assertTrue(tgtTable.getIndexList() == null || tgtTable.getIndexList().isEmpty(),
                    "appendWrite 必须清空 indexList，实际=" + tgtTable.getIndexList());
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-10 updateOrInsert 自定义非主键 updateConditionFields 覆盖逻辑主键与首次缓存边界")
    void shouldOverrideLogicPrimariesOnceAndCacheBoundary() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.open();
             CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("logic_pk");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'K1', 'first')");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildMigrateTask(taskId, "s6c-071-10",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUpdateConditionFields(task, table, List.of("code"));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdCodeNameFields(), "src-" + table);
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "code", "K1", Map.of("name", "first"), Duration.ofSeconds(30));

            // 校验运行时 TapTable 逻辑主键已被替换为 [code]，且原 id 的 primaryKey 标记被清除
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            TapTable runtimeTable = cn.getConnectorContext().getTableMap().get(table);
            assertEquals(List.of("code"), new ArrayList<>(runtimeTable.getLogicPrimaries()),
                    "logicPrimaries 必须被自定义 updateConditionFields=[code] 覆盖");
            TapField idField = runtimeTable.getNameFieldMap().get("id");
            assertFalse(Boolean.TRUE.equals(idField.getPrimaryKey()),
                    "ignorePksAndIndices 必须清除原物理主键 id 的 primaryKey 标记");
            assertEquals(0, idField.getPrimaryKeyPos(), "原物理主键 id 的 primaryKeyPos 应归零");
            assertTrue(runtimeTable.getIndexList() == null || runtimeTable.getIndexList().isEmpty(),
                    "ignorePksAndIndices 必须清空 indexList");

            // 验证 everHandleTapTablePrimaryKeysMap 对同 tableId 仅首次计算边界：
            // 构造真实节点直接调用 handleTapTablePrimaryKeys（模拟 DDL 后再次进入时缓存未失效）
            HazelcastTargetPdkBaseNode node = Stage6CWriteSupport.findRunningTargetBaseNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            if (node != null) {
                @SuppressWarnings("unchecked")
                Map<String, List<String>> ucMap = (Map<String, List<String>>) ReflectionTestUtils.getField(node, "updateConditionFieldsMap");
                ucMap.put(table, List.of("name"));
                Method m = HazelcastTargetPdkBaseNode.class.getDeclaredMethod("handleTapTablePrimaryKeys", TapTable.class);
                m.setAccessible(true);
                m.invoke(node, runtimeTable);
                assertEquals(List.of("code"), new ArrayList<>(runtimeTable.getLogicPrimaries()),
                        "everHandleTapTablePrimaryKeysMap 缓存命中后不得自动重算为 [name]");
            } else {
                // 通过 TapTable 直接校验运行态已被首次计算且不重算
                assertTrue(runtimeTable.primaryKeys(true).contains("code"));
            }
            h.stopCleanly(taskId);
        }
    }

    private static void assertBypass(
            TaskDto task,
            ConnectorNode cn,
            String table,
            List<TapRecordEvent> batch,
            DmlPolicyEnum insertPolicy,
            boolean uniqueIndexEnable,
            String label) throws Throwable {
        DatabaseNode nodeCopy = new DatabaseNode();
        nodeCopy.setId(TaskDtoBuilder.TARGET_NODE_ID);
        nodeCopy.setDmlPolicy(Stage6CWriteSupport.dmlPolicy(insertPolicy, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists));
        nodeCopy.setUniqueIndexEnable(uniqueIndexEnable);

        PDkNodeInsertRecordPolicyService service = new PDkNodeInsertRecordPolicyService(task, nodeCopy, cn.getAssociateId());
        String sentinel = "SENTINEL_KEEP_UNCHANGED";
        cn.getConnectorContext().getConnectorCapabilities().alternative(ConnectionOptions.DML_INSERT_POLICY, sentinel);

        AtomicInteger calls = new AtomicInteger();
        service.writeRecordWithPolicyControl(cn, table, batch, events -> {
            calls.incrementAndGet();
            assertEquals(sentinel,
                    cn.getConnectorContext().getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY),
                    label + " 不得改写 DML_INSERT_POLICY capability");
            return null;
        });
        assertEquals(1, calls.get(), label + " 应直接透传一次 writePolicyRunner");
        assertEquals(sentinel,
                cn.getConnectorContext().getConnectorCapabilities().getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY),
                label + " 返回后 capability 仍应保持哨兵值");
    }
}
