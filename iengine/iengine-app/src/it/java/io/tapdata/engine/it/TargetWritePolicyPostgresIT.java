package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DmlPolicy;
import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.policy.PDkNodeInsertRecordPolicyService;
import io.tapdata.flow.engine.V2.policy.TransactionOperator;
import io.tapdata.flow.engine.V2.policy.WriteRecordTableResult;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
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
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertAll;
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

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.open();
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-04-01 默认 updateOrInsert（upsert）冲突更新与新键插入")
    void shouldUpsertExistingAndInsertNewRowsInPostgres() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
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
            Stage6CWriteSupport.initTaskMetrics(task, h);
            DatabaseNode tgtNode = (DatabaseNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
            tgtNode.setExistDataProcessMode("keepData");
            // 故意不设置 writeStrategy 和 dmlPolicy，验证生产默认行为（updateOrInsert + upsert）
            tgtNode.setWriteStrategy(null);
            tgtNode.setDmlPolicy(null);

            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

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
        try (CleanupScope cleanup = new CleanupScope()) {
            // 全部 5 组任务使用完全同构的表与模型：无 id 主键，仅 code UNIQUE 作为唯一键，使碰撞键与模型唯一键完全一致！
            // 正对照 1：updateOrInsert + ignore_on_exists（保留唯一键元数据时必须成功丢弃 DUP 并插入 NEW）
            EngineFeatureHarness.DbPair ctrlIgn = h.postgresToPostgres("ctrl_ign");
            String tCtrlIgn = ctrlIgn.table();
            String taskCtrlIgn = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(ctrlIgn.sourceJdbc(), h.tm(), taskCtrlIgn));
            cleanup.register(() -> h.stopIfRunning(taskCtrlIgn));
            setupCodeUniqueOnlyTables(ctrlIgn, tCtrlIgn, true);

            TaskDto dtoCtrlIgn = buildCodeUniqueFullTask(taskCtrlIgn, "s6c-04-02-ctrl-ign",
                    ctrlIgn, tCtrlIgn, "updateOrInsert", DmlPolicyEnum.ignore_on_exists);
            submitFullAndPrepareCodeUnique(ctrlIgn, tCtrlIgn, dtoCtrlIgn);
            h.runtime().awaitTaskStatus(taskCtrlIgn, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(2L, ctrlIgn.targetJdbc().count(tCtrlIgn), "正对照 updateOrInsert+ignore_on_exists 应保留 DUP 并插入 NEW");
            assertEquals("orig_tgt", ctrlIgn.targetJdbc().queryRowByPk(tCtrlIgn, "code", "DUP").get("name"));
            assertEquals("new_src", ctrlIgn.targetJdbc().queryRowByPk(tCtrlIgn, "code", "NEW").get("name"));

            // 正对照 2：updateOrInsert + update_on_exists（保留唯一键元数据时必须成功更新 DUP）
            EngineFeatureHarness.DbPair ctrlUpd = h.postgresToPostgres("ctrl_upd");
            String tCtrlUpd = ctrlUpd.table();
            String taskCtrlUpd = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(ctrlUpd.sourceJdbc(), h.tm(), taskCtrlUpd));
            cleanup.register(() -> h.stopIfRunning(taskCtrlUpd));
            setupCodeUniqueOnlyTables(ctrlUpd, tCtrlUpd, false);

            TaskDto dtoCtrlUpd = buildCodeUniqueFullTask(taskCtrlUpd, "s6c-04-02-ctrl-upd",
                    ctrlUpd, tCtrlUpd, "updateOrInsert", DmlPolicyEnum.update_on_exists);
            submitFullAndPrepareCodeUnique(ctrlUpd, tCtrlUpd, dtoCtrlUpd);
            h.runtime().awaitTaskStatus(taskCtrlUpd, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, ctrlUpd.targetJdbc().count(tCtrlUpd), "正对照 updateOrInsert+update_on_exists 应就地更新 DUP");
            assertEquals("updated_src", ctrlUpd.targetJdbc().queryRowByPk(tCtrlUpd, "code", "DUP").get("name"));

            // 实验组 1：appendWrite + just_insert（必须精确报 10008 + 目标表 + code_key 约束 + Key (code)=(DUP)，严禁静默修改原行）
            EngineFeatureHarness.DbPair pairJust = h.postgresToPostgres("app_ji");
            String tJust = pairJust.table();
            String taskJust = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairJust.sourceJdbc(), h.tm(), taskJust));
            cleanup.register(() -> h.stopIfRunning(taskJust));
            setupCodeUniqueOnlyTables(pairJust, tJust, false);

            TaskDto dtoJust = buildCodeUniqueFullTask(taskJust, "s6c-04-02-ji",
                    pairJust, tJust, "appendWrite", DmlPolicyEnum.just_insert);
            submitFullAndPrepareCodeUnique(pairJust, tJust, dtoJust);
            h.awaitTaskError(taskJust, 60);
            Map<String, Object> justErr = awaitUniqueConflictErrorEvent(taskJust, tJust);
            assertNotNull(justErr, "just_insert 遇唯一索引冲突必须上报精确 10008 错误事件");
            assertEquals("orig_tgt", pairJust.targetJdbc().queryRowByPk(tJust, "code", "DUP").get("name"),
                    "just_insert 遇唯一索引冲突必须报错且绝不能静默修改原行");

            // 实验组 2：appendWrite + ignore_on_exists（同构表与模型）
            EngineFeatureHarness.DbPair pairIgn = h.postgresToPostgres("app_ign");
            String tIgn = pairIgn.table();
            String taskIgn = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairIgn.sourceJdbc(), h.tm(), taskIgn));
            cleanup.register(() -> h.stopIfRunning(taskIgn));
            setupCodeUniqueOnlyTables(pairIgn, tIgn, true);

            TaskDto dtoIgn = buildCodeUniqueFullTask(taskIgn, "s6c-04-02-ign",
                    pairIgn, tIgn, "appendWrite", DmlPolicyEnum.ignore_on_exists);
            submitFullAndPrepareCodeUnique(pairIgn, tIgn, dtoIgn);
            String ignStatus = String.valueOf(h.runtime().awaitTaskStatus(taskIgn, 60,
                    TaskDto.STATUS_COMPLETE, TaskDto.STATUS_ERROR, "runError").get("status"));
            assertEquals("orig_tgt", pairIgn.targetJdbc().queryRowByPk(tIgn, "code", "DUP").get("name"),
                    "ignore_on_exists 遇唯一索引冲突不得修改原行");
            Map<String, Object> ignConflictEv = TaskDto.STATUS_COMPLETE.equals(ignStatus)
                    ? null
                    : awaitUniqueConflictErrorEvent(taskIgn, tIgn);

            // 实验组 3：appendWrite + update_on_exists（同构表与模型）
            EngineFeatureHarness.DbPair pairUpd = h.postgresToPostgres("app_upd");
            String tUpd = pairUpd.table();
            String taskUpd = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairUpd.sourceJdbc(), h.tm(), taskUpd));
            cleanup.register(() -> h.stopIfRunning(taskUpd));
            setupCodeUniqueOnlyTables(pairUpd, tUpd, false);

            TaskDto dtoUpd = buildCodeUniqueFullTask(taskUpd, "s6c-04-02-upd",
                    pairUpd, tUpd, "appendWrite", DmlPolicyEnum.update_on_exists);
            submitFullAndPrepareCodeUnique(pairUpd, tUpd, dtoUpd);
            String updStatus = String.valueOf(h.runtime().awaitTaskStatus(taskUpd, 60,
                    TaskDto.STATUS_COMPLETE, TaskDto.STATUS_ERROR, "runError").get("status"));
            Map<String, Object> updConflictEv = TaskDto.STATUS_COMPLETE.equals(updStatus)
                    ? null
                    : awaitUniqueConflictErrorEvent(taskUpd, tUpd);

            assertAll(
                    () -> ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-06",
                            "同构唯一键正对照 updateOrInsert 均通过，而 appendWrite 调用 ignorePksAndIndices 清空索引元数据，导致 PG ignore_on_exists 退化为裸 INSERT 并撞 code 唯一约束报 10008",
                            "10008_APPEND_IGNORE_CODE_DUP",
                            () -> {
                                if (ignConflictEv != null) {
                                    throw new AssertionError("10008_APPEND_IGNORE_CODE_DUP: status=" + ignStatus + ", ev=" + ignConflictEv);
                                }
                                assertEquals(TaskDto.STATUS_COMPLETE, ignStatus);
                                assertEquals(2L, pairIgn.targetJdbc().count(tIgn));
                                assertEquals("new_src", pairIgn.targetJdbc().queryRowByPk(tIgn, "code", "NEW").get("name"));
                            }),
                    () -> ItAssertions.expectKnownDefectAssertion(
                            "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-06",
                            "同构唯一键正对照 updateOrInsert 均通过，而 appendWrite 调用 ignorePksAndIndices 清空索引元数据，导致 PG update_on_exists 退化为裸 INSERT 并撞 code 唯一约束报 10008",
                            "10008_APPEND_UPDATE_CODE_DUP",
                            () -> {
                                if (updConflictEv != null) {
                                    throw new AssertionError("10008_APPEND_UPDATE_CODE_DUP: status=" + updStatus + ", ev=" + updConflictEv);
                                }
                                assertEquals(TaskDto.STATUS_COMPLETE, updStatus);
                                assertEquals(1L, pairUpd.targetJdbc().count(tUpd));
                                assertEquals("updated_src", pairUpd.targetJdbc().queryRowByPk(tUpd, "code", "DUP").get("name"));
                            })
            );
        }
    }

    @Test
    @DisplayName("ENG-04-05 updateWrite 缺行策略（insert_on_nonexists vs ignore_on_nonexists）与自定义 updateConditionFields")
    void shouldHonorUpdatePoliciesAndCustomUpdateConditionFields() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 1) ignore_on_nonexists：writeStrategy=updateWrite，仅按自定义业务键 code 更新命中行，屏障行 c3 落库后确认缺行 c2 未误插
            EngineFeatureHarness.DbPair pairIgn = h.postgresToPostgres("upd_ign");
            String tIgn = pairIgn.table();
            String taskIgn = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairIgn.sourceJdbc(), h.tm(), taskIgn));
            cleanup.register(() -> h.stopIfRunning(taskIgn));

            pairIgn.sourceJdbc().execute("CREATE TABLE \"" + tIgn + "\" (id INT NOT NULL, code VARCHAR(64) UNIQUE NOT NULL, name VARCHAR(128))");
            pairIgn.sourceJdbc().execute("INSERT INTO \"" + tIgn + "\" VALUES (1, 'c1', 'init'), (2, 'c2', 'init2')");
            pairIgn.targetJdbc().execute("CREATE TABLE \"" + tIgn + "\" (id INT NOT NULL, code VARCHAR(64) UNIQUE NOT NULL, name VARCHAR(128))");
            pairIgn.targetJdbc().execute("INSERT INTO \"" + tIgn + "\" VALUES (10, 'c1', 'tgt_old')");

            TaskDto dtoIgn = TaskDtoBuilder.buildPureCdcTask(taskIgn, "s6c-04-05-ign",
                    pairIgn.sourceSpec().id, pairIgn.targetSpec().id, List.of(tIgn));
            Stage6CWriteSupport.initTaskMetrics(dtoIgn, h);
            TaskDtoBuilder.configureTargetWrite(dtoIgn, "keepData", "updateWrite",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUpdateConditionFields(dtoIgn, tIgn, List.of("code"));
            submitCodeUniqueCdc(pairIgn, tIgn, dtoIgn, "src-" + tIgn);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskIgn, Duration.ofSeconds(30));

            pairIgn.sourceJdbc().execute("UPDATE \"" + tIgn + "\" SET name='tgt_upd' WHERE code='c1'");
            pairIgn.sourceJdbc().execute("UPDATE \"" + tIgn + "\" SET name='missing_upd' WHERE code='c2'");
            pairIgn.sourceJdbc().execute("INSERT INTO \"" + tIgn + "\" VALUES (3, 'c3', 'barrier')");
            EngineFeatureHarness.awaitRowEquals(pairIgn.targetJdbc(), tIgn, "code", "c1", Map.of("name", "tgt_upd"), Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pairIgn.targetJdbc(), tIgn, "code", "c3", Map.of("name", "barrier"), Duration.ofSeconds(30));
            assertEquals(2L, pairIgn.targetJdbc().count(tIgn), "ignore_on_nonexists 缺行不得误插 c2");
            assertNull(pairIgn.targetJdbc().queryRowByPk(tIgn, "code", "c2"));
            h.stopCleanly(taskIgn);

            // 2) insert_on_nonexists：writeStrategy=updateWrite，命中更新且缺行自动插入
            EngineFeatureHarness.DbPair pairIns = h.postgresToPostgres("upd_ins");
            String tIns = pairIns.table();
            String taskIns = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pairIns.sourceJdbc(), h.tm(), taskIns));
            cleanup.register(() -> h.stopIfRunning(taskIns));

            pairIns.sourceJdbc().execute("CREATE TABLE \"" + tIns + "\" (id INT NOT NULL, code VARCHAR(64) UNIQUE NOT NULL, name VARCHAR(128))");
            pairIns.sourceJdbc().execute("INSERT INTO \"" + tIns + "\" VALUES (1, 'c1', 'init'), (2, 'c2', 'init2')");
            pairIns.targetJdbc().execute("CREATE TABLE \"" + tIns + "\" (id INT NOT NULL, code VARCHAR(64) UNIQUE NOT NULL, name VARCHAR(128))");
            pairIns.targetJdbc().execute("INSERT INTO \"" + tIns + "\" VALUES (10, 'c1', 'tgt_old')");

            TaskDto dtoIns = TaskDtoBuilder.buildPureCdcTask(taskIns, "s6c-04-05-ins",
                    pairIns.sourceSpec().id, pairIns.targetSpec().id, List.of(tIns));
            Stage6CWriteSupport.initTaskMetrics(dtoIns, h);
            TaskDtoBuilder.configureTargetWrite(dtoIns, "keepData", "updateWrite",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.insert_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUpdateConditionFields(dtoIns, tIns, List.of("code"));
            submitCodeUniqueCdc(pairIns, tIns, dtoIns, "src-" + tIns);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskIns, Duration.ofSeconds(30));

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
        try (CleanupScope cleanup = new CleanupScope()) {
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
            Stage6CWriteSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUniqueIndexEnable(task, true);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(targetNode, "必须定位运行中的 HazelcastTargetPdkDataNode");

            // 直接复用生产 doInit(137-152) 注入的 writePolicyService / startTransactionMap / transactionOperator
            PDkNodeInsertRecordPolicyService prodService =
                    (PDkNodeInsertRecordPolicyService) ReflectionTestUtils.getField(targetNode, "writePolicyService");
            assertNotNull(prodService, "生产节点 doInit 必须注入 writePolicyService");
            TransactionOperator prodTxOp =
                    (TransactionOperator) ReflectionTestUtils.getField(prodService, "transactionOperator");
            assertNotNull(prodTxOp, "生产节点 doInit 必须注入 TransactionOperator");
            @SuppressWarnings("unchecked")
            Map<String, Boolean> prodTxMap =
                    (Map<String, Boolean>) ReflectionTestUtils.getField(prodService, "startTransactionMap");
            assertNotNull(prodTxMap, "生产节点 doInit 必须注入 startTransactionMap");

            List<String> txSeq = Collections.synchronizedList(new ArrayList<>());
            List<String> observedPolicies = Collections.synchronizedList(new ArrayList<>());
            TransactionOperator spyOp = new TransactionOperator() {
                @Override
                public void transactionBegin() {
                    txSeq.add("begin");
                    prodTxOp.transactionBegin();
                }

                @Override
                public void transactionCommit() {
                    txSeq.add("commit");
                    prodTxOp.transactionCommit();
                }

                @Override
                public void transactionRollback() {
                    txSeq.add("rollback");
                    prodTxOp.transactionRollback();
                }
            };
            prodService.setTransactionOperator(spyOp);

            String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            assertNotNull(cn);
            TapTable tapTable = cn.getConnectorContext().getTableMap().get(table);
            assertNotNull(tapTable);
            var writeFn = cn.getConnectorFunctions().getWriteRecordFunction();
            List<TapRecordEvent> dupEvents = List.of(
                    TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "tx_updated")));

            String curThread = Thread.currentThread().getName();
            Boolean prevTxFlag = prodTxMap.put(curThread, Boolean.TRUE);
            try {
                prodTxOp.transactionBegin();
                prodService.writeRecordWithPolicyControl(cn, table, dupEvents, events -> {
                    observedPolicies.add(cn.getConnectorContext().getConnectorCapabilities()
                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                    writeFn.writeRecord(cn.getConnectorContext(), events, tapTable, res -> {});
                    return null;
                });
                prodTxOp.transactionCommit();
            } catch (Throwable t) {
                AssertionError fail = new AssertionError("PG 事务内乐观写撞键 rollback→begin 重试不得抛出 25P02 或其他异常", t);
                try {
                    prodTxOp.transactionRollback();
                } catch (Throwable rbErr) {
                    fail.addSuppressed(rbErr);
                }
                throw fail;
            } finally {
                prodService.setTransactionOperator(prodTxOp);
                if (prevTxFlag == null) {
                    prodTxMap.remove(curThread);
                } else {
                    prodTxMap.put(curThread, prevTxFlag);
                }
            }

            assertEquals(List.of(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT,
                    ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS), observedPolicies,
                    "必须先以 just_insert 撞键，再切 update_on_exists 重试");
            assertEquals(List.of("rollback", "begin"), txSeq,
                    "撞键后生产注入的 TransactionOperator 必须按 rollback→begin 顺序调用解除 25P02");
            assertEquals("tx_updated", pair.targetJdbc().queryRowByPk(table, "id", 1).get("name"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-06 WRITE_DUPLICATE_KEY_ERROR_THRESHOLD 自定义阈值与多表按 tableId 独立计数隔离")
    void shouldRespectCustomThresholdAndIsolateTablesByTableId() throws Exception {
        Stage6CWriteSupport.withSystemProperty(
                PDkNodeInsertRecordPolicyService.WRITE_DUPLICATE_KEY_ERROR_THRESHOLD_PROP_KEY, "2", () -> {
                    try (CleanupScope cleanup = new CleanupScope()) {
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
                        pair.targetJdbc().execute("INSERT INTO \"" + t1 + "\" VALUES (1, 'old_t1')");
                        pair.targetJdbc().execute("INSERT INTO \"" + t2 + "\" VALUES (1, 'old_t2')");

                        TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-06",
                                pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2));
                        Stage6CWriteSupport.initTaskMetrics(task, h);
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
                        Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

                        HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                                h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
                        assertNotNull(targetNode);
                        PDkNodeInsertRecordPolicyService service =
                                (PDkNodeInsertRecordPolicyService) ReflectionTestUtils.getField(targetNode, "writePolicyService");
                        assertNotNull(service);
                        ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                                Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
                        var writeFn = cn.getConnectorFunctions().getWriteRecordFunction();
                        TapTable tapT1 = cn.getConnectorContext().getTableMap().get(t1);
                        TapTable tapT2 = cn.getConnectorContext().getTableMap().get(t2);
                        assertNotNull(tapT1);
                        assertNotNull(tapT2);

                        try {
                            // 阈值=2，t1 经真实 PG writeRecord 连续撞键 3 次（counter=3 > 2）
                            for (int i = 1; i <= 3; i++) {
                                List<TapRecordEvent> dupT1 = List.of(TapInsertRecordEvent.create().table(t1)
                                        .after(Stage6CWriteSupport.row("id", 1, "name", "t1_v" + i)));
                                List<String> policies = new ArrayList<>();
                                service.writeRecordWithPolicyControl(cn, t1, dupT1, events -> {
                                    policies.add(cn.getConnectorContext().getConnectorCapabilities()
                                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                                    writeFn.writeRecord(cn.getConnectorContext(), events, tapT1, res -> {});
                                    return null;
                                });
                                assertEquals(List.of(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT,
                                        ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS), policies,
                                        "t1 第 " + i + " 次真实撞键必须先 just_insert 后重试 update_on_exists");
                            }
                            assertEquals("t1_v3", pair.targetJdbc().queryRowByPk(t1, "id", 1).get("name"));

                            // t1 第 4 次直接以 update_on_exists 下发真实 PG 写入（不再撞键尝试 just_insert）
                            List<TapRecordEvent> fourthT1 = List.of(TapInsertRecordEvent.create().table(t1)
                                    .after(Stage6CWriteSupport.row("id", 1, "name", "t1_v4")));
                            AtomicReference<String> t1FourthPolicy = new AtomicReference<>();
                            service.writeRecordWithPolicyControl(cn, t1, fourthT1, events -> {
                                t1FourthPolicy.set(cn.getConnectorContext().getConnectorCapabilities()
                                        .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                                writeFn.writeRecord(cn.getConnectorContext(), events, tapT1, res -> {});
                                return null;
                            });
                            assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS, t1FourthPolicy.get());
                            assertEquals("t1_v4", pair.targetJdbc().queryRowByPk(t1, "id", 1).get("name"));

                            // t2 写入真实新行，必须仍维持 just_insert 乐观尝试且成功落库
                            List<TapRecordEvent> newT2 = List.of(TapInsertRecordEvent.create().table(t2)
                                    .after(Stage6CWriteSupport.row("id", 2, "name", "t2_new")));
                            AtomicReference<String> t2FirstPolicy = new AtomicReference<>();
                            service.writeRecordWithPolicyControl(cn, t2, newT2, events -> {
                                t2FirstPolicy.set(cn.getConnectorContext().getConnectorCapabilities()
                                        .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY));
                                writeFn.writeRecord(cn.getConnectorContext(), events, tapT2, res -> {});
                                return null;
                            });
                            assertEquals(ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT, t2FirstPolicy.get(),
                                    "t1 超阈值永久切换不得影响 t2 的乐观 just_insert 尝试");
                            assertEquals("t2_new", pair.targetJdbc().queryRowByPk(t2, "id", 2).get("name"));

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
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("opt_bypass");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-07",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            String associateId = Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID);
            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(associateId);
            List<TapRecordEvent> nonEmpty = List.of(TapInsertRecordEvent.create().table(table).after(Stage6CWriteSupport.row("id", 1, "name", "x")));

            try {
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
        try (CleanupScope cleanup = new CleanupScope()) {
            // Case 1: dmlPolicy=null 回填默认（绑定实际目标节点初始化线程读取 capability）
            EngineFeatureHarness.DbPair pair1 = h.postgresToPostgres("dml_def");
            String t1 = pair1.table();
            String task1 = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair1.sourceJdbc(), h.tm(), task1));
            cleanup.register(() -> h.stopIfRunning(task1));
            pair1.sourceJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair1.targetJdbc().execute("CREATE TABLE \"" + t1 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto dto1 = TaskDtoBuilder.buildPureCdcTask(task1, "s6c-071-08-null",
                    pair1.sourceSpec().id, pair1.targetSpec().id, List.of(t1));
            Stage6CWriteSupport.initTaskMetrics(dto1, h);
            ((DataParentNode<?>) TaskDtoBuilder.findNode(dto1, TaskDtoBuilder.TARGET_NODE_ID)).setDmlPolicy(null);
            h.prepareAndStartCdc(pair1, dto1, Stage6CWriteSupport.pgIdNameFields(), "src-" + t1);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), task1, Duration.ofSeconds(30));

            ConnectorNode cn1 = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(task1, TaskDtoBuilder.TARGET_NODE_ID));
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                            cn1.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY, "Target-Queue-Consumer"));
            assertEquals(ConnectionOptions.DML_UPDATE_POLICY_IGNORE_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                            cn1.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_UPDATE_POLICY, "Target-Queue-Consumer"));
            assertEquals(ConnectionOptions.DML_DELETE_POLICY_IGNORE_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                            cn1.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_DELETE_POLICY, "Target-Queue-Consumer"));
            h.stopCleanly(task1);

            // Case 2: 单个子策略 null 回填 + log_on_nonexists 映射（绑定目标写线程读取）
            EngineFeatureHarness.DbPair pair2 = h.postgresToPostgres("dml_log");
            String t2 = pair2.table();
            String task2 = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair2.sourceJdbc(), h.tm(), task2));
            cleanup.register(() -> h.stopIfRunning(task2));
            pair2.sourceJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");
            pair2.targetJdbc().execute("CREATE TABLE \"" + t2 + "\" (id INT PRIMARY KEY, name VARCHAR(128))");

            TaskDto dto2 = TaskDtoBuilder.buildPureCdcTask(task2, "s6c-071-08-log",
                    pair2.sourceSpec().id, pair2.targetSpec().id, List.of(t2));
            Stage6CWriteSupport.initTaskMetrics(dto2, h);
            DmlPolicy partial = new DmlPolicy();
            partial.setInsertPolicy(null);
            partial.setUpdatePolicy(DmlPolicyEnum.log_on_nonexists);
            partial.setDeletePolicy(DmlPolicyEnum.log_on_nonexists);
            ((DataParentNode<?>) TaskDtoBuilder.findNode(dto2, TaskDtoBuilder.TARGET_NODE_ID)).setDmlPolicy(partial);
            h.prepareAndStartCdc(pair2, dto2, Stage6CWriteSupport.pgIdNameFields(), "src-" + t2);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), task2, Duration.ofSeconds(30));

            ConnectorNode cn2 = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(task2, TaskDtoBuilder.TARGET_NODE_ID));
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_UPDATE_ON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                            cn2.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY, "Target-Queue-Consumer"));
            assertEquals(ConnectionOptions.DML_UPDATE_POLICY_IGNORE_LOG_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                            cn2.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_UPDATE_POLICY, "Target-Queue-Consumer"));
            assertEquals(ConnectionOptions.DML_DELETE_POLICY_IGNORE_LOG_ON_NON_EXISTS,
                    Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                            cn2.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_DELETE_POLICY, "Target-Queue-Consumer"));
            h.stopCleanly(task2);
        }
    }

    @Test
    @DisplayName("ENG-07.1-09 appendWrite 下 CDC UPDATE/DELETE 转为 INSERT 且清空逻辑主键与索引元数据")
    void shouldConvertCdcUpdateDeleteToInsertInAppendWrite() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.postgresToPostgres("append_cdc");
            String table = pair.table();
            String taskId = h.newObjectIdHex();
            cleanup.register(() -> Stage6CWriteSupport.cleanupPgSlotsStrict(pair.sourceJdbc(), h.tm(), taskId));
            cleanup.register(() -> h.stopIfRunning(taskId));

            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, code VARCHAR(64) UNIQUE, name VARCHAR(128))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" REPLICA IDENTITY FULL");
            pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT, code VARCHAR(64), name VARCHAR(128))");

            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-09",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            Stage6CWriteSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "appendWrite",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.just_insert, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.isolateSourceNodeId(task, "src-" + table);
            TableIndex uk = uniqueCodeIndex("uk_" + table + "_code");
            TableIndex nonUk = new TableIndex();
            nonUk.setIndexName("idx_" + table + "_name");
            nonUk.setUnique(false);
            TableIndexColumn nameCol = new TableIndexColumn();
            nameCol.setColumnName("name");
            nameCol.setColumnPosition(1);
            nameCol.setColumnIsAsc(true);
            nonUk.setColumns(List.of(nameCol));

            // 捕获源端（未推演）与目标端（经 DataParentNode.handleAppendWrite 推演但未执行 handleTapTablePrimaryKeys）的初始模型
            AtomicReference<List<String>> sourcePks = new AtomicReference<>();
            AtomicInteger sourceIndexCount = new AtomicInteger(-1);
            AtomicReference<List<String>> targetInitPks = new AtomicReference<>();
            AtomicReference<List<String>> targetInitIndexNames = new AtomicReference<>();
            io.tapdata.entity.aspect.AspectManager am = io.tapdata.entity.utils.InstanceFactory.instance(io.tapdata.entity.aspect.AspectManager.class);
            io.tapdata.entity.aspect.AspectObserver<io.tapdata.aspect.PDKNodeInitAspect> initObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    String nodeId = aspect.getDataProcessorContext().getNode().getId();
                    TapTable initTable = aspect.getDataProcessorContext().getTapTableMap().get(table);
                    if (initTable == null) {
                        return;
                    }
                    if (("src-" + table).equals(nodeId)) {
                        sourcePks.set(initTable.primaryKeys() == null ? List.of() : new ArrayList<>(initTable.primaryKeys()));
                        sourceIndexCount.set(initTable.getIndexList() == null ? 0 : initTable.getIndexList().size());
                    } else if (TaskDtoBuilder.TARGET_NODE_ID.equals(nodeId)) {
                        targetInitPks.set(initTable.primaryKeys() == null ? List.of() : new ArrayList<>(initTable.primaryKeys()));
                        targetInitIndexNames.set(initTable.getIndexList() == null ? List.of()
                                : initTable.getIndexList().stream().map(io.tapdata.entity.schema.TapIndex::getName).toList());
                    }
                }
            };
            am.registerAspectObserver(io.tapdata.aspect.PDKNodeInitAspect.class, 1, initObs);
            cleanup.register(() -> am.unregisterAspectObserver(io.tapdata.aspect.PDKNodeInitAspect.class, initObs));

            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of("src-" + table, List.of(TaskFixture.TableModelSpec.table(
                            table, Stage6CWriteSupport.pgIdCodeNameFields(), List.of(uk, nonUk)))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));

            assertEquals(List.of("id"), sourcePks.get(), "前置条件：源模型 primaryKeys 必须包含 id");
            assertEquals(2, sourceIndexCount.get(), "前置条件：源模型必须同时包含唯一索引 uk_code 与非唯一索引 idx_name");
            assertTrue(targetInitPks.get() == null || targetInitPks.get().isEmpty(),
                    "DataParentNode.handleAppendWrite 应在推演阶段清除 PK");
            assertEquals(List.of("idx_" + table + "_name"), targetInitIndexNames.get(),
                    "DataParentNode.handleAppendWrite 应仅清除唯一索引，非唯一索引在 handleTapTablePrimaryKeys 前仍保留");

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            TapTable tgtTable = cn.getConnectorContext().getTableMap().get(table);
            assertNotNull(tgtTable);

            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'k1', 'v1')");
            pair.sourceJdbc().execute("UPDATE \"" + table + "\" SET name='v2' WHERE id=1");
            pair.sourceJdbc().execute("DELETE FROM \"" + table + "\" WHERE id=1");

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), table, 3L, Duration.ofSeconds(30));
            List<Map<String, Object>> rows = pair.targetJdbc().queryRows(
                    "SELECT id, code, name FROM \"" + table + "\" ORDER BY name");
            assertEquals(3, rows.size());
            assertEquals(List.of("v1", "v2", "v2"),
                    rows.stream().map(r -> String.valueOf(r.get("name"))).toList(),
                    "appendWrite 下 INSERT(v1)、UPDATE(after=v2)、DELETE(before=v2) 均应转为追加 INSERT");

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
        try (CleanupScope cleanup = new CleanupScope()) {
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
            Stage6CWriteSupport.initTaskMetrics(task, h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            Stage6CWriteSupport.setUpdateConditionFields(task, table, List.of("code"));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.pgIdCodeNameFields(), "src-" + table);
            Stage6CWriteSupport.awaitPgSlotsForTask(h.tm(), taskId, Duration.ofSeconds(30));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), table, "code", "K1", Map.of("name", "first"), Duration.ofSeconds(30));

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

            // 强制获取运行中节点，绝不使用 fallback 吞掉缓存分支
            HazelcastTargetPdkBaseNode node = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            assertNotNull(node, "必须定位运行中目标节点以验证 everHandleTapTablePrimaryKeysMap 缓存边界");
            @SuppressWarnings("unchecked")
            Map<String, List<String>> ucMap = (Map<String, List<String>>) ReflectionTestUtils.getField(node, "updateConditionFieldsMap");
            ucMap.put(table, List.of("name"));
            Method m = HazelcastTargetPdkBaseNode.class.getDeclaredMethod("handleTapTablePrimaryKeys", TapTable.class);
            m.setAccessible(true);
            m.invoke(node, runtimeTable);
            assertEquals(List.of("code"), new ArrayList<>(runtimeTable.getLogicPrimaries()),
                    "everHandleTapTablePrimaryKeysMap 缓存命中后不得自动重算为 [name]");
            h.stopCleanly(taskId);
        }
    }

    private static void setupCodeUniqueOnlyTables(EngineFeatureHarness.DbPair pair, String table, boolean includeNewRow) throws Exception {
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT NOT NULL, code VARCHAR(64) UNIQUE NOT NULL, name VARCHAR(128))");
        if (includeNewRow) {
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (2, 'DUP', 'from_src'), (3, 'NEW', 'new_src')");
        } else {
            pair.sourceJdbc().execute("INSERT INTO \"" + table + "\" VALUES (2, 'DUP', 'updated_src')");
        }
        pair.targetJdbc().execute("CREATE TABLE \"" + table + "\" (id INT NOT NULL, code VARCHAR(64) UNIQUE NOT NULL, name VARCHAR(128))");
        pair.targetJdbc().execute("INSERT INTO \"" + table + "\" VALUES (1, 'DUP', 'orig_tgt')");
    }

    private static TaskDto buildCodeUniqueFullTask(
            String taskId,
            String name,
            EngineFeatureHarness.DbPair pair,
            String table,
            String writeStrategy,
            DmlPolicyEnum insertPolicy) {
        TaskDto dto = TaskDtoBuilder.buildFullSyncTask(taskId, name,
                pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
        Stage6CWriteSupport.initTaskMetrics(dto, h);
        TaskDtoBuilder.configureTargetWrite(dto, "keepData", writeStrategy,
                Stage6CWriteSupport.dmlPolicy(insertPolicy, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                false, 1, false);
        return dto;
    }

    private static void submitFullAndPrepareCodeUnique(EngineFeatureHarness.DbPair pair, String table, TaskDto dto) throws Exception {
        String taskId = dto.getId().toHexString();
        TaskFixture.prepareCustom(h.runtime(), dto, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(
                        table, codeUniqueOnlyFields(), List.of(uniqueCodeIndex("uk_" + table + "_code"))))));
        h.runtime().submitTask(dto);
        h.trackTask(taskId);
    }

    private static void submitCodeUniqueCdc(EngineFeatureHarness.DbPair pair, String table, TaskDto dto, String sourceNodeId) throws Exception {
        String taskId = dto.getId().toHexString();
        Stage6CWriteSupport.isolateSourceNodeId(dto, sourceNodeId);
        TaskFixture.prepareCustom(h.runtime(), dto, List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(sourceNodeId, List.of(TaskFixture.TableModelSpec.table(
                        table, codeUniqueOnlyFields(), List.of(uniqueCodeIndex("uk_" + table + "_code"))))));
        h.runtime().submitTask(dto);
        h.trackTask(taskId);
        h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        h.runtime().awaitSyncStage(taskId, "CDC", 120);
    }

    private static Map<String, Object> awaitUniqueConflictErrorEvent(String taskId, String table) {
        return Stage6CWriteSupport.awaitMatchingErrorEvent(h.tm(), taskId, Duration.ofSeconds(15), ev -> {
            String text = String.valueOf(ev);
            return text.contains("10008")
                    && text.contains(table)
                    && text.contains("code_key")
                    && text.contains("Key (code)=(DUP)");
        }, "等待任务 " + taskId + " 上报精确 10008 唯一约束冲突（table=" + table + ", code_key, Key (code)=(DUP)）");
    }

    private static List<Field> codeUniqueOnlyFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", false, 1);
        id.setPrimaryKey(false);
        id.setPrimaryKeyPosition(0);
        Field code = TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2);
        code.setPrimaryKey(false);
        code.setPrimaryKeyPosition(0);
        Field name = TaskFixture.field("name", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
        return Arrays.asList(id, code, name);
    }

    private static TableIndex uniqueCodeIndex(String name) {
        TableIndex uk = new TableIndex();
        uk.setIndexName(name);
        uk.setUnique(true);
        TableIndexColumn col = new TableIndexColumn();
        col.setColumnName("code");
        col.setColumnPosition(1);
        col.setColumnIsAsc(true);
        uk.setColumns(List.of(col));
        return uk;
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
