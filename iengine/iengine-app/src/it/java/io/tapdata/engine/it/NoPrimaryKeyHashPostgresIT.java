package io.tapdata.engine.it;

import com.tapdata.entity.SyncStage;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.exception.NoPrimaryKeyException;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.NoPrimaryKeySyncMode;
import com.tapdata.tm.commons.util.NoPrimaryKeyVirtualField;
import com.tapdata.tm.error.NoPrimaryKeyVirtualFieldExCode_42;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.filter.FilterUtil;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-07.4 无主键表 _no_pk_hash 同步全链路与边界校验（PostgreSQL 真库）")
class NoPrimaryKeyHashPostgresIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.open();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-04-09 无主键表 _no_pk_hash 同步基础（sync 与 migrate 全量+增量同记录多次变更）")
    void eng04_09_noPkHashSyncAndMigrateFullAndCdcMultipleChanges() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_base");
        String syncTbl = pair.table() + "_sync";
        String migTbl = pair.table() + "_mig";
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());

        String syncTaskId = harness.newObjectIdHex();
        String migTaskId = harness.newObjectIdHex();
        String syncSrcNode = "nopk-sync-src-" + syncTaskId.substring(16);
        String migSrcNode = "nopk-mig-src-" + migTaskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), syncTbl, migTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), syncTbl, migTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), syncTaskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), migTaskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(syncTaskId));
        cleanup.register(() -> harness.stopIfRunning(migTaskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + syncTbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + syncTbl + "\" REPLICA IDENTITY FULL");
            pair.sourceJdbc().execute("INSERT INTO \"" + syncTbl + "\" (code, val) VALUES ('c1', 'v1')");

            pair.sourceJdbc().execute("CREATE TABLE \"" + migTbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + migTbl + "\" REPLICA IDENTITY FULL");
            pair.sourceJdbc().execute("INSERT INTO \"" + migTbl + "\" (code, val) VALUES ('m1', 'v1')");

            TaskDto syncTask = TaskDtoBuilder.buildTableSyncTask(
                    syncTaskId, "it-eng0409-sync", pair.sourceSpec().id, syncTbl, pair.targetSpec().id, syncTbl,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            TaskDtoBuilder.configureTargetWrite(
                    syncTask, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(syncTask, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(syncTask, syncSrcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), syncTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(syncSrcNode, List.of(TaskFixture.TableModelSpec.table(syncTbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(syncTaskId);
            Stage6DEoSupport.stampTaskForMetrics(syncTask);
            harness.runtime().submitTask(syncTask);
            harness.runtime().awaitTaskStatus(syncTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(syncTaskId, "CDC", 90);

            TaskDto migTask = TaskDtoBuilder.buildMigrateTask(
                    migTaskId, "it-eng0409-mig", pair.sourceSpec().id, pair.targetSpec().id, List.of(migTbl));
            TaskDtoBuilder.configureTargetWrite(
                    migTask, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(migTask, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(migTask, migSrcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), migTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(migSrcNode, List.of(TaskFixture.TableModelSpec.table(migTbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(migTaskId);
            Stage6DEoSupport.stampTaskForMetrics(migTask);
            harness.runtime().submitTask(migTask);
            harness.runtime().awaitTaskStatus(migTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(migTaskId, "CDC", 90);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), syncTbl, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), migTbl, 1L, Duration.ofSeconds(45));

            Map<String, Object> syncInit = Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, syncTbl, "code").get(0);
            Map<String, Object> migInit = Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, migTbl, "code").get(0);
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(String.valueOf(syncInit.get(NoPrimaryKeyVirtualField.FIELD_NAME))).matches());
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(String.valueOf(migInit.get(NoPrimaryKeyVirtualField.FIELD_NAME))).matches());

            // 增量同行多次 U/U/D，验证不重行
            pair.sourceJdbc().executeUpdate("UPDATE \"" + syncTbl + "\" SET val = 'v2' WHERE code = 'c1'");
            pair.sourceJdbc().executeUpdate("UPDATE \"" + syncTbl + "\" SET val = 'v3' WHERE code = 'c1'");
            pair.sourceJdbc().executeUpdate("UPDATE \"" + migTbl + "\" SET val = 'v2' WHERE code = 'm1'");
            pair.sourceJdbc().executeUpdate("UPDATE \"" + migTbl + "\" SET val = 'v3' WHERE code = 'm1'");

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), syncTbl, "code", "c1", Map.of("val", "v3"), Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), migTbl, "code", "m1", Map.of("val", "v3"), Duration.ofSeconds(45));
            assertEquals(1L, pair.targetJdbc().count(syncTbl), "sync 同行多次更新不得产生重复行");
            assertEquals(1L, pair.targetJdbc().count(migTbl), "migrate 同行多次更新不得产生重复行");

            pair.sourceJdbc().executeUpdate("DELETE FROM \"" + syncTbl + "\" WHERE code = 'c1'");
            pair.sourceJdbc().executeUpdate("DELETE FROM \"" + migTbl + "\" WHERE code = 'm1'");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), syncTbl, 0L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), migTbl, 0L, Duration.ofSeconds(45));

            harness.stopCleanly(syncTaskId);
            harness.stopCleanly(migTaskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-04-10 无主键表 _no_pk_hash 叠加 UDF/JS 与表改名全链路一致")
    void eng04_10_noPkHashWithJsAndTableRenameFullChain() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_js");
        String srcTbl = pair.table();
        String tgtTbl = pair.table() + "_renamed";
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());

        String taskId = harness.newObjectIdHex();
        String srcNode = "nopk-js-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), tgtTbl, srcTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), srcTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + srcTbl + "\" REPLICA IDENTITY FULL");
            pair.sourceJdbc().execute("INSERT INTO \"" + srcTbl + "\" (code, val) VALUES ('k1', 'init')");

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            taskId, "it-eng0410-js-rename",
                            pair.sourceSpec().id, srcTbl, pair.targetSpec().id, tgtTbl)
                    .addStandardJs("js-node", "record.val = record.val + '_js'; return record;")
                    .build();
            TaskDtoBuilder.configureTargetWrite(
                    task, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(srcTbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(taskId);
            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTbl, "code", "k1", Map.of("val", "init_js"), Duration.ofSeconds(45));
            String hashAfterInit = String.valueOf(Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, tgtTbl, "code")
                    .get(0).get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(hashAfterInit).matches());

            // 增量多次修改 + 删除，依赖源端计算的 _no_pk_hash 匹配经 JS 修改后的目标行
            pair.sourceJdbc().executeUpdate("UPDATE \"" + srcTbl + "\" SET val = 'step2' WHERE code = 'k1'");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tgtTbl, "code", "k1", Map.of("val", "step2_js"), Duration.ofSeconds(45));
            assertEquals(1L, pair.targetJdbc().count(tgtTbl));

            pair.sourceJdbc().executeUpdate("DELETE FROM \"" + srcTbl + "\" WHERE code = 'k1'");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtTbl, 0L, Duration.ofSeconds(45));

            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-01 DAG 含 MergeTableNode 或 JoinProcessorNode 时自动禁用 _no_pk_hash")
    void eng07_4_01_mergeOrJoinNodeDisablesNoPkHash() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_dis");
        String tbl = pair.table();
        String subTbl = pair.table() + "_sub";
        String tgtTbl = pair.table() + "_merged";
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());

        String taskId = harness.newObjectIdHex();
        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), tgtTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), tbl, subTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            // 1. 普通 ADD_HASH DAG -> isEnable == true
            TableNode s = Stage6DEoSupport.tableNode("s", pair.sourceSpec().id, tbl);
            TableNode t = Stage6DEoSupport.tableNode("t", pair.targetSpec().id, tbl);
            t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            DAG enabledDag = DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));
            assertTrue(NoPrimaryKeyVirtualField.isEnable(enabledDag.getNode("t").getGraph()));

            // 2. 含 MergeTableNode -> isEnable == false & 输出模型/事件零注入
            MergeTableNode mergeNode = new MergeTableNode();
            mergeNode.setId("m");
            mergeNode.setName("m");
            TableNode tMerge = Stage6DEoSupport.tableNode("tm", pair.targetSpec().id, tbl);
            tMerge.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            DAG mergeDag = DAG.build(new Dag(List.of(new Edge("s", "m"), new Edge("m", "tm")), List.of(s, mergeNode, tMerge)));
            assertFalse(NoPrimaryKeyVirtualField.isEnable(mergeDag.getNode("tm").getGraph()));

            Schema mergeSchema = buildNoPkSchema(tbl);
            NoPrimaryKeyVirtualField.addVirtualField(mergeSchema, mergeDag.getNode("tm"));
            assertTrue(mergeSchema.getFields().stream().noneMatch(f -> NoPrimaryKeyVirtualField.FIELD_NAME.equals(f.getFieldName())));

            NoPrimaryKeyVirtualField mergeHelper = new NoPrimaryKeyVirtualField();
            mergeHelper.init(mergeDag.getNode("tm").getGraph());
            TapTable noPkTapTable = buildNoPkTapTable(tbl);
            mergeHelper.add(noPkTapTable);
            TapInsertRecordEvent mergeEv = TapInsertRecordEvent.create().table(tbl).after(new LinkedHashMap<>(Map.of("code", "a", "val", "1")));
            assertTrue(mergeHelper.addHashValue(mergeEv));
            assertFalse(mergeEv.getAfter().containsKey(NoPrimaryKeyVirtualField.FIELD_NAME));

            // 3. 含 JoinProcessorNode -> isEnable == false & 输出模型/事件零注入
            JoinProcessorNode joinNode = new JoinProcessorNode();
            joinNode.setId("j");
            joinNode.setName("j");
            TableNode tJoin = Stage6DEoSupport.tableNode("tj", pair.targetSpec().id, tbl);
            tJoin.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            DAG joinDag = DAG.build(new Dag(List.of(new Edge("s", "j"), new Edge("j", "tj")), List.of(s, joinNode, tJoin)));
            assertFalse(NoPrimaryKeyVirtualField.isEnable(joinDag.getNode("tj").getGraph()));

            Schema joinSchema = buildNoPkSchema(tbl);
            NoPrimaryKeyVirtualField.addVirtualField(joinSchema, joinDag.getNode("tj"));
            assertTrue(joinSchema.getFields().stream().noneMatch(f -> NoPrimaryKeyVirtualField.FIELD_NAME.equals(f.getFieldName())));

            NoPrimaryKeyVirtualField joinHelper = new NoPrimaryKeyVirtualField();
            joinHelper.init(joinDag.getNode("tj").getGraph());
            joinHelper.add(noPkTapTable);
            TapInsertRecordEvent joinEv = TapInsertRecordEvent.create().table(tbl).after(new LinkedHashMap<>(Map.of("code", "j1", "val", "1")));
            assertTrue(joinHelper.addHashValue(joinEv));
            assertFalse(joinEv.getAfter().containsKey(NoPrimaryKeyVirtualField.FIELD_NAME), "JoinProcessorNode DAG 下 DML 事件严禁注入 _no_pk_hash");

            // 4. PG 真库端到端 MergeTableNode + ADD_HASH（MergeTableNode 拒收无主键表抛 16006，此处以主键主子表佐证运行期禁用 _no_pk_hash）
            pair.sourceJdbc().execute("CREATE TABLE \"" + tbl + "\" (code VARCHAR(64) PRIMARY KEY, val VARCHAR(128))");
            pair.sourceJdbc().execute("CREATE TABLE \"" + subTbl + "\" (sub_id INT PRIMARY KEY, code VARCHAR(64), extra VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tbl + "\" VALUES ('c1', 'v1')");
            pair.sourceJdbc().execute("INSERT INTO \"" + subTbl + "\" VALUES (1, 'c1', 'e1')");

            TaskDto mergeTask = TaskDtoBuilder.buildMergeTask(
                    taskId, "it-eng07401-merge",
                    pair.sourceSpec().id, tbl, pair.sourceSpec().id, subTbl,
                    pair.targetSpec().id, tgtTbl, "code", "code", "sub", false);
            TaskDtoBuilder.configureNoPkSyncMode(mergeTask, NoPrimaryKeySyncMode.ADD_HASH.name());
            Field mainCode = TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", true, 1);
            mainCode.setPrimaryKeyPosition(1);
            Field mainVal = TaskFixture.field("val", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 2);
            Field subId = TaskFixture.field("sub_id", "integer", "{\"type\":8}", true, 1);
            subId.setPrimaryKeyPosition(1);
            subId.setIsNullable(true);
            Field subCode = TaskFixture.field("code", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2);
            subCode.setIsNullable(true);
            Field subExtra = TaskFixture.field("extra", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 3);
            subExtra.setIsNullable(true);
            TaskFixture.prepareCustom(harness.runtime(), mergeTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(
                            "merge-main-src", List.of(TaskFixture.TableModelSpec.table(tbl, List.of(mainCode, mainVal))),
                            "merge-sub-src", List.of(TaskFixture.TableModelSpec.table(subTbl, List.of(subId, subCode, subExtra)))
                    ));
            harness.trackTask(taskId);
            Stage6DEoSupport.stampTaskForMetrics(mergeTask);
            harness.runtime().submitTask(mergeTask);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtTbl, 1L, Duration.ofSeconds(45));
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), tgtTbl, NoPrimaryKeyVirtualField.FIELD_NAME);
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-02 有主键表或唯一索引表自动跳过 _no_pk_hash 虚拟列注入")
    void eng07_4_02_pkOrUniqueIndexTableSkipsNoPkHash() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_mix");
        String noPkTbl = pair.table() + "_nopk";
        String pkTbl = pair.table() + "_pk";
        String uniqTbl = pair.table() + "_uniq";
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "nopk-mix-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), noPkTbl, pkTbl, uniqTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), noPkTbl, pkTbl, uniqTbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + noPkTbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + noPkTbl + "\" VALUES ('n1', 'v1')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + pkTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().execute("INSERT INTO \"" + pkTbl + "\" VALUES (1, 'p1')");
            pair.sourceJdbc().execute("CREATE TABLE \"" + uniqTbl + "\" (uk VARCHAR(64) NOT NULL, label VARCHAR(64))");
            pair.sourceJdbc().execute("CREATE UNIQUE INDEX \"uidx_" + uniqTbl + "\" ON \"" + uniqTbl + "\" (uk)");
            pair.sourceJdbc().execute("INSERT INTO \"" + uniqTbl + "\" VALUES ('u1', 'l1')");

            // 校验 NoPrimaryKeyVirtualField#init 与 add 对唯一索引表的跳过
            TableNode s = Stage6DEoSupport.tableNode("s", pair.sourceSpec().id, noPkTbl);
            TableNode t = Stage6DEoSupport.tableNode("t", pair.targetSpec().id, noPkTbl);
            t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            DAG dag = DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));
            NoPrimaryKeyVirtualField helper = new NoPrimaryKeyVirtualField();
            helper.init(dag.getNode("t").getGraph());
            TapTable uniqTap = new TapTable(uniqTbl);
            uniqTap.add(new TapField("uk", "VARCHAR").tapType(new TapString(64L, false)));
            uniqTap.add(new TapField("label", "VARCHAR").tapType(new TapString(64L, false)));
            uniqTap.add(new TapIndex().unique(true).indexField(new TapIndexField().name("uk").fieldAsc(true)));
            helper.add(uniqTap);
            TapInsertRecordEvent uniqEv = TapInsertRecordEvent.create().table(uniqTbl).after(new LinkedHashMap<>(Map.of("uk", "u1", "label", "l1")));
            helper.addHashValue(uniqEv);
            assertFalse(uniqEv.getAfter().containsKey(NoPrimaryKeyVirtualField.FIELD_NAME));

            TapTable pkTap = new TapTable(pkTbl);
            pkTap.add(new TapField("id", "INT").tapType(new io.tapdata.entity.schema.type.TapNumber()).primaryKeyPos(1));
            pkTap.add(new TapField("name", "VARCHAR").tapType(new TapString(64L, false)));
            helper.add(pkTap);
            TapInsertRecordEvent pkEv = TapInsertRecordEvent.create().table(pkTbl).after(new LinkedHashMap<>(Map.of("id", 1, "name", "p1")));
            helper.addHashValue(pkEv);
            assertFalse(pkEv.getAfter().containsKey(NoPrimaryKeyVirtualField.FIELD_NAME), "主键表 DML 事件严禁注入 _no_pk_hash");

            // PG 混合库级 migrate 任务端到端验证
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskId, "it-eng07402-mix", pair.sourceSpec().id, pair.targetSpec().id,
                    List.of(noPkTbl, pkTbl, uniqTbl));
            TaskDtoBuilder.configureTargetWrite(
                    task, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);

            Field ukField = TaskFixture.field("uk", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 1);
            ukField.setUnique(true);
            Field labelField = TaskFixture.field("label", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 2);
            com.tapdata.tm.commons.schema.TableIndexColumn ukCol = new com.tapdata.tm.commons.schema.TableIndexColumn();
            ukCol.setColumnName("uk");
            ukCol.setColumnPosition(1);
            ukCol.setColumnIsAsc(true);
            com.tapdata.tm.commons.schema.TableIndex uniqIdx = new com.tapdata.tm.commons.schema.TableIndex();
            uniqIdx.setIndexName("uidx_" + uniqTbl);
            uniqIdx.setUnique(true);
            uniqIdx.setColumns(List.of(ukCol));
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(
                            TaskFixture.TableModelSpec.table(noPkTbl, Stage6DEoSupport.pgNoPkFields()),
                            TaskFixture.TableModelSpec.table(pkTbl, Stage6DEoSupport.pgIntPkFields()),
                            TaskFixture.TableModelSpec.table(uniqTbl, List.of(ukField, labelField), List.of(uniqIdx))
                    )));
            harness.trackTask(taskId);
            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), noPkTbl, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), pkTbl, 1L, Duration.ofSeconds(45));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), uniqTbl, 1L, Duration.ofSeconds(45));

            assertTrue(pair.targetJdbc().columnTypes(noPkTbl).containsKey(NoPrimaryKeyVirtualField.FIELD_NAME),
                    "无主键无唯一索引表必须注入 _no_pk_hash");
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), pkTbl, NoPrimaryKeyVirtualField.FIELD_NAME);
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), uniqTbl, NoPrimaryKeyVirtualField.FIELD_NAME);
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-03 自定义非 _no_pk_hash 的 updateConditionFields / FieldMap 时不注入虚拟列")
    void eng07_4_03_customUpdateConditionFieldsSuppressesVirtualColumn() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_cond");
        String tbl = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "nopk-cond-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            // 1. TableNode updateConditionFields=[biz_key] -> 不添加
            TableNode s = Stage6DEoSupport.tableNode("s", pair.sourceSpec().id, tbl);
            TableNode t = Stage6DEoSupport.tableNode("t", pair.targetSpec().id, tbl);
            t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            t.setUpdateConditionFields(List.of("biz_key"));
            DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));
            Schema tblSchema = buildBizKeySchema(tbl);
            NoPrimaryKeyVirtualField.addVirtualField(tblSchema, t);
            assertTrue(tblSchema.getFields().stream().noneMatch(f -> NoPrimaryKeyVirtualField.FIELD_NAME.equalsIgnoreCase(f.getFieldName())));

            // 包含 _NO_PK_HASH（大小写不敏感）-> 添加
            t.setUpdateConditionFields(List.of("_NO_PK_HASH"));
            NoPrimaryKeyVirtualField.addVirtualField(tblSchema, t);
            assertTrue(tblSchema.getFields().stream().anyMatch(f -> NoPrimaryKeyVirtualField.FIELD_NAME.equals(f.getFieldName())));

            // 2. DatabaseNode updateConditionFieldMap
            DatabaseNode ds = Stage6DEoSupport.databaseNode("ds", pair.sourceSpec().id, List.of(tbl));
            DatabaseNode dt = Stage6DEoSupport.databaseNode("dt", pair.targetSpec().id, List.of(tbl));
            dt.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            dt.setUpdateConditionFieldMap(Map.of(tbl, List.of("biz_key")));
            DAG.build(new Dag(List.of(new Edge("ds", "dt")), List.of(ds, dt)));
            Schema dbSchema = buildBizKeySchema(tbl);
            NoPrimaryKeyVirtualField.addVirtualField(dbSchema, dt);
            assertTrue(dbSchema.getFields().stream().noneMatch(f -> NoPrimaryKeyVirtualField.FIELD_NAME.equalsIgnoreCase(f.getFieldName())));

            dt.setUpdateConditionFieldMap(Collections.emptyMap());
            NoPrimaryKeyVirtualField.addVirtualField(dbSchema, dt);
            assertTrue(dbSchema.getFields().stream().anyMatch(f -> NoPrimaryKeyVirtualField.FIELD_NAME.equals(f.getFieldName())));

            // 3. PG 真库端到端：TableNode updateConditionFields=[code] + ADD_HASH 不建 _no_pk_hash 列
            pair.sourceJdbc().execute("CREATE TABLE \"" + tbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tbl + "\" VALUES ('b1', 'v1')");
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng07403-cond", pair.sourceSpec().id, tbl, pair.targetSpec().id, tbl,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            TaskDtoBuilder.configureTargetWrite(
                    task, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            ((TableNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID)).setUpdateConditionFields(List.of("code"));
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(tbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(taskId);
            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 1L, Duration.ofSeconds(45));
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), tbl, NoPrimaryKeyVirtualField.FIELD_NAME);
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-04 _no_pk_hash 虚拟列规格定义与目标 logicPrimaries 自动绑定验证")
    void eng07_4_04_virtualFieldSpecAndLogicPrimariesBinding() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_spec");
        String tbl = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "nopk-spec-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            // 1. 验证虚拟列元信息规格
            TableNode s = Stage6DEoSupport.tableNode("s", pair.sourceSpec().id, tbl);
            TableNode t = Stage6DEoSupport.tableNode("t", pair.targetSpec().id, tbl);
            t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));
            Schema schema = buildNoPkSchema(tbl);
            NoPrimaryKeyVirtualField.addVirtualField(schema, t);
            Field vf = schema.getFields().stream()
                    .filter(f -> NoPrimaryKeyVirtualField.FIELD_NAME.equals(f.getFieldName()))
                    .findFirst().orElse(null);
            assertNotNull(vf);
            assertEquals(32, vf.getColumnSize());
            assertEquals(Boolean.TRUE, vf.getIsNullable());
            assertEquals(Boolean.FALSE, vf.getPrimaryKey());
            assertEquals(Field.SOURCE_VIRTUAL_HASH, vf.getCreateSource());
            assertEquals(Field.SOURCE_VIRTUAL_HASH, vf.getSource());
            TapString expectedTapType = InstanceFactory.instance(JsonParser.class).fromJson(vf.getTapType(), TapString.class);
            assertEquals(32L, expectedTapType.getBytes());
            assertFalse(Boolean.TRUE.equals(expectedTapType.getFixed()));

            // 2. 验证 HazelcastTargetPdkBaseNode#handleTapTablePrimaryKeys 自动设置 logicPrimaries=[_no_pk_hash]
            TapTable tapTable = buildNoPkTapTable(tbl);
            TapField hashTapField = new TapField(NoPrimaryKeyVirtualField.FIELD_NAME, "STRING")
                    .tapType(new TapString(32L, false)).nullable(true);
            hashTapField.setCreateSource(Field.SOURCE_VIRTUAL_HASH);
            tapTable.add(hashTapField);
            assertTrue(tapTable.primaryKeys(true).isEmpty());

            TaskDto stubTask = new TaskDto();
            stubTask.setId(new ObjectId(taskId));
            stubTask.setName("it-spec");
            stubTask.setSyncType(TaskDto.SYNC_TYPE_SYNC);
            stubTask.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            DataProcessorContext ctx = DataProcessorContext.newBuilder()
                    .withTaskDto(stubTask).withNode(t).withTapTableMap(TapTableMap.create(t.getId())).build();
            HazelcastTargetPdkDataNode targetNode = new HazelcastTargetPdkDataNode(ctx);
            ReflectionTestUtils.setField(targetNode, "obsLogger", mock(ObsLogger.class));
            ReflectionTestUtils.setField(targetNode, "writeStrategy", MergeTableProperties.MergeType.updateOrInsert.name());
            ReflectionTestUtils.setField(targetNode, "updateConditionFieldsMap", new HashMap<String, List<String>>());
            ReflectionTestUtils.setField(targetNode, "everHandleTapTablePrimaryKeysMap", new ConcurrentHashMap<String, Boolean>());
            ReflectionTestUtils.invokeMethod(targetNode, "handleTapTablePrimaryKeys", tapTable);
            assertEquals(Set.of(NoPrimaryKeyVirtualField.FIELD_NAME), Set.copyOf(tapTable.primaryKeys(true)));

            // 3. PG 物理表实证列与 32 位小写 MD5 值
            pair.sourceJdbc().execute("CREATE TABLE \"" + tbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tbl + "\" VALUES ('spec1', 'v1')");
            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng07404-spec", pair.sourceSpec().id, tbl, pair.targetSpec().id, tbl,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            TaskDtoBuilder.configureTargetWrite(
                    task, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(tbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(taskId);
            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 1L, Duration.ofSeconds(45));

            Map<String, Object> row = Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, tbl, "code").get(0);
            String hash = String.valueOf(row.get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(hash).matches(), "实际哈希=" + hash);
            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-05 null/空串/数组/嵌套对象字段的 MD5 稳定性与 null vs 空串哈希碰撞风险边界")
    void eng07_4_05_complexTypesStabilityAndNullEmptyStringCollision() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_hash_edge");
        String tbl = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "nopk-edge-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            // 1. 复杂类型（null、""、byte[]、Collection、Map）往返稳定性 + ("a", null) vs ("a", "") 碰撞实证
            TableNode s = Stage6DEoSupport.tableNode("s", pair.sourceSpec().id, tbl);
            TableNode t = Stage6DEoSupport.tableNode("t", pair.targetSpec().id, tbl);
            t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
            DAG dag = DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));
            NoPrimaryKeyVirtualField helper = new NoPrimaryKeyVirtualField();
            helper.init(dag.getNode("t").getGraph());
            TapTable complexTable = new TapTable(tbl);
            for (String col : List.of("k", "v", "raw", "arr", "obj")) {
                complexTable.add(new TapField(col, "STRING").tapType(new TapString(255L, false)));
            }
            helper.add(complexTable);

            Map<String, Object> row1 = new LinkedHashMap<>();
            row1.put("k", "a");
            row1.put("v", null);
            row1.put("raw", "abc".getBytes(StandardCharsets.UTF_8));
            row1.put("arr", Arrays.asList("x", "y"));
            row1.put("obj", new LinkedHashMap<>(Map.of("p", 1)));
            TapInsertRecordEvent evNull = TapInsertRecordEvent.create().table(tbl).after(new LinkedHashMap<>(row1));
            helper.addHashValue(evNull);

            Map<String, Object> row2 = new LinkedHashMap<>(row1);
            row2.put("v", "");
            TapInsertRecordEvent evEmpty = TapInsertRecordEvent.create().table(tbl).after(new LinkedHashMap<>(row2));
            helper.addHashValue(evEmpty);

            String hNull = String.valueOf(evNull.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME));
            String hEmpty = String.valueOf(evEmpty.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(hNull).matches());
            assertEquals(hNull, hEmpty, "toBytes 将 null 与空串都编码为空 byte[0]，导致碰撞产生相同 MD5");

            // 同内容再次计算稳定性一致
            TapInsertRecordEvent evNull2 = TapInsertRecordEvent.create().table(tbl).after(new LinkedHashMap<>(row1));
            helper.addHashValue(evNull2);
            assertEquals(hNull, String.valueOf(evNull2.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME)));

            // 2. PG 真库复杂类型（BYTEA / TEXT[] / JSONB / null / ""）updateOrInsert + ADD_HASH 全量 + CDC UPDATE/DELETE 往返与 ('a', NULL) vs ('a', '') 碰撞实证
            String complexTbl = tbl + "_cplx";
            String cplxTaskId = harness.newObjectIdHex();
            String cplxSrcNode = "nopk-cplx-src-" + cplxTaskId.substring(16);
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), complexTbl));
            cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), complexTbl));
            cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                    pair.sourceJdbc(), harness.tm(), cplxTaskId, srcUrl, srcUser, srcPwd));
            cleanup.register(() -> harness.stopIfRunning(cplxTaskId));

            // 碰撞对照表（appendWrite 保留两行以比对相同 _no_pk_hash）
            pair.sourceJdbc().execute("CREATE TABLE \"" + tbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("INSERT INTO \"" + tbl + "\" (code, val) VALUES ('a', NULL), ('a', '')");
            TaskDto task = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng07405-coll", pair.sourceSpec().id, tbl, pair.targetSpec().id, tbl,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC));
            TaskDtoBuilder.configureTargetWrite(
                    task, null, MergeTableProperties.MergeType.appendWrite.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(tbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 2L, Duration.ofSeconds(45));

            List<Map<String, Object>> rows = Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, tbl, "val NULLS FIRST");
            assertEquals(2, rows.size());
            assertEquals(rows.get(0).get(NoPrimaryKeyVirtualField.FIELD_NAME),
                    rows.get(1).get(NoPrimaryKeyVirtualField.FIELD_NAME),
                    "PG 实表 ('a', null) 与 ('a', '') 产生完全相同的 _no_pk_hash");
            harness.stopCleanly(taskId);

            // 复杂类型表（updateOrInsert + ADD_HASH）全量 + CDC UPDATE/DELETE 往返稳定性
            // 源表使用真实 BYTEA / TEXT[] / JSONB；目标表 arr_col 预建为 JSONB 以规避 postgres-connector-2.12.0 将 TapArray 序列化为 JSON 字符串写 text[] 报错
            pair.sourceJdbc().execute("CREATE TABLE \"" + complexTbl + "\" (code VARCHAR(64), val VARCHAR(128), bin_col BYTEA, arr_col TEXT[], doc_col JSONB)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + complexTbl + "\" REPLICA IDENTITY FULL");
            pair.sourceJdbc().execute("INSERT INTO \"" + complexTbl + "\" (code, val, bin_col, arr_col, doc_col) VALUES "
                    + "('cx1', 'v1', E'\\\\x616263', ARRAY['x','y'], '{\"p\":1}'::jsonb)");
            pair.targetJdbc().execute("CREATE TABLE \"" + complexTbl + "\" (code VARCHAR(64), val VARCHAR(128), bin_col BYTEA, arr_col JSONB, doc_col JSONB, \""
                    + NoPrimaryKeyVirtualField.FIELD_NAME + "\" VARCHAR(32))");

            JsonParser jp = InstanceFactory.instance(JsonParser.class);
            List<Field> complexFields = List.of(
                    TaskFixture.field("code", "character varying(64)", jp.toJson(new TapString(64L, false)), false, 1),
                    TaskFixture.field("val", "character varying(128)", jp.toJson(new TapString(128L, false)), false, 2),
                    TaskFixture.field("bin_col", "bytea", jp.toJson(new io.tapdata.entity.schema.type.TapBinary().bytes(65535L)), false, 3),
                    TaskFixture.field("arr_col", "text[]", jp.toJson(new io.tapdata.entity.schema.type.TapArray()), false, 4),
                    TaskFixture.field("doc_col", "jsonb", jp.toJson(new io.tapdata.entity.schema.type.TapMap()), false, 5)
            );
            TaskDto cplxTask = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildTableSyncTask(
                    cplxTaskId, "it-eng07405-cplx", pair.sourceSpec().id, complexTbl, pair.targetSpec().id, complexTbl,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC));
            TaskDtoBuilder.configureTargetWrite(
                    cplxTask, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(cplxTask, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(cplxTask, cplxSrcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), cplxTask, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(cplxSrcNode, List.of(TaskFixture.TableModelSpec.table(complexTbl, complexFields))));
            harness.trackTask(cplxTaskId);
            harness.runtime().submitTask(cplxTask);
            harness.runtime().awaitTaskStatus(cplxTaskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(cplxTaskId, "CDC", 90);
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), complexTbl, 1L, Duration.ofSeconds(45));

            String cplxInitHash = String.valueOf(Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, complexTbl, "code")
                    .get(0).get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(cplxInitHash).matches());

            // CDC 态对同结构复杂类型行（BYTEA / TEXT[] / JSONB）执行 INSERT -> UPDATE(v2) -> UPDATE(v1) -> DELETE 往返一致性校验
            pair.sourceJdbc().execute("INSERT INTO \"" + complexTbl + "\" (code, val, bin_col, arr_col, doc_col) VALUES "
                    + "('cx2', 'v1', E'\\\\x616263', ARRAY['x','y'], '{\"p\":1}'::jsonb)");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), complexTbl, "code", "cx2", Map.of("val", "v1"), Duration.ofSeconds(45));
            String cx2HashV1 = String.valueOf(pair.targetJdbc().queryRowByPk(complexTbl, "code", "cx2")
                    .get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(cx2HashV1).matches());

            pair.sourceJdbc().execute("UPDATE \"" + complexTbl + "\" SET val = 'v2' WHERE code = 'cx2'");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), complexTbl, "code", "cx2", Map.of("val", "v2"), Duration.ofSeconds(45));
            assertEquals(2L, pair.targetJdbc().count(complexTbl), "复杂类型 CDC UPDATE 必须原地匹配不重行");

            pair.sourceJdbc().execute("UPDATE \"" + complexTbl + "\" SET val = 'v1' WHERE code = 'cx2'");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), complexTbl, "code", "cx2", Map.of("val", "v1"), Duration.ofSeconds(45));
            String cx2RoundTripHash = String.valueOf(pair.targetJdbc().queryRowByPk(complexTbl, "code", "cx2")
                    .get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertEquals(cx2HashV1, cx2RoundTripHash, "复杂类型（BYTEA/TEXT[]/JSONB）CDC 往返同一行哈希必须保持完全一致");

            pair.sourceJdbc().execute("DELETE FROM \"" + complexTbl + "\" WHERE code = 'cx2'");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), complexTbl, 1L, Duration.ofSeconds(45));
            harness.stopCleanly(cplxTaskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-06 CDC UPDATE/DELETE 缺失哈希源列抛 42003 并经源端包装为 42001")
    void eng07_4_06_missingHashKeysThrow42003WrappedAs42001InSourceNode() {
        String tbl = "nopk_miss_" + harness.newObjectIdHex().substring(16);
        TableNode s = Stage6DEoSupport.tableNode("s", harness.newObjectIdHex(), tbl);
        TableNode t = Stage6DEoSupport.tableNode("t", harness.newObjectIdHex(), tbl);
        t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
        DAG dag = DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));

        NoPrimaryKeyVirtualField helper = new NoPrimaryKeyVirtualField();
        helper.init(dag.getNode("t").getGraph());
        helper.add(buildNoPkTapTable(tbl));

        // 1. UPDATE before 缺 val 列 -> 42003 被 NoPrimaryKeyVirtualField:322 包装进 NoPrimaryKeyException
        TapUpdateRecordEvent updMissingBefore = TapUpdateRecordEvent.create().table(tbl)
                .before(new LinkedHashMap<>(Map.of("code", "c1")))
                .after(new LinkedHashMap<>(Map.of("code", "c1", "val", "v2")));
        NoPrimaryKeyException npkEx1 = assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(updMissingBefore));
        TapCodeException inner1 = assertInstanceOf(TapCodeException.class, npkEx1.getCause());
        assertEquals(NoPrimaryKeyVirtualFieldExCode_42.HASH_KEYS_INCOMPLETE, inner1.getCode());
        assertEquals("42003", inner1.getCode());
        assertTrue(Arrays.asList(inner1.getDynamicDescriptionParameters()).contains("val"));

        // 2. UPDATE after 缺 val 列
        TapUpdateRecordEvent updMissingAfter = TapUpdateRecordEvent.create().table(tbl)
                .before(new LinkedHashMap<>(Map.of("code", "c1", "val", "v1")))
                .after(new LinkedHashMap<>(Map.of("code", "c1")));
        NoPrimaryKeyException npkEx2 = assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(updMissingAfter));
        TapCodeException inner2 = assertInstanceOf(TapCodeException.class, npkEx2.getCause());
        assertEquals("42003", inner2.getCode());
        assertTrue(Arrays.asList(inner2.getDynamicDescriptionParameters()).contains("val"));

        // 3. DELETE before 缺 val 列
        TapDeleteRecordEvent delMissing = TapDeleteRecordEvent.create().table(tbl)
                .before(new LinkedHashMap<>(Map.of("code", "c1")));
        NoPrimaryKeyException npkEx3 = assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(delMissing));
        TapCodeException inner3 = assertInstanceOf(TapCodeException.class, npkEx3.getCause());
        assertEquals("42003", inner3.getCode());
        assertTrue(Arrays.asList(inner3.getDynamicDescriptionParameters()).contains("val"));

        // 4. 经真实 HazelcastSourcePdkDataNode#wrapSingleTapdataEvent 包装为 42001 (GENERATE_HASH_KEY_FAILED)
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("it-42001");
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        task.setDag(dag);
        DataProcessorContext ctx = DataProcessorContext.newBuilder()
                .withTaskDto(task).withNode(s).withTapTableMap(TapTableMap.create(s.getId())).build();
        HazelcastSourcePdkDataNode srcNode = new HazelcastSourcePdkDataNode(ctx);
        ReflectionTestUtils.setField(srcNode, "obsLogger", mock(ObsLogger.class));
        ReflectionTestUtils.setField(srcNode, "noPrimaryKeyVirtualField", helper);
        delMissing.setReferenceTime(System.currentTimeMillis());

        TapCodeException outer = assertThrows(TapCodeException.class,
                () -> ReflectionTestUtils.invokeMethod(srcNode, "wrapSingleTapdataEvent", delMissing, SyncStage.CDC, new HashMap<>(), false));
        assertEquals(NoPrimaryKeyVirtualFieldExCode_42.GENERATE_HASH_KEY_FAILED, outer.getCode());
        assertEquals("42001", outer.getCode());
        assertInstanceOf(NoPrimaryKeyException.class, outer.getCause());
        TapCodeException root = assertInstanceOf(TapCodeException.class, outer.getCause().getCause());
        assertEquals("42003", root.getCode());
    }

    @Test
    @DisplayName("ENG-07.4-07 INSERT 非严格模式 vs UPDATE/DELETE 严格模式缺失字段不对称校验")
    void eng07_4_07_insertNonStrictVsUpdateDeleteStrictAndNullBeforeAfterNpe() {
        String tbl = "nopk_asym_" + harness.newObjectIdHex().substring(16);
        TableNode s = Stage6DEoSupport.tableNode("s", harness.newObjectIdHex(), tbl);
        TableNode t = Stage6DEoSupport.tableNode("t", harness.newObjectIdHex(), tbl);
        t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
        DAG dag = DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));

        NoPrimaryKeyVirtualField helper = new NoPrimaryKeyVirtualField();
        helper.init(dag.getNode("t").getGraph());
        helper.add(buildNoPkTapTable(tbl));

        // INSERT 缺 val 列 -> 非严格模式正常生成 32 位 MD5
        TapInsertRecordEvent insMissing = TapInsertRecordEvent.create().table(tbl).after(new LinkedHashMap<>(Map.of("code", "c1")));
        assertTrue(helper.addHashValue(insMissing));
        assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(String.valueOf(insMissing.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME))).matches());

        // 同字段集合 UPDATE / DELETE -> 严格模式报错（cause 为 42003）
        TapUpdateRecordEvent updMissing = TapUpdateRecordEvent.create().table(tbl)
                .before(new LinkedHashMap<>(Map.of("code", "c1")))
                .after(new LinkedHashMap<>(Map.of("code", "c1")));
        NoPrimaryKeyException uEx = assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(updMissing));
        assertEquals("42003", assertInstanceOf(TapCodeException.class, uEx.getCause()).getCode());

        TapDeleteRecordEvent delMissing = TapDeleteRecordEvent.create().table(tbl)
                .before(new LinkedHashMap<>(Map.of("code", "c1")));
        NoPrimaryKeyException dEx = assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(delMissing));
        assertEquals("42003", assertInstanceOf(TapCodeException.class, dEx.getCause()).getCode());

        // UPDATE before==null / after==null 与 DELETE before==null 触发 NPE（经 toHash:322 包装进 NoPrimaryKeyException cause）
        TapUpdateRecordEvent updNullBefore = TapUpdateRecordEvent.create().table(tbl).after(new LinkedHashMap<>(Map.of("code", "c1", "val", "v1")));
        assertInstanceOf(NullPointerException.class,
                assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(updNullBefore)).getCause());
        TapUpdateRecordEvent updNullAfter = TapUpdateRecordEvent.create().table(tbl).before(new LinkedHashMap<>(Map.of("code", "c1", "val", "v1")));
        assertInstanceOf(NullPointerException.class,
                assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(updNullAfter)).getCause());
        TapDeleteRecordEvent delNullBefore = TapDeleteRecordEvent.create().table(tbl);
        assertInstanceOf(NullPointerException.class,
                assertThrows(NoPrimaryKeyException.class, () -> helper.addHashValue(delNullBefore)).getCause());
    }

    @Test
    @DisplayName("ENG-07.4-08 无主键表完全重复行更新/删除放大边界验证（已知问题回归）")
    void eng07_4_08_duplicateRowsUpdateDeleteAmplificationBoundary() throws Exception {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_dup");
        String tbl = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "nopk-dup-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tbl + "\" (code VARCHAR(64), val VARCHAR(128))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + tbl + "\" REPLICA IDENTITY FULL");
            pair.sourceJdbc().execute("INSERT INTO \"" + tbl + "\" (code, val) VALUES ('dup', 'same'), ('dup', 'same')");

            TaskDto task = TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng07408-dup", pair.sourceSpec().id, tbl, pair.targetSpec().id, tbl,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
            TaskDtoBuilder.configureTargetWrite(
                    task, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(tbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(taskId);
            Stage6DEoSupport.stampTaskForMetrics(task);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);

            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 2L, Duration.ofSeconds(45));
            List<Map<String, Object>> initRows = Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, tbl, "code");
            assertEquals(initRows.get(0).get(NoPrimaryKeyVirtualField.FIELD_NAME),
                    initRows.get(1).get(NoPrimaryKeyVirtualField.FIELD_NAME),
                    "两行完全重复记录应生成相同 _no_pk_hash");

            // 仅删源表 1 行（利用 PG ctid），验证目标表因按相同 _no_pk_hash 匹配导致 2 行全删
            pair.sourceJdbc().execute("DELETE FROM \"" + tbl + "\" WHERE ctid = (SELECT ctid FROM \"" + tbl + "\" LIMIT 1)");
            assertEquals(1L, pair.sourceJdbc().count(tbl));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 0L, Duration.ofSeconds(45));

            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-09 needFilterEventData=true 叠加 _no_pk_hash 时虚拟列不被 FilterUtil 误删")
    void eng07_4_09_filterUtilPreservesNoPkHashWhileStrippingExtraColumn() throws Exception {
        String memTbl = "nopk_filt_" + harness.newObjectIdHex().substring(16);
        TapTable logical = buildNoPkTapTable(memTbl);

        Map<String, Object> after = new LinkedHashMap<>();
        after.put("code", "k1");
        after.put("val", "v2");
        after.put("extra_col", "drop_me");
        after.put(NoPrimaryKeyVirtualField.FIELD_NAME, "0123456789abcdef0123456789abcdef");

        Map<String, Object> before = new LinkedHashMap<>();
        before.put("code", "k1");
        before.put("val", "v1");
        before.put("extra_col", "drop_me_old");
        before.put("_NO_PK_HASH", "fedcba9876543210fedcba9876543210");

        TapUpdateRecordEvent ev = TapUpdateRecordEvent.create().table(memTbl).before(before).after(after);
        FilterUtil.filterEventData(logical, ev);
        assertFalse(ev.getAfter().containsKey("extra_col"));
        assertFalse(ev.getBefore().containsKey("extra_col"));
        assertEquals("0123456789abcdef0123456789abcdef", ev.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME));
        assertEquals("fedcba9876543210fedcba9876543210", ev.getBefore().get("_NO_PK_HASH"));

        // PG 真库端到端：needFilterEventData=true + ADD_HASH，源表物理多出 extra_col 而逻辑模型仅含 (code, val)
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres("nopk_filt_e2e");
        String tbl = pair.table();
        String srcUrl = Stage6DEoSupport.pgJdbcUrl(pair.sourceSpec());
        String srcUser = Stage6DEoSupport.pgUser(pair.sourceSpec());
        String srcPwd = Stage6DEoSupport.pgPassword(pair.sourceSpec());
        String tgtUrl = Stage6DEoSupport.pgJdbcUrl(pair.targetSpec());
        String tgtUser = Stage6DEoSupport.pgUser(pair.targetSpec());
        String tgtPwd = Stage6DEoSupport.pgPassword(pair.targetSpec());
        String taskId = harness.newObjectIdHex();
        String srcNode = "nopk-filt-src-" + taskId.substring(16);

        Stage6ALifecycleSupport.CleanupScope cleanup = new Stage6ALifecycleSupport.CleanupScope();
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.targetJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.dropPgTablesStrict(pair.sourceJdbc(), tbl));
        cleanup.register(() -> Stage6ALifecycleSupport.cleanupPgSlotsForTaskStrict(
                pair.sourceJdbc(), harness.tm(), taskId, srcUrl, srcUser, srcPwd));
        cleanup.register(() -> harness.stopIfRunning(taskId));

        Throwable primary = null;
        try {
            pair.sourceJdbc().execute("CREATE TABLE \"" + tbl + "\" (code VARCHAR(64), val VARCHAR(128), extra_col VARCHAR(64))");
            pair.sourceJdbc().execute("ALTER TABLE \"" + tbl + "\" REPLICA IDENTITY FULL");
            pair.sourceJdbc().execute("INSERT INTO \"" + tbl + "\" (code, val, extra_col) VALUES ('f1', 'v1', 'ignored_init')");

            TaskDto task = Stage6DEoSupport.stampTaskForMetrics(TaskDtoBuilder.buildTableSyncTask(
                    taskId, "it-eng07409-filter", pair.sourceSpec().id, tbl, pair.targetSpec().id, tbl,
                    ParentTaskDto.TYPE_INITIAL_SYNC_CDC));
            task.setNeedFilterEventData(true);
            TaskDtoBuilder.configureTargetWrite(
                    task, null, MergeTableProperties.MergeType.updateOrInsert.name(), null, null, null, null);
            TaskDtoBuilder.configureNoPkSyncMode(task, NoPrimaryKeySyncMode.ADD_HASH.name());
            Stage6DEoSupport.isolateNodes(task, srcNode, TaskDtoBuilder.TARGET_NODE_ID);
            TaskFixture.prepareCustom(harness.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(srcNode, List.of(TaskFixture.TableModelSpec.table(tbl, Stage6DEoSupport.pgNoPkFields()))));
            harness.trackTask(taskId);
            harness.runtime().submitTask(task);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            harness.runtime().awaitSyncStage(taskId, "CDC", 90);

            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tbl, "code", "f1", Map.of("val", "v1"), Duration.ofSeconds(45));
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), tbl, "extra_col");
            assertTrue(pair.targetJdbc().columnTypes(tbl).containsKey(NoPrimaryKeyVirtualField.FIELD_NAME),
                    "needFilterEventData=true 时目标表必须保留 _no_pk_hash 列");

            String initHash = String.valueOf(Stage6DEoSupport.queryPgRows(tgtUrl, tgtUser, tgtPwd, tbl, "code")
                    .get(0).get(NoPrimaryKeyVirtualField.FIELD_NAME));
            assertTrue(Stage6DEoSupport.MD5_HEX_32.matcher(initHash).matches());

            pair.sourceJdbc().executeUpdate("UPDATE \"" + tbl + "\" SET val = 'v2', extra_col = 'ignored_upd' WHERE code = 'f1'");
            EngineFeatureHarness.awaitRowEquals(pair.targetJdbc(), tbl, "code", "f1", Map.of("val", "v2"), Duration.ofSeconds(45));
            assertEquals(1L, pair.targetJdbc().count(tbl), "UPDATE 后不得产生重复行");
            pair.sourceJdbc().executeUpdate("DELETE FROM \"" + tbl + "\" WHERE code = 'f1'");
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tbl, 0L, Duration.ofSeconds(45));

            harness.stopCleanly(taskId);
        } catch (Throwable t) {
            primary = t;
            throw t;
        } finally {
            cleanup.closeAll(primary);
        }
    }

    @Test
    @DisplayName("ENG-07.4-10 嵌套 Map 键顺序影响哈希值与源表同名 _no_pk_hash 列排除冲突边界")
    void eng07_4_10_mapKeyOrderAffectsHashAndExistingHashColumnExcluded() {
        String tbl = "nopk_map_" + harness.newObjectIdHex().substring(16);
        TableNode s = Stage6DEoSupport.tableNode("s", harness.newObjectIdHex(), tbl);
        TableNode t = Stage6DEoSupport.tableNode("t", harness.newObjectIdHex(), tbl);
        t.setNoPkSyncMode(NoPrimaryKeySyncMode.ADD_HASH.name());
        DAG dag = DAG.build(new Dag(List.of(new Edge("s", "t")), List.of(s, t)));

        NoPrimaryKeyVirtualField helper = new NoPrimaryKeyVirtualField();
        helper.init(dag.getNode("t").getGraph());
        TapTable table = buildNoPkTapTable(tbl);
        table.add(new TapField("payload", "MAP").tapType(new TapString(255L, false)));
        table.add(new TapField(NoPrimaryKeyVirtualField.FIELD_NAME, "STRING").tapType(new TapString(32L, false)));
        helper.add(table);

        Map<String, Object> m1 = new LinkedHashMap<>();
        m1.put("k1", "v1");
        m1.put("k2", "v2");
        Map<String, Object> m2 = new LinkedHashMap<>();
        m2.put("k2", "v2");
        m2.put("k1", "v1");

        TapInsertRecordEvent e1 = TapInsertRecordEvent.create().table(tbl)
                .after(new LinkedHashMap<>(Map.of("code", "a", "val", "1", "payload", m1, NoPrimaryKeyVirtualField.FIELD_NAME, "old_hash_1")));
        TapInsertRecordEvent e2 = TapInsertRecordEvent.create().table(tbl)
                .after(new LinkedHashMap<>(Map.of("code", "a", "val", "1", "payload", m2, NoPrimaryKeyVirtualField.FIELD_NAME, "old_hash_1")));
        TapInsertRecordEvent e3 = TapInsertRecordEvent.create().table(tbl)
                .after(new LinkedHashMap<>(Map.of("code", "a", "val", "1", "payload", m1, NoPrimaryKeyVirtualField.FIELD_NAME, "old_hash_999")));

        helper.addHashValue(e1);
        helper.addHashValue(e2);
        helper.addHashValue(e3);

        String h1 = String.valueOf(e1.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME));
        String h2 = String.valueOf(e2.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME));
        String h3 = String.valueOf(e3.getAfter().get(NoPrimaryKeyVirtualField.FIELD_NAME));

        assertNotEquals(h1, h2, "mapToBytes 未排序 key，不同插入顺序应产生不同 MD5");
        assertEquals(h1, h3, "源表既有 _no_pk_hash 列必须被 keys.removeIf 排除，避免自哈希依赖");
    }

    private static TapTable buildNoPkTapTable(String tbl) {
        TapTable table = new TapTable(tbl);
        table.add(new TapField("code", "VARCHAR").tapType(new TapString(64L, false)));
        table.add(new TapField("val", "VARCHAR").tapType(new TapString(128L, false)));
        return table;
    }

    private static Schema buildNoPkSchema(String tbl) {
        Schema schema = new Schema();
        schema.setOriginalName(tbl);
        schema.setName(tbl);
        schema.setFields(new ArrayList<>(Stage6DEoSupport.pgNoPkFields()));
        return schema;
    }

    private static Schema buildBizKeySchema(String tbl) {
        Schema schema = new Schema();
        schema.setOriginalName(tbl);
        schema.setName(tbl);
        Field f = TaskFixture.field("biz_key", "character varying(64)", "{\"type\":10,\"bytes\":64}", false, 1);
        schema.setFields(new ArrayList<>(List.of(f)));
        return schema;
    }
}
