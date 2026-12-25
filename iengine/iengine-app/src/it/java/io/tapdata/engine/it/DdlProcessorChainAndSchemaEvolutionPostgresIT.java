package io.tapdata.engine.it;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.task.context.ProcessorBaseContext;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.DAGDataServiceImpl;
import com.tapdata.tm.commons.dag.DDLConfiguration;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.MigrateFieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.TableRenameProcessNode;
import com.tapdata.tm.commons.dag.process.script.ScriptDdlSchemaMerger;
import com.tapdata.tm.commons.dag.process.script.ScriptProcessNode;
import com.tapdata.tm.commons.dag.vo.FieldInfo;
import com.tapdata.tm.commons.dag.vo.Operation;
import com.tapdata.tm.commons.dag.vo.TableFieldInfo;
import com.tapdata.tm.commons.dag.vo.TableRenameTableInfo;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.schema.Schema;
import com.tapdata.tm.commons.schema.TableIndex;
import com.tapdata.tm.commons.schema.TableIndexColumn;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.dbforge.sdk.model.DbType;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.entity.FieldAttrChange;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldPrimaryKeyEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.ddl.table.TapRenameTableEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.error.TaskProcessorExCode_11;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.ddl.DDLEventBucket;
import io.tapdata.flow.engine.V2.node.hazelcast.HazelcastBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastMigrateFieldRenameProcessorNode;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastRenameTableProcessorNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.DbForgeLeasePool;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-06.4 DDL 透传加工链（表改名/字段编辑/类型过滤/JS 加工保新增列 TAP-13333/并表）与运行时模型重推演（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-06-07}、{@code ENG-06.4-01}～{@code ENG-06.4-11} 共 12 条 PostgreSQL 原子用例。
 */
@RequiresDbForge
@RequiresConnector("postgres")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.4 DDL 穿透加工链（表/字段改名、类型过滤、JS 保新增列、并表）与运行时重推演（PostgreSQL 真库）")
class DdlProcessorChainAndSchemaEvolutionPostgresIT {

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
    @DisplayName("ENG-06-07 PG DDL 穿透字段编辑统一转小写：源端大写列 ADD/ALTER/RENAME/DROP 精准映射为目标小写列（TAP-11275）")
    void eng06_07_pgDdlThroughFieldLowercaseProcessorMapsUppercaseColumnsToLowercase() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_07_low");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (\"ID\" INT PRIMARY KEY, \"USER_NAME\" VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (\"ID\", \"USER_NAME\") VALUES (?, ?)", 1, "alice");

        List<Field> fields = Arrays.asList(
                pkIntField("ID", 1),
                varcharField("USER_NAME", 64, 2, true));
        Operation lowerOp = new Operation();
        lowerOp.setCapitalized("toLowerCase");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng06-07-" + table,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table))
                .addMigrateFieldRename("proc-lower", lowerOp, null)
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1, Map.of("user_name", "alice"), Duration.ofSeconds(60));

            // 源端新增大写列 + 改类型 + 改名（全大写），验证目标 PG 全自动映射为小写列
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN \"EXTRA_TAG\" VARCHAR(32)");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "extra_tag", "character varying(32)", Duration.ofSeconds(60));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ALTER COLUMN \"EXTRA_TAG\" TYPE VARCHAR(96)");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "extra_tag", "character varying(96)", Duration.ofSeconds(60));

            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" RENAME COLUMN \"EXTRA_TAG\" TO \"FINAL_TAG\"");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "final_tag", "character varying(96)", Duration.ofSeconds(60));
            awaitColumnAbsent(pair.targetJdbc(), table, "extra_tag", Duration.ofSeconds(45));

            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (\"ID\", \"USER_NAME\", \"FINAL_TAG\") VALUES (?, ?, ?)",
                    2, "bob", "tag_lowercase_ok");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("user_name", "bob", "final_tag", "tag_lowercase_ok"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.4-01 PG DDL 穿透表改名节点（HazelcastRenameTableProcessorNode）与目标改名表列演进")
    void eng06_4_01_pgDdlThroughTableRenameProcessorAppliesToRenamedTargetTable() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_01_src");
        String srcTable = pair.table();
        String tgtTable = harness.uniqueTable("ddl64_01_tgt");
        harness.onClose(() -> pair.targetJdbc().dropTableIfExists(tgtTable));

        pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, name VARCHAR(32), old_c VARCHAR(32))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, name, old_c) VALUES (?, ?, ?)", 1, "alice", "o1");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 32, 2, true),
                varcharField("old_c", 32, 3, true));
        TableRenameTableInfo renameInfo = new TableRenameTableInfo(srcTable, srcTable, tgtTable);

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-01-" + srcTable,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(srcTable))
                .addTableRename("proc-tbl-rename", null, null, null, List.of(renameInfo))
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + srcTable);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tgtTable, "id", 1, Map.of("name", "alice", "old_c", "o1"), Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(srcTable), "目标 PG 不应以原表名创建表 " + srcTable);

            pair.sourceJdbc().execute("ALTER TABLE \"" + srcTable + "\" ADD COLUMN added_c VARCHAR(48)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + srcTable + "\" ALTER COLUMN name TYPE VARCHAR(96)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + srcTable + "\" DROP COLUMN old_c");

            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), tgtTable, "added_c", "character varying(48)", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), tgtTable, "name", "character varying(96)", Duration.ofSeconds(60));
            awaitColumnAbsent(pair.targetJdbc(), tgtTable, "old_c", Duration.ofSeconds(45));

            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + srcTable + "\" (id, name, added_c) VALUES (?, ?, ?)", 2, "bob_wide", "added_val");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tgtTable, "id", 2,
                    Map.of("name", "bob_wide", "added_c", "added_val"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            try {
                harness.stopCleanly(taskId);
            } finally {
                pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
                pair.sourceJdbc().dropTableIfExists(srcTable);
                pair.targetJdbc().dropTableIfExists(tgtTable);
                pair.targetJdbc().dropTableIfExists(srcTable);
                EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-06.4-02 表改名节点下 TapRenameTableEvent 刷新缓存与 TapDropTableEvent 清理缓存不串表（双表真 PG 对照）")
    void eng06_4_02_tableRenameCacheRefreshAndDropCleanupDoNotPolluteOtherTable() throws Exception {
        // 1. 精准核验 HazelcastRenameTableProcessorNode:64-73 innerTableCacheMap 刷新与清理语义
        //    t_alpha 走前缀规则 "pre_"（可响应 TapRenameTableEvent 刷新缓存），t_beta 走自定义映射（不受 t_alpha 改名/删表串扰）
        TableRenameProcessNode nodeDto = new TableRenameProcessNode();
        nodeDto.setId("proc-rename-cache");
        nodeDto.setPrefix("pre_");
        nodeDto.setTableNames(new LinkedHashSet<>(List.of(
                new TableRenameTableInfo("t_beta", "t_beta", "tgt_beta"))));

        ProcessorBaseContext pCtx = mock(ProcessorBaseContext.class);
        TaskDto rnTaskDto = new TaskDto();
        rnTaskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        when(pCtx.getTaskDto()).thenReturn(rnTaskDto);
        when(pCtx.getNode()).thenReturn((Node) nodeDto);
        RenameTableNodeAccess renameNode = new RenameTableNodeAccess(pCtx);

        // 先通过普通事件预热两表缓存
        TapNewFieldEvent warmAlpha = new TapNewFieldEvent();
        warmAlpha.setTableId("t_alpha");
        TapNewFieldEvent warmBeta = new TapNewFieldEvent();
        warmBeta.setTableId("t_beta");
        renameNode.callTryProcess(wrap(warmAlpha));
        renameNode.callTryProcess(wrap(warmBeta));
        assertEquals("pre_t_alpha", warmAlpha.getTableId());
        assertEquals("tgt_beta", warmBeta.getTableId());

        // 触发 TapRenameTableEvent 刷新 t_alpha 缓存（不串扰 t_beta）
        TapRenameTableEvent rnEv = new TapRenameTableEvent();
        rnEv.setTableId("t_alpha");
        rnEv.setNameChanges(List.of(new ValueChange<>("t_alpha", "t_alpha_v2")));
        renameNode.callTryProcess(wrap(rnEv));
        @SuppressWarnings("unchecked")
        Map<String, String> cache = (Map<String, String>) ReflectionTestUtils.getField(renameNode, "innerTableCacheMap");
        assertNotNull(cache);
        assertEquals("pre_t_alpha", cache.get("t_alpha"), "TapRenameTableEvent 应刷新 innerTableCacheMap[t_alpha]");
        assertEquals("tgt_beta", cache.get("t_beta"), "未受影响表 t_beta 缓存必须保持 tgt_beta");

        // 触发 TapDropTableEvent 清理 t_alpha 缓存（不影响 t_beta）
        TapDropTableEvent dropEv = new TapDropTableEvent();
        dropEv.setTableId("t_alpha");
        renameNode.callTryProcess(wrap(dropEv));
        assertFalse(cache.containsKey("t_alpha"), "TapDropTableEvent 必须从 innerTableCacheMap 移除 t_alpha");
        assertEquals("tgt_beta", cache.get("t_beta"), "清理 t_alpha 缓存后 t_beta 映射必须保持 tgt_beta 不串表");

        // 2. 真 PG 双表端到端验证：t1 触发 TapDropTableEvent 后，t2 的列 DDL 与 CDC 在改名目标表持续准确落库
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl64_02_t1");
        String srcT1 = pair.table();
        String srcT2 = harness.uniqueTable("ddl64_02_t2");
        String tgtT1 = "rn_" + srcT1;
        String tgtT2 = "rn_" + srcT2;
        harness.onClose(() -> {
            pair.targetJdbc().dropTableIfExists(tgtT1);
            pair.targetJdbc().dropTableIfExists(tgtT2);
        });
        pair.source().withDefaultTable(srcT2);
        pair.source().seedBatchRow(srcT1, mapOf("id", 1, "name", "t1_seed"));
        pair.source().seedBatchRow(srcT2, mapOf("id", 1, "name", "t2_seed"));

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-02-" + srcT1,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(srcT1, srcT2))
                .addTableRename("proc-rn-dual", "rn_", null, null, null)
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(srcT1, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)),
                        TaskFixture.TableModelSpec.table(srcT2, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtT1, 1, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tgtT2, 1, Duration.ofSeconds(60));

            pair.source()
                    .emitDropTable(srcT1)
                    .emitNewField(srcT2, new TapField("extra_t2", "STRING")
                            .tapType(new io.tapdata.entity.schema.type.TapString().bytes(64L)).nullable(true))
                    .emitInsert(srcT2, mapOf("id", 2, "name", "t2_after", "extra_t2", "ok_t2"));

            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), tgtT2, "extra_t2", "character varying", Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tgtT2, "id", 2,
                    Map.of("name", "t2_after", "extra_t2", "ok_t2"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), tgtT1, tgtT2);
        }
    }

    @Test
    @DisplayName("ENG-06.4-03 字段编辑节点穿透改名/删列/主键/索引联动与 MigrateFieldRenameProcessorNode#fieldDdlEvent:223-225 反转缺陷（ENG-DEF-69）")
    void eng06_4_03_fieldRenameProcessorDdlLinkageAndInvertedFieldDdlEventBug() throws Exception {
        String table = "orders_fr";
        TableFieldInfo tfi = new TableFieldInfo();
        tfi.setOriginTableName(table);
        tfi.setPreviousTableName(table);
        FieldInfo renameInfo = new FieldInfo("col_src", "col_biz", true, "VARCHAR");
        FieldInfo hideInfo = new FieldInfo("secret_col", "secret_col", false, "VARCHAR");
        tfi.setFields(new LinkedList<>(List.of(renameInfo, hideInfo)));

        MigrateFieldRenameProcessorNode nodeDto = new MigrateFieldRenameProcessorNode();
        nodeDto.setId("proc-mfr");
        nodeDto.setFieldsMapping(new LinkedList<>(List.of(tfi)));
        ProcessorBaseContext pCtx = mock(ProcessorBaseContext.class);
        TaskDto mfrTaskDto = new TaskDto();
        mfrTaskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        when(pCtx.getTaskDto()).thenReturn(mfrTaskDto);
        when(pCtx.getNode()).thenReturn((Node) nodeDto);
        MigrateFieldRenameAccess runtimeNode = new MigrateFieldRenameAccess(pCtx);

        // 1. TapAlterFieldPrimaryKeyEvent：重写保留列 col_src -> col_biz，并剔除隐藏列 secret_col；全隐藏时整条事件丢弃
        TapAlterFieldPrimaryKeyEvent pkMixEv = new TapAlterFieldPrimaryKeyEvent();
        pkMixEv.setTableId(table);
        FieldAttrChange<List<String>> pkMixChange = new FieldAttrChange<>();
        pkMixChange.setBefore(new ArrayList<>(List.of("col_src", "secret_col")));
        pkMixEv.setPrimaryKeyChanges(new ArrayList<>(List.of(pkMixChange)));
        TapdataEvent pkMixOut = runtimeNode.callTryProcess(wrap(pkMixEv));
        assertNotNull(pkMixOut, "含可见列的主键变更事件应继续下发");
        assertEquals(List.of("col_biz"),
                ((TapAlterFieldPrimaryKeyEvent) pkMixOut.getTapEvent()).getPrimaryKeyChanges().get(0).getBefore(),
                "主键变更应将 col_src 改写为 col_biz 并剔除隐藏列 secret_col");

        TapAlterFieldPrimaryKeyEvent pkAllHidden = new TapAlterFieldPrimaryKeyEvent();
        pkAllHidden.setTableId(table);
        FieldAttrChange<List<String>> pkHiddenChange = new FieldAttrChange<>();
        pkHiddenChange.setBefore(new ArrayList<>(List.of("secret_col")));
        pkAllHidden.setPrimaryKeyChanges(new ArrayList<>(List.of(pkHiddenChange)));
        assertNull(runtimeNode.callTryProcess(wrap(pkAllHidden)), "主键变更全字段剔除后应移除空事件不透传");

        // 2. TapCreateIndexEvent：重写索引列 col_src -> col_biz；全剔除后移除空事件
        TapIndex mixIdx1 = new TapIndex().name("idx_1");
        mixIdx1.setIndexFields(new ArrayList<>(List.of(
                new TapIndexField().name("col_src").fieldAsc(true),
                new TapIndexField().name("secret_col").fieldAsc(true))));
        TapIndex mixIdxHidden = new TapIndex().name("idx_hidden_only");
        mixIdxHidden.setIndexFields(new ArrayList<>(List.of(
                new TapIndexField().name("secret_col").fieldAsc(true))));
        TapCreateIndexEvent idxMixEv = new TapCreateIndexEvent();
        idxMixEv.setTableId(table);
        idxMixEv.setIndexList(new ArrayList<>(List.of(mixIdx1, mixIdxHidden)));
        TapdataEvent idxMixOut = runtimeNode.callTryProcess(wrap(idxMixEv));
        assertNotNull(idxMixOut);
        List<TapIndex> outIdxs = ((TapCreateIndexEvent) idxMixOut.getTapEvent()).getIndexList();
        assertEquals(1, outIdxs.size(), "全字段被隐藏的索引 idx_hidden_only 必须被剔除");
        assertEquals("col_biz", outIdxs.get(0).getIndexFields().get(0).getName(), "可见索引列应改写为 col_biz");

        TapIndex allHiddenIdx = new TapIndex().name("idx_only_secret");
        allHiddenIdx.setIndexFields(new ArrayList<>(List.of(
                new TapIndexField().name("secret_col").fieldAsc(true))));
        TapCreateIndexEvent idxAllHidden = new TapCreateIndexEvent();
        idxAllHidden.setTableId(table);
        idxAllHidden.setIndexList(new ArrayList<>(List.of(allHiddenIdx)));
        assertNull(runtimeNode.callTryProcess(wrap(idxAllHidden)), "全索引剔除后应移除空 TapCreateIndexEvent");

        // 3. TapDropFieldEvent：可见列重写为目标名 col_biz，隐藏列返回 null 拦截
        TapDropFieldEvent dropVisible = new TapDropFieldEvent();
        dropVisible.setTableId(table);
        dropVisible.setFieldName("col_src");
        TapdataEvent dropVisOut = runtimeNode.callTryProcess(wrap(dropVisible));
        assertNotNull(dropVisOut);
        assertEquals("col_biz", ((TapDropFieldEvent) dropVisOut.getTapEvent()).getFieldName());

        TapDropFieldEvent dropHidden = new TapDropFieldEvent();
        dropHidden.setTableId(table);
        dropHidden.setFieldName("secret_col");
        assertNull(runtimeNode.callTryProcess(wrap(dropHidden)), "隐藏列 DROP 事件不应透传下游");

        // 4a. 前置正常对照组（防假 XFAIL）：单表 FieldRenameProcessorNode 走同一 DAG#filedDdlEvent 通道时，
        //     Operation#matchPdkFieldEvent:160-166 正确按 before="col_src" 匹配并更新为 after="col_src_v2"
        DatabaseNode ctrlSrc = new DatabaseNode();
        ctrlSrc.setId("ctrl-src");
        FieldRenameProcessorNode ctrlRenameNode = new FieldRenameProcessorNode();
        ctrlRenameNode.setId("ctrl-fr");
        FieldProcessorNode.Operation renameOp = new FieldProcessorNode.Operation();
        renameOp.setOp("RENAME");
        renameOp.setField("col_src");
        renameOp.setOperand("col_biz");
        ctrlRenameNode.setOperations(new ArrayList<>(List.of(renameOp)));
        DatabaseNode ctrlTgt = new DatabaseNode();
        ctrlTgt.setId("ctrl-tgt");
        com.tapdata.tm.commons.task.dto.Dag ctrlRawDag = new com.tapdata.tm.commons.task.dto.Dag();
        ctrlRawDag.setNodes(Arrays.asList(ctrlSrc, ctrlRenameNode, ctrlTgt));
        ctrlRawDag.setEdges(Arrays.asList(new Edge("ctrl-src", "ctrl-fr"), new Edge("ctrl-fr", "ctrl-tgt")));
        DAG ctrlDag = DAG.build(ctrlRawDag);

        TapAlterFieldNameEvent ctrlRenameEv = new TapAlterFieldNameEvent();
        ctrlRenameEv.setTableId(table);
        ctrlRenameEv.setNameChange(new ValueChange<>("col_src", "col_src_v2"));
        ctrlDag.filedDdlEvent("ctrl-src", ctrlRenameEv);
        FieldRenameProcessorNode updatedCtrlNode = (FieldRenameProcessorNode) ctrlDag.getNode("ctrl-fr");
        assertEquals("col_src_v2", updatedCtrlNode.getOperations().get(0).getField(),
                "对照组：FieldRenameProcessorNode 经 DAG#filedDdlEvent 应正确将源列名从 col_src 更新为 col_src_v2");

        // 4b. 真 PG → MigrateFieldRenameProcessorNode(fieldsMapping) → 真 PG 端到端链路锁定本仓缺陷 ENG-DEF-69：
        //     源 PG 执行 ALTER TABLE ... RENAME COLUMN col_src TO col_src_v2 后，经 HazelcastSourcePdkBaseNode#handleSchemaChange
        //     调用 DAG#filedDdlEvent -> MigrateFieldRenameProcessorNode#fieldDdlEvent:223-225，再由目标节点持久化回传至 MockTM；
        //     由于 MigrateFieldRenameProcessorNode 写反 before/after，回传 DAG 中 fieldsMapping.sourceFieldName 仍停留在 col_src！
        EngineFeatureHarness.DbPair pgPair = newPgDdlPair("ddl64_03_mfr");
        String pgTable = pgPair.table();
        pgPair.sourceJdbc().execute("CREATE TABLE \"" + pgTable + "\" ("
                + "id INT PRIMARY KEY, "
                + "col_src VARCHAR(64), "
                + "secret_col VARCHAR(64))");
        pgPair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + pgTable + "\" (id, col_src, secret_col) VALUES (?, ?, ?)",
                1, "v1_seed", "sec1");

        List<Field> pgFields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("col_src", 64, 2, true),
                varcharField("secret_col", 64, 3, true));
        TableFieldInfo pgTfi = new TableFieldInfo();
        pgTfi.setOriginTableName(pgTable);
        pgTfi.setPreviousTableName(pgTable);
        pgTfi.setFields(new LinkedList<>(List.of(
                new FieldInfo("col_src", "col_biz", true, "VARCHAR"),
                new FieldInfo("secret_col", "secret_col", false, "VARCHAR"))));

        TaskDto pgTask = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-03-" + pgTable,
                        pgPair.sourceSpec().id, pgPair.targetSpec().id, List.of(pgTable))
                .addMigrateFieldRename("proc-mfr", null, List.of(pgTfi))
                .build();
        TaskDtoBuilder.configureSourceDdl(pgTask, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        List<JsonNode> capturedResults = new CopyOnWriteArrayList<>();
        harness.tm().registerCustomEndpoint("POST", "Task/transformer/resultWithHistoryV2", (m, r, q, body) -> {
            capturedResults.add(decodeResultWithHistoryV2(body));
            return "{\"code\":\"ok\",\"data\":{}}".getBytes(StandardCharsets.UTF_8);
        });
        String pgTaskId = harness.prepareAndStartCdc(pgPair, pgTask, pgFields, "pg-src-" + pgTable);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pgPair.targetJdbc(), pgTable, "id", 1, Map.of("col_biz", "v1_seed"), Duration.ofSeconds(60));
            assertNotNull(pgPair.targetJdbc().pgColumnMeta(pgTable, "col_biz"),
                    "初始同步目标 PG 应存在改名列 col_biz");
            assertNull(pgPair.targetJdbc().pgColumnMeta(pgTable, "secret_col"),
                    "初始同步目标 PG 不应存在隐藏列 secret_col");

            // 源 PG 真实执行 RENAME COLUMN col_src TO col_src_v2，再插后续 CDC 哨兵行
            pgPair.sourceJdbc().execute("ALTER TABLE \"" + pgTable + "\" RENAME COLUMN col_src TO col_src_v2");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pgPair.targetJdbc(), pgTable, "col_src_v2", "character varying", Duration.ofSeconds(60));
            pgPair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + pgTable + "\" (id, col_src_v2, secret_col) VALUES (?, ?, ?)",
                    2, "v2_after_rename", "sec2");
            EngineFeatureHarness.awaitRowEquals(
                    pgPair.targetJdbc(), pgTable, "id", 2, Map.of("col_src_v2", "v2_after_rename"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(pgTaskId).isEmpty(),
                    "真 PG 源端 RENAME COLUMN 经 MigrateFieldRenameProcessorNode 链路不应产生 errorEvents");

            // 等待目标节点经 10s snapshot 周期回传包含最新 DAG 的 Task/transformer/resultWithHistoryV2
            ItAwait.awaitUntil(
                    Duration.ofSeconds(30), Duration.ofMillis(250),
                    () -> findMfrSourceFieldNameInCapturedDag(capturedResults, pgTaskId, "proc-mfr", pgTable, "col_biz") != null,
                    "等待真任务向 MockTM 回传含 proc-mfr DAG 的 Task/transformer/resultWithHistoryV2");
            String actualSourceFieldName = findMfrSourceFieldNameInCapturedDag(
                    capturedResults, pgTaskId, "proc-mfr", pgTable, "col_biz");
            assertNotNull(actualSourceFieldName, "MockTM 回传 DAG 中应找到 proc-mfr 节点 col_biz 映射");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#140/ENG-DEF-69",
                    "MigrateFieldRenameProcessorNode#fieldDdlEvent:223-225 写反 before/after（拿 nameChange.getAfter() 匹配 sourceFieldName 并反向写成 before），导致真 PG 源端 RENAME COLUMN 后回传 DAG 中 fieldsMapping 未随源列名同步更新",
                    "fieldsMapping.sourceFieldName 必须同步更新为 col_src_v2",
                    () -> assertEquals("col_src_v2", actualSourceFieldName,
                            "真 PG 源端 RENAME COLUMN col_src -> col_src_v2 后回传 DAG 中 fieldsMapping.sourceFieldName 必须同步更新为 col_src_v2，实际=" + actualSourceFieldName));
        } finally {
            try {
                stopCleanlyAndCleanupPgDdl(pgTaskId, pgPair, pgTable);
            } finally {
                harness.tm().clearCustomEndpoints();
            }
        }
    }

    @Test
    @DisplayName("ENG-06.4-04 PG 类型过滤节点拦截被过滤类型 ADD COLUMN（纯过滤与混合多列）并锁定允许列值被抹除缺陷（ENG-DEF-70）")
    void eng06_4_04_pgTypeFilterBlocksFilteredAddColumnAndExposesAllowedColumnDataLossBug() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_04_tf");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "name VARCHAR(64) NOT NULL, "
                + "init_blob BYTEA)");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, name, init_blob) VALUES (?, ?, ?)",
                1, "seed", new byte[]{1, 2, 3});

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 64, 2, false),
                TaskFixture.field("init_blob", "bytea", "{\"type\":7}", false, 3));

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-04-" + table,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table))
                .addTypeFilter("proc-type-filter", List.of("bytea"))
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        // 对齐真实 TM 推演后的任务配置：MigrateTypeFilterProcessorNode#mergeSchema 会为每张源表初始化 fieldTypeFilterMap[table]
        com.tapdata.tm.commons.dag.process.MigrateTypeFilterProcessorNode tfNode =
                (com.tapdata.tm.commons.dag.process.MigrateTypeFilterProcessorNode) TaskDtoBuilder.findNode(task, "proc-type-filter");
        Map<String, FieldInfo> initFiltered = new LinkedHashMap<>();
        initFiltered.put("init_blob", new FieldInfo("init_blob", null, false, "bytea"));
        tfNode.getFieldTypeFilterMap().put(table, initFiltered);

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1, Map.of("name", "seed"), Duration.ofSeconds(60));
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), table, "init_blob");

            // 1. 纯过滤类型 ADD COLUMN bytea -> 被拦截，目标 PG 无此列，且旧列 name 对照正常落库
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN raw_only bytea");
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, raw_only) VALUES (?, ?, ?)",
                    2, "after_pure_filter", new byte[]{4, 5});
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2, Map.of("name", "after_pure_filter"), Duration.ofSeconds(60));
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), table, "raw_only");

            // 2. 单条混合多列 ADD COLUMN：允许列 keep_txt (varchar) + 过滤列 drop_bin (bytea)
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN keep_txt varchar(64), ADD COLUMN drop_bin bytea");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "keep_txt", "character varying(64)", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertColumnAbsent(pair.targetJdbc(), table, "drop_bin");

            // 3. 插入带允许新列值的新行：旧列 name 正常落库（前置对照组防假 XFAIL），但锁定 ENG-DEF-70（允许新列值被误抹成 NULL！）
            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, keep_txt, drop_bin) VALUES (?, ?, ?, ?)",
                    3, "mixed_row_ok", "keep_value_must_land", new byte[]{9});
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 3, Map.of("name", "mixed_row_ok"), Duration.ofSeconds(60));

            Map<String, Object> row3 = pair.targetJdbc().queryRowByPk(table, "id", 3);
            assertNotNull(row3);
            assertEquals("mixed_row_ok", String.valueOf(row3.get("name")), "对照组：旧允许列 name 必须正常落库");

            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#140/ENG-DEF-70",
                    "HazelcastTypeFilterProcessorNode:77-85 在 TapNewFieldEvent 的 removeIf 回调中无条件先将全部新增列（含未被过滤的允许列）写入 fieldTypeFilterMap，导致后续 DML 经 processFields:143-147 时将允许新列 keep_txt 的值全部抹除为 NULL",
                    "未被过滤的新增允许列 keep_txt 的 CDC 值必须准确落库",
                    () -> assertEquals("keep_value_must_land", row3.get("keep_txt"),
                            "未被过滤的新增允许列 keep_txt 的 CDC 值必须准确落库，严禁被误加入 fieldTypeFilterMap 而抹为 NULL，实际行=" + row3));
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.4-05 PG 类型过滤节点下 ALTER COLUMN 允许→过滤转 DropField、过滤→允许转 NewField 恢复列")
    void eng06_4_05_pgTypeFilterAlterColumnTogglesDropFieldAndNewField() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_05_tfalt");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" ("
                + "id INT PRIMARY KEY, "
                + "name VARCHAR(64) NOT NULL, "
                + "flex_payload TEXT)");
        pair.sourceJdbc().executeUpdate(
                "INSERT INTO \"" + table + "\" (id, name, flex_payload) VALUES (?, ?, ?)", 1, "alice", "hello");

        List<Field> fields = Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 64, 2, false),
                TaskFixture.field("flex_payload", "text", "{\"type\":10}", false, 3));

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-05-" + table,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table))
                .addTypeFilter("proc-tf-alt", List.of("bytea"))
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());
        // 对齐真实 TM 推演后的任务配置：MigrateTypeFilterProcessorNode#mergeSchema 为每张表初始化 fieldTypeFilterMap[table]
        com.tapdata.tm.commons.dag.process.MigrateTypeFilterProcessorNode tfAltNode =
                (com.tapdata.tm.commons.dag.process.MigrateTypeFilterProcessorNode) TaskDtoBuilder.findNode(task, "proc-tf-alt");
        tfAltNode.getFieldTypeFilterMap().put(table, new LinkedHashMap<>());

        String taskId = harness.prepareAndStartCdc(pair, task, fields, "pg-src-" + table);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1,
                    Map.of("name", "alice", "flex_payload", "hello"), Duration.ofSeconds(60));

            // 1. 允许类型 text -> 过滤类型 bytea：HazelcastTypeFilterProcessorNode:88-99 转为 TapDropFieldEvent 删除目标 PG 列
            pair.sourceJdbc().execute(
                    "ALTER TABLE \"" + table + "\" ALTER COLUMN flex_payload TYPE bytea USING flex_payload::bytea");
            awaitColumnAbsent(pair.targetJdbc(), table, "flex_payload", Duration.ofSeconds(60));

            // 2. 过滤类型 bytea -> 允许类型 text：HazelcastTypeFilterProcessorNode:100-115 转为 TapNewFieldEvent 恢复目标 PG 列
            pair.sourceJdbc().execute(
                    "ALTER TABLE \"" + table + "\" ALTER COLUMN flex_payload TYPE text USING convert_from(flex_payload, 'UTF8')");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "flex_payload", "text", Duration.ofSeconds(60));

            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, flex_payload) VALUES (?, ?, ?)",
                    2, "bob", "restored_text_ok");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "bob", "flex_payload", "restored_text_ok"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.4-06 PG JS 加工节点遇源端 ADD COLUMN 不丢 JS 新增派生列（TAP-13333，真 PG 端到端）")
    void eng06_4_06_pgJsProcessorPreservesJsAddedColumnAfterSourceAddColumn() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_06_js");
        String table = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "alice");

        String script = "record.js_extra = 'JS_' + record.name; return record;";
        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-06-" + table,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(table))
                .addStandardJs("proc-js-extra", script)
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        // 为 JS 节点预置初始输出模型（含 js_extra，对齐生产 TM 试运行保存的输出模型）
        com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode jsNode =
                (com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode) TaskDtoBuilder.findNode(task, "proc-js-extra");
        Schema initJsOutput = new Schema();
        initJsOutput.setName(table);
        initJsOutput.setOriginalName(table);
        initJsOutput.setAncestorsName(table);
        Field jsExtraField = TaskFixture.field("js_extra", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
        jsExtraField.setOriginalFieldName(null);
        initJsOutput.setFields(new ArrayList<>(Arrays.asList(
                pkIntField("id", 1),
                varcharField("name", 64, 2, false),
                jsExtraField)));
        jsNode.setOutputSchema(new ArrayList<>(List.of(initJsOutput)));

        String taskId = prepareAndStartCdcWithProcessorMetadata(
                pair, task, TaskFixture.defaultTableFields("postgres"), "pg-src-" + table, "proc-js-extra", initJsOutput);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 1,
                    Map.of("name", "alice", "js_extra", "JS_alice"), Duration.ofSeconds(60));

            // 源端执行 ADD COLUMN src_new -> ScriptDdlSchemaMerger#applyDdlOnPrevious 叠加 src_new 同时保住 js_extra
            pair.sourceJdbc().execute("ALTER TABLE \"" + table + "\" ADD COLUMN src_new VARCHAR(64)");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), table, "src_new", "character varying(64)", Duration.ofSeconds(60));

            Map<String, String> targetCols = pair.targetJdbc().columnTypes(table);
            assertTrue(targetCols.containsKey("js_extra"),
                    "TAP-13333：源端 ADD COLUMN 后目标 PG 绝不能丢失 JS 新增列 js_extra，实际列=" + targetCols);
            assertTrue(targetCols.containsKey("src_new"),
                    "源端新增列 src_new 必须同步至目标 PG，实际列=" + targetCols);

            pair.sourceJdbc().executeUpdate(
                    "INSERT INTO \"" + table + "\" (id, name, src_new) VALUES (?, ?, ?)", 2, "bob", "from_src_cdc");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), table, "id", 2,
                    Map.of("name", "bob", "js_extra", "JS_bob", "src_new", "from_src_cdc"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, table);
        }
    }

    @Test
    @DisplayName("ENG-06.4-07 JS 加工节点遇源端 ALTER COLUMN 属性变更：保留脚本类型转换、同步 dataTypeTemp 防回滚且不复活已删字段")
    void eng06_4_07_jsAlterColumnKeepsScriptTypeConversionUpdatesDataTypeTempAndDoesNotResurrectDroppedField() throws Exception {
        String table = "orders_js_alt";
        // 1. 精确验证 ScriptDdlSchemaMerger:77-87, 129-172 三分支：
        //    - col_normal（未转类型）：VARCHAR(20) -> VARCHAR(64)，更新 dataType 且同步刷新 dataTypeTemp
        //    - col_converted（脚本已转为 TEXT，而变更前源类型为 INT）：convertedByScript==true 保留脚本类型 TEXT
        //    - col_deleted（脚本已删除，不在 previous 输出中）：属性变更不复活该列
        Field prevId = schemaField("id", "id", "integer");
        Field prevNormal = schemaField("col_normal", "col_normal", "character varying(20)");
        prevNormal.setDataTypeTemp("character varying(20)");
        Field prevConverted = schemaField("col_converted", "col_converted", "text");
        prevConverted.setDataTypeTemp("text");
        Field prevJsExtra = schemaField("js_extra", null, "character varying(64)");

        Schema previous = new Schema();
        previous.setName(table);
        previous.setOriginalName(table);
        previous.setFields(new ArrayList<>(Arrays.asList(prevId, prevNormal, prevConverted, prevJsExtra)));

        // (a) 未转类型列 col_normal 扩长
        Schema input1 = new Schema();
        input1.setName(table);
        input1.setOriginalName(table);
        input1.setFields(new ArrayList<>(Arrays.asList(
                schemaField("id", "id", "integer"),
                schemaField("col_normal", "col_normal", "character varying(64)"),
                schemaField("col_converted", "col_converted", "integer"),
                schemaField("col_deleted", "col_deleted", "character varying(32)"))));
        TapAlterFieldAttributesEvent altNormal = new TapAlterFieldAttributesEvent();
        altNormal.setTableId(table);
        altNormal.setFieldName("col_normal");
        altNormal.setDataTypeChange(new ValueChange<>("character varying(20)", "character varying(64)"));

        Schema merged1 = ScriptDdlSchemaMerger.applyDdlOnPrevious(input1, previous, altNormal);
        assertNotNull(merged1);
        Field outNormal = merged1.getFields().stream().filter(f -> "col_normal".equals(f.getFieldName())).findFirst().orElseThrow();
        assertEquals("character varying(64)", outNormal.getDataType());
        assertEquals("character varying(64)", outNormal.getDataTypeTemp(),
                "未转类型列变更后必须同步刷新 dataTypeTemp 防止保存模型回滚");

        // (b) 脚本已转类型列 col_converted 源端改 BIGINT：因 before="integer" != output="text" (convertedByScript=true)，保留 text
        Schema input2 = new Schema();
        input2.setName(table);
        input2.setOriginalName(table);
        input2.setFields(new ArrayList<>(Arrays.asList(
                schemaField("id", "id", "integer"),
                schemaField("col_normal", "col_normal", "character varying(64)"),
                schemaField("col_converted", "col_converted", "bigint"),
                schemaField("col_deleted", "col_deleted", "character varying(32)"))));
        TapAlterFieldAttributesEvent altConverted = new TapAlterFieldAttributesEvent();
        altConverted.setTableId(table);
        altConverted.setFieldName("col_converted");
        altConverted.setDataTypeChange(new ValueChange<>("integer", "bigint"));

        Schema merged2 = ScriptDdlSchemaMerger.applyDdlOnPrevious(input2, merged1, altConverted);
        assertNotNull(merged2);
        Field outConv = merged2.getFields().stream().filter(f -> "col_converted".equals(f.getFieldName())).findFirst().orElseThrow();
        assertEquals("text", outConv.getDataType(), "convertedByScript==true 时必须保留脚本转换类型 text");

        // (c) 脚本已删除列 col_deleted 源端改类型：绝不复活
        Schema input3 = new Schema();
        input3.setName(table);
        input3.setOriginalName(table);
        input3.setFields(new ArrayList<>(Arrays.asList(
                schemaField("id", "id", "integer"),
                schemaField("col_normal", "col_normal", "character varying(64)"),
                schemaField("col_converted", "col_converted", "bigint"),
                schemaField("col_deleted", "col_deleted", "character varying(128)"))));
        TapAlterFieldAttributesEvent altDeleted = new TapAlterFieldAttributesEvent();
        altDeleted.setTableId(table);
        altDeleted.setFieldName("col_deleted");
        altDeleted.setDataTypeChange(new ValueChange<>("character varying(32)", "character varying(128)"));

        Schema merged3 = ScriptDdlSchemaMerger.applyDdlOnPrevious(input3, merged2, altDeleted);
        assertNotNull(merged3);
        List<String> finalNames = merged3.getFields().stream().map(Field::getFieldName).collect(Collectors.toList());
        assertFalse(finalNames.contains("col_deleted"), "脚本已删除字段绝不可因源端 ALTER COLUMN 复活，实际=" + finalNames);
        assertTrue(finalNames.contains("js_extra"), "JS 自定义列 js_extra 必须完好保留");

        // 2. 真 PG 端到端核验：JS 节点下源端扩长普通列生效且 JS 派生列持续写入
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_07_jsalt");
        String pgTable = pair.table();
        pair.sourceJdbc().execute("CREATE TABLE \"" + pgTable + "\" (id INT PRIMARY KEY, name VARCHAR(24))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + pgTable + "\" (id, name) VALUES (?, ?)", 1, "short");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-07-" + pgTable,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(pgTable))
                .addStandardJs("proc-js-alt", "record.js_tag = 'T_' + record.name; return record;")
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode jsNode =
                (com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode) TaskDtoBuilder.findNode(task, "proc-js-alt");
        Schema initOut = new Schema();
        initOut.setName(pgTable);
        initOut.setOriginalName(pgTable);
        initOut.setAncestorsName(pgTable);
        Field jsTag = TaskFixture.field("js_tag", "character varying(128)", "{\"type\":10,\"bytes\":128}", false, 3);
        jsTag.setOriginalFieldName(null);
        initOut.setFields(new ArrayList<>(Arrays.asList(pkIntField("id", 1), varcharField("name", 24, 2, true), jsTag)));
        jsNode.setOutputSchema(new ArrayList<>(List.of(initOut)));

        String taskId = prepareAndStartCdcWithProcessorMetadata(
                pair, task, Arrays.asList(pkIntField("id", 1), varcharField("name", 24, 2, true)),
                "pg-src-" + pgTable, "proc-js-alt", initOut);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), pgTable, "id", 1, Map.of("name", "short", "js_tag", "T_short"), Duration.ofSeconds(60));
            pair.sourceJdbc().execute("ALTER TABLE \"" + pgTable + "\" ALTER COLUMN name TYPE VARCHAR(96)");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), pgTable, "name", "character varying(96)", Duration.ofSeconds(60));
            String longName = "expanded_" + "a".repeat(50);
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + pgTable + "\" (id, name) VALUES (?, ?)", 2, longName);
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), pgTable, "id", 2,
                    Map.of("name", longName, "js_tag", "T_" + longName), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndCleanupPgDdl(taskId, pair, pgTable);
        }
    }

    @Test
    @DisplayName("ENG-06.4-08 JS 加工节点连续 ADD -> ALTER NAME -> DROP 叠加、ancestorsName 匹配与索引列名跟随")
    void eng06_4_08_jsConsecutiveAddRenameDropAncestorsMatchAndIndexColumnFollow() throws Exception {
        // 1. 验证 ScriptDdlSchemaMerger#isDdlTable:41-50 优先按 ancestorsName 命中 + 连续 ADD -> RENAME -> DROP + renameIndexColumn
        String sourceTable = "src_orders";
        String renamedTable = "tgt_orders_renamed";

        ScriptProcessNode scriptNode = new ScriptProcessNode("js_processor");
        scriptNode.setId("js-single-node");
        scriptNode.setName("js-single-node");
        ReflectionTestUtils.setField(scriptNode, "trialRunUnavailable", true);

        TableIndexColumn idxCol = new TableIndexColumn();
        idxCol.setColumnName("biz_code");
        idxCol.setColumnPosition(1);
        idxCol.setColumnIsAsc(true);
        TableIndex bizIdx = new TableIndex();
        bizIdx.setIndexName("idx_biz_code");
        bizIdx.setColumns(new ArrayList<>(List.of(idxCol)));

        TableIndexColumn keepCol = new TableIndexColumn();
        keepCol.setColumnName("id");
        keepCol.setColumnPosition(1);
        keepCol.setColumnIsAsc(true);
        TableIndex idIdx = new TableIndex();
        idIdx.setIndexName("idx_id");
        idIdx.setColumns(new ArrayList<>(List.of(keepCol)));

        Schema prevOut = new Schema();
        prevOut.setName(renamedTable);
        prevOut.setOriginalName(renamedTable);
        prevOut.setAncestorsName(sourceTable);
        prevOut.setFields(new ArrayList<>(Arrays.asList(
                schemaField("id", "id", "integer"),
                schemaField("biz_code", "biz_code", "character varying(32)"),
                schemaField("js_custom", null, "character varying(64)"))));
        prevOut.setIndices(new ArrayList<>(Arrays.asList(bizIdx, idIdx)));
        scriptNode.setOutputSchema(prevOut);

        // Step A: ADD COLUMN extra_a（DDL tableId 为源表名 src_orders，而 input.originalName 已为改名后 tgt_orders_renamed）
        TapNewFieldEvent addEv = new TapNewFieldEvent().field(new TapField("extra_a", "character varying(32)"));
        addEv.setTableId(sourceTable);
        Schema inputAfterAdd = renamedSchema(renamedTable, sourceTable,
                schemaField("id", "id", "integer"),
                schemaField("biz_code", "biz_code", "character varying(32)"),
                schemaField("extra_a", "extra_a", "character varying(32)"));
        assertTrue(ScriptDdlSchemaMerger.isDdlTable(inputAfterAdd, addEv),
                "isDdlTable 必须优先按 ancestorsName 命中上游改名后的表");
        scriptNode.fieldDdlEvent(addEv);
        Schema outAfterAdd = scriptNode.mergeSchema(List.of(inputAfterAdd), null, null);
        assertEquals(List.of("id", "biz_code", "js_custom", "extra_a"), fieldNames(outAfterAdd));

        // Step B: RENAME COLUMN biz_code -> biz_code_v2，验证 previousIndices 中索引列名同步更新为 biz_code_v2
        scriptNode.setOutputSchema(outAfterAdd);
        TapAlterFieldNameEvent renameEv = new TapAlterFieldNameEvent();
        renameEv.setTableId(sourceTable);
        renameEv.setNameChange(new ValueChange<>("biz_code", "biz_code_v2"));
        Schema inputAfterRename = renamedSchema(renamedTable, sourceTable,
                schemaField("id", "id", "integer"),
                schemaField("biz_code_v2", "biz_code_v2", "character varying(32)"),
                schemaField("extra_a", "extra_a", "character varying(32)"));
        scriptNode.fieldDdlEvent(renameEv);
        Schema outAfterRename = scriptNode.mergeSchema(List.of(inputAfterRename), null, null);
        assertEquals(List.of("id", "biz_code_v2", "js_custom", "extra_a"), fieldNames(outAfterRename));
        TableIndex renamedBizIdx = outAfterRename.getIndices().stream()
                .filter(i -> "idx_biz_code".equals(i.getIndexName())).findFirst().orElseThrow();
        assertEquals("biz_code_v2", renamedBizIdx.getColumns().get(0).getColumnName(),
                "renameIndexColumn 必须将索引列 biz_code 同步改名为 biz_code_v2");

        // Step C: DROP COLUMN biz_code_v2，验证失效索引 idx_biz_code 被剔除，但 idx_id 与 js_custom 完好保留
        scriptNode.setOutputSchema(outAfterRename);
        TapDropFieldEvent dropEv = new TapDropFieldEvent();
        dropEv.setTableId(sourceTable);
        dropEv.setFieldName("biz_code_v2");
        Schema inputAfterDrop = renamedSchema(renamedTable, sourceTable,
                schemaField("id", "id", "integer"),
                schemaField("extra_a", "extra_a", "character varying(32)"));
        scriptNode.fieldDdlEvent(dropEv);
        Schema outAfterDrop = scriptNode.mergeSchema(List.of(inputAfterDrop), null, null);
        assertEquals(List.of("id", "js_custom", "extra_a"), fieldNames(outAfterDrop));
        assertEquals(List.of("idx_id"),
                outAfterDrop.getIndices().stream().map(TableIndex::getIndexName).collect(Collectors.toList()),
                "删列后失效索引 idx_biz_code 必须被剔除，正常索引 idx_id 必须保留");

        // 2. 真 PG 端到端链路：表改名 + JS 加工，连续 ADD -> RENAME -> DROP 叠加并保住 JS 自定义列
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_08_chain");
        String srcTbl = pair.table();
        String tgtTbl = harness.uniqueTable("ddl64_08_tgt");
        harness.onClose(() -> pair.targetJdbc().dropTableIfExists(tgtTbl));
        pair.sourceJdbc().execute("CREATE TABLE \"" + srcTbl + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTbl + "\" (id, name) VALUES (?, ?)", 1, "seed");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-08-" + srcTbl,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(srcTbl))
                .addTableRename("proc-rn-08", null, null, null, List.of(new TableRenameTableInfo(srcTbl, srcTbl, tgtTbl)))
                .addStandardJs("proc-js-08", "record.js_flag = 'KEEP'; return record;")
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode jsDto =
                (com.tapdata.tm.commons.dag.process.StandardMigrateJsProcessorNode) TaskDtoBuilder.findNode(task, "proc-js-08");
        Schema initOut = renamedSchema(tgtTbl, srcTbl,
                pkIntField("id", 1), varcharField("name", 64, 2, true),
                schemaField("js_flag", null, "character varying(32)"));
        initOut.getFields().get(2).setTapType("{\"type\":10,\"bytes\":32}");
        jsDto.setOutputSchema(new ArrayList<>(List.of(initOut)));

        String taskId = prepareAndStartCdcWithProcessorMetadata(
                pair, task, TaskFixture.defaultTableFields("postgres"), "pg-src-" + srcTbl, "proc-js-08", initOut);
        try {
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tgtTbl, "id", 1, Map.of("name", "seed", "js_flag", "KEEP"), Duration.ofSeconds(60));

            pair.sourceJdbc().execute("ALTER TABLE \"" + srcTbl + "\" ADD COLUMN tmp_col VARCHAR(32)");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), tgtTbl, "tmp_col", "character varying(32)", Duration.ofSeconds(60));
            pair.sourceJdbc().execute("ALTER TABLE \"" + srcTbl + "\" RENAME COLUMN tmp_col TO mid_col");
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), tgtTbl, "mid_col", "character varying(32)", Duration.ofSeconds(60));
            pair.sourceJdbc().execute("ALTER TABLE \"" + srcTbl + "\" DROP COLUMN mid_col");
            awaitColumnAbsent(pair.targetJdbc(), tgtTbl, "mid_col", Duration.ofSeconds(45));

            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTbl + "\" (id, name) VALUES (?, ?)", 2, "after_chain");
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tgtTbl, "id", 2, Map.of("name", "after_chain", "js_flag", "KEEP"), Duration.ofSeconds(60));
            assertTrue(pair.targetJdbc().columnTypes(tgtTbl).containsKey("js_flag"),
                    "连续 ADD->RENAME->DROP 后目标表必须保留 JS 自定义列 js_flag");
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            try {
                harness.stopCleanly(taskId);
            } finally {
                pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
                pair.sourceJdbc().dropTableIfExists(srcTbl);
                pair.targetJdbc().dropTableIfExists(tgtTbl);
                EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-06.4-09 PG 并表节点（HazelcastMigrateUnionProcessorNode）透传建表跳过标记与列 DDL 表名收敛")
    void eng06_4_09_pgMigrateUnionSkipsPhysicalCreateTableAndConvergesColumnDdlToUnionTarget() throws Exception {
        FakePdkToPgPair pair = newFakePdkToPgPair("ddl64_09_u1");
        String src1 = pair.table();
        String src2 = harness.uniqueTable("ddl64_09_u2");
        String unionTarget = harness.uniqueTable("ddl64_09_union");
        String dynNewTable = harness.uniqueTable("ddl64_09_dyn");
        harness.onClose(() -> {
            pair.targetJdbc().dropTableIfExists(unionTarget);
            pair.targetJdbc().dropTableIfExists(dynNewTable);
        });
        pair.source().withDefaultTable(src2);
        pair.source().seedBatchRow(src1, mapOf("id", 1, "name", "from_s1"));
        pair.source().seedBatchRow(src2, mapOf("id", 2, "name", "from_s2"));

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-09-" + src1,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(src1, src2))
                .addMigrateUnion("proc-union", unionTarget)
                .build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(src1, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE)),
                        TaskFixture.TableModelSpec.table(src2, TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE))));
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), unionTarget, 2, Duration.ofSeconds(60));

            // 1. 源端发 TapCreateTableEvent -> 经并表节点打上 SKIP_TARGET_CREATE_TABLE=true，目标 PG 绝不物理建 dynNewTable
            TapTable dynTapTable = new TapTable(dynNewTable);
            dynTapTable.add(new TapField("id", "INT").primaryKeyPos(1).nullable(false));
            dynTapTable.add(new TapField("name", "STRING").nullable(true));
            pair.source().emitCreateTable(dynTapTable);

            // 2. 源端发列级 DDL（在 src1 上加列）-> tableId 收敛至 unionTarget，目标 PG 并表物理增列且后续 CDC 落库
            TapField unionNewCol = new TapField("union_extra", "STRING")
                    .tapType(new io.tapdata.entity.schema.type.TapString().bytes(64L)).nullable(true);
            pair.source()
                    .emitNewField(src1, unionNewCol)
                    .emitInsert(src1, mapOf("id", 3, "name", "s1_new", "union_extra", "u_val_3"));

            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), unionTarget, "union_extra", "character varying", Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), unionTarget, "id", 3,
                    Map.of("name", "s1_new", "union_extra", "u_val_3"), Duration.ofSeconds(60));
            assertFalse(pair.targetJdbc().tableExists(dynNewTable),
                    "经并表节点的 TapCreateTableEvent 必须打 SKIP_TARGET_CREATE_TABLE=true 跳过目标物理建表 " + dynNewTable);
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            stopCleanlyAndDropTargetTables(taskId, pair.targetJdbc(), unionTarget, dynNewTable);
        }
    }

    @Test
    @DisplayName("ENG-06.4-10 handleSchemaChange + updateMemoryFromDDLInfoMap 全链重推演（MergeTableNode 双表刷新与 11009/11012/11013/11014/11015 异常码矩阵）")
    void eng06_4_10_updateMemoryFromDdlInfoMapMergeDualRefreshAndErrorCodesMatrix() {
        // 1. MergeTableNode 双表刷新（HazelcastBaseNode:942-944 同时刷新 nodeId 与事件原表模型）
        MergeTableNode mergeDto = new MergeTableNode();
        mergeDto.setId("merge-node-1");
        mergeDto.setName("merge-node-1");
        TaskDto mergeTask = new TaskDto();
        com.tapdata.tm.commons.task.dto.Dag dagDto = new com.tapdata.tm.commons.task.dto.Dag();
        dagDto.setNodes(Collections.singletonList(mergeDto));
        dagDto.setEdges(Collections.emptyList());
        DAG newDag = DAG.build(dagDto);
        mergeTask.setDag(newDag);

        ProcessorBaseContext mergeCtx = mock(ProcessorBaseContext.class);
        when(mergeCtx.getNode()).thenReturn((Node) mergeDto);
        when(mergeCtx.getTaskDto()).thenReturn(mergeTask);

        List<String> refreshedTableNames = new ArrayList<>();
        BaseNodeMemoryAccess mergeNode = new BaseNodeMemoryAccess(mergeCtx, refreshedTableNames);

        TapNewFieldEvent ddlEv = new TapNewFieldEvent();
        ddlEv.setTableId("sub_orders");
        ddlEv.addInfo(BaseNodeMemoryAccess.NEW_DAG_KEY, newDag);
        TapdataEvent wrappedDdl = wrap(ddlEv);
        mergeNode.updateMemoryFromDDLInfoMap(wrappedDdl);
        assertEquals(List.of("merge-node-1", "sub_orders"), refreshedTableNames,
                "MergeTableNode 下 updateMemoryFromDDLInfoMap:942-944 必须依次刷新节点 ID 与事件原表模型");

        // 2. 错误码 11009 (UPDATE_TAP_TABLE_QUALIFIED_NAME_EMPTY)
        TapTableMap<String, TapTable> emptyMap = TapTableMap.create("n-err");
        TapCodeException ex11009 = assertThrows(TapCodeException.class, () ->
                BaseNodeMemoryAccess.callUpdateTapTableWhenDdl("missing_tbl", "", mock(DAGDataServiceImpl.class), emptyMap, ddlEv));
        assertEquals(TaskProcessorExCode_11.UPDATE_TAP_TABLE_QUALIFIED_NAME_EMPTY, ex11009.getCode());

        // 3. 错误码 11015 (TRANSFORM_METADATA_ID_NULL)：无 qualifiedNameIdMap 时 metadata.id 仍为 null
        TapTableMap<String, TapTable> existingMap = TapTableMap.create("n-err-11015");
        existingMap.putNew("t1", new TapTable("t1"), "qn_t1");
        DAGDataServiceImpl dds = mock(DAGDataServiceImpl.class);
        when(dds.getTapTable("qn_t1")).thenReturn(new TapTable("t1"));
        MetadataInstancesDto nullIdMeta = new MetadataInstancesDto();
        nullIdMeta.setId(null);
        when(dds.getMetadata("qn_t1")).thenReturn(nullIdMeta);
        TapNewFieldEvent evNoIdMap = new TapNewFieldEvent();
        evNoIdMap.setTableId("t1");
        evNoIdMap.addInfo(BaseNodeMemoryAccess.UPDATE_METADATA_KEY, new LinkedHashMap<>());
        TapCodeException ex11015 = assertThrows(TapCodeException.class, () ->
                BaseNodeMemoryAccess.callUpdateTapTableWhenDdl("t1", "qn_t1", dds, existingMap, evNoIdMap));
        assertEquals(TaskProcessorExCode_11.TRANSFORM_METADATA_ID_NULL, ex11015.getCode());

        // 4. 错误码 11012 (UPDATE_MEMORY_DAG_FAILED)
        ProcessorBaseContext failDagCtx = mock(ProcessorBaseContext.class);
        DatabaseNode plainNode = new DatabaseNode();
        plainNode.setId("n-fail");
        when(failDagCtx.getNode()).thenReturn((Node) plainNode);
        when(failDagCtx.getTaskDto()).thenThrow(new RuntimeException("dag fail"));
        BaseNodeMemoryAccess failDagNode = new BaseNodeMemoryAccess(failDagCtx, null);
        TapCodeException ex11012 = assertThrows(TapCodeException.class, () -> failDagNode.updateMemoryFromDDLInfoMap(wrappedDdl));
        assertEquals(TaskProcessorExCode_11.UPDATE_MEMORY_DAG_FAILED, ex11012.getCode());

        // 5. 错误码 11013 (UPDATE_MEMORY_NODE_CONFIG_FAILED)
        ProcessorBaseContext failNodeCtx = mock(ProcessorBaseContext.class);
        when(failNodeCtx.getNode()).thenReturn((Node) plainNode);
        when(failNodeCtx.getTaskDto()).thenReturn(mergeTask);
        BaseNodeMemoryAccess failNodeCfg = new BaseNodeMemoryAccess(failNodeCtx, null) {
            @Override
            protected void updateNodeConfig(TapdataEvent tapdataEvent) {
                throw new RuntimeException("node config fail");
            }
        };
        TapCodeException ex11013 = assertThrows(TapCodeException.class, () -> failNodeCfg.updateMemoryFromDDLInfoMap(wrappedDdl));
        assertEquals(TaskProcessorExCode_11.UPDATE_MEMORY_NODE_CONFIG_FAILED, ex11013.getCode());

        // 6. 错误码 11014 (UPDATE_MEMORY_TAP_TABLE_FAILED)
        ProcessorBaseContext failTblCtx = mock(ProcessorBaseContext.class);
        when(failTblCtx.getNode()).thenReturn((Node) plainNode);
        when(failTblCtx.getTaskDto()).thenReturn(mergeTask);
        BaseNodeMemoryAccess failTblNode = new BaseNodeMemoryAccess(failTblCtx, null) {
            @Override
            protected void updateTapTable(TapdataEvent tapdataEvent, String tableName) {
                throw new RuntimeException("tap table fail");
            }
        };
        TapCodeException ex11014 = assertThrows(TapCodeException.class, () -> failTblNode.updateMemoryFromDDLInfoMap(wrappedDdl));
        assertEquals(TaskProcessorExCode_11.UPDATE_MEMORY_TAP_TABLE_FAILED, ex11014.getCode());
    }

    @Test
    @DisplayName("ENG-06.4-11 增删字段节点 fieldDdlEvent 过滤边界（仅 REMOVE/CREATE）、死类 DDLEventBucket 纠偏与双源表 PG 交错 DDL+CDC 栅栏")
    void eng06_4_11_fieldAddDelDdlFilterDdlEventBucketCorrectionAndDualTablePgBarrier() throws Exception {
        // 1. FieldAddDelProcessorNode#fieldDdlEvent:171-177 仅对 REMOVE/CREATE 调用 matchPdkFieldEvent，忽略 RENAME/CONVERT 等操作
        FieldAddDelProcessorNode addDelNode = new FieldAddDelProcessorNode();
        FieldProcessorNode.Operation removeOp = TaskDtoBuilder.fieldOp("REMOVE", "old_col", null, null);
        FieldProcessorNode.Operation createOp = TaskDtoBuilder.fieldOp("CREATE", "new_col", null, "VARCHAR");
        FieldProcessorNode.Operation renameOp = TaskDtoBuilder.fieldOp("RENAME", "old_col", "target_col", null);
        addDelNode.setOperations(new ArrayList<>(Arrays.asList(removeOp, createOp, renameOp)));

        TapAlterFieldNameEvent renameColEv = new TapAlterFieldNameEvent();
        renameColEv.setTableId("t_add_del");
        renameColEv.setNameChange(new ValueChange<>("old_col", "renamed_col"));
        addDelNode.fieldDdlEvent(renameColEv);

        assertEquals("renamed_col", removeOp.getField(), "REMOVE 操作必须随改名 DDL 同步更新 field 名");
        assertEquals("old_col", renameOp.getField(), "非 REMOVE/CREATE 的操作在 FieldAddDelProcessorNode#fieldDdlEvent 中不被更新");

        // 2. 纠偏死类 DDLEventBucket（主链路零引用）：验证仅接收 TapDDLEvent 忽略 DML，以及 60s 超时判定契约
        DDLEventBucket bucket = DDLEventBucket.create();
        assertFalse(bucket.isTimeOut(), "空桶不应超时");
        TapdataEvent dmlWrapped = new TapdataEvent();
        dmlWrapped.setTapEvent(TapInsertRecordEvent.create().table("t1").after(mapOf("id", 1)));
        bucket.addEvent(dmlWrapped);
        assertTrue(bucket.getTapDDLEventList().isEmpty(), "DDLEventBucket 应忽略非 TapDDLEvent 事件");

        TapdataEvent ddlWrapped = wrap(renameColEv);
        bucket.addEvent(ddlWrapped);
        assertEquals(1, bucket.getTapDDLEventList().size());
        assertFalse(bucket.isTimeOut(), "刚入桶事件未超 60000ms 不应超时");
        bucket.setLastUpdateTime(System.currentTimeMillis() - 65_000L);
        assertTrue(bucket.isTimeOut(), "距上次更新时间超 60000ms 后 isTimeOut 应返回 true");

        // 3. 真 PG 双表交错 DDL + CDC 汇聚到同一目标库：验证 processTargetEvents 栅栏保障两表无漏列与乱序
        EngineFeatureHarness.DbPair pair = newPgDdlPair("ddl64_11_a");
        String tableA = pair.table();
        String tableB = harness.uniqueTable("ddl64_11_b");
        harness.onClose(() -> {
            pair.sourceJdbc().dropTableIfExists(tableB);
            pair.targetJdbc().dropTableIfExists(tableB);
        });
        pair.sourceJdbc().execute("CREATE TABLE \"" + tableA + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().execute("CREATE TABLE \"" + tableB + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tableA + "\" (id, name) VALUES (?, ?)", 1, "a1");
        pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tableB + "\" (id, name) VALUES (?, ?)", 1, "b1");

        TaskDto task = TaskDtoBuilder.migratePipeline(
                        harness.newObjectIdHex(), "it-eng064-11-" + tableA,
                        pair.sourceSpec().id, pair.targetSpec().id, List.of(tableA, tableB)).build();
        TaskDtoBuilder.configureSourceDdl(task, DDLConfiguration.SYNCHRONIZATION, Collections.emptyList());

        String taskId = harness.prepareAndStartCdc(
                pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(tableA, TaskFixture.defaultTableFields("postgres")),
                        TaskFixture.TableModelSpec.table(tableB, TaskFixture.defaultTableFields("postgres"))),
                "pg-src-" + tableA);
        try {
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tableA, 1, Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), tableB, 1, Duration.ofSeconds(60));

            // 双表交错触发 DDL + DML
            pair.sourceJdbc().execute("ALTER TABLE \"" + tableA + "\" ADD COLUMN col_a VARCHAR(32)");
            pair.sourceJdbc().execute("ALTER TABLE \"" + tableB + "\" ADD COLUMN col_b VARCHAR(32)");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tableA + "\" (id, name, col_a) VALUES (?, ?, ?)", 2, "a2", "va2");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + tableB + "\" (id, name, col_b) VALUES (?, ?, ?)", 2, "b2", "vb2");

            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), tableA, "col_a", "character varying(32)", Duration.ofSeconds(60));
            EngineRedLineAssertions.assertDdlColumnApplied(
                    pair.targetJdbc(), tableB, "col_b", "character varying(32)", Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tableA, "id", 2, Map.of("name", "a2", "col_a", "va2"), Duration.ofSeconds(60));
            EngineFeatureHarness.awaitRowEquals(
                    pair.targetJdbc(), tableB, "id", 2, Map.of("name", "b2", "col_b", "vb2"), Duration.ofSeconds(60));
            assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
        } finally {
            try {
                harness.stopCleanly(taskId);
            } finally {
                pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
                pair.sourceJdbc().dropTableIfExists(tableA);
                pair.sourceJdbc().dropTableIfExists(tableB);
                pair.targetJdbc().dropTableIfExists(tableA);
                pair.targetJdbc().dropTableIfExists(tableB);
                EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
            }
        }
    }

    private static String prepareAndStartCdcWithProcessorMetadata(
            EngineFeatureHarness.DbPair pair,
            TaskDto taskDto,
            List<Field> sourceFields,
            String sourceNodeId,
            String processorNodeId,
            Schema processorOutputSchema) {
        Node<?> srcNode = TaskDtoBuilder.findNode(taskDto, TaskDtoBuilder.SOURCE_NODE_ID);
        srcNode.setId(sourceNodeId);
        for (Edge edge : taskDto.getDag().getEdges()) {
            if (TaskDtoBuilder.SOURCE_NODE_ID.equals(edge.getSource())) {
                edge.setSource(sourceNodeId);
            }
        }
        taskDto.setDag(DAG.build(taskDto.getDag().toDag()));
        TaskFixture.prepareCustom(
                harness.runtime(),
                taskDto,
                List.of(pair.sourceSpec(), pair.targetSpec()),
                Map.of(sourceNodeId, List.of(TaskFixture.TableModelSpec.table(pair.table(), sourceFields))));

        // 对齐生产 TM 下发的 Task/transformAllParam/{taskId}：补充加工节点 PN_<nodeId>_<tableName> 元数据模型
        // 供快照清空 outputSchema 后的增量 DDL 重推演（ScriptDdlSchemaMerger / MigrateScriptProcessNode#findPreviousOutput）读取
        String taskIdHex = taskDto.getId().toHexString();
        String procQn = com.tapdata.tm.commons.util.MetaDataBuilderUtils.generateQualifiedName(
                com.tapdata.tm.commons.util.MetaType.processor_node.name(),
                processorNodeId,
                processorOutputSchema.getOriginalName());
        MetadataInstancesDto procMeta = new MetadataInstancesDto();
        procMeta.setId(new org.bson.types.ObjectId());
        procMeta.setMetaType(com.tapdata.tm.commons.util.MetaType.processor_node.name());
        procMeta.setName(processorOutputSchema.getName());
        procMeta.setOriginalName(processorOutputSchema.getOriginalName());
        procMeta.setAncestorsName(processorOutputSchema.getAncestorsName());
        procMeta.setQualifiedName(procQn);
        procMeta.setNodeId(processorNodeId);
        procMeta.setDatabaseId(pair.sourceSpec().id);
        procMeta.setSourceType(com.tapdata.tm.commons.schema.bean.SourceTypeEnum.VIRTUAL.name());
        procMeta.setFields(processorOutputSchema.getFields());
        com.tapdata.tm.commons.schema.bean.SourceDto srcDto = new com.tapdata.tm.commons.schema.bean.SourceDto();
        srcDto.set_id(pair.sourceSpec().id);
        srcDto.setName(pair.sourceSpec().id);
        procMeta.setSource(srcDto);
        processorOutputSchema.setDatabaseId(pair.sourceSpec().id);
        @SuppressWarnings("unchecked")
        Map<String, Object> transformParam = (Map<String, Object>) org.springframework.test.util.ReflectionTestUtils
                .getField(harness.tm(), "transformAllParams");
        if (transformParam != null && transformParam.get(taskIdHex) instanceof Map<?, ?> paramMap) {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> metaList = (List<Map<String, Object>>) paramMap.get("metadataInstancesDtoList");
            if (metaList != null) {
                metaList.add(harness.runtime().toMap(procMeta));
            }
        }
        String taskId = harness.runtime().submitTask(taskDto);
        harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
        harness.runtime().awaitSyncStage(taskId, "CDC", 120);
        return taskId;
    }

    private static EngineFeatureHarness.DbPair newPgDdlPair(String tablePrefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(tablePrefix);
        pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        pair.sourceSpec().config.put("ddlTriggerEnable", true);
        pair.sourceSpec().config.put("ddlTriggerSchema", "public");
        return pair;
    }

    private static FakePdkToPgPair newFakePdkToPgPair(String tablePrefix) {
        RealConnectorGate.require("postgresql");
        String table = harness.uniqueTable(tablePrefix);
        FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_" + tablePrefix).withDefaultTable(table);
        harness.onClose(srcEp::close);
        TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(harness.newObjectIdHex(), srcEp.hubKey())
                .name("fake-src-" + table);

        DbForgeLeasePool.LeaseEndpoint tgt = DbForgeProvisioner.acquireSlot("pg_tgt", DbType.POSTGRESQL);
        String schema = (tgt.schema() != null && !tgt.schema().isBlank()) ? tgt.schema() : "public";
        TaskFixture.ConnSpec tgtSpec = TaskFixture.ConnSpec.postgresql(
                harness.newObjectIdHex(), tgt.host(), tgt.port(), tgt.username(), tgt.password(), tgt.database(), schema)
                .name("pg-tgt-" + table);
        String jdbcUrl = "jdbc:postgresql://" + tgt.host() + ":" + tgt.port() + "/" + tgt.database();
        DirectDbVerifiers.DirectJdbcVerifier tgtJdbc = DirectDbVerifiers.jdbc(jdbcUrl, tgt.username(), tgt.password());
        harness.onClose(() -> tgtJdbc.dropTableIfExists(table));
        return new FakePdkToPgPair(table, srcSpec, tgtSpec, srcEp, tgtJdbc);
    }

    private static void stopCleanlyAndCleanupPgDdl(String taskId, EngineFeatureHarness.DbPair pair, String table) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            pair.sourceJdbc().dropPgEventTriggerWithWarn("_tapdata_intercept_ddl");
            pair.sourceJdbc().dropTableIfExists(table);
            pair.targetJdbc().dropTableIfExists(table);
            EngineFeatureHarness.cleanupPgReplicationSlotsForTask(pair.sourceJdbc(), harness.tm(), taskId);
        }
    }

    private static void stopCleanlyAndDropTargetTables(
            String taskId, DirectDbVerifiers.DirectJdbcVerifier targetJdbc, String... tables) {
        try {
            harness.stopCleanly(taskId);
        } finally {
            for (String t : tables) {
                targetJdbc.dropTableIfExists(t);
            }
        }
    }

    private static void awaitColumnAbsent(
            DirectDbVerifiers.DirectJdbcVerifier verifier, String table, String columnName, Duration timeout) {
        ItAwait.awaitUntil(timeout, Duration.ofMillis(300), () -> {
            try {
                for (String col : verifier.columnTypes(table).keySet()) {
                    if (col != null && col.equalsIgnoreCase(columnName)) {
                        return false;
                    }
                }
                return true;
            } catch (SQLException e) {
                return false;
            }
        }, "等待目标 PG 表 " + table + " 列 " + columnName + " 物理删除");
    }

    private static Field pkIntField(String name, int pos) {
        Field f = TaskFixture.field(name, "integer", "{\"type\":8,\"minValue\":-2147483648,\"maxValue\":2147483647}", true, pos);
        f.setPrimaryKeyPosition(1);
        f.setIsNullable(false);
        return f;
    }

    private static Field varcharField(String name, int len, int pos, boolean nullable) {
        Field f = TaskFixture.field(name, "character varying(" + len + ")", "{\"type\":10,\"bytes\":" + len + "}", false, pos);
        f.setIsNullable(nullable);
        return f;
    }

    private static Field schemaField(String name, String originalName, String dataType) {
        Field f = new Field();
        f.setFieldName(name);
        f.setOriginalFieldName(originalName);
        f.setDataType(dataType);
        f.setDataTypeTemp(dataType);
        return f;
    }

    private static Schema renamedSchema(String name, String ancestorsName, Field... fields) {
        Schema s = new Schema();
        s.setName(name);
        s.setOriginalName(name);
        s.setAncestorsName(ancestorsName);
        s.setFields(new ArrayList<>(Arrays.asList(fields)));
        return s;
    }

    private static List<String> fieldNames(Schema s) {
        return s.getFields().stream().map(Field::getFieldName).collect(Collectors.toList());
    }

    private static TapdataEvent wrap(TapEvent ev) {
        TapdataEvent wrapped = new TapdataEvent();
        wrapped.setTapEvent(ev);
        return wrapped;
    }

    private static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<>();
        for (int i = 0; i < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }

    private record FakePdkToPgPair(
            String table,
            TaskFixture.ConnSpec sourceSpec,
            TaskFixture.ConnSpec targetSpec,
            FakePdkHub.Endpoint source,
            DirectDbVerifiers.DirectJdbcVerifier targetJdbc) {
    }

    private static final class RenameTableNodeAccess extends HazelcastRenameTableProcessorNode {
        RenameTableNodeAccess(ProcessorBaseContext ctx) {
            super(ctx);
        }

        void callTryProcess(TapdataEvent ev) {
            tryProcess(ev, (out, res) -> {
            });
        }
    }

    private static final class MigrateFieldRenameAccess extends HazelcastMigrateFieldRenameProcessorNode {
        MigrateFieldRenameAccess(ProcessorBaseContext ctx) {
            super(ctx);
        }

        TapdataEvent callTryProcess(TapdataEvent ev) {
            AtomicReference<TapdataEvent> ref = new AtomicReference<>();
            tryProcess(ev, (out, res) -> ref.set(out));
            return ref.get();
        }
    }

    private static class BaseNodeMemoryAccess extends HazelcastBaseNode {
        static final String NEW_DAG_KEY = NEW_DAG_INFO_KEY;
        static final String UPDATE_METADATA_KEY = UPDATE_METADATA_INFO_KEY;
        private final List<String> refreshedTables;

        BaseNodeMemoryAccess(ProcessorBaseContext ctx, List<String> refreshedTables) {
            super(ctx);
            this.refreshedTables = refreshedTables;
            this.obsLogger = mock(ObsLogger.class);
        }

        @Override
        protected void updateTapTable(TapdataEvent tapdataEvent, String tableName) {
            if (refreshedTables != null) {
                refreshedTables.add(tableName);
                return;
            }
            super.updateTapTable(tapdataEvent, tableName);
        }

        static void callUpdateTapTableWhenDdl(
                String tableName,
                String qualifiedName,
                DAGDataServiceImpl dds,
                TapTableMap<String, TapTable> map,
                TapEvent ev) {
            updateTapTableWhenDDLEvent(tableName, qualifiedName, dds, map, ev);
        }
    }

    private static JsonNode decodeResultWithHistoryV2(byte[] body) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        String raw = new String(body, StandardCharsets.UTF_8).trim();
        String b64 = (raw.startsWith("\"") && raw.endsWith("\"")) ? mapper.readValue(raw, String.class) : raw;
        byte[] gz = Base64.getDecoder().decode(b64);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(gz))) {
            byte[] buf = new byte[4096];
            int n;
            while ((n = gis.read(buf)) != -1) {
                out.write(buf, 0, n);
            }
        }
        return mapper.readTree(out.toByteArray());
    }

    private static String findMfrSourceFieldNameInCapturedDag(
            List<JsonNode> results, String taskId, String nodeId, String tableName, String targetFieldName) {
        for (int i = results.size() - 1; i >= 0; i--) {
            JsonNode root = results.get(i);
            if (!taskId.equals(root.path("taskId").asText())) {
                continue;
            }
            for (JsonNode node : root.path("dag").path("nodes")) {
                if (!nodeId.equals(node.path("id").asText())) {
                    continue;
                }
                for (JsonNode tfi : node.path("fieldsMapping")) {
                    if (!tableName.equals(tfi.path("previousTableName").asText())
                            && !tableName.equals(tfi.path("originTableName").asText())) {
                        continue;
                    }
                    for (JsonNode f : tfi.path("fields")) {
                        if (targetFieldName.equals(f.path("targetFieldName").asText())) {
                            return f.path("sourceFieldName").asText(null);
                        }
                    }
                }
            }
        }
        return null;
    }
}
