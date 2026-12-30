package io.tapdata.engine.it;

import com.tapdata.entity.task.ExistsDataProcessEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DataParentNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("Stage 6C [ENG-07.2] MongoDB 已有集合三策略、哨兵存活与 schema 探测降级")
class TargetExistDataAndSchemaMongoIT {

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
    @DisplayName("ENG-07.2-08 MongoDB 已有集合三策略（dropTable/removeData/keepData）及纯增量哨兵文档存活")
    void shouldHonorMongoExistDataPoliciesAndKeepSentinelOnPureCdc() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 1) 全量 dropTable：删集合重建，旧索引和哨兵文档消失
            EngineFeatureHarness.DbPair dropPair = h.mongoToMongoWithGate("m_drop");
            String cDrop = dropPair.table();
            dropPair.sourceMongo().collection(cDrop).insertOne(new Document("_id", 1).append("name", "n1"));
            dropPair.targetMongo().collection(cDrop).insertOne(new Document("_id", -1).append("name", "sentinel"));
            dropPair.targetMongo().collection(cDrop).createIndex(new Document("name", 1));
            String taskDrop = h.newObjectIdHex();
            TaskDto dtoDrop = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildFullSyncTask(taskDrop, "s6c-072-08-drop",
                            dropPair.sourceSpec().id, dropPair.targetSpec().id, List.of(cDrop)), h);
            TaskDtoBuilder.configureTargetWrite(dtoDrop, "dropTable", "updateOrInsert", null, false, 1, false);
            cleanup.register(() -> h.stopIfRunning(taskDrop));
            TaskFixture.prepareCustom(h.runtime(), dtoDrop, List.of(dropPair.sourceSpec(), dropPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(cDrop, Stage6CWriteSupport.mongoIdNameFields()))));
            h.runtime().submitTask(dtoDrop);
            h.trackTask(taskDrop);
            h.runtime().awaitTaskStatus(taskDrop, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, dropPair.targetMongo().count(cDrop));
            assertNull(dropPair.targetMongo().findFirstByField(cDrop, "_id", -1));
            assertEquals(List.of("_id_"), dropPair.targetMongo().indexNames(cDrop));

            // 2) 全量 keepData：保留旧哨兵文档并合并
            EngineFeatureHarness.DbPair keepPair = h.mongoToMongoWithGate("m_keep");
            String cKeep = keepPair.table();
            keepPair.sourceMongo().collection(cKeep).insertOne(new Document("_id", 1).append("name", "n1"));
            keepPair.targetMongo().collection(cKeep).insertOne(new Document("_id", -1).append("name", "sentinel"));
            String taskKeep = h.newObjectIdHex();
            TaskDto dtoKeep = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildFullSyncTask(taskKeep, "s6c-072-08-keep",
                            keepPair.sourceSpec().id, keepPair.targetSpec().id, List.of(cKeep)), h);
            TaskDtoBuilder.configureTargetWrite(dtoKeep, "keepData", "updateOrInsert", null, false, 1, false);
            cleanup.register(() -> h.stopIfRunning(taskKeep));
            TaskFixture.prepareCustom(h.runtime(), dtoKeep, List.of(keepPair.sourceSpec(), keepPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(cKeep, Stage6CWriteSupport.mongoIdNameFields()))));
            h.runtime().submitTask(dtoKeep);
            h.trackTask(taskKeep);
            h.runtime().awaitTaskStatus(taskKeep, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(2L, keepPair.targetMongo().count(cKeep));
            assertEquals("sentinel", keepPair.targetMongo().findFirstByField(cKeep, "_id", -1).getString("name"));

            // 3) 纯增量 dropTable 与 removeData 下哨兵文档 100% 存活
            for (String mode : List.of("dropTable", "removeData")) {
                EngineFeatureHarness.DbPair cdcPair = h.mongoToMongoWithGate("m_cdc_" + mode);
                String cCdc = cdcPair.table();
                cdcPair.targetMongo().collection(cCdc).insertOne(new Document("_id", -1).append("name", "sentinel_" + mode));
                String taskCdc = h.newObjectIdHex();
                TaskDto dtoCdc = Stage6CWriteSupport.initTaskMetrics(
                        TaskDtoBuilder.buildPureCdcTask(taskCdc, "s6c-072-08-cdc-" + mode,
                                cdcPair.sourceSpec().id, cdcPair.targetSpec().id, List.of(cCdc)), h);
                TaskDtoBuilder.configureTargetWrite(dtoCdc, mode, "updateOrInsert", null, false, 1, false);
                cleanup.register(() -> h.stopIfRunning(taskCdc));
                h.prepareAndStartCdc(cdcPair, dtoCdc, Stage6CWriteSupport.mongoIdNameFields());
                cdcPair.sourceMongo().collection(cCdc).insertOne(new Document("_id", 10).append("name", "cdc_" + mode));
                EngineFeatureHarness.awaitMongoCount(cdcPair.targetMongo(), cCdc, 2L, Duration.ofSeconds(30));
                assertEquals("sentinel_" + mode, cdcPair.targetMongo().findFirstByField(cCdc, "_id", -1).getString("name"));
                h.stopCleanly(taskCdc);
            }

            // 4) 全量 removeData 置末位避免 XPASS 短路前序策略；与既有 DdlTableIndexLifecycleMongoIT:198-216 同根因（缺 ClearTableFunction）
            EngineFeatureHarness.DbPair rmPair = h.mongoToMongoWithGate("m_rm");
            String cRm = rmPair.table();
            rmPair.sourceMongo().collection(cRm).insertOne(new Document("_id", 1).append("name", "n1"));
            rmPair.targetMongo().collection(cRm).insertOne(new Document("_id", -1).append("name", "sentinel"));
            rmPair.targetMongo().collection(cRm).createIndex(new Document("name", 1));
            String taskRm = h.newObjectIdHex();
            TaskDto dtoRm = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildFullSyncTask(taskRm, "s6c-072-08-rm",
                            rmPair.sourceSpec().id, rmPair.targetSpec().id, List.of(cRm)), h);
            TaskDtoBuilder.configureTargetWrite(dtoRm, "removeData", "updateOrInsert", null, false, 1, false);
            cleanup.register(() -> h.stopIfRunning(taskRm));
            TaskFixture.prepareCustom(h.runtime(), dtoRm, List.of(rmPair.sourceSpec(), rmPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(cRm, Stage6CWriteSupport.mongoIdNameFields()))));
            h.runtime().submitTask(dtoRm);
            h.trackTask(taskRm);
            h.runtime().awaitTaskStatus(taskRm, 60, TaskDto.STATUS_COMPLETE);

            assertTrue(rmPair.targetMongo().indexNames(cRm).contains("name_1"), "removeData 必须保留原有集合索引");
            Document newDoc = rmPair.targetMongo().findFirstByField(cRm, "_id", 1);
            assertNotNull(newDoc, "removeData 新文档 _id=1 应成功写入");
            assertEquals("n1", newDoc.getString("name"));
            Set<Integer> actualIds = new LinkedHashSet<>();
            for (Document d : rmPair.targetMongo().collection(cRm).find()) {
                actualIds.add(d.getInteger("_id"));
            }
            assertTrue(actualIds.contains(1) && actualIds.stream().allMatch(id -> id == -1 || id == 1),
                    "集合文档集合仅允许新文档 1 与潜在残留旧哨兵 -1，实际=" + actualIds);

            Document sentinelDoc = rmPair.targetMongo().findFirstByField(cRm, "_id", -1);
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#143/ENG-DEF-TBD-6C-05",
                    "与 DdlTableIndexLifecycleMongoIT:198-216 同根因：mongodb-connector-2.12.0 未注册 ClearTableFunction，HazelcastTargetPdkDataNode#clearData 静默跳过导致旧哨兵残留",
                    "removeData 旧哨兵文档 _id=-1 残留",
                    () -> {
                        if (sentinelDoc != null) {
                            throw new AssertionError("removeData 旧哨兵文档 _id=-1 残留: " + sentinelDoc.toJson());
                        }
                    });
        }
    }

    @Test
    @DisplayName("ENG-07.2-09 discoverTargetPhysicalFields 失败降级回退逻辑模型与缓存分表名过滤缺口核查")
    void shouldFallbackToLogicalModelOnDiscoverErrorAndExposeCacheTablePrefixGap() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            // 1) discoverSchema 抛异常时仅 warn 并回退逻辑模型不阻断启动，且逻辑模型编解码写入可用
            String coll = h.uniqueTable("disc_fb");
            WriteEndpoint errTgtEp = WriteEndpoint.create("s6c_072_09").withDefaultTable(coll)
                    .discoverSchemaError(new IllegalStateException("Injected schema discovery boom"));
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_072_09").withDefaultTable(coll);
            cleanup.register(errTgtEp::close);
            cleanup.register(srcEp::close);

            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), errTgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-09-fb", srcSpec.id, tgtSpec.id, List.of(coll)), h);
            cleanup.register(() -> h.stopIfRunning(taskId));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, fakeIdNameFields()))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            @SuppressWarnings("unchecked")
            Map<String, Map<String, TapField>> discovered =
                    (Map<String, Map<String, TapField>>) ReflectionTestUtils.getField(targetNode, "discoveredTargetFieldMaps");
            assertTrue(discovered == null || discovered.isEmpty(), "discoverSchema 失败后应保持缓存为空回退逻辑模型");
            // 验证回退逻辑模型后真实 CDC 写入正常完成
            srcEp.emitInsert(coll, Stage6CWriteSupport.row("id", 7, "name", "logical_fallback_ok"));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100),
                    () -> errTgtEp.writeCalls().stream().anyMatch(c -> String.valueOf(c).contains("logical_fallback_ok")),
                    "discoverSchema 失败回退逻辑模型后仍应正常完成 DML 写入");
            h.stopCleanly(taskId);

            // 2) MongoDB SQL_MODE 负对照：共用表名 _TAP_EXACTLY_ONCE_CACHE 被 createTable 过滤跳过
            EngineFeatureHarness.DbPair mPair = h.mongoToMongoWithGate("eo_sql_neg");
            String mColl = mPair.table();
            String eoTaskId = h.newObjectIdHex();
            TaskDto eoTask = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(eoTaskId, "s6c-072-09-eo-sql",
                            mPair.sourceSpec().id, mPair.targetSpec().id, List.of(mColl)), h);
            TaskDtoBuilder.configureTargetWrite(eoTask, "dropTable", "updateOrInsert", null, true, 1, false);
            ((DataParentNode<?>) TaskDtoBuilder.findNode(eoTask, TaskDtoBuilder.TARGET_NODE_ID))
                    .setIncrementExactlyOnceEnableTimeWindowDay(1);
            cleanup.register(() -> h.stopIfRunning(eoTaskId));
            TaskFixture.prepareCustom(h.runtime(), eoTask, List.of(mPair.sourceSpec(), mPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(mColl, Stage6CWriteSupport.mongoIdNameFields()))));
            Stage6CWriteSupport.ensureDatabaseTypeCapability(
                    h.tm(), mPair.sourceSpec().pdkHash, "source_support_exactly_once");
            h.runtime().submitTask(eoTask);
            h.trackTask(eoTaskId);
            h.runtime().awaitTaskStatus(eoTaskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(eoTaskId, "CDC", 120);

            HazelcastTargetPdkDataNode eoNode = Stage6CWriteSupport.awaitRunningTargetDataNode(
                    h.runtime(), eoTaskId, TaskDtoBuilder.TARGET_NODE_ID, Duration.ofSeconds(15));
            TapTableMap<String, TapTable> sqlTableMap = eoNode.getDataProcessorContext().getTapTableMap();
            assertTrue(sqlTableMap.containsKey(ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME));
            Method createTbl = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "createTable", TapTableMap.class, io.tapdata.aspect.TableInitFuncAspect.class,
                    Node.class, ExistsDataProcessEnum.class, String.class, boolean.class);
            createTbl.setAccessible(true);
            assertEquals(Boolean.FALSE, createTbl.invoke(eoNode, sqlTableMap, null, eoNode.getNode(),
                    ExistsDataProcessEnum.KEEP_DATE, ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME, true),
                    "SQL_MODE 共用表名 _TAP_EXACTLY_ONCE_CACHE 必须被过滤跳过");
            h.stopCleanly(eoTaskId);

            // 3) 真实可达 MQ_MODE 路径（MessageQueue tag 触发 enableExactlyOnceWrite -> MQ_MODE）：
            //    实证专用建表外，一般 initTargetDB -> createTable 与 discoverTargetPhysicalFields 均未过滤分表名 _TAP_EXACTLY_ONCE_CACHE_<nodeId>
            String mqTable = h.uniqueTable("mq_eo");
            WriteEndpoint mqEp = WriteEndpoint.create("s6c_072_09_mq").withDefaultTable(mqTable);
            FakePdkHub.Endpoint mqSrcEp = FakePdkHub.createEndpoint("src_072_09_mq").withDefaultTable(mqTable);
            cleanup.register(mqEp::close);
            cleanup.register(mqSrcEp::close);

            TaskFixture.ConnSpec mqSrcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), mqSrcEp.hubKey());
            TaskFixture.ConnSpec mqTgtSpec = Stage6CWriteSupport.stage6CMqConnSpec(h.newObjectIdHex(), mqEp.hubKey());
            String mqTaskId = h.newObjectIdHex();
            TaskDto mqTask = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(mqTaskId, "s6c-072-09-mq", mqSrcSpec.id, mqTgtSpec.id, List.of(mqTable)), h);
            TaskDtoBuilder.configureTargetWrite(mqTask, "keepData", "updateOrInsert", null, true, 1, false);
            ((DataParentNode<?>) TaskDtoBuilder.findNode(mqTask, TaskDtoBuilder.TARGET_NODE_ID))
                    .setIncrementExactlyOnceEnableTimeWindowDay(1);
            cleanup.register(() -> h.stopIfRunning(mqTaskId));
            TaskFixture.prepareCustom(h.runtime(), mqTask, List.of(mqSrcSpec, mqTgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(mqTable, fakeIdNameFields()))));
            Stage6CWriteSupport.ensureDatabaseTypeCapability(
                    h.tm(), mqSrcSpec.pdkHash, "source_support_exactly_once");
            h.runtime().submitTask(mqTask);
            h.trackTask(mqTaskId);
            h.runtime().awaitTaskStatus(mqTaskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(mqTaskId, "CDC", 120);

            String shardedName = ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME + "_"
                    + TaskDtoBuilder.TARGET_NODE_ID.replace("-", "");
            long createCallsForSharded = mqEp.createTableCalls().stream().filter(shardedName::equals).count();
            boolean discoveredContainsSharded = mqEp.discoveredTableRequests().contains(shardedName);
            h.stopCleanly(mqTaskId);

            // 专用建表（initExactlyOnceWriteIfNeed）仅应调用 1 次；若 >=2 说明 initTargetDB 一般建表也漏滤
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#143/ENG-DEF-TBD-6C-03",
                    "MQ_MODE 下 createTable(276) 与 discoverTargetPhysicalFields(277) 仅硬编码过滤 _TAP_EXACTLY_ONCE_CACHE，未过滤分表名 _TAP_EXACTLY_ONCE_CACHE_<nodeId>",
                    "MQ_MODE exactly-once 分表名漏滤",
                    () -> {
                        if (createCallsForSharded > 1 || discoveredContainsSharded) {
                            throw new AssertionError("MQ_MODE exactly-once 分表名漏滤: table=" + shardedName
                                    + ", createCalls=" + createCallsForSharded
                                    + ", discoveredContainsSharded=" + discoveredContainsSharded);
                        }
                    });
        }
    }

    private static List<Field> fakeIdNameFields() {
        Field id = TaskFixture.field("id", "INT", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field name = TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2);
        return List.of(id, name);
    }
}
