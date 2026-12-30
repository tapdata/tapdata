package io.tapdata.engine.it;

import com.tapdata.entity.task.ExistsDataProcessEnum;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.Stage6CWriteSupport.WriteEndpoint;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.exactlyonce.ExactlyOnceUtil;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkBaseNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @Test
    @DisplayName("ENG-07.2-08 MongoDB 已有集合三策略（dropTable/removeData/keepData）及纯增量哨兵文档存活")
    void shouldHonorMongoExistDataPoliciesAndKeepSentinelOnPureCdc() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            // 1) 全量 dropTable：删集合重建，旧索引和哨兵文档消失
            EngineFeatureHarness.DbPair dropPair = h.mongoToMongoWithGate("m_drop");
            String cDrop = dropPair.table();
            dropPair.sourceMongo().collection(cDrop).insertOne(new Document("_id", 1).append("name", "n1"));
            dropPair.targetMongo().collection(cDrop).insertOne(new Document("_id", -1).append("name", "sentinel"));
            dropPair.targetMongo().collection(cDrop).createIndex(new Document("name", 1));
            String taskDrop = h.newObjectIdHex();
            TaskDto dtoDrop = TaskDtoBuilder.buildFullSyncTask(taskDrop, "s6c-072-08-drop",
                    dropPair.sourceSpec().id, dropPair.targetSpec().id, List.of(cDrop));
            TaskDtoBuilder.configureTargetWrite(dtoDrop, "dropTable", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dtoDrop, List.of(dropPair.sourceSpec(), dropPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(cDrop, Stage6CWriteSupport.mongoIdNameFields()))));
            h.runtime().submitTask(dtoDrop);
            h.trackTask(taskDrop);
            h.runtime().awaitTaskStatus(taskDrop, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, dropPair.targetMongo().count(cDrop));
            assertNull(dropPair.targetMongo().findFirstByField(cDrop, "_id", -1));
            assertEquals(List.of("_id_"), dropPair.targetMongo().indexNames(cDrop), "dropTable 必须删除旧集合及其索引");

            // 2) 全量 removeData：保留旧索引，清空旧哨兵文档并写入新文档
            EngineFeatureHarness.DbPair rmPair = h.mongoToMongoWithGate("m_rm");
            String cRm = rmPair.table();
            rmPair.sourceMongo().collection(cRm).insertOne(new Document("_id", 1).append("name", "n1"));
            rmPair.targetMongo().collection(cRm).insertOne(new Document("_id", -1).append("name", "sentinel"));
            rmPair.targetMongo().collection(cRm).createIndex(new Document("name", 1));
            String taskRm = h.newObjectIdHex();
            TaskDto dtoRm = TaskDtoBuilder.buildFullSyncTask(taskRm, "s6c-072-08-rm",
                    rmPair.sourceSpec().id, rmPair.targetSpec().id, List.of(cRm));
            TaskDtoBuilder.configureTargetWrite(dtoRm, "removeData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dtoRm, List.of(rmPair.sourceSpec(), rmPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(cRm, Stage6CWriteSupport.mongoIdNameFields()))));
            h.runtime().submitTask(dtoRm);
            h.trackTask(taskRm);
            h.runtime().awaitTaskStatus(taskRm, 60, TaskDto.STATUS_COMPLETE);
            // mongodb-connector 2.12.0 未注册 ClearTableFunction 且 HazelcastTargetPdkDataNode#clearData 静默跳过无告警
            assertTrue(rmPair.targetMongo().indexNames(cRm).contains("name_1"), "removeData 必须保留原有集合索引");
            assertNotNull(rmPair.targetMongo().findFirstByField(cRm, "_id", 1), "removeData 新文档应成功写入");
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#143/ENG-DEF-TBD-6C-05",
                    "mongodb-connector-2.12.0 未注册 ClearTableFunction，HazelcastTargetPdkDataNode#clearData 在 removeData 下静默跳过导致旧哨兵文档残留",
                    "removeData 未清空 MongoDB 旧哨兵文档",
                    () -> {
                        if (rmPair.targetMongo().count(cRm) != 1L || rmPair.targetMongo().findFirstByField(cRm, "_id", -1) != null) {
                            throw new AssertionError("removeData 未清空 MongoDB 旧哨兵文档，实际 count=" + rmPair.targetMongo().count(cRm));
                        }
                    });

            // 3) 全量 keepData：保留旧哨兵文档并合并
            EngineFeatureHarness.DbPair keepPair = h.mongoToMongoWithGate("m_keep");
            String cKeep = keepPair.table();
            keepPair.sourceMongo().collection(cKeep).insertOne(new Document("_id", 1).append("name", "n1"));
            keepPair.targetMongo().collection(cKeep).insertOne(new Document("_id", -1).append("name", "sentinel"));
            String taskKeep = h.newObjectIdHex();
            TaskDto dtoKeep = TaskDtoBuilder.buildFullSyncTask(taskKeep, "s6c-072-08-keep",
                    keepPair.sourceSpec().id, keepPair.targetSpec().id, List.of(cKeep));
            TaskDtoBuilder.configureTargetWrite(dtoKeep, "keepData", "updateOrInsert", null, false, 1, false);
            TaskFixture.prepareCustom(h.runtime(), dtoKeep, List.of(keepPair.sourceSpec(), keepPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(cKeep, Stage6CWriteSupport.mongoIdNameFields()))));
            h.runtime().submitTask(dtoKeep);
            h.trackTask(taskKeep);
            h.runtime().awaitTaskStatus(taskKeep, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(2L, keepPair.targetMongo().count(cKeep));
            assertEquals("sentinel", keepPair.targetMongo().findFirstByField(cKeep, "_id", -1).getString("name"));

            // 4) 纯增量 dropTable 与 removeData 下哨兵文档 100% 存活
            for (String mode : List.of("dropTable", "removeData")) {
                EngineFeatureHarness.DbPair cdcPair = h.mongoToMongoWithGate("m_cdc_" + mode);
                String cCdc = cdcPair.table();
                cdcPair.targetMongo().collection(cCdc).insertOne(new Document("_id", -1).append("name", "sentinel_" + mode));
                String taskCdc = h.newObjectIdHex();
                TaskDto dtoCdc = TaskDtoBuilder.buildPureCdcTask(taskCdc, "s6c-072-08-cdc-" + mode,
                        cdcPair.sourceSpec().id, cdcPair.targetSpec().id, List.of(cCdc));
                TaskDtoBuilder.configureTargetWrite(dtoCdc, mode, "updateOrInsert", null, false, 1, false);
                h.prepareAndStartCdc(cdcPair, dtoCdc, Stage6CWriteSupport.mongoIdNameFields());
                cdcPair.sourceMongo().collection(cCdc).insertOne(new Document("_id", 10).append("name", "cdc_" + mode));
                EngineFeatureHarness.awaitMongoCount(cdcPair.targetMongo(), cCdc, 2L, Duration.ofSeconds(30));
                assertEquals("sentinel_" + mode, cdcPair.targetMongo().findFirstByField(cCdc, "_id", -1).getString("name"),
                        "MongoDB 纯增量配置 " + mode + " 绝不能误删哨兵文档");
                h.stopCleanly(taskCdc);
            }
        }
    }

    @Test
    @DisplayName("ENG-07.2-09 discoverTargetPhysicalFields 失败降级回退逻辑模型与缓存分表名过滤缺口核查")
    void shouldFallbackToLogicalModelOnDiscoverErrorAndExposeCacheTablePrefixGap() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge();
             WriteEndpoint errTgtEp = WriteEndpoint.create("s6c_072_09")) {
            Stage6CWriteSupport.registerStage6CSyntheticPdk(h.tm());
            String coll = h.uniqueTable("disc_fb");
            errTgtEp.withDefaultTable(coll).discoverSchemaError(new IllegalStateException("Injected schema discovery boom"));
            FakePdkHub.Endpoint srcEp = FakePdkHub.createEndpoint("src_072_09").withDefaultTable(coll);
            h.onClose(srcEp::close);

            // 1) discoverSchema 抛异常时仅 warn 并回退逻辑模型不阻断启动
            TaskFixture.ConnSpec srcSpec = TaskFixture.ConnSpec.fakePdk(h.newObjectIdHex(), srcEp.hubKey());
            TaskFixture.ConnSpec tgtSpec = Stage6CWriteSupport.stage6CWriteConnSpec(h.newObjectIdHex(), errTgtEp.hubKey(), null);
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-072-09-fb", srcSpec.id, tgtSpec.id, List.of(coll));
            TaskFixture.prepareCustom(h.runtime(), task, List.of(srcSpec, tgtSpec),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, List.of(
                            TaskFixture.field("_id", "INT", "{\"type\":8}", true, 1),
                            TaskFixture.field("name", "STRING", "{\"type\":10,\"bytes\":65535}", false, 2))))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 60, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 60);

            HazelcastTargetPdkDataNode targetNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), taskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(targetNode);
            @SuppressWarnings("unchecked")
            Map<String, Map<String, TapField>> discovered =
                    (Map<String, Map<String, TapField>>) ReflectionTestUtils.getField(targetNode, "discoveredTargetFieldMaps");
            assertTrue(discovered == null || discovered.isEmpty(), "discoverSchema 失败后应保持缓存为空回退逻辑模型");
            h.stopCleanly(taskId);

            // 2) 真实 MongoDB 目标启用 NoSQL 模式 exactly-once：检查 _TAP_EXACTLY_ONCE_CACHE_<nodeId> 是否未被 createTable / discoverTargetPhysicalFields 过滤
            EngineFeatureHarness.DbPair mPair = h.mongoToMongoWithGate("eo_gap");
            String mColl = mPair.table();
            String eoTaskId = h.newObjectIdHex();
            TaskDto eoTask = TaskDtoBuilder.buildPureCdcTask(eoTaskId, "s6c-072-09-eo",
                    mPair.sourceSpec().id, mPair.targetSpec().id, List.of(mColl));
            TaskDtoBuilder.configureTargetWrite(eoTask, "dropTable", "updateOrInsert", null, true, 1, false);
            ((com.tapdata.tm.commons.dag.nodes.DataParentNode<?>) TaskDtoBuilder.findNode(eoTask, TaskDtoBuilder.TARGET_NODE_ID))
                    .setIncrementExactlyOnceEnableTimeWindowDay(1);
            TaskFixture.prepareCustom(h.runtime(), eoTask, List.of(mPair.sourceSpec(), mPair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(mColl, Stage6CWriteSupport.mongoIdNameFields()))));
            Stage6CWriteSupport.ensureDatabaseTypeCapability(
                    h.tm(), mPair.sourceSpec().pdkHash, "source_support_exactly_once");
            h.runtime().submitTask(eoTask);
            h.trackTask(eoTaskId);
            h.runtime().awaitTaskStatus(eoTaskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(eoTaskId, "CDC", 120);

            HazelcastTargetPdkDataNode eoNode = Stage6CWriteSupport.findRunningTargetDataNode(h.runtime(), eoTaskId, TaskDtoBuilder.TARGET_NODE_ID);
            assertNotNull(eoNode);
            TapTableMap<String, TapTable> tableMap = eoNode.getDataProcessorContext().getTapTableMap();
            assertTrue(tableMap.containsKey(ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME),
                    "MongoDB 非 MessageQueue 连接器走 SQL_MODE，会向 tapTableMap 注册 _TAP_EXACTLY_ONCE_CACHE");

            Method createTbl = HazelcastTargetPdkDataNode.class.getDeclaredMethod(
                    "createTable", TapTableMap.class, io.tapdata.aspect.TableInitFuncAspect.class,
                    Node.class, ExistsDataProcessEnum.class, String.class, boolean.class);
            createTbl.setAccessible(true);
            Object sqlModeResult = createTbl.invoke(eoNode, tableMap, null, eoNode.getNode(),
                    ExistsDataProcessEnum.KEEP_DATE, ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME, true);
            assertEquals(Boolean.FALSE, sqlModeResult, "共用表名 _TAP_EXACTLY_ONCE_CACHE 必须被 createTable 过滤跳过");

            // 模拟 MQ_MODE 分表名 _TAP_EXACTLY_ONCE_CACHE_<nodeId>（ExactlyOnceUtil#generateExactlyOnceTableForNode 真实产物）
            String shardedCacheTable = ExactlyOnceUtil.EXACTLY_ONCE_CACHE_TABLE_NAME + "_"
                    + TaskDtoBuilder.TARGET_NODE_ID.replace("-", "");
            TapTable shardedTable = ExactlyOnceUtil.generateExactlyOnceTableForNode(
                    eoNode.getConnectorNode(), TaskDtoBuilder.TARGET_NODE_ID.replace("-", ""));
            tableMap.putNew(shardedCacheTable, shardedTable, shardedCacheTable);
            Object createdResult;
            try {
                createdResult = createTbl.invoke(eoNode, tableMap, null, eoNode.getNode(),
                        ExistsDataProcessEnum.KEEP_DATE, shardedCacheTable, true);
            } finally {
                mPair.targetMongo().dropCollection(shardedCacheTable);
            }

            // 真实边界核查：HazelcastTargetPdkDataNode#createTable(276) 与 discoverTargetPhysicalFields(277) 仅 equals 共用表名
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#143/ENG-DEF-TBD-6C-03",
                    "createTable 与 discoverTargetPhysicalFields 仅硬编码过滤 _TAP_EXACTLY_ONCE_CACHE，未过滤 NoSQL/MQ 分表名 _TAP_EXACTLY_ONCE_CACHE_<nodeId>",
                    "未过滤 NoSQL/MQ exactly-once 分表名",
                    () -> {
                        if (Boolean.TRUE.equals(createdResult)) {
                            throw new AssertionError("createTable 未过滤 NoSQL/MQ exactly-once 分表名 " + shardedCacheTable);
                        }
                    });
            h.stopCleanly(eoTaskId);
        }
    }
}
