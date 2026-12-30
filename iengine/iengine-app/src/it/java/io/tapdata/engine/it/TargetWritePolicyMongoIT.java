package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.UnwindModel;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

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
@DisplayName("Stage 6C [ENG-07.1] MongoDB 写入策略与 Unwind 强制覆盖")
class TargetWritePolicyMongoIT {

    @Test
    @DisplayName("ENG-07.1-11 MongoDB insertPolicy=ignore_on_exists 使用 $setOnInsert 叠加 $unset 边界与计数核查")
    void shouldVerifyMongoIgnoreOnExistsSetOnInsertUnsetAndInsertedCount() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("ign_unset");
            String coll = pair.table();
            pair.targetMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "orig").append("extra", "keep_me"));

            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-11",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.ignore_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            assertNotNull(cn);
            String initInsertPol = Stage6CWriteSupport.readCapabilityAlternative(
                    cn.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY);
            assertEquals(ConnectionOptions.DML_INSERT_POLICY_IGNORE_ON_EXISTS, initInsertPol);
            cn.getConnectorContext().getConnectorCapabilities().alternative(ConnectionOptions.DML_INSERT_POLICY, initInsertPol);
            WriteRecordFunction writeFn = cn.getConnectorFunctions().getWriteRecordFunction();
            TapTable tapTable = cn.getConnectorContext().getTableMap().get(coll);

            TapInsertRecordEvent ins = TapInsertRecordEvent.create()
                    .table(coll)
                    .after(Stage6CWriteSupport.row("_id", 1, "name", "overwritten"));
            ins.setRemovedFields(List.of("extra"));

            AtomicReference<WriteListResult<TapRecordEvent>> resultRef = new AtomicReference<>();
            try {
                writeFn.writeRecord(cn.getConnectorContext(), List.of(ins), tapTable, resultRef::set);
            } catch (Throwable t) {
                throw new AssertionError("MongoDB ignore_on_exists 写入失败", t);
            }

            Document after = pair.targetMongo().findFirstByField(coll, "_id", 1);
            assertNotNull(after);
            assertEquals("orig", after.getString("name"), "原字段 name 必须受 $setOnInsert 保护不被覆盖");
            assertNotNull(resultRef.get());
            // 真实边界实证：MongodbWriter#normalWriteMode 在 ignore_on_exists 分支仍会追加 $unset WriteModel 并无条件递增 insertedCount
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-01",
                    "MongodbWriter#normalWriteMode 在 insertPolicy=ignore_on_exists 时仍对已存在文档追加 $unset 并无条件递增 insertedCount",
                    "已存在文档字段 extra 被 $unset 误删",
                    () -> {
                        if (!after.containsKey("extra")) {
                            throw new AssertionError("已存在文档字段 extra 被 $unset 误删, doc=" + after.toJson());
                        }
                        assertEquals(0L, resultRef.get().getInsertedCount(), "已存在文档被忽略时 insertedCount 应为 0");
                    });
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-12 MongoDB updatePolicy=log_on_nonexists 分流 writeUpdateRecordWithLog 与混合批顺序")
    void shouldFlushPrecedingWritesAndLogMissingUpdateInMixedBatch() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("log_nonex");
            String coll = pair.table();
            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-12",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.log_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            assertNotNull(cn);
            String initUpdatePol = Stage6CWriteSupport.readCapabilityAlternative(
                    cn.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_UPDATE_POLICY);
            assertEquals(ConnectionOptions.DML_UPDATE_POLICY_IGNORE_LOG_ON_NON_EXISTS, initUpdatePol);
            cn.getConnectorContext().getConnectorCapabilities().alternative(ConnectionOptions.DML_UPDATE_POLICY, initUpdatePol);
            WriteRecordFunction writeFn = cn.getConnectorFunctions().getWriteRecordFunction();
            TapTable tapTable = cn.getConnectorContext().getTableMap().get(coll);

            List<TapRecordEvent> mixed = List.of(
                    TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 1, "name", "init_1")),
                    TapUpdateRecordEvent.create().table(coll)
                            .before(Stage6CWriteSupport.row("_id", 999, "name", "old_999"))
                            .after(Stage6CWriteSupport.row("_id", 999, "name", "missing_999")),
                    TapInsertRecordEvent.create().table(coll).after(Stage6CWriteSupport.row("_id", 2, "name", "init_2")),
                    TapUpdateRecordEvent.create().table(coll)
                            .before(Stage6CWriteSupport.row("_id", 1, "name", "init_1"))
                            .after(Stage6CWriteSupport.row("_id", 1, "name", "updated_1"))
            );

            try {
                writeFn.writeRecord(cn.getConnectorContext(), mixed, tapTable, res -> {});
            } catch (Throwable t) {
                throw new AssertionError("MongoDB log_on_nonexists 混合批写入失败", t);
            }

            assertEquals(2L, pair.targetMongo().count(coll), "缺行 UPDATE(_id=999) 绝不能误插入");
            assertNull(pair.targetMongo().findFirstByField(coll, "_id", 999));
            assertEquals("updated_1", pair.targetMongo().findFirstByField(coll, "_id", 1).getString("name"),
                    "先冲刷前序 INSERT(1) 再执行命中 UPDATE(1)，最终值应为 updated_1");
            assertEquals("init_2", pair.targetMongo().findFirstByField(coll, "_id", 2).getString("name"));
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-13 UnwindProcessNode 下游目标强制覆盖 just_insert 且建表剥离主键索引")
    void shouldForceJustInsertAndStripPkIndicesDownstreamOfUnwind() throws Exception {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("unwind_ji");
            String coll = pair.table();
            pair.sourceMongo().collection(coll).insertOne(
                    new Document("_id", 1).append("items", List.of("a", "b", "c")));

            String taskId = h.newObjectIdHex();
            TaskDto task = TaskDtoBuilder.syncPipeline(taskId, "s6c-071-13",
                            pair.sourceSpec().id, coll, pair.targetSpec().id, coll)
                    .taskType(ParentTaskDto.TYPE_INITIAL_SYNC)
                    .addUnwind("unwind-1", "items", UnwindModel.EMBEDDED, false, "_")
                    .build();
            TableNode tgtNode = (TableNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
            tgtNode.setDmlPolicy(Stage6CWriteSupport.dmlPolicy(
                    DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists));

            Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
            id.setPrimaryKeyPosition(1);
            Field items = TaskFixture.field("items", "ARRAY", "{\"type\":2}", false, 2);

            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, List.of(id, items)))));

            AtomicReference<String> capabilityInsertPolicyAtInit = new AtomicReference<>();
            AtomicReference<DmlPolicyEnum> runtimeNodeInsertPolicy = new AtomicReference<>();
            io.tapdata.entity.aspect.AspectManager am = io.tapdata.entity.utils.InstanceFactory.instance(io.tapdata.entity.aspect.AspectManager.class);
            io.tapdata.entity.aspect.AspectObserver<io.tapdata.aspect.TableInitFuncAspect> tblObserver = asp -> {
                if (asp != null && asp.getDataProcessorContext() != null
                        && asp.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(asp.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && asp.getDataProcessorContext().getNode() instanceof TableNode rtNode
                        && rtNode.getDmlPolicy() != null) {
                    runtimeNodeInsertPolicy.set(rtNode.getDmlPolicy().getInsertPolicy());
                }
            };
            am.registerAspectObserver(io.tapdata.aspect.TableInitFuncAspect.class, 1, tblObserver);
            try (AutoCloseable hook = Stage6CWriteSupport.hookTargetConnectorOnInit(
                    taskId, TaskDtoBuilder.TARGET_NODE_ID,
                    cn -> capabilityInsertPolicyAtInit.set(Stage6CWriteSupport.readCapabilityAlternative(
                            cn.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY)))) {
                h.runtime().submitTask(task);
                h.trackTask(taskId);
                h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);
            } finally {
                am.unregisterAspectObserver(io.tapdata.aspect.TableInitFuncAspect.class, tblObserver);
            }

            assertEquals(3L, pair.targetMongo().count(coll),
                    "Unwind 展开的 3 条子文档必须全部保留，不得被原 _id 主键覆盖丢失");
            List<String> idxNames = pair.targetMongo().indexNames(coll);
            assertEquals(List.of("_id_"), idxNames, "Unwind 下游建表不得创建额外唯一索引");
            assertEquals(DmlPolicyEnum.just_insert, runtimeNodeInsertPolicy.get(),
                    "checkUnwindConfiguration 应把运行态 TableNode.dmlPolicy.insertPolicy 改写为 just_insert");
            // 核查关键时序：createPdkAndInit 在 checkUnwindConfiguration 之前执行 initDmlPolicy
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-02",
                    "HazelcastTargetPdkBaseNode#doInit 先执行 createPdkAndInit(initDmlPolicy) 后执行 checkUnwindConfiguration，导致 connectorCapabilities 仍残留 update_on_exists",
                    "Unwind 下游 ConnectorCapabilities.dml_insert_policy 仍为 update_on_exists",
                    () -> {
                        if (!ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT.equals(capabilityInsertPolicyAtInit.get())) {
                            throw new AssertionError("Unwind 下游 ConnectorCapabilities.dml_insert_policy 仍为 "
                                    + capabilityInsertPolicyAtInit.get() + "，预期 just_insert");
                        }
                    });
        }
    }
}
