package io.tapdata.engine.it;

import com.tapdata.tm.commons.dag.DmlPolicyEnum;
import com.tapdata.tm.commons.dag.UnwindModel;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.CreateTableFuncAspect;
import io.tapdata.aspect.WriteRecordFuncAspect;
import io.tapdata.engine.it.Stage6CWriteSupport.CleanupScope;
import io.tapdata.engine.it.Stage6CWriteSupport.LogCapture;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import io.tapdata.pdk.apis.entity.WriteListResult;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connector.target.WriteRecordFunction;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.apache.logging.log4j.Level;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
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

    private static EngineFeatureHarness h;

    @BeforeAll
    static void setUpHarness() throws Exception {
        h = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (h != null) {
            h.close();
        }
    }

    @Test
    @DisplayName("ENG-07.1-11 MongoDB insertPolicy=ignore_on_exists 使用 $setOnInsert 叠加 $unset 边界与计数核查")
    void shouldVerifyMongoIgnoreOnExistsSetOnInsertUnsetAndInsertedCount() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("ign_unset");
            String coll = pair.table();
            pair.targetMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "orig").append("extra", "keep_me"));

            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-11", pair.sourceSpec().id, pair.targetSpec().id, List.of(coll)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.ignore_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            cleanup.register(() -> h.stopIfRunning(taskId));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            assertNotNull(cn);
            String initInsertPol = Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                    cn.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_INSERT_POLICY, "Target-Queue-Consumer");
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
            // 独立核查当前 MongodbWriter#normalWriteMode 行为边界：无条件按事件数递增 insertedCount，不阻断 XFAIL
            assertEquals(1L, resultRef.get().getInsertedCount(),
                    "当前 MongodbWriter#normalWriteMode 按事件数无条件递增 insertedCount（文档已存在仍计 1）");

            // Strict XFAIL 仅锁定 extra 字段被 $unset 误删（修复后需严格保留 extra=keep_me）
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-01",
                    "mongodb-connector-2.12.0 MongodbWriter#normalWriteMode 在 insertPolicy=ignore_on_exists 时仍对已存在文档追加 $unset 误删字段",
                    "已存在文档字段 extra 被 $unset 误删",
                    () -> {
                        if (!after.containsKey("extra") || !"keep_me".equals(after.getString("extra"))) {
                            throw new AssertionError("已存在文档字段 extra 被 $unset 误删, doc=" + after.toJson());
                        }
                    });
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-12 MongoDB updatePolicy=log_on_nonexists 分流 writeUpdateRecordWithLog 与混合批顺序")
    void shouldFlushPrecedingWritesAndLogMissingUpdateInMixedBatch() throws Exception {
        try (CleanupScope cleanup = new CleanupScope();
             LogCapture logCapture = LogCapture.start("io.tapdata.mongodb", Level.INFO)) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("log_nonex");
            String coll = pair.table();
            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.buildPureCdcTask(taskId, "s6c-071-12", pair.sourceSpec().id, pair.targetSpec().id, List.of(coll)), h);
            TaskDtoBuilder.configureTargetWrite(task, "keepData", "updateOrInsert",
                    Stage6CWriteSupport.dmlPolicy(DmlPolicyEnum.update_on_exists, DmlPolicyEnum.log_on_nonexists, DmlPolicyEnum.ignore_on_nonexists),
                    false, 1, false);
            cleanup.register(() -> h.stopIfRunning(taskId));
            h.prepareAndStartCdc(pair, task, Stage6CWriteSupport.mongoIdNameFields());

            ConnectorNode cn = ConnectorNodeService.getInstance().getConnectorNode(
                    Stage6CWriteSupport.findTargetAssociateId(taskId, TaskDtoBuilder.TARGET_NODE_ID));
            assertNotNull(cn);
            String initUpdatePol = Stage6CWriteSupport.readCapabilityAlternativeOnThread(
                    cn.getConnectorContext().getConnectorCapabilities(), ConnectionOptions.DML_UPDATE_POLICY, "Target-Queue-Consumer");
            assertEquals(ConnectionOptions.DML_UPDATE_POLICY_IGNORE_LOG_ON_NON_EXISTS, initUpdatePol);
            cn.getConnectorContext().getConnectorCapabilities().alternative(ConnectionOptions.DML_UPDATE_POLICY, initUpdatePol);

            // 挂接连接器 log 监听以精确捕获 writeUpdateRecordWithLog 的缺行日志
            List<String> connectorLogs = new CopyOnWriteArrayList<>();
            io.tapdata.entity.logger.Log origTapLog = cn.getConnectorContext().getLog();
            io.tapdata.entity.logger.Log wrappedLog = wrapTapLog(origTapLog, connectorLogs);
            ReflectionTestUtils.setField(cn.getConnectorContext(), "log", wrappedLog);
            cleanup.register(() -> ReflectionTestUtils.setField(cn.getConnectorContext(), "log", origTapLog));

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
            List<String> allLogs = new ArrayList<>(connectorLogs);
            allLogs.addAll(logCapture.messages());
            allLogs.addAll(Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), taskId));
            assertTrue(allLogs.stream().anyMatch(m -> m.contains("update record ignored") && m.contains("999")),
                    "log_on_nonexists 必须精确记录 _id=999 的 update record ignored 日志，实际=" + allLogs);
            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-07.1-13 UnwindProcessNode 下游目标强制覆盖 just_insert 且建表剥离主键索引")
    void shouldForceJustInsertAndStripPkIndicesDownstreamOfUnwind() throws Exception {
        try (CleanupScope cleanup = new CleanupScope()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongoWithGate("unwind_ji");
            String coll = pair.table();
            pair.sourceMongo().collection(coll).insertOne(
                    new Document("_id", 1).append("items", List.of("a", "b", "c")));

            String taskId = h.newObjectIdHex();
            TaskDto task = Stage6CWriteSupport.initTaskMetrics(
                    TaskDtoBuilder.syncPipeline(taskId, "s6c-071-13", pair.sourceSpec().id, coll, pair.targetSpec().id, coll)
                            .taskType(ParentTaskDto.TYPE_INITIAL_SYNC)
                            .addUnwind("unwind-1", "items", UnwindModel.EMBEDDED, false, "_")
                            .build(), h);
            TableNode tgtNode = (TableNode) TaskDtoBuilder.findNode(task, TaskDtoBuilder.TARGET_NODE_ID);
            tgtNode.setDmlPolicy(Stage6CWriteSupport.dmlPolicy(
                    DmlPolicyEnum.update_on_exists, DmlPolicyEnum.ignore_on_nonexists, DmlPolicyEnum.ignore_on_nonexists));
            tgtNode.setUpdateConditionFields(List.of("items"));
            tgtNode.setUniqueIndexEnable(true);

            Field id = TaskFixture.field("_id", "INT32", "{\"type\":8}", true, 1);
            id.setPrimaryKeyPosition(1);
            Field items = TaskFixture.field("items", "ARRAY", "{\"type\":2}", false, 2);

            AtomicReference<DmlPolicyEnum> runtimeNodeInsertPolicy = new AtomicReference<>();
            AtomicReference<String> writeThreadCapability = new AtomicReference<>();
            AtomicReference<TapTable> createTableArg = new AtomicReference<>();
            AtomicReference<List<TapIndex>> capturedCreateIndexes = new AtomicReference<>();

            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<CreateTableFuncAspect> createObs = asp -> {
                if (asp != null && asp.getDataProcessorContext() != null
                        && asp.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(asp.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    if (asp.getCreateTableEvent() != null) {
                        createTableArg.set(asp.getCreateTableEvent().getTable());
                    }
                    if (asp.getDataProcessorContext().getNode() instanceof TableNode rtNode
                            && rtNode.getDmlPolicy() != null) {
                        runtimeNodeInsertPolicy.set(rtNode.getDmlPolicy().getInsertPolicy());
                    }
                }
            };
            // 在实际执行 writeRecord 的线程上采样最终 ConnectorCapabilities（绝不取初始化前过早快照）
            AspectObserver<WriteRecordFuncAspect> writeObs = asp -> {
                if (asp != null && WriteRecordFuncAspect.STATE_START == asp.getState()
                        && asp.getDataProcessorContext() != null
                        && asp.getDataProcessorContext().getTaskDto() != null
                        && taskId.equals(asp.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && asp.getConnectorContext() != null
                        && asp.getConnectorContext().getConnectorCapabilities() != null) {
                    String pol = asp.getConnectorContext().getConnectorCapabilities()
                            .getCapabilityAlternative(ConnectionOptions.DML_INSERT_POLICY);
                    if (pol != null) {
                        writeThreadCapability.set(pol);
                    }
                }
            };
            am.registerAspectObserver(CreateTableFuncAspect.class, 1, createObs);
            am.registerAspectObserver(WriteRecordFuncAspect.class, 1, writeObs);
            cleanup.register(() -> am.unregisterAspectObserver(CreateTableFuncAspect.class, createObs));
            cleanup.register(() -> am.unregisterAspectObserver(WriteRecordFuncAspect.class, writeObs));
            cleanup.register(() -> h.stopIfRunning(taskId));

            TaskFixture.prepareCustom(h.runtime(), task, List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(TaskFixture.TableModelSpec.table(coll, List.of(id, items)))));
            h.runtime().submitTask(task);
            h.trackTask(taskId);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_COMPLETE);

            assertEquals(3L, pair.targetMongo().count(coll), "Unwind 展开的 3 条子文档必须全部保留");
            assertEquals(DmlPolicyEnum.just_insert, runtimeNodeInsertPolicy.get(),
                    "checkUnwindConfiguration 应把运行态 TableNode.dmlPolicy.insertPolicy 改写为 just_insert");
            assertTrue(Stage6CWriteSupport.extractTaskMonitoringMessages(h.tm(), taskId).stream()
                    .anyMatch(m -> m.contains("using Unwind must be just_insert")),
                    "checkUnwindConfiguration 必须输出自动改写策略告警");
            assertNotNull(createTableArg.get(), "必须捕获实际建表事件 TapTable");
            assertTrue(createTableArg.get().primaryKeys() == null || createTableArg.get().primaryKeys().isEmpty(),
                    "doCreateTable 必须剥离 Unwind 下游建表主键");
            assertTrue(createTableArg.get().getIndexList() == null || createTableArg.get().getIndexList().isEmpty(),
                    "doCreateTable 必须剥离 Unwind 下游建表索引");

            // 验证非空更新条件下 createTargetIndex 在 unwindProcess=true 时强制 createUnique=false
            List<String> idxNames = pair.targetMongo().indexNames(coll);
            assertTrue(idxNames.contains("items_1"), "非空更新条件 items 应建出索引，实际=" + idxNames);
            boolean uniqueItems = false;
            for (Document idx : pair.targetMongo().collection(coll).listIndexes()) {
                if ("items_1".equals(idx.getString("name"))) {
                    uniqueItems = Boolean.TRUE.equals(idx.getBoolean("unique"));
                }
            }
            assertEquals(false, uniqueItems, "Unwind 下游 createTargetIndex 必须强制 createUnique=false");

            // Strict XFAIL：核查真实 writeRecord 线程最终看到的 dml_insert_policy 仍为 update_on_exists
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#142/ENG-DEF-TBD-6C-02",
                    "HazelcastTargetPdkBaseNode#doInit 先执行 createPdkAndInit(initDmlPolicy) 后执行 checkUnwindConfiguration，导致 writeRecord 线程上的 connectorCapabilities 仍残留 update_on_exists",
                    "Unwind 下游 writeRecord 线程 dml_insert_policy 仍为 update_on_exists",
                    () -> {
                        if (!ConnectionOptions.DML_INSERT_POLICY_JUST_INSERT.equals(writeThreadCapability.get())) {
                            throw new AssertionError("Unwind 下游 writeRecord 线程 dml_insert_policy 仍为 "
                                    + writeThreadCapability.get() + "，预期 just_insert");
                        }
                    });
        }
    }

    private static io.tapdata.entity.logger.Log wrapTapLog(io.tapdata.entity.logger.Log delegate, List<String> logs) {
        return (io.tapdata.entity.logger.Log) Proxy.newProxyInstance(
                io.tapdata.entity.logger.Log.class.getClassLoader(),
                new Class<?>[]{io.tapdata.entity.logger.Log.class},
                (proxy, method, args) -> {
                    if (args != null && args.length >= 1 && ("info".equals(method.getName())
                            || "warn".equals(method.getName()) || "debug".equals(method.getName()))) {
                        String rendered = String.valueOf(args[0]);
                        if (args.length == 2 && args[1] instanceof Object[] arr) {
                            for (Object v : arr) {
                                rendered = rendered.replaceFirst("\\{}", String.valueOf(v));
                            }
                        }
                        logs.add(rendered);
                    }
                    return method.invoke(delegate, args);
                });
    }
}
