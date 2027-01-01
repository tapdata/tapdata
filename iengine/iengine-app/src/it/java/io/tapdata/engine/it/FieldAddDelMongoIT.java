package io.tapdata.engine.it;

import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.Updates;
import com.tapdata.entity.TapdataEvent;
import com.tapdata.entity.TransformToTapValueResult;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.flow.engine.V2.node.hazelcast.processor.HazelcastProcessorNode;
import io.tapdata.testsupport.DbForgeTestGate;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.RealConnectorGate;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.3（{@code FIELD_ADD_DEL_PROCESSOR}）MongoDB 副本集集成测试（4 条原子用例）：
 * <ol>
 *   <li>{@code ENG-09-02}（种子用例）：字段增删全删再撤回部分/仅撤回索引字段后接入 {@code JoinProcessorNode}，
 *       验证上游撤回索引字段后仍正确完成两表关联与投影输出；</li>
 *   <li>{@code ENG-09.3-06}：嵌套文档黑名单删除（{@code profile.secret}、{@code nested.onlyChild}），
 *       验证子字段精准删除、空父对象清理且同级字段不受影响；</li>
 *   <li>{@code ENG-09.3-07}：{@code deleteAllFields=true} 撤回嵌套字段 {@code profile.name} 与 {@code OP_CREATE}
 *       新增嵌套字段 {@code meta.tag}，以 Strict XFAIL 锁定 {@code ENG-09.3-DEF-01}；</li>
 *   <li>{@code ENG-09.3-08}：MongoDB 副本集 Change Stream 真实 {@code $unset} 增量事件作用于撤回字段与被全删字段，
 *       以 Strict XFAIL 锁定 {@code ENG-09.3-DEF-03}。</li>
 * </ol>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#175}.</p>
 */
class FieldAddDelMongoIT {

    @Test
    @DisplayName("ENG-09-02: 字段增删全删再仅撤回索引字段接入 Join 节点，上游撤回索引字段后仍正确关联与投影输出")
    void shouldJoinCorrectlyAfterFieldAddDelDeleteAllAndRollbackIndexFields() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithMongoExternalStorage()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fad_join");
            String leftCol = pair.table() + "_left";
            String rightCol = pair.table() + "_right";
            String targetCol = pair.table() + "_joined";

            DirectDbVerifiers.DirectMongoVerifier srcMongo = pair.sourceMongo();
            DirectDbVerifiers.DirectMongoVerifier tgtMongo = pair.targetMongo();

            h.onClose(() -> {
                srcMongo.dropCollection(leftCol);
                srcMongo.dropCollection(rightCol);
                tgtMongo.dropCollection(targetCol);
            });

            // 源端两集合均在关联键 dept_id 上建立索引
            srcMongo.collection(leftCol).createIndex(Indexes.ascending("dept_id"));
            srcMongo.collection(rightCol).createIndex(Indexes.ascending("dept_id"));

            srcMongo.collection(leftCol).insertMany(List.of(
                    new Document("_id", 1).append("emp_id", 1).append("dept_id", 10).append("emp_name", "alice").append("secret_salary", 99999),
                    new Document("_id", 2).append("emp_id", 2).append("dept_id", 20).append("emp_name", "bob").append("secret_salary", 88888)
            ));
            srcMongo.collection(rightCol).insertMany(List.of(
                    new Document("_id", 101).append("dept_id", 10).append("dept_name", "Engineering"),
                    new Document("_id", 102).append("dept_id", 20).append("dept_name", "Product"),
                    new Document("_id", 103).append("dept_id", 30).append("dept_name", "Design")
            ));

            // DAG: leftTable -> FieldAddDel(deleteAllFields=true, 仅撤回主键 _id、emp_id 与索引关联键 dept_id) -> Join <- rightTable -> targetTable
            TaskDto task = buildFieldAddDelJoinTask(
                    h.newObjectIdHex(), "it-eng0902-fad-join",
                    pair.sourceSpec().id, leftCol, rightCol,
                    pair.targetSpec().id, targetCol);

            List<Field> leftFields = List.of(
                    pkMongoInt("_id"),
                    mongoInt("emp_id", 2),
                    mongoInt("dept_id", 3),
                    mongoStr("emp_name", 4),
                    mongoInt("secret_salary", 5));
            List<Field> rightFields = List.of(
                    pkMongoInt("_id"),
                    mongoInt("dept_id", 2),
                    mongoStr("dept_name", 3));

            TaskFixture.prepareCustom(
                    h.runtime(),
                    task,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(
                            "left-source-node", List.of(TaskFixture.TableModelSpec.table(leftCol, leftFields)),
                            "right-source-node", List.of(TaskFixture.TableModelSpec.table(rightCol, rightFields))
                    ));
            String taskId = h.runtime().submitTask(task);
            h.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);
            h.runtime().awaitSyncStage(taskId, "CDC", 120);

            ItAwait.awaitUntil(Duration.ofSeconds(60), Duration.ofMillis(300), () -> {
                Document d1 = tgtMongo.findFirstByField(targetCol, "emp_id", 1);
                Document d2 = tgtMongo.findFirstByField(targetCol, "emp_id", 2);
                return d1 != null && "Engineering".equals(d1.getString("dept_name"))
                        && d2 != null && "Product".equals(d2.getString("dept_name"));
            }, "上游全删再仅撤回索引字段后接入 Join，目标集合应完成两表关联与投影输出");

            Document joined1 = tgtMongo.findFirstByField(targetCol, "emp_id", 1);
            assertNotNull(joined1);
            assertEquals(10, joined1.getInteger("dept_id"));
            assertEquals("Engineering", joined1.getString("dept_name"));
            assertFalse(joined1.containsKey("secret_salary"), "被全删未撤回字段 secret_salary 不应出现在 Join 输出");
            assertFalse(joined1.containsKey("emp_name"), "未撤回字段 emp_name 不应出现在 Join 输出");

            // 增量写入新左表记录，验证 Join 持续关联
            srcMongo.collection(leftCol).insertOne(
                    new Document("_id", 3).append("emp_id", 3).append("dept_id", 30).append("emp_name", "charlie").append("secret_salary", 77777));
            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300), () -> {
                Document d3 = tgtMongo.findFirstByField(targetCol, "emp_id", 3);
                return d3 != null && "Design".equals(d3.getString("dept_name"));
            }, "CDC 增量左表文档 emp_id=3 应经 FieldAddDel + Join 正确关联并投影 dept_name");

            Document joined3 = tgtMongo.findFirstByField(targetCol, "emp_id", 3);
            assertFalse(joined3.containsKey("secret_salary"));
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty(), "FieldAddDel + Join 运行期间不应产生错误事件");

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.3-06: MongoDB 嵌套文档黑名单删除子字段、清理空父对象且保留同级字段")
    void shouldRemoveNestedFieldsCleanEmptyParentAndKeepSiblings() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fad_nested_rm");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertOne(new Document("_id", 1)
                    .append("profile", new Document("name", "alice").append("secret", "top_secret"))
                    .append("nested", new Document("onlyChild", "will_be_removed"))
                    .append("keep_top", "ok"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-mongo-nested-remove",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldAddDel("fad-nested-rm", false, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "profile.secret", "true", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "nested.onlyChild", "true", null)))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, List.of(
                    pkMongoInt("_id"),
                    mongoStr("keep_top", 2)));

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 1L, Duration.ofSeconds(45));
            Document doc1 = pair.targetMongo().findFirstByField(col, "_id", 1);
            assertNotNull(doc1);
            assertEquals("ok", doc1.getString("keep_top"));
            Document profile1 = doc1.get("profile", Document.class);
            assertNotNull(profile1, "profile 父对象含同级字段 name 应保留");
            assertEquals("alice", profile1.getString("name"), "同级字段 profile.name 不应受影响");
            assertFalse(profile1.containsKey("secret"), "黑名单子字段 profile.secret 应被删除");
            Document nested1 = doc1.get("nested", Document.class);
            assertTrue(nested1 == null || nested1.isEmpty(),
                    "仅含被删子字段 onlyChild 的父对象 nested 应已被清空（TapMapValue 下为空对象或已移除），实际=" + nested1);

            // 同步验证 MapUtilV2.removeValueByKey + removeEmptyMap 在普通 Map 下对空父对象的清理行为
            Map<String, Object> plainNested = new LinkedHashMap<>();
            Map<String, Object> plainOnly = new LinkedHashMap<>();
            plainOnly.put("onlyChild", "will_be_removed");
            plainNested.put("nested", plainOnly);
            plainNested.put("keep_top", "ok");
            com.tapdata.constant.MapUtilV2.removeValueByKey(plainNested, "nested.onlyChild");
            assertFalse(plainNested.containsKey("nested"), "普通 Map 下空父对象 nested 应被 MapUtilV2.removeEmptyMap 清理");
            assertEquals("ok", plainNested.get("keep_top"));

            // Change Stream 增量插入嵌套文档，验证全量/增量语义一致
            pair.sourceMongo().collection(col).insertOne(new Document("_id", 2)
                    .append("profile", new Document("name", "bob").append("secret", "cdc_secret"))
                    .append("nested", new Document("onlyChild", "cdc_removed"))
                    .append("keep_top", "cdc_ok"));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 2L, Duration.ofSeconds(45));

            Document doc2 = pair.targetMongo().findFirstByField(col, "_id", 2);
            assertNotNull(doc2);
            assertEquals("cdc_ok", doc2.getString("keep_top"));
            Document profile2 = doc2.get("profile", Document.class);
            assertNotNull(profile2);
            assertEquals("bob", profile2.getString("name"));
            assertFalse(profile2.containsKey("secret"));
            Document nested2 = doc2.get("nested", Document.class);
            assertTrue(nested2 == null || nested2.isEmpty(),
                    "CDC 增量文档中仅含被删子字段 onlyChild 的父对象 nested 应已被清空，实际=" + nested2);
            assertTrue(h.tm().getErrorEvents(taskId).isEmpty());

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.3-07: deleteAllFields=true 撤回嵌套字段与 OP_CREATE 新增嵌套字段，锁定 DEF-01 扁平化缺陷")
    void shouldLockNestedPathFlatteningDefectOnRollbackAndCreate() throws Exception {
        requireMongoGates();
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fad_nested_def01");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertOne(new Document("_id", 1)
                    .append("profile", new Document("name", "alice").append("drop_sub", "gone"))
                    .append("drop_root", "gone_root"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-mongo-nested-def01",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldAddDel("fad-nested-def01", true, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "_id", "false", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "profile.name", "false", null),
                            TaskDtoBuilder.fieldOp("CREATE", "meta.tag", null, "String")))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, List.of(pkMongoInt("_id")));
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 1L, Duration.ofSeconds(45));

            Document doc = pair.targetMongo().findFirstByField(col, "_id", 1);
            assertNotNull(doc);
            assertFalse(doc.containsKey("drop_root"), "未撤回顶层字段 drop_root 应被全删");

            // Strict XFAIL 锁定 ENG-09.3-DEF-01：
            // MapUtilV2.putValueInMap(dataMap, key, value) L178 传入未转义 "." 给 key.split(splitStr) (L199)，
            // 导致 keys 为空数组、keys.size() <= 1 恒为 true，将 "profile.name" 与 "meta.tag" 写成顶层扁平字面量键而非嵌套文档。
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14143",
                    "ENG-09.3-DEF-01: MapUtilV2.java:L177-L202 putValueInMap 传入未转义正则 '.' 导致撤回嵌套字段 profile.name 与 OP_CREATE 嵌套字段 meta.tag 被写成顶层扁平键",
                    "ENG-09.3-DEF-01",
                    () -> {
                        Document profile = doc.get("profile", Document.class);
                        assertNotNull(profile, "ENG-09.3-DEF-01: 撤回 profile.name 应保留嵌套对象 profile，实际文档=" + doc.toJson());
                        assertEquals("alice", profile.getString("name"), "profile.name 应等于 alice");
                        Document meta = doc.get("meta", Document.class);
                        assertNotNull(meta, "ENG-09.3-DEF-01: OP_CREATE meta.tag 应构建嵌套对象 meta，实际文档=" + doc.toJson());
                        assertEquals("", meta.getString("tag"), "meta.tag 默认值应为空字符串");
                        assertFalse(doc.containsKey("profile.name"), "不应生成扁平字面量键 profile.name");
                        assertFalse(doc.containsKey("meta.tag"), "不应生成扁平字面量键 meta.tag");
                    });

            h.stopCleanly(taskId);
        }
    }

    @Test
    @DisplayName("ENG-09.3-08: MongoDB Change Stream 真实 $unset 增量事件与 TapValue 解码集，锁定 DEF-03 缺陷")
    void shouldLockMongoCdcUnsetAndTapValueDecodeDefectUnderDeleteAllFields() throws Exception {
        requireMongoGates();
        // Part A: 真实 MongoDB 副本集 Change Stream $unset 验证
        try (EngineFeatureHarness h = EngineFeatureHarness.open()) {
            EngineFeatureHarness.DbPair pair = h.mongoToMongo("fad_unset_def03");
            String col = pair.table();

            pair.sourceMongo().collection(col).insertOne(new Document("_id", 1)
                    .append("keep_field", "keep_val")
                    .append("drop_field", "drop_val")
                    .append("title", "v1"));

            TaskDto task = TaskDtoBuilder.syncPipeline(
                            h.newObjectIdHex(), "it-fad-mongo-unset-def03",
                            pair.sourceSpec().id, col,
                            pair.targetSpec().id, col)
                    .addFieldAddDel("fad-unset", true, List.of(
                            TaskDtoBuilder.fieldOp("REMOVE", "_id", "false", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "keep_field", "false", null),
                            TaskDtoBuilder.fieldOp("REMOVE", "title", "false", null)))
                    .build();

            String taskId = h.prepareAndStartCdc(pair, task, List.of(
                    pkMongoInt("_id"),
                    mongoStr("keep_field", 2),
                    mongoStr("drop_field", 3),
                    mongoStr("title", 4)));

            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), col, 1L, Duration.ofSeconds(45));
            Document initialDoc = pair.targetMongo().findFirstByField(col, "_id", 1);
            assertNotNull(initialDoc);
            assertEquals("keep_val", initialDoc.getString("keep_field"));
            assertFalse(initialDoc.containsKey("drop_field"), "全量阶段未撤回字段 drop_field 应已删除");

            // 源端真实执行 $unset 同时移除撤回保留字段 keep_field 与被全删字段 drop_field，并更新 title 作为收敛哨兵
            pair.sourceMongo().collection(col).updateOne(
                    Filters.eq("_id", 1),
                    Updates.combine(
                            Updates.unset("keep_field"),
                            Updates.unset("drop_field"),
                            Updates.set("title", "v2_after_unset")));

            ItAwait.awaitUntil(Duration.ofSeconds(45), Duration.ofMillis(300), () -> {
                Document d = pair.targetMongo().findFirstByField(col, "_id", 1);
                return d != null && "v2_after_unset".equals(d.getString("title"));
            }, "源端 $unset + title=v2_after_unset 应在目标集合收敛");

            Document afterUnset = pair.targetMongo().findFirstByField(col, "_id", 1);
            assertNotNull(afterUnset);

            // Strict XFAIL 锁定 ENG-09.3-DEF-03（1）：
            // HazelcastProcessorNode.handleRemoveFields (L446-L448) 在 case "REMOVE" 下无条件 removeFields.remove(operation.getField())，
            // 未检查 !"false".equals(operation.getOperand())，导致撤回保留字段 keep_field 的 $unset 被错误丢弃而残留在目标文档。
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14146",
                    "HazelcastProcessorNode.java:L437-L452 handleRemoveFields 忽略 REMOVE(operand=\"false\") 撤回标记，导致撤回保留字段的 MongoDB $unset 丢失",
                    "ENG-09.3-DEF-03",
                    () -> assertFalse(afterUnset.containsKey("keep_field"),
                            "ENG-09.3-DEF-03: 撤回保留字段 keep_field 经源端 $unset 后目标文档不应再保留该键，实际=" + afterUnset.toJson()));

            h.stopCleanly(taskId);
        }

        // Part B: Strict XFAIL 锁定 ENG-09.3-DEF-03（2）：
        // HazelcastProcessorNode.handleRemoveFields 与 handleTransformToTapValueResult (L496-L540) 均未处理 deleteAllFields=true，
        // 导致被全删字段 drop_field 仍残留于 removeFields 与 afterTransformedToTapValueFieldNames 解码集合中。
        FieldAddDelProcessorNode fadNode = new FieldAddDelProcessorNode();
        fadNode.setId("fad-def03-unit");
        fadNode.setDeleteAllFields(true);
        fadNode.setOperations(List.of(
                TaskDtoBuilder.fieldOp("REMOVE", "_id", "false", null),
                TaskDtoBuilder.fieldOp("REMOVE", "keep_field", "false", null)));

        HazelcastProcessorNode procNode = Mockito.mock(HazelcastProcessorNode.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn(fadNode).when(procNode).getNode();

        TapUpdateRecordEvent upd = TapUpdateRecordEvent.create().table("t_def03");
        upd.setRemovedFields(new ArrayList<>(List.of("keep_field", "drop_field")));
        TapdataEvent tapdataEvent = new TapdataEvent();
        tapdataEvent.setTapEvent(upd);
        TransformToTapValueResult tvResult = TransformToTapValueResult.create()
                .afterTransformedToTapValueFieldNames(new HashSet<>(Set.of("_id", "keep_field", "drop_field")));
        tapdataEvent.setTransformToTapValueResult(tvResult);

        ReflectionTestUtils.invokeMethod(procNode, "handleRemoveFields", tapdataEvent);
        ReflectionTestUtils.invokeMethod(procNode, "handleTransformToTapValueResult", tapdataEvent);

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14146",
                "HazelcastProcessorNode.java:L437-L452,L496-L540 未处理 deleteAllFields=true，导致被全删字段 drop_field 残留于 removeFields 与 TapValue 解码集",
                "ENG-09.3-DEF-03",
                () -> {
                    assertTrue(upd.getRemovedFields().contains("keep_field"),
                            "ENG-09.3-DEF-03: removeFields 应保留撤回字段 keep_field，实际=" + upd.getRemovedFields());
                    assertFalse(upd.getRemovedFields().contains("drop_field"),
                            "ENG-09.3-DEF-03: removeFields 应过滤已全删字段 drop_field，实际=" + upd.getRemovedFields());
                    assertFalse(tvResult.getAfterTransformedToTapValueFieldNames().contains("drop_field"),
                            "ENG-09.3-DEF-03: TapValue 解码集不应残留已全删字段 drop_field，实际=" + tvResult.getAfterTransformedToTapValueFieldNames());
                });
    }

    private static TaskDto buildFieldAddDelJoinTask(
            String taskIdHex, String name,
            String sourceConnId, String leftCol, String rightCol,
            String targetConnId, String targetCol) {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new org.bson.types.ObjectId(taskIdHex));
        taskDto.setTransformTaskId(new org.bson.types.ObjectId().toHexString());
        taskDto.setName(name);
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setType(ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        taskDto.setStatus(TaskDto.STATUS_WAIT_RUN);
        taskDto.setUserId(EngineRuntime.DEFAULT_USER_ID);
        taskDto.setFileLog(false);
        taskDto.setDoubleActive(false);
        taskDto.setDataSaving(false);
        taskDto.setOldVersionTimezone(false);
        taskDto.setShareCdcEnable(false);
        taskDto.setSourceId(sourceConnId);
        taskDto.setSourceName(sourceConnId);
        taskDto.setTargetId(targetConnId);
        taskDto.setTargetName(targetConnId);

        TableNode leftNode = tableNode("left-source-node", "left-" + leftCol, sourceConnId, leftCol);
        TableNode rightNode = tableNode("right-source-node", "right-" + rightCol, sourceConnId, rightCol);

        FieldAddDelProcessorNode fadLeft = new FieldAddDelProcessorNode();
        fadLeft.setId("fad-left-node");
        fadLeft.setName("fad-left-node");
        fadLeft.setDeleteAllFields(true);
        fadLeft.setOperations(List.of(
                TaskDtoBuilder.fieldOp("REMOVE", "_id", "false", null),
                TaskDtoBuilder.fieldOp("REMOVE", "emp_id", "false", null),
                TaskDtoBuilder.fieldOp("REMOVE", "dept_id", "false", null)));

        JoinProcessorNode.JoinExpression joinExpr = new JoinProcessorNode.JoinExpression();
        joinExpr.setLeft("dept_id");
        joinExpr.setRight("dept_id");
        joinExpr.setExpression("=");

        JoinProcessorNode joinNode = new JoinProcessorNode();
        joinNode.setId("join-node");
        joinNode.setName("join-node");
        joinNode.setJoinType(JoinProcessorNode.JOIN_TYPE_LEFT);
        joinNode.setLeftNodeId(fadLeft.getId());
        joinNode.setRightNodeId(rightNode.getId());
        joinNode.setLeftPrimaryKeys(List.of("_id"));
        joinNode.setRightPrimaryKeys(List.of("_id"));
        joinNode.setJoinExpressions(List.of(joinExpr));
        joinNode.setEmbeddedMode(false);

        TableNode targetNode = tableNode(TaskDtoBuilder.TARGET_NODE_ID, "target-" + targetCol, targetConnId, targetCol);

        List<Node> nodes = Arrays.asList(leftNode, fadLeft, rightNode, joinNode, targetNode);
        List<Edge> edges = Arrays.asList(
                new Edge(leftNode.getId(), fadLeft.getId()),
                new Edge(fadLeft.getId(), joinNode.getId()),
                new Edge(rightNode.getId(), joinNode.getId()),
                new Edge(joinNode.getId(), targetNode.getId()));
        taskDto.setDag(com.tapdata.tm.commons.dag.DAG.build(new com.tapdata.tm.commons.task.dto.Dag(edges, nodes)));
        return taskDto;
    }

    private static TableNode tableNode(String id, String name, String connId, String tableName) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(name);
        node.setConnectionId(connId);
        node.setTableName(tableName);
        node.setDatabaseType("MongoDB");
        return node;
    }

    private static void requireMongoGates() {
        DbForgeTestGate.requireOrSkip(DbForgeProvisioner.enabled(), "DBForge/MongoDB",
                "FieldAddDelMongoIT 需要 DBForge 或本地 Docker MongoDB 副本集环境");
        RealConnectorGate.require("mongodb");
    }

    private static Field pkMongoInt(String name) {
        Field f = TaskFixture.field(name, "INT32", "{\"type\":8}", true, 1);
        f.setPrimaryKeyPosition(1);
        return f;
    }

    private static Field mongoInt(String name, int pos) {
        return TaskFixture.field(name, "INT32", "{\"type\":8}", false, pos);
    }

    private static Field mongoStr(String name, int pos) {
        return TaskFixture.field(name, "STRING", "{\"type\":10}", false, pos);
    }
}
