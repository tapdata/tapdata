package com.tapdata.tm.trace;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.lineage.analyzer.entity.LineageMetadataInstance;
import com.tapdata.tm.lineage.analyzer.entity.LineageTableNode;
import com.tapdata.tm.metadatainstance.vo.SourceTypeEnum;
import com.tapdata.tm.trace.dto.TargetWithLineageDto;
import com.tapdata.tm.trace.dto.TaskLineageDto;
import com.tapdata.tm.trace.dto.TraceStreamEvent;
import com.tapdata.tm.trace.dto.boodline.FieldNameMapping;
import com.tapdata.tm.trace.dto.boodline.TableProperties;
import com.tapdata.tm.trace.param.TaskLineageParam;
import com.tapdata.tm.trace.param.TraceFilter;
import com.tapdata.tm.trace.param.WideTableTraceRequest;
import com.tapdata.tm.trace.service.bloodline.UpdateConditionFieldLoader;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.trace.DataTraceMongoItSupport.DEFECT_D4_TRACK_FIELD_FANOUT;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.eventsOfTable;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.field;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.record;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.tableNode;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.uniqueIndex;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * TM-13.3 L1 MongoDB Data Trace suite (Part 4/4):
 * BloodlineFinder.findTaskLineageSimply (targetTableUpdateFields fallback & stripped metadata.fields),
 * TrackFieldFilter.removeUselessFields pruning + diamond fan-out defect D4 lock,
 * and UpdateConditionFieldLoader + buildUpdateFieldQueryConditions non-PK to PK switching.
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class DataTraceBloodlineDiagramAndPruningMongoIT {

    @Test
    @DisplayName("Case 15: BloodlineFinder.findTaskLineageSimply 更新字段回退（配置 -> PK -> 唯一索引）与 metadata.fields 裁剪")
    void should_build_bloodline_diagram_with_update_fields_fallback_and_stripped_metadata_fields() {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c15_diagram")) {
            String srcConn = ctx.saveDataSource("mysql-diag-15");
            String tgtConn = ctx.saveDataSource("mongo-diag-15");

            // 1) Configured updateConditionFields on target TableNode
            ObjectId tConfigured = ctx.saveTask("task-cfg-upd",
                    List.of(tableNode("c1-src", srcConn, "src_cfg"),
                            tableNode("c1-tgt", tgtConn, "tgt_cfg", List.of("biz_key"))),
                    List.of(new Edge("c1-src", "c1-tgt")));
            ctx.saveMetadata(srcConn, "src_cfg", tConfigured.toHexString(), "c1-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true), field("biz_key", "biz_key")));
            ctx.saveMetadata(tgtConn, "tgt_cfg", tConfigured.toHexString(), "c1-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true), field("biz_key", "biz_key")));

            TargetWithLineageDto cfgDiagram = ctx.bloodlineFinder.findTaskLineageSimply(
                    TaskLineageParam.instance().connectionId(tgtConn).table("tgt_cfg"));
            assertThat(cfgDiagram.getTargetTableUpdateFields()).containsExactly("biz_key");
            // Every LineageTableNode metadata.fields must be stripped to null
            assertThat(cfgDiagram.getDag().getNodes())
                    .filteredOn(LineageTableNode.class::isInstance)
                    .map(n -> ((LineageTableNode) n).getMetadata())
                    .allSatisfy(meta -> assertThat(meta.getFields()).isNull());

            // 2) Fallback to primary key from MetadataInstances when updateConditionFields is empty
            ObjectId tPk = ctx.saveTask("task-pk-fallback",
                    List.of(tableNode("c2-src", srcConn, "src_pk"),
                            tableNode("c2-tgt", tgtConn, "tgt_pk")),
                    List.of(new Edge("c2-src", "c2-tgt")));
            ctx.saveMetadata(srcConn, "src_pk", tPk.toHexString(), "c2-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("pk_id", "pk_id", true), field("name", "name")));
            ctx.saveMetadata(tgtConn, "tgt_pk", tPk.toHexString(), "c2-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("pk_id", "pk_id", true), field("name", "name")));

            TargetWithLineageDto pkDiagram = ctx.bloodlineFinder.findTaskLineageSimply(
                    TaskLineageParam.instance().connectionId(tgtConn).table("tgt_pk"));
            assertThat(pkDiagram.getTargetTableUpdateFields()).containsExactly("pk_id");

            // 3) Fallback to unique index when neither updateConditionFields nor PK is present
            ObjectId tUk = ctx.saveTask("task-uk-fallback",
                    List.of(tableNode("c3-src", srcConn, "src_uk"),
                            tableNode("c3-tgt", tgtConn, "tgt_uk")),
                    List.of(new Edge("c3-src", "c3-tgt")));
            ctx.saveMetadata(srcConn, "src_uk", tUk.toHexString(), "c3-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("uk_code", "uk_code", false), field("label", "label")),
                    List.of(uniqueIndex("idx_uk_code", "uk_code")));
            ctx.saveMetadata(tgtConn, "tgt_uk", tUk.toHexString(), "c3-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("uk_code", "uk_code", false), field("label", "label")),
                    List.of(uniqueIndex("idx_uk_code", "uk_code")));

            TargetWithLineageDto ukDiagram = ctx.bloodlineFinder.findTaskLineageSimply(
                    TaskLineageParam.instance().connectionId(tgtConn).table("tgt_uk"));
            assertThat(ukDiagram.getTargetTableUpdateFields()).containsExactly("uk_code");

            // Verify FieldOriginalNameMapping.findUpdateConditionField populated TableProperties.updateConditionField
            LineageTableNode tgtUkNode = ukDiagram.getDag().getNodes().stream()
                    .filter(LineageTableNode.class::isInstance)
                    .map(LineageTableNode.class::cast)
                    .filter(n -> "tgt_uk".equals(n.getTable()))
                    .findFirst().orElseThrow();
            TableProperties props = (TableProperties) tgtUkNode.getAttrs().get(tUk.toHexString());
            assertThat(props).isNotNull();
            assertThat(props.getUpdateConditionField()).containsExactly("uk_code");
        }
    }

    @Test
    @DisplayName("Case 16 (Locks D4 / TAP-14154): TrackFieldFilter 无关分支裁剪与菱形扇出 DAG 追踪字段被覆盖缺陷锁定")
    void should_prune_useless_fields_and_lock_diamond_fan_out_field_overwrite_defect() {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c16_d4_prune")) {
            // 1) Normal pruning: src_a -> tgt (has tracked field_a), src_b -> tgt (only has unrelated_b)
            LineageTableNode srcA = lineageNode("n-src-a", "src_a", List.of("field_a"));
            LineageTableNode srcB = lineageNode("n-src-b", "src_b", List.of("unrelated_b"));
            LineageTableNode tgtSimple = lineageNode("n-tgt-simple", "tgt_simple", List.of("field_a", "unrelated_b"));
            Dag simpleDag = new Dag(
                    List.of(new Edge("n-src-a", "n-tgt-simple"), new Edge("n-src-b", "n-tgt-simple")),
                    List.of(srcA, srcB, tgtSimple));
            Map<String, Map<String, String>> simpleMapping = Map.of(
                    "n-src-a", Map.of("field_a", "field_a"),
                    "n-src-b", Map.of("unrelated_b", "unrelated_b"),
                    "n-tgt-simple", Map.of("field_a", "field_a", "unrelated_b", "unrelated_b"));

            Map<String, Map<String, String>> prunedMap = ctx.trackFieldFilter.removeUselessFields(
                    simpleDag, List.of("field_a"), simpleMapping);
            assertThat(simpleDag.getNodes()).extracting(Node::getId)
                    .containsExactlyInAnyOrder("n-src-a", "n-tgt-simple");
            assertThat(prunedMap).containsKeys("n-src-a", "n-tgt-simple").doesNotContainKey("n-src-b");

            // 2) Lock Defect D4 (TAP-14154): Diamond fan-out DAG
            //    src_shared -> mid_with_field (carries field_a) -> tgt_diamond
            //    src_shared -> mid_without_field (only carries other_b) -> tgt_diamond
            // Order nodes so mid_with_field runs first (puts {field_a} for src_shared),
            // then mid_without_field runs second and OVERWRITES targetFieldsMap.put(src_shared, {})!
            LineageTableNode srcShared = lineageNode("d-src-shared", "src_shared", List.of("field_a", "other_b"));
            LineageTableNode midWith = lineageNode("d-mid-with", "mid_with", List.of("field_a"));
            LineageTableNode midWithout = lineageNode("d-mid-without", "mid_without", List.of("other_b"));
            LineageTableNode tgtDiamond = lineageNode("d-tgt", "tgt_diamond", List.of("field_a", "other_b"));

            Dag diamondDag = new Dag(
                    List.of(
                            new Edge("d-src-shared", "d-mid-with"),
                            new Edge("d-src-shared", "d-mid-without"),
                            new Edge("d-mid-with", "d-tgt"),
                            new Edge("d-mid-without", "d-tgt")),
                    List.of(tgtDiamond, midWith, midWithout, srcShared));

            Map<String, Map<String, String>> diamondMapping = new HashMap<>();
            diamondMapping.put("d-src-shared", Map.of("field_a", "field_a", "other_b", "other_b"));
            diamondMapping.put("d-mid-with", Map.of("field_a", "field_a"));
            diamondMapping.put("d-mid-without", Map.of("other_b", "other_b"));
            diamondMapping.put("d-tgt", Map.of("field_a", "field_a", "other_b", "other_b"));

            // Production call outside Strict XFAIL wrapper
            Map<String, Map<String, String>> diamondResult = ctx.trackFieldFilter.removeUselessFields(
                    diamondDag, List.of("field_a"), diamondMapping);

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14154",
                    "TrackFieldFilter.removeUnTraceFilterFieldName 在菱形扇出 DAG 中使用 targetFieldsMap.put 覆盖而非并集更新，导致有效上游节点被误裁剪",
                    "d-src-shared",
                    () -> {
                        assertThat(diamondDag.getNodes())
                                .extracting(Node::getId)
                                .as("Shared upstream d-src-shared carrying field_a must be retained in diamond DAG")
                                .contains("d-src-shared");
                        assertThat(diamondResult).containsKey("d-src-shared");
                    });
        }
    }

    @Test
    @DisplayName("Case 17: UpdateConditionFieldLoader 与 TraceDataService.buildUpdateFieldQueryConditions 将非主键查询切换为目标主键条件")
    void should_switch_non_pk_filter_to_target_pk_via_update_condition_field_loader() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c17_upd_cond")) {
            String srcConn = ctx.saveDataSource("mysql-c17-src");
            String tgtConn = ctx.saveDataSource("mongo-c17-tgt");

            TableNode nSrc = tableNode("u17-src", srcConn, "users_src");
            TableNode nTgt = tableNode("u17-tgt", tgtConn, "users_tgt", List.of("user_id"));
            ObjectId taskId = ctx.saveTask("task-c17-upd-cond",
                    List.of(nSrc, nTgt),
                    List.of(new Edge("u17-src", "u17-tgt")));

            ctx.saveMetadata(srcConn, "users_src", taskId.toHexString(), "u17-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("user_id", "user_id", true), field("email", "email")));
            ctx.saveMetadata(tgtConn, "users_tgt", taskId.toHexString(), "u17-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("user_id", "user_id", true), field("email", "email")));

            // 1) Verify UpdateConditionFieldLoader resolves target updateConditionFields
            TaskLineageDto lineage = ctx.bloodlineFinder.findTaskLineage(
                    TaskLineageParam.instance().connectionId(tgtConn).table("users_tgt"));
            LineageTableNode tgtLineageNode = lineage.getDag().getNodes().stream()
                    .filter(LineageTableNode.class::isInstance)
                    .map(LineageTableNode.class::cast)
                    .filter(n -> "users_tgt".equals(n.getTable()))
                    .findFirst().orElseThrow();

            Map<String, DAG> taskDagMap = Map.of(taskId.toHexString(),
                    ctx.taskRepository.findById(taskId.toHexString()).orElseThrow().getDag());
            Map<String, List<FieldNameMapping>> loaded = UpdateConditionFieldLoader.getUpdateConditionFieldList(
                    lineage.getDag(), taskDagMap, lineage.getFieldNameMapping());
            assertThat(loaded.get(tgtLineageNode.getId()))
                    .extracting(FieldNameMapping::getOriginName, FieldNameMapping::getTargetName)
                    .containsExactly(org.assertj.core.groups.Tuple.tuple("user_id", "user_id"));

            // 2) Non-PK filter (email="alice@example.com") -> TraceValue.queryConditions switches to PK [{user_id=42}]
            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "users_tgt" -> List.of(record("user_id", 42, "email", "alice@example.com"));
                case "users_src" -> List.of(record("user_id", 42, "email", "alice@example.com"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest nonPkReq = new WideTableTraceRequest();
            nonPkReq.setConnectionId(tgtConn);
            nonPkReq.setTable("users_tgt");
            TraceFilter nonPkFilter = new TraceFilter();
            nonPkFilter.setConditions(List.of(record("email", "alice@example.com")));
            nonPkReq.setFilters(nonPkFilter);

            List<TraceStreamEvent> events = ctx.streamEvents(nonPkReq);
            TraceStreamEvent tgtEvent = eventsOfTable(events, "users_tgt").get(0);
            assertThat(tgtEvent.getTraceValue().getQueryConditions())
                    .containsExactly(record("user_id", 42));

            // Upstream users_src is also queried using the resolved update condition key user_id=42
            assertThat(ctx.rpcAdapter.capturedQueries)
                    .filteredOn(q -> "users_src".equals(q.getTable()))
                    .singleElement()
                    .satisfies(q -> assertThat(q.getFilters()).containsExactly(record("user_id", 42)));
        }
    }

    private static LineageTableNode lineageNode(String id, String tableName, List<String> fieldNames) {
        LineageMetadataInstance meta = new LineageMetadataInstance();
        meta.setFields(fieldNames.stream().map(DataTraceMongoItSupport::field).toList());
        LineageTableNode node = new LineageTableNode(tableName, new ObjectId().toHexString(), "conn-" + tableName, "hash", meta);
        node.setId(id);
        return node;
    }
}
