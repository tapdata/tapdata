package com.tapdata.tm.trace;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.commons.trace.ChangeLogCriteria;
import com.tapdata.tm.lineage.analyzer.entity.LineageTableNode;
import com.tapdata.tm.metadatainstance.vo.SourceTypeEnum;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.trace.dto.TaskLineageDto;
import com.tapdata.tm.trace.dto.TraceQueryCondition;
import com.tapdata.tm.trace.dto.TraceStreamEvent;
import com.tapdata.tm.trace.enums.TraceEventType;
import com.tapdata.tm.trace.param.TraceFilter;
import com.tapdata.tm.trace.param.WideTableTraceRequest;
import com.tapdata.tm.trace.service.bloodline.BloodlineFinder;
import com.tapdata.tm.trace.service.data.TraceDataQueryRpcAdapter;
import com.tapdata.tm.trace.service.data.TraceDataService;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.ByteArrayOutputStream;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.trace.DataTraceMongoItSupport.DEFECT_D1_SQL_FALLBACK;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.DEFECT_D3_RANGE_CUSTOM_FALLBACK;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.eventsOfTable;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.field;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.joinKeyPair;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.mergeNode;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.mergeProps;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.record;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.tableNode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-13.3 L1 MongoDB Data Trace suite (Part 2/4):
 * RowFilter dropped-record diagnosis & NODE_ERROR events (TM-09-12),
 * SQL fallback defect D1 lock, range custom filter fallback defect D3 lock,
 * NDJSON filter validation & framing, and RPC fault tolerance / missing DAG BizException handling.
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class DataTraceFilterDiagnosisAndFallbackMongoIT {

    @Test
    @DisplayName("TM-09-12 (Case 4): RowFilter 过滤丢数回溯与 Join 键不匹配诊断（Trace.Value.Mismatch / Trace.Filter.NotBuilt / Trace.Merge.JoinKey.NotFound）")
    void should_diagnose_row_filter_dropped_record_and_join_key_mismatch_errors() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c04_diag")) {
            String srcConn = ctx.saveDataSource("mysql-diag-src");
            String tgtConn = ctx.saveDataSource("mongo-diag-tgt");

            // 1) RowFilter dropped record: src_orders -> row_filter -> tgt_filtered_orders
            TableNode nSrc = tableNode("rf-src", srcConn, "src_orders");
            RowFilterProcessorNode nRf = new RowFilterProcessorNode();
            nRf.setId("rf-proc");
            nRf.setName("row-filter-amount");
            TableNode nTgt = tableNode("rf-tgt", tgtConn, "tgt_filtered_orders");
            ObjectId rfTaskId = ctx.saveTask("task-row-filter-diag",
                    List.of(nSrc, nRf, nTgt),
                    List.of(new Edge("rf-src", "rf-proc"), new Edge("rf-proc", "rf-tgt")));
            ctx.saveMetadata(srcConn, "src_orders", rfTaskId.toHexString(), "rf-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true), field("status", "status")));
            ctx.saveMetadata(tgtConn, "tgt_filtered_orders", rfTaskId.toHexString(), "rf-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true), field("status", "status"),
                            field("target_only_col", "target_only_col")));

            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "tgt_filtered_orders" -> Collections.emptyList();
                case "src_orders" -> List.of(record("order_id", "ORD-DROPPED", "status", "CANCELLED"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest droppedReq = new WideTableTraceRequest();
            droppedReq.setConnectionId(tgtConn);
            droppedReq.setTable("tgt_filtered_orders");
            TraceFilter droppedFilter = new TraceFilter();
            droppedFilter.setConditions(List.of(record("order_id", "ORD-DROPPED")));
            droppedReq.setFilters(droppedFilter);

            List<TraceStreamEvent> droppedEvents = ctx.streamEvents(droppedReq);
            assertThat(eventsOfTable(droppedEvents, "tgt_filtered_orders").get(0).getTraceValue().getMatchedCount()).isZero();
            assertThat(eventsOfTable(droppedEvents, "src_orders").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);

            // 2) Trace.Filter.NotBuilt: filter references field that does not exist on upstream src_orders
            WideTableTraceRequest notBuiltReq = new WideTableTraceRequest();
            notBuiltReq.setConnectionId(tgtConn);
            notBuiltReq.setTable("tgt_filtered_orders");
            TraceFilter notBuiltFilter = new TraceFilter();
            notBuiltFilter.setConditions(List.of(record("target_only_col", "VAL-X")));
            notBuiltReq.setFilters(notBuiltFilter);

            List<TraceStreamEvent> notBuiltEvents = ctx.streamEvents(notBuiltReq);
            assertThat(notBuiltEvents)
                    .filteredOn(e -> e.getType() == TraceEventType.NODE_ERROR)
                    .extracting(e -> e.getError().getCode())
                    .contains("Trace.Filter.NotBuilt");

            // 3) Trace.Value.Mismatch (missing join key value in target record) & Trace.Merge.JoinKey.NotFound (empty joinKeys)
            TableNode mMain = tableNode("mj-main", srcConn, "mj_main");
            TableNode mSubMismatch = tableNode("mj-sub-mis", srcConn, "mj_sub_mismatch");
            TableNode mSubNoKey = tableNode("mj-sub-nokey", srcConn, "mj_sub_nokey");
            MergeTableProperties subMismatchProps = mergeProps("mj-sub-mis", "mj_sub_mismatch",
                    MergeTableProperties.MergeType.updateIntoArray, "sub_a", "sub_a",
                    Collections.emptyList(), List.of(joinKeyPair("ext_id", "missing_join_col")), Collections.emptyList());
            MergeTableProperties subNoKeyProps = mergeProps("mj-sub-nokey", "mj_sub_nokey",
                    MergeTableProperties.MergeType.updateIntoArray, "sub_b", "sub_b",
                    Collections.emptyList(), Collections.emptyList(), Collections.emptyList());
            MergeTableProperties mainProps = mergeProps("mj-main", "mj_main",
                    MergeTableProperties.MergeType.updateOrInsert, null, null,
                    Collections.emptyList(), Collections.emptyList(), List.of(subMismatchProps, subNoKeyProps));
            MergeTableNode nMerge = mergeNode("mj-merge", List.of(mainProps));
            TableNode mWide = tableNode("mj-wide", tgtConn, "mj_wide_diag");
            ObjectId mjTaskId = ctx.saveTask("task-merge-diag",
                    List.of(mMain, mSubMismatch, mSubNoKey, nMerge, mWide),
                    List.of(
                            new Edge("mj-main", "mj-merge"),
                            new Edge("mj-sub-mis", "mj-merge"),
                            new Edge("mj-sub-nokey", "mj-merge"),
                            new Edge("mj-merge", "mj-wide")));

            ctx.saveMetadata(srcConn, "mj_main", mjTaskId.toHexString(), "mj-main", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true)));
            ctx.saveMetadata(srcConn, "mj_sub_mismatch", mjTaskId.toHexString(), "mj-sub-mis", SourceTypeEnum.VIRTUAL,
                    List.of(field("ext_id", "ext_id")));
            ctx.saveMetadata(srcConn, "mj_sub_nokey", mjTaskId.toHexString(), "mj-sub-nokey", SourceTypeEnum.VIRTUAL,
                    List.of(field("other_col", "other_col")));
            ctx.saveMetadata(tgtConn, "mj_wide_diag", mjTaskId.toHexString(), "mj-wide", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true)));

            // Target record exists with id="1", but has NO "missing_join_col" -> triggers Trace.Value.Mismatch on mj_sub_mismatch
            // and Trace.Merge.JoinKey.NotFound on mj_sub_nokey!
            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "mj_wide_diag" -> List.of(record("id", "1"));
                case "mj_main" -> List.of(record("id", "1"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest mergeDiagReq = new WideTableTraceRequest();
            mergeDiagReq.setConnectionId(tgtConn);
            mergeDiagReq.setTable("mj_wide_diag");
            TraceFilter mergeDiagFilter = new TraceFilter();
            mergeDiagFilter.setConditions(List.of(record("id", "1")));
            mergeDiagReq.setFilters(mergeDiagFilter);

            List<TraceStreamEvent> mergeDiagEvents = ctx.streamEvents(mergeDiagReq);
            List<String> nodeErrorCodes = mergeDiagEvents.stream()
                    .filter(e -> e.getType() == TraceEventType.NODE_ERROR)
                    .map(e -> e.getError().getCode())
                    .toList();
            assertThat(nodeErrorCodes).contains("Trace.Value.Mismatch", "Trace.Merge.JoinKey.NotFound");
        }
    }

    @Test
    @DisplayName("Case 5 (Locks D1 / TAP-14151): SQL 条件零记录回退上游时未设 sqlMode=true、未填 conditionKeys 且未按 upstreamByOrigin 映射列名")
    void should_lock_sql_fallback_missing_sql_mode_condition_keys_and_upstream_mapping_defect() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c05_d1_sql")) {
            String srcConn = ctx.saveDataSource("mysql-d1-src");
            String midConn = ctx.saveDataSource("mongo-d1-mid");
            String tgtConn = ctx.saveDataSource("mongo-d1-tgt");

            // 3-hop renamed chain: src.phone -> mid.mid_phone -> tgt.customer_phone
            ObjectId t1 = ctx.saveTask("task-d1-hop1",
                    List.of(tableNode("d1-src", srcConn, "d1_src"), tableNode("d1-mid-out", midConn, "d1_mid")),
                    List.of(new Edge("d1-src", "d1-mid-out")));
            ObjectId t2 = ctx.saveTask("task-d1-hop2",
                    List.of(tableNode("d1-mid-in", midConn, "d1_mid"), tableNode("d1-tgt", tgtConn, "d1_tgt")),
                    List.of(new Edge("d1-mid-in", "d1-tgt")));

            ctx.saveMetadata(srcConn, "d1_src", t1.toHexString(), "d1-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("phone", "phone", true)));
            ctx.saveMetadata(midConn, "d1_mid", t1.toHexString(), "d1-mid-out", SourceTypeEnum.VIRTUAL,
                    List.of(field("mid_phone", "phone", true)));
            ctx.saveMetadata(tgtConn, "d1_tgt", t2.toHexString(), "d1-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("customer_phone", "phone", true)));

            // Target returns 0 records -> triggers SQL fallback to d1_mid
            ctx.rpcAdapter.onQuery(cond -> Collections.emptyList());

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(tgtConn);
            req.setTable("d1_tgt");
            TraceFilter filter = new TraceFilter();
            filter.setSql("{\"customer_phone\":\"13800001111\"}");
            req.setFilters(filter);

            // Production call outside Strict XFAIL wrapper
            ctx.streamEvents(req);

            TraceQueryCondition midCondition = ctx.rpcAdapter.capturedQueries.stream()
                    .filter(q -> "d1_mid".equals(q.getTable()))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("Expected SQL fallback query to reach d1_mid"));

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14151",
                    "TraceDataService.rewriteFiltersByFieldMapping SQL 回退未设置 sqlMode=true、未填充 conditionKeys 且未按 upstreamByOrigin 解析 mid_phone",
                    "sqlMode=true",
                    () -> {
                        assertThat(midCondition.isSqlMode()).as("sqlMode=true expected on SQL fallback").isTrue();
                        assertThat(midCondition.getConditionKeys()).as("conditionKeys should be populated").isNotEmpty();
                        assertThat(midCondition.getSql()).as("SQL should rewrite customer_phone to upstream mid_phone").contains("mid_phone");
                    });
        }
    }

    @Test
    @DisplayName("Case 6 (Locks D3 / TAP-14153): 范围 custom 过滤条件（GT/GTE/LT/LTE）在下游零记录回退上游时被丢弃")
    void should_lock_range_custom_filter_dropped_on_zero_record_upstream_fallback_defect() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c06_d3_range")) {
            String srcConn = ctx.saveDataSource("mysql-d3-src");
            String tgtConn = ctx.saveDataSource("mongo-d3-tgt");

            ObjectId t1 = ctx.saveTask("task-d3-range",
                    List.of(tableNode("d3-src", srcConn, "d3_src"), tableNode("d3-tgt", tgtConn, "d3_tgt")),
                    List.of(new Edge("d3-src", "d3-tgt")));
            ctx.saveMetadata(srcConn, "d3_src", t1.toHexString(), "d3-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true), field("amount", "amount")));
            ctx.saveMetadata(tgtConn, "d3_tgt", t1.toHexString(), "d3-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true), field("amount", "amount")));

            // Downstream returns 0 records for range custom filter amount > 100
            ctx.rpcAdapter.onQuery(cond -> Collections.emptyList());

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(tgtConn);
            req.setTable("d3_tgt");
            TraceFilter filter = new TraceFilter();
            QueryOperator gtOp = QueryOperator.gt("amount", 100);
            filter.setCustom(List.of(gtOp));
            req.setFilters(filter);

            // Production call outside Strict XFAIL wrapper
            List<TraceStreamEvent> events = ctx.streamEvents(req);

            // Target query received the GT operator
            TraceQueryCondition tgtQuery = ctx.rpcAdapter.capturedQueries.stream()
                    .filter(q -> "d3_tgt".equals(q.getTable()))
                    .findFirst().orElseThrow();
            assertThat(tgtQuery.getQueryOperators()).hasSize(1);
            assertThat(tgtQuery.getQueryOperators().get(0).getOperator()).isEqualTo(QueryOperator.GT);

            List<TraceQueryCondition> srcQueries = ctx.rpcAdapter.capturedQueries.stream()
                    .filter(q -> "d3_src".equals(q.getTable()))
                    .toList();

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14153",
                    "TraceDataService 范围 custom 过滤（GT/GTE/LT/LTE）在下游零记录回退上游时被忽略并触发 Trace.Filter.NotBuilt",
                    "d3_src",
                    () -> {
                        assertThat(srcQueries).as("Upstream d3_src should receive propagated range query").isNotEmpty();
                        assertThat(srcQueries.get(0).getQueryOperators()).isNotEmpty();
                        assertThat(events)
                                .filteredOn(e -> e.getType() == TraceEventType.NODE_ERROR
                                        && "Trace.Filter.NotBuilt".equals(e.getError().getCode()))
                                .isEmpty();
                    });
        }
    }

    @Test
    @DisplayName("Case 7: TraceServiceImpl.streamWideTableTrace 过滤条件校验（Trace.Filters.NotNull）与 NDJSON ERROR + COMPLETE 帧封装")
    void should_validate_stream_filters_and_frame_ndjson_error_and_complete_events() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c07_stream")) {
            // 1) Null filters -> Trace.Filters.NotNull ERROR + COMPLETE
            WideTableTraceRequest nullFilterReq = new WideTableTraceRequest();
            nullFilterReq.setConnectionId(new ObjectId().toHexString());
            nullFilterReq.setTable("any_table");

            List<TraceStreamEvent> events1 = ctx.streamEvents(nullFilterReq);
            assertThat(events1).hasSize(2);
            assertThat(events1.get(0).getType()).isEqualTo(TraceEventType.ERROR);
            assertThat(events1.get(0).getError().getCode()).isEqualTo("Trace.Filters.NotNull");
            assertThat(events1.get(1).getType()).isEqualTo(TraceEventType.COMPLETE);
            assertThat(events1.get(0).getRequestId()).isEqualTo(events1.get(1).getRequestId()).startsWith("trace_");

            // 2) Blank SQL + empty custom key + blank condition key -> Trace.Filters.NotNull ERROR + COMPLETE
            WideTableTraceRequest emptyFilterReq = new WideTableTraceRequest();
            emptyFilterReq.setConnectionId(new ObjectId().toHexString());
            emptyFilterReq.setTable("any_table");
            TraceFilter emptyFilter = new TraceFilter();
            emptyFilter.setSql("   ");
            emptyFilter.setCustom(List.of(new QueryOperator("  ", "v", 5)));
            emptyFilter.setConditions(List.of(Map.of("  ", "v")));
            emptyFilterReq.setFilters(emptyFilter);

            List<TraceStreamEvent> events2 = ctx.streamEvents(emptyFilterReq);
            assertThat(events2).hasSize(2);
            assertThat(events2.get(0).getType()).isEqualTo(TraceEventType.ERROR);
            assertThat(events2.get(0).getError().getCode()).isEqualTo("Trace.Filters.NotNull");
            assertThat(events2.get(1).getType()).isEqualTo(TraceEventType.COMPLETE);
        }
    }

    @Test
    @DisplayName("Case 18: TraceDataQueryRpcAdapter RPC 容错与 TraceDataService 缺失 DAG/空节点/缺失目标节点 BizException 处理")
    void should_handle_rpc_fault_tolerance_and_missing_dag_empty_nodes_missing_target_biz_exceptions() throws Throwable {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c18_faults")) {
            // 1) Real TraceDataQueryRpcAdapter fault tolerance
            TraceDataQueryRpcAdapter realAdapter = new TraceDataQueryRpcAdapter();
            TaskService failingTaskService = mock(TaskService.class);
            ReflectionTestUtils.setField(realAdapter, "taskService", failingTaskService);

            assertThat(realAdapter.query(null)).isEmpty();
            assertThat(realAdapter.queryChangeLog(null)).isNull();

            when(failingTaskService.callEngineRpc(any(), any(), any(), any(), any(Object[].class)))
                    .thenThrow(new RuntimeException("engine rpc timeout"));
            TraceQueryCondition cond = new TraceQueryCondition();
            cond.setConnectionId(new ObjectId().toHexString());
            cond.setTable("orders");
            assertThat(realAdapter.query(cond)).isEmpty();

            ChangeLogCriteria criteria = new ChangeLogCriteria();
            criteria.setConnectionId(cond.getConnectionId());
            criteria.setTableName("orders");
            assertThat(realAdapter.queryChangeLog(criteria)).isNull();

            // 2) TraceDataService BizExceptions for missing DAG, empty nodes, missing target node
            TraceDataService isolatedService = new TraceDataService();
            BloodlineFinder mockFinder = mock(BloodlineFinder.class);
            ReflectionTestUtils.setField(isolatedService, "bloodlineFinder", mockFinder);
            ReflectionTestUtils.setField(isolatedService, "objectMapper", ctx.objectMapper);
            ReflectionTestUtils.setField(isolatedService, "traceDataQueryAdapter", ctx.rpcAdapter);

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(new ObjectId().toHexString());
            req.setTable("missing_tbl");
            TraceFilter filter = new TraceFilter();
            filter.setConditions(List.of(record("id", 1)));
            req.setFilters(filter);

            // 2a) Missing DAG -> Trace.LineageDag.NotFound
            when(mockFinder.findTaskLineage(any())).thenReturn(null);
            assertThatThrownBy(() -> isolatedService.traceData(req, new ByteArrayOutputStream()))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("Trace.LineageDag.NotFound");

            // 2b) Empty nodes -> Trace.LineageDag.NodesNotFound
            TaskLineageDto emptyNodesDto = new TaskLineageDto(new Dag(Collections.emptyList(), Collections.emptyList()));
            when(mockFinder.findTaskLineage(any())).thenReturn(emptyNodesDto);
            assertThatThrownBy(() -> isolatedService.traceData(req, new ByteArrayOutputStream()))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("Trace.LineageDag.NodesNotFound");

            // 2c) Missing target node (cycle with no sink & non-matching table) -> Trace.TargetNode.NotFound
            LineageTableNode nA = new LineageTableNode("tbl_a", new ObjectId().toHexString(), "c1", "h1", null);
            nA.setId("node-a");
            LineageTableNode nB = new LineageTableNode("tbl_b", new ObjectId().toHexString(), "c2", "h2", null);
            nB.setId("node-b");
            Dag cyclicDag = new Dag(
                    List.of(new Edge("node-a", "node-b"), new Edge("node-b", "node-a")),
                    List.of(nA, nB));
            TaskLineageDto cyclicDto = new TaskLineageDto(cyclicDag);
            when(mockFinder.findTaskLineage(any())).thenReturn(cyclicDto);
            assertThatThrownBy(() -> isolatedService.traceData(req, new ByteArrayOutputStream()))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("Trace.TargetNode.NotFound");
        }
    }
}
