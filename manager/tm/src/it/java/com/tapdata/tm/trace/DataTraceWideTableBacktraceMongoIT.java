package com.tapdata.tm.trace;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.dag.process.MergeTableNode;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.MergeTableProperties;
import com.tapdata.tm.lineage.analyzer.entity.LineageTableNode;
import com.tapdata.tm.metadatainstance.vo.SourceTypeEnum;
import com.tapdata.tm.trace.dto.TaskLineageDto;
import com.tapdata.tm.trace.dto.TraceQueryCondition;
import com.tapdata.tm.trace.dto.TraceStreamEvent;
import com.tapdata.tm.trace.dto.boodline.FieldNameMapping;
import com.tapdata.tm.trace.dto.boodline.TableProperties;
import com.tapdata.tm.trace.enums.TraceEventType;
import com.tapdata.tm.trace.param.TaskLineageParam;
import com.tapdata.tm.trace.param.TraceFilter;
import com.tapdata.tm.trace.param.WideTableTraceRequest;
import com.tapdata.tm.trace.service.data.TraceUpstreamConditionRewriter;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tapdata.tm.trace.DataTraceMongoItSupport.DEFECT_D5_JOIN_PREDECESSOR_BFS;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.eventsOfTable;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.field;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.joinKeyPair;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.joinNode;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.mergeNode;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.mergeProps;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.record;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.tableNode;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * TM-13.3 L1 MongoDB Data Trace suite (Part 1/4):
 * Wide-table multi-level Join/Merge backtrace, JoinStateSetter state marking + D5 lock,
 * MERGE subTable array collection expansion, Customer 360 dual-state cascading trace,
 * and merge sibling filter inference with renamed keys and nested target isolation.
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class DataTraceWideTableBacktraceMongoIT {

    @Test
    @DisplayName("TM-09-11 (Case 1): 宽表两层 Join + Merge 记录血缘经真实 MongoDB 回溯至全部贡献源表")
    void should_backtrace_two_level_join_and_merge_wide_table_to_all_source_tables() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c01_wide")) {
            String srcConn = ctx.saveDataSource("mysql-core");
            String fdmConn = ctx.saveDataSource("mongo-fdm");
            String wideConn = ctx.saveDataSource("mongo-wide");

            // Task 1 (Level 1 Join): src_orders JOIN src_customers -> fdm_order_customer
            TableNode nOrders = tableNode("t1-orders", srcConn, "src_orders");
            TableNode nCustomers = tableNode("t1-customers", srcConn, "src_customers");
            JoinProcessorNode nJoin = joinNode("t1-join", "t1-orders", "t1-customers", "customer_id", "customer_id");
            TableNode nFdm = tableNode("t1-fdm", fdmConn, "fdm_order_customer", List.of("order_id"));
            ObjectId task1Id = ctx.saveTask("task-join-fdm",
                    List.of(nOrders, nCustomers, nJoin, nFdm),
                    List.of(
                            new Edge("t1-orders", "t1-join"),
                            new Edge("t1-customers", "t1-join"),
                            new Edge("t1-join", "t1-fdm")));

            // Task 2 (Level 2 Merge): fdm_order_customer (mainTable) MERGE src_payments (subTable) -> wide_order_360
            TableNode nFdmSrc = tableNode("t2-fdm-src", fdmConn, "fdm_order_customer");
            TableNode nPayments = tableNode("t2-payments", srcConn, "src_payments");
            MergeTableProperties payChild = mergeProps("t2-payments", "src_payments",
                    MergeTableProperties.MergeType.updateIntoArray, "payments", "payments",
                    List.of("payment_id"), List.of(joinKeyPair("order_id", "order_id")), Collections.emptyList());
            MergeTableProperties mainProps = mergeProps("t2-fdm-src", "fdm_order_customer",
                    MergeTableProperties.MergeType.updateOrInsert, null, null,
                    Collections.emptyList(), Collections.emptyList(), List.of(payChild));
            MergeTableNode nMerge = mergeNode("t2-merge", List.of(mainProps));
            TableNode nWide = tableNode("t2-wide", wideConn, "wide_order_360", List.of("order_id"));
            ObjectId task2Id = ctx.saveTask("task-merge-wide",
                    List.of(nFdmSrc, nPayments, nMerge, nWide),
                    List.of(
                            new Edge("t2-fdm-src", "t2-merge"),
                            new Edge("t2-payments", "t2-merge"),
                            new Edge("t2-merge", "t2-wide")));

            // Real MetadataInstances in MongoDB
            ctx.saveMetadata(srcConn, "src_orders", task1Id.toHexString(), "t1-orders", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true), field("customer_id", "customer_id"), field("amount", "amount")));
            ctx.saveMetadata(srcConn, "src_customers", task1Id.toHexString(), "t1-customers", SourceTypeEnum.VIRTUAL,
                    List.of(field("customer_id", "customer_id", true), field("customer_name", "customer_name")));
            ctx.saveMetadata(fdmConn, "fdm_order_customer", task1Id.toHexString(), "t1-fdm", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true), field("customer_id", "customer_id"),
                            field("amount", "amount"), field("customer_name", "customer_name")));
            ctx.saveMetadata(srcConn, "src_payments", task2Id.toHexString(), "t2-payments", SourceTypeEnum.VIRTUAL,
                    List.of(field("payment_id", "payment_id", true), field("order_id", "order_id"), field("pay_status", "pay_status")));
            ctx.saveMetadata(wideConn, "wide_order_360", task2Id.toHexString(), "t2-wide", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true), field("customer_id", "customer_id"),
                            field("customer_name", "customer_name"), field("amount", "amount"), field("payments", "payments")));

            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "wide_order_360" -> List.of(record("order_id", "ORD-100", "customer_id", "CUST-1",
                        "customer_name", "Alice", "amount", 250));
                case "fdm_order_customer" -> List.of(record("order_id", "ORD-100", "customer_id", "CUST-1",
                        "customer_name", "Alice", "amount", 250));
                case "src_orders" -> List.of(record("order_id", "ORD-100", "customer_id", "CUST-1", "amount", 250));
                case "src_customers" -> List.of(record("customer_id", "CUST-1", "customer_name", "Alice"));
                case "src_payments" -> List.of(record("payment_id", "PAY-1", "order_id", "ORD-100", "pay_status", "PAID"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(wideConn);
            req.setTable("wide_order_360");
            TraceFilter filter = new TraceFilter();
            filter.setConditions(List.of(record("order_id", "ORD-100")));
            req.setFilters(filter);

            List<TraceStreamEvent> events = ctx.streamEvents(req);
            Set<String> tracedTables = events.stream()
                    .filter(e -> e.getType() == TraceEventType.TRACE_VALUE)
                    .map(TraceStreamEvent::getTable)
                    .collect(Collectors.toSet());

            assertThat(tracedTables).containsExactlyInAnyOrder(
                    "wide_order_360", "fdm_order_customer", "src_orders", "src_customers", "src_payments");
            assertThat(eventsOfTable(events, "src_orders").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(events, "src_customers").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(events, "src_payments").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(events.get(events.size() - 1).getType()).isEqualTo(TraceEventType.COMPLETE);
        }
    }

    @Test
    @DisplayName("Case 2 (Locks D5 / TAP-14155): JoinStateSetter 节点类型标记（JOIN/MERGE/APPEND/OTHER）及分支源表前驱误判缺陷锁定")
    void should_mark_join_merge_append_other_states_and_lock_branched_join_predecessor_defect() {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c02_join_state")) {
            // 1) Verify nodeType marking contract (JOIN > MERGE > APPEND > OTHER)
            String joinType = ReflectionTestUtils.invokeMethod(ctx.joinStateSetter, "nodeType", true, false, false);
            String mergeType = ReflectionTestUtils.invokeMethod(ctx.joinStateSetter, "nodeType", false, true, false);
            String appendType = ReflectionTestUtils.invokeMethod(ctx.joinStateSetter, "nodeType", false, false, true);
            String otherType = ReflectionTestUtils.invokeMethod(ctx.joinStateSetter, "nodeType", false, false, false);
            assertThat(joinType).isEqualTo("JOIN");
            assertThat(mergeType).isEqualTo("MERGE");
            assertThat(appendType).isEqualTo("APPEND");
            assertThat(otherType).isEqualTo("OTHER");

            // 2) Verify real MongoDB bloodline marking for MERGE + APPEND task
            String srcConn = ctx.saveDataSource("mysql-append-src");
            String tgtConn = ctx.saveDataSource("mongo-append-tgt");
            TableNode nMain = tableNode("m-main", srcConn, "main_events");
            TableNode nSub = tableNode("m-sub", srcConn, "sub_events");
            MergeTableProperties subProps = mergeProps("m-sub", "sub_events",
                    MergeTableProperties.MergeType.appendWrite, "details", null,
                    Collections.emptyList(), List.of(joinKeyPair("evt_id", "evt_id")), Collections.emptyList());
            MergeTableProperties mainProps = mergeProps("m-main", "main_events",
                    MergeTableProperties.MergeType.updateOrInsert, null, null,
                    Collections.emptyList(), Collections.emptyList(), List.of(subProps));
            MergeTableNode nMerge = mergeNode("m-merge", List.of(mainProps));
            TableNode nTarget = tableNode("m-tgt", tgtConn, "merged_events");
            ObjectId mergeTaskId = ctx.saveTask("task-merge-append",
                    List.of(nMain, nSub, nMerge, nTarget),
                    List.of(new Edge("m-main", "m-merge"), new Edge("m-sub", "m-merge"), new Edge("m-merge", "m-tgt")));
            ctx.saveMetadata(srcConn, "main_events", mergeTaskId.toHexString(), "m-main", SourceTypeEnum.VIRTUAL,
                    List.of(field("evt_id", "evt_id", true)));
            ctx.saveMetadata(srcConn, "sub_events", mergeTaskId.toHexString(), "m-sub", SourceTypeEnum.VIRTUAL,
                    List.of(field("evt_id", "evt_id")));
            ctx.saveMetadata(tgtConn, "merged_events", mergeTaskId.toHexString(), "m-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("evt_id", "evt_id", true)));

            TaskLineageDto lineage = ctx.bloodlineFinder.findTaskLineage(
                    TaskLineageParam.instance().connectionId(tgtConn).table("merged_events"));
            LineageTableNode subLineageNode = lineage.getDag().getNodes().stream()
                    .filter(LineageTableNode.class::isInstance)
                    .map(LineageTableNode.class::cast)
                    .filter(n -> "sub_events".equals(n.getTable()))
                    .findFirst().orElseThrow();
            TableProperties subTableProps = (TableProperties) subLineageNode.getAttrs().get(mergeTaskId.toHexString());
            assertThat(subTableProps).isNotNull();
            assertThat(subTableProps.getNodeType()).isEqualTo("MERGE");
            assertThat(subTableProps.getTableType()).isEqualTo("subTable");

            // 3) Lock Defect D5 (TAP-14155): Branched source fan-out to both rename-before-join and unrelated sibling branch.
            // Source -> rename-branch -> join-node
            // Source -> unrelated-filter-branch -> sink-side
            // BFS visits rename-branch (beforeNode=rename-branch), then unrelated-filter-branch (overwrites beforeNode=unrelated-filter-branch),
            // then expands rename-branch -> join-node, returning unrelated-filter-branch instead of rename-branch!
            TableNode branchSrc = tableNode("b-src", srcConn, "branch_src");
            TableNode rightSrc = tableNode("b-right", srcConn, "right_src");
            FieldRenameProcessorNode renameBeforeJoin = new FieldRenameProcessorNode();
            renameBeforeJoin.setId("b-rename-before-join");
            renameBeforeJoin.setName("rename-before-join");
            RowFilterProcessorNode unrelatedSibling = new RowFilterProcessorNode();
            unrelatedSibling.setId("b-unrelated-sibling");
            unrelatedSibling.setName("unrelated-sibling");
            JoinProcessorNode join = joinNode("b-join", "b-rename-before-join", "b-right", "id", "id");
            TableNode joinTgt = tableNode("b-tgt", tgtConn, "branch_join_tgt");

            DAG branchedDag = DAG.build(new Dag(
                    List.of(
                            new Edge("b-src", "b-rename-before-join"),
                            new Edge("b-src", "b-unrelated-sibling"),
                            new Edge("b-rename-before-join", "b-join"),
                            new Edge("b-right", "b-join"),
                            new Edge("b-join", "b-tgt")),
                    List.of(branchSrc, rightSrc, renameBeforeJoin, unrelatedSibling, join, joinTgt)));

            Node<?> actualBeforeJoin = ReflectionTestUtils.invokeMethod(
                    ctx.joinStateSetter, "findFirstDownstreamJoinNode", branchedDag, "b-src", true);
            assertThat(actualBeforeJoin).isNotNull();

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14155",
                    "JoinStateSetter.findFirstDownstreamJoinNode 共享变量 beforeNode 在 BFS 分支扇出时被无关旁路节点覆写",
                    "b-rename-before-join",
                    () -> assertThat(actualBeforeJoin.getId())
                            .as("findFirstDownstreamJoinNode(before=true) should return actual JoinProcessorNode predecessor")
                            .isEqualTo("b-rename-before-join"));
        }
    }

    @Test
    @DisplayName("Case 3: MERGE subTable 数组集合关联键在 appendMergeJoinValue 中展开并去重")
    void should_expand_and_deduplicate_merge_subtable_array_collection_join_keys() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c03_merge_array")) {
            String srcConn = ctx.saveDataSource("mysql-items-src");
            String wideConn = ctx.saveDataSource("mongo-items-wide");

            TableNode nOrder = tableNode("n-order", srcConn, "orders");
            TableNode nItem = tableNode("n-item", srcConn, "order_items");
            MergeTableProperties itemChild = mergeProps("n-item", "order_items",
                    MergeTableProperties.MergeType.updateIntoArray, "items", "items",
                    List.of("item_id"), List.of(joinKeyPair("item_id", "items.item_id")), Collections.emptyList());
            MergeTableProperties orderMain = mergeProps("n-order", "orders",
                    MergeTableProperties.MergeType.updateOrInsert, null, null,
                    Collections.emptyList(), Collections.emptyList(), List.of(itemChild));
            MergeTableNode nMerge = mergeNode("n-merge", List.of(orderMain));
            TableNode nWide = tableNode("n-wide", wideConn, "orders_with_items", List.of("order_id"));
            ObjectId taskId = ctx.saveTask("task-merge-array-items",
                    List.of(nOrder, nItem, nMerge, nWide),
                    List.of(new Edge("n-order", "n-merge"), new Edge("n-item", "n-merge"), new Edge("n-merge", "n-wide")));

            ctx.saveMetadata(srcConn, "orders", taskId.toHexString(), "n-order", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true)));
            ctx.saveMetadata(srcConn, "order_items", taskId.toHexString(), "n-item", SourceTypeEnum.VIRTUAL,
                    List.of(field("item_id", "item_id", true), field("order_id", "order_id")));
            ctx.saveMetadata(wideConn, "orders_with_items", taskId.toHexString(), "n-wide", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true), field("items", "items")));

            // Target record contains array of items with duplicate item_id="I-1" and distinct "I-2"
            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "orders_with_items" -> List.of(record("order_id", "O-1", "items", List.of(
                        record("item_id", "I-1"),
                        record("item_id", "I-2"),
                        record("item_id", "I-1"))));
                case "orders" -> List.of(record("order_id", "O-1"));
                case "order_items" -> List.of(
                        record("item_id", "I-1", "order_id", "O-1"),
                        record("item_id", "I-2", "order_id", "O-1"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(wideConn);
            req.setTable("orders_with_items");
            TraceFilter filter = new TraceFilter();
            filter.setConditions(List.of(record("order_id", "O-1")));
            req.setFilters(filter);

            List<TraceStreamEvent> events = ctx.streamEvents(req);
            List<TraceQueryCondition> itemQueries = ctx.rpcAdapter.capturedQueries.stream()
                    .filter(q -> "order_items".equals(q.getTable()))
                    .toList();
            assertThat(itemQueries).hasSize(1);
            // Expanded and deduplicated into exactly 2 distinct filters: {item_id=I-1} and {item_id=I-2}
            assertThat(itemQueries.get(0).getFilters())
                    .containsExactlyInAnyOrder(record("item_id", "I-1"), record("item_id", "I-2"));
            assertThat(eventsOfTable(events, "order_items").get(0).getTraceValue().getMatchedCount()).isEqualTo(2L);
        }
    }

    @Test
    @DisplayName("TM-09-17 (Case 13): Customer 360 主记录在 MDM 被过滤 vs 存在双态级联追踪 Source/FDM/MDM 与关联子表 ACCOUNT")
    void should_trace_customer_360_cascading_subtable_when_customer_dropped_vs_present() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c13_c360")) {
            String srcConn = ctx.saveDataSource("mysql-crm");
            String fdmConn = ctx.saveDataSource("mongo-fdm");
            String mdmConn = ctx.saveDataSource("mongo-mdm");

            // Task 1: SRC_CUSTOMER -> FDM_CUSTOMER
            TableNode nSrcCust = tableNode("t1-src-cust", srcConn, "SRC_CUSTOMER");
            TableNode nFdmCust = tableNode("t1-fdm-cust", fdmConn, "FDM_CUSTOMER", List.of("cust_id"));
            ObjectId t1 = ctx.saveTask("task-src-to-fdm-cust",
                    List.of(nSrcCust, nFdmCust), List.of(new Edge("t1-src-cust", "t1-fdm-cust")));

            // Task 2: SRC_ACCOUNT -> FDM_ACCOUNT
            TableNode nSrcAcct = tableNode("t2-src-acct", srcConn, "SRC_ACCOUNT");
            TableNode nFdmAcct = tableNode("t2-fdm-acct", fdmConn, "FDM_ACCOUNT", List.of("acct_id"));
            ObjectId t2 = ctx.saveTask("task-src-to-fdm-acct",
                    List.of(nSrcAcct, nFdmAcct), List.of(new Edge("t2-src-acct", "t2-fdm-acct")));

            // Task 3 (Merge + RowFilter): FDM_CUSTOMER (main) + FDM_ACCOUNT (sub) -> MDM_CUSTOMER_360
            TableNode nFdmCustIn = tableNode("t3-fdm-cust", fdmConn, "FDM_CUSTOMER");
            RowFilterProcessorNode nFilter = new RowFilterProcessorNode();
            nFilter.setId("t3-row-filter");
            nFilter.setName("active-customer-filter");
            TableNode nFdmAcctIn = tableNode("t3-fdm-acct", fdmConn, "FDM_ACCOUNT");
            MergeTableProperties acctChild = mergeProps("t3-fdm-acct", "FDM_ACCOUNT",
                    MergeTableProperties.MergeType.updateIntoArray, "accounts", "accounts",
                    List.of("acct_id"), List.of(joinKeyPair("cust_id", "cust_id")), Collections.emptyList());
            MergeTableProperties custMain = mergeProps("t3-fdm-cust", "FDM_CUSTOMER",
                    MergeTableProperties.MergeType.updateOrInsert, null, null,
                    Collections.emptyList(), Collections.emptyList(), List.of(acctChild));
            MergeTableNode nMerge = mergeNode("t3-merge", List.of(custMain));
            TableNode nMdm = tableNode("t3-mdm", mdmConn, "MDM_CUSTOMER_360", List.of("cust_id"));
            ObjectId t3 = ctx.saveTask("task-fdm-to-mdm-c360",
                    List.of(nFdmCustIn, nFilter, nFdmAcctIn, nMerge, nMdm),
                    List.of(
                            new Edge("t3-fdm-cust", "t3-row-filter"),
                            new Edge("t3-row-filter", "t3-merge"),
                            new Edge("t3-fdm-acct", "t3-merge"),
                            new Edge("t3-merge", "t3-mdm")));

            ctx.saveMetadata(srcConn, "SRC_CUSTOMER", t1.toHexString(), "t1-src-cust", SourceTypeEnum.VIRTUAL,
                    List.of(field("cust_id", "cust_id", true), field("status", "status")));
            ctx.saveMetadata(fdmConn, "FDM_CUSTOMER", t1.toHexString(), "t1-fdm-cust", SourceTypeEnum.VIRTUAL,
                    List.of(field("cust_id", "cust_id", true), field("status", "status")));
            ctx.saveMetadata(srcConn, "SRC_ACCOUNT", t2.toHexString(), "t2-src-acct", SourceTypeEnum.VIRTUAL,
                    List.of(field("acct_id", "acct_id", true), field("cust_id", "cust_id")));
            ctx.saveMetadata(fdmConn, "FDM_ACCOUNT", t2.toHexString(), "t2-fdm-acct", SourceTypeEnum.VIRTUAL,
                    List.of(field("acct_id", "acct_id", true), field("cust_id", "cust_id")));
            ctx.saveMetadata(mdmConn, "MDM_CUSTOMER_360", t3.toHexString(), "t3-mdm", SourceTypeEnum.VIRTUAL,
                    List.of(field("cust_id", "cust_id", true), field("status", "status"), field("accounts", "accounts")));

            // State A: CUSTOMER dropped in MDM (0 records), present in FDM & SRC, and sibling ACCOUNT present
            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "MDM_CUSTOMER_360" -> Collections.emptyList();
                case "FDM_CUSTOMER" -> List.of(record("cust_id", "C-DROPPED", "status", "INACTIVE"));
                case "SRC_CUSTOMER" -> List.of(record("cust_id", "C-DROPPED", "status", "INACTIVE"));
                case "FDM_ACCOUNT" -> List.of(record("acct_id", "A-1", "cust_id", "C-DROPPED"));
                case "SRC_ACCOUNT" -> List.of(record("acct_id", "A-1", "cust_id", "C-DROPPED"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest droppedReq = new WideTableTraceRequest();
            droppedReq.setConnectionId(mdmConn);
            droppedReq.setTable("MDM_CUSTOMER_360");
            TraceFilter droppedFilter = new TraceFilter();
            droppedFilter.setConditions(List.of(record("cust_id", "C-DROPPED")));
            droppedReq.setFilters(droppedFilter);

            List<TraceStreamEvent> droppedEvents = ctx.streamEvents(droppedReq);
            assertThat(eventsOfTable(droppedEvents, "MDM_CUSTOMER_360").get(0).getTraceValue().getMatchedCount()).isZero();
            assertThat(eventsOfTable(droppedEvents, "FDM_CUSTOMER").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(droppedEvents, "SRC_CUSTOMER").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(droppedEvents, "FDM_ACCOUNT").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(droppedEvents, "SRC_ACCOUNT").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);

            // State B: CUSTOMER present in MDM -> full Source -> FDM -> MDM + sibling ACCOUNT chain
            ctx.rpcAdapter.clearCaptures();
            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "MDM_CUSTOMER_360" -> List.of(record("cust_id", "C-ACTIVE", "status", "ACTIVE"));
                case "FDM_CUSTOMER" -> List.of(record("cust_id", "C-ACTIVE", "status", "ACTIVE"));
                case "SRC_CUSTOMER" -> List.of(record("cust_id", "C-ACTIVE", "status", "ACTIVE"));
                case "FDM_ACCOUNT" -> List.of(record("acct_id", "A-2", "cust_id", "C-ACTIVE"));
                case "SRC_ACCOUNT" -> List.of(record("acct_id", "A-2", "cust_id", "C-ACTIVE"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest presentReq = new WideTableTraceRequest();
            presentReq.setConnectionId(mdmConn);
            presentReq.setTable("MDM_CUSTOMER_360");
            TraceFilter presentFilter = new TraceFilter();
            presentFilter.setConditions(List.of(record("cust_id", "C-ACTIVE")));
            presentReq.setFilters(presentFilter);

            List<TraceStreamEvent> presentEvents = ctx.streamEvents(presentReq);
            assertThat(eventsOfTable(presentEvents, "MDM_CUSTOMER_360").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(presentEvents, "FDM_CUSTOMER").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(presentEvents, "SRC_CUSTOMER").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(presentEvents, "FDM_ACCOUNT").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(presentEvents, "SRC_ACCOUNT").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
        }
    }

    @Test
    @DisplayName("Case 14: Merge 兄弟表过滤条件推断支持改名关联键映射与嵌套关联目标隔离")
    void should_infer_merge_sibling_filters_with_renamed_join_keys_and_isolate_nested_targets() {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c14_sibling")) {
            // 1) Renamed join keys: order.customer_no -> customer.cust_no
            FieldNameMapping orderJoinKey = new FieldNameMapping();
            orderJoinKey.setOriginName("customer_no");
            orderJoinKey.setTargetName("cust_no");

            List<Map<String, Object>> customerFilters = TraceUpstreamConditionRewriter.rewriteSiblingFiltersFromRecords(
                    List.of(record("order_id", "O-9", "customer_no", "CN-77")),
                    List.of(orderJoinKey),
                    Collections.emptyList(),
                    Collections.emptyList(),
                    Collections.emptyList(),
                    Map.of("cust_no", "cust_no", "name", "name"));
            assertThat(customerFilters).containsExactly(record("cust_no", "CN-77"));

            // 2) Nested join target isolation:
            // transaction joins on account.account_id (originName="account_id", targetName="account.account_id").
            // When inferring transaction filter from account records, account_id MUST map,
            // while customer_id (belonging to customer, not transaction) MUST NOT leak into transaction filter.
            FieldNameMapping accountJoinKey = new FieldNameMapping();
            accountJoinKey.setOriginName("customer_id");
            accountJoinKey.setTargetName("customer_id");

            FieldNameMapping txJoinKey = new FieldNameMapping();
            txJoinKey.setOriginName("account_id");
            txJoinKey.setTargetName("account.account_id");

            List<Map<String, Object>> txFilters = TraceUpstreamConditionRewriter.rewriteSiblingFiltersFromRecords(
                    List.of(record("account_id", "ACC-55", "customer_id", "CUST-88")),
                    List.of(accountJoinKey),
                    Collections.emptyList(),
                    List.of(txJoinKey),
                    Collections.emptyList(),
                    Map.of("tx_id", "tx_id", "account_id", "account_id"));
            assertThat(txFilters).containsExactly(record("account_id", "ACC-55"));
            assertThat(txFilters.get(0)).doesNotContainKey("customer_id");

            // 3) Verify real MongoDB round-trip via TraceDataService when sub-table has records and triggers sibling inference
            String srcConn = ctx.saveDataSource("mysql-sib-src");
            String wideConn = ctx.saveDataSource("mongo-sib-wide");
            TableNode nCust = tableNode("s-cust", srcConn, "sib_customer");
            TableNode nOrd = tableNode("s-ord", srcConn, "sib_order");
            MergeTableProperties ordChild = mergeProps("s-ord", "sib_order",
                    MergeTableProperties.MergeType.updateIntoArray, "orders", "orders",
                    List.of("order_id"), List.of(joinKeyPair("customer_no", "cust_no")), Collections.emptyList());
            MergeTableProperties custMain = mergeProps("s-cust", "sib_customer",
                    MergeTableProperties.MergeType.updateOrInsert, null, null,
                    Collections.emptyList(), Collections.emptyList(), List.of(ordChild));
            MergeTableNode nMerge = mergeNode("s-merge", List.of(custMain));
            TableNode nWide = tableNode("s-wide", wideConn, "sib_wide", List.of("cust_no"));
            ObjectId taskId = ctx.saveTask("task-sib-infer",
                    List.of(nCust, nOrd, nMerge, nWide),
                    List.of(new Edge("s-cust", "s-merge"), new Edge("s-ord", "s-merge"), new Edge("s-merge", "s-wide")));
            ctx.saveMetadata(srcConn, "sib_customer", taskId.toHexString(), "s-cust", SourceTypeEnum.VIRTUAL,
                    List.of(field("cust_no", "cust_no", true), field("name", "name")));
            ctx.saveMetadata(srcConn, "sib_order", taskId.toHexString(), "s-ord", SourceTypeEnum.VIRTUAL,
                    List.of(field("order_id", "order_id", true), field("customer_no", "customer_no")));
            ctx.saveMetadata(wideConn, "sib_wide", taskId.toHexString(), "s-wide", SourceTypeEnum.VIRTUAL,
                    List.of(field("cust_no", "cust_no", true), field("orders", "orders")));

            // Query by nested path orders.order_id when wide table has 0 records -> hits sib_order -> infers sib_customer!
            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "sib_wide" -> Collections.emptyList();
                case "sib_order" -> List.of(record("order_id", "ORD-55", "customer_no", "CN-77"));
                case "sib_customer" -> List.of(record("cust_no", "CN-77", "name", "Bob"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(wideConn);
            req.setTable("sib_wide");
            TraceFilter filter = new TraceFilter();
            filter.setConditions(List.of(record("orders.order_id", "ORD-55")));
            req.setFilters(filter);

            List<TraceStreamEvent> events = ctx.streamEvents(req);
            assertThat(eventsOfTable(events, "sib_order").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
            assertThat(eventsOfTable(events, "sib_customer").get(0).getTraceValue().getMatchedCount()).isEqualTo(1L);
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }
}
