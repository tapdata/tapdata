package com.tapdata.tm.trace;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.externalStorage.ExternalStorageType;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.trace.ChangeLogCriteria;
import com.tapdata.tm.commons.trace.ChangeLogData;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.lineage.analyzer.entity.LineageTableNode;
import com.tapdata.tm.metadatainstance.vo.SourceTypeEnum;
import com.tapdata.tm.trace.dto.ChangeLog;
import com.tapdata.tm.trace.dto.TraceFieldMapping;
import com.tapdata.tm.trace.dto.TraceQueryCondition;
import com.tapdata.tm.trace.dto.TraceStreamEvent;
import com.tapdata.tm.trace.param.ChangeLogParam;
import com.tapdata.tm.trace.param.TraceFilter;
import com.tapdata.tm.trace.param.WideTableTraceRequest;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.tapdata.tm.trace.DataTraceMongoItSupport.DEFECT_D2_UPDATE_KEY_UPSTREAM;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.DEFECT_D6_CHANGELOG_VALIDATION_AND_CDC;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.eventsOfTable;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.field;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.record;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.tableNode;
import static com.tapdata.tm.trace.DataTraceMongoItSupport.user;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * TM-13.3 L1 MongoDB Data Trace suite (Part 3/4):
 * Cross-task renamed field chain + change-log timeline (TM-09-13),
 * 3-hop renamed update-key defect D2 lock, ChangeLogQuery happy path & pagination,
 * ChangeLogQuery validation + inverted time range defect D6a lock,
 * and ChangeLogQuery.shareCDCEnable tenant & disabled-CDC defect D6b lock.
 */
@Tag("tm-l1")
@RequiresMongo
@Timeout(60)
class DataTraceRenamedChainAndChangeLogMongoIT {

    @Test
    @DisplayName("TM-09-13 (Case 8): 跨任务字段改名链路（phone -> customer_phone）的 resultFieldMapping、tracedFields 与变更历史时间线查询")
    void should_trace_cross_task_renamed_field_chain_and_query_change_log_timeline() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c08_rename_cdc")) {
            String tenantA = "tenant-c08";
            UserDetail userA = user(tenantA);
            String storageId = ctx.saveExternalStorage("mongo-cdc-storage", ExternalStorageType.mongodb.name());
            String srcConn = ctx.saveDataSource("mysql-crm-src", tenantA, true, storageId);
            String midConn = ctx.saveDataSource("mongo-fdm-mid", tenantA, false, null);
            String tgtConn = ctx.saveDataSource("mongo-mdm-tgt", tenantA, false, null);

            ctx.saveShareCdcMapping(srcConn, "crm_users", "ring_crm_users", tenantA);

            // Task 1: crm_users.phone -> fdm_users.phone
            ObjectId t1 = ctx.saveTask("task-crm-to-fdm",
                    List.of(tableNode("r1-src", srcConn, "crm_users"), tableNode("r1-mid", midConn, "fdm_users")),
                    List.of(new Edge("r1-src", "r1-mid")));
            // Task 2: fdm_users.phone -> mdm_users.customer_phone
            ObjectId t2 = ctx.saveTask("task-fdm-to-mdm",
                    List.of(tableNode("r2-mid", midConn, "fdm_users"), tableNode("r2-tgt", tgtConn, "mdm_users")),
                    List.of(new Edge("r2-mid", "r2-tgt")));

            ctx.saveMetadata(srcConn, "crm_users", t1.toHexString(), "r1-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true), field("phone", "phone")));
            ctx.saveMetadata(midConn, "fdm_users", t1.toHexString(), "r1-mid", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true), field("phone", "phone")));
            ctx.saveMetadata(tgtConn, "mdm_users", t2.toHexString(), "r2-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("id", "id", true), field("customer_phone", "phone")));

            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "mdm_users" -> List.of(record("id", "U-1", "customer_phone", "13800138000"));
                case "fdm_users" -> List.of(record("id", "U-1", "phone", "13800138000"));
                case "crm_users" -> List.of(record("id", "U-1", "phone", "13800138000"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(tgtConn);
            req.setTable("mdm_users");
            req.setTrackedFields(List.of("customer_phone"));
            TraceFilter filter = new TraceFilter();
            filter.setConditions(List.of(record("id", "U-1")));
            req.setFilters(filter);

            List<TraceStreamEvent> events = ctx.streamEvents(req);
            TraceStreamEvent mdmEvent = eventsOfTable(events, "mdm_users").get(0);
            TraceStreamEvent fdmEvent = eventsOfTable(events, "fdm_users").get(0);
            TraceStreamEvent crmEvent = eventsOfTable(events, "crm_users").get(0);

            assertThat(mdmEvent.getTraceValue().getTracedFields())
                    .extracting(TraceFieldMapping::getOriginName, TraceFieldMapping::getCurrentName)
                    .containsExactly(org.assertj.core.groups.Tuple.tuple("phone", "customer_phone"));
            assertThat(fdmEvent.getTraceValue().getTracedFields())
                    .extracting(TraceFieldMapping::getOriginName, TraceFieldMapping::getCurrentName)
                    .containsExactly(org.assertj.core.groups.Tuple.tuple("phone", "phone"));
            assertThat(fdmEvent.getTraceValue().getResultFieldMapping())
                    .anySatisfy(m -> {
                        assertThat(m.getCurrentName()).isEqualTo("phone");
                        assertThat(m.getDownStreamName()).isEqualTo("customer_phone");
                    });
            assertThat(crmEvent.getTraceValue().getMatchedCount()).isEqualTo(1L);

            // Change-log timeline query for crm_users
            ChangeLogData timeline = new ChangeLogData();
            timeline.setLogs(List.of(
                    record("op", "i", "after", record("id", "U-1", "phone", "13800000001")),
                    record("op", "u", "after", record("id", "U-1", "phone", "13800138000"))));
            timeline.setLastKey(1735000002000L);
            ctx.rpcAdapter.onChangeLog(c -> timeline);

            ChangeLogParam clParam = new ChangeLogParam();
            clParam.setConnectionId(srcConn);
            clParam.setTable("crm_users");
            clParam.setStartTime(1735000000000L);
            clParam.setEndTime(1735000010000L);
            clParam.setQueryConditions(List.of(record("id", "U-1")));

            ChangeLog changeLog = ctx.changeLogQuery.query(clParam, userA);
            assertThat(changeLog.getLogs()).hasSize(2);
            assertThat(changeLog.getLastKey()).isEqualTo(1735000002000L);
        }
    }

    @Test
    @DisplayName("Case 9 (Locks D2 / TAP-14152): 三跳跨任务改名更新键（src.phone -> mid.mid_phone -> tgt.customer_phone）回溯绕过 upstreamByOrigin")
    void should_lock_three_hop_renamed_update_key_bypassing_upstream_by_origin_defect() throws Exception {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c09_d2_3hop")) {
            String srcConn = ctx.saveDataSource("mysql-d2-src");
            String midConn = ctx.saveDataSource("mongo-d2-mid");
            String tgtConn = ctx.saveDataSource("mongo-d2-tgt");

            // 3-hop chain with updateConditionFields=["customer_phone"] on target
            ObjectId t1 = ctx.saveTask("task-d2-hop1",
                    List.of(tableNode("d2-src", srcConn, "d2_src"), tableNode("d2-mid-out", midConn, "d2_mid")),
                    List.of(new Edge("d2-src", "d2-mid-out")));
            ObjectId t2 = ctx.saveTask("task-d2-hop2",
                    List.of(tableNode("d2-mid-in", midConn, "d2_mid"),
                            tableNode("d2-tgt", tgtConn, "d2_tgt", List.of("customer_phone"))),
                    List.of(new Edge("d2-mid-in", "d2-tgt")));

            ctx.saveMetadata(srcConn, "d2_src", t1.toHexString(), "d2-src", SourceTypeEnum.VIRTUAL,
                    List.of(field("phone", "phone", true)));
            ctx.saveMetadata(midConn, "d2_mid", t1.toHexString(), "d2-mid-out", SourceTypeEnum.VIRTUAL,
                    List.of(field("mid_phone", "phone", true)));
            ctx.saveMetadata(tgtConn, "d2_tgt", t2.toHexString(), "d2-tgt", SourceTypeEnum.VIRTUAL,
                    List.of(field("customer_phone", "phone", true)));

            // Target has matching record -> TraceDataService builds upstream filter for d2_mid using updateConditionFieldList
            ctx.rpcAdapter.onQuery(cond -> switch (cond.getTable()) {
                case "d2_tgt" -> List.of(record("customer_phone", "13900001234"));
                default -> Collections.emptyList();
            });

            WideTableTraceRequest req = new WideTableTraceRequest();
            req.setConnectionId(tgtConn);
            req.setTable("d2_tgt");
            TraceFilter filter = new TraceFilter();
            filter.setConditions(List.of(record("customer_phone", "13900001234")));
            req.setFilters(filter);

            // Production call outside Strict XFAIL wrapper
            ctx.streamEvents(req);

            TraceQueryCondition midCondition = ctx.rpcAdapter.capturedQueries.stream()
                    .filter(q -> "d2_mid".equals(q.getTable()))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("Expected query to d2_mid"));

            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14152",
                    "TraceDataService.rewriteFilterByFieldMapping 在更新键回溯分支直接写入 info.getOriginName() 绕过 upstreamByOrigin",
                    "mid_phone",
                    () -> assertThat(midCondition.getFilters())
                            .as("3-hop update-key backtrace should query d2_mid using mid_phone, not origin phone")
                            .containsExactly(record("mid_phone", "13900001234")));
        }
    }

    @Test
    @DisplayName("Case 10: ChangeLogQuery.query 正常路径（真实 MongoDB DataSource/ExternalStorage/ShareCdcTableMapping/Settings + lastKey 游标分页）")
    void should_query_change_log_happy_path_with_real_mongo_and_last_key_pagination() {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c10_cl_happy")) {
            String tenant = "tenant-c10";
            UserDetail user = user(tenant);
            String storageId = ctx.saveExternalStorage("mongo-cdc", ExternalStorageType.mongodb.name());
            String connId = ctx.saveDataSource("pg-orders", tenant, true, storageId);
            ctx.saveShareCdcMapping(connId, "orders", "rb_pg_orders_001", tenant);
            // Configure custom max.change.log.query.limit = 14 days in real MongoDB Settings
            ctx.saveSetting("max.change.log.query.limit", "14");

            long start = 1735000000000L;
            long end = start + 10L * 24 * 60 * 60 * 1000L; // 10 days > default 7 days, allowed by 14-day setting

            ctx.rpcAdapter.onChangeLog(criteria -> {
                ChangeLogData data = new ChangeLogData();
                if (criteria.getKey() == null) {
                    data.setLogs(List.of(record("seq", 1, "id", "O-1")));
                    data.setLastKey(1001L);
                } else {
                    data.setLogs(List.of(record("seq", 2, "id", "O-1")));
                    data.setLastKey(1002L);
                }
                return data;
            });

            // Page 1 (no lastKey)
            ChangeLogParam page1Param = new ChangeLogParam();
            page1Param.setConnectionId(connId);
            page1Param.setTable("orders");
            page1Param.setStartTime(start);
            page1Param.setEndTime(end);
            page1Param.setLimit(1);
            page1Param.setQueryConditions(List.of(record("id", "O-1")));

            ChangeLog page1 = ctx.changeLogQuery.query(page1Param, user);
            assertThat(page1.getLogs()).hasSize(1);
            assertThat(page1.getLastKey()).isEqualTo(1001L);

            // Page 2 (with lastKey cursor from page 1)
            ChangeLogParam page2Param = new ChangeLogParam();
            page2Param.setConnectionId(connId);
            page2Param.setTable("orders");
            page2Param.setStartTime(start);
            page2Param.setEndTime(end);
            page2Param.setLimit(1);
            page2Param.setLastKey(page1.getLastKey());
            page2Param.setQueryConditions(List.of(record("id", "O-1")));

            ChangeLog page2 = ctx.changeLogQuery.query(page2Param, user);
            assertThat(page2.getLogs()).hasSize(1);
            assertThat(page2.getLastKey()).isEqualTo(1002L);

            assertThat(ctx.rpcAdapter.capturedChangeLogCriteria).hasSize(2);
            ChangeLogCriteria c1 = ctx.rpcAdapter.capturedChangeLogCriteria.get(0);
            ChangeLogCriteria c2 = ctx.rpcAdapter.capturedChangeLogCriteria.get(1);
            assertThat(c1.getRingBuffer()).isEqualTo("rb_pg_orders_001");
            assertThat(c1.getExternalStorageId()).isEqualTo(storageId);
            assertThat(c1.getKey()).isNull();
            assertThat(c2.getKey()).isEqualTo(1001L);
        }
    }

    @Test
    @DisplayName("Case 11 (Locks D6a / TAP-14156): ChangeLogQuery.query 参数校验与倒置时间区间（endTime < startTime）绕过缺陷锁定")
    void should_validate_change_log_query_params_and_lock_inverted_time_range_defect() {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c11_d6a")) {
            String tenant = "tenant-c11";
            UserDetail user = user(tenant);
            String mongoStorageId = ctx.saveExternalStorage("mongo-cdc", ExternalStorageType.mongodb.name());
            String rocksStorageId = ctx.saveExternalStorage("rocks-cdc", ExternalStorageType.rocksdb.name());
            String connId = ctx.saveDataSource("pg-val", tenant, true, mongoStorageId);
            String rocksConnId = ctx.saveDataSource("pg-rocks", tenant, true, rocksStorageId);
            ctx.saveShareCdcMapping(connId, "orders", "rb_orders", tenant);

            // 1) Standard validation rules
            ChangeLogParam blankConn = new ChangeLogParam();
            assertThatThrownBy(() -> ctx.changeLogQuery.query(blankConn, user))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("schema.reload.connectionId");

            ChangeLogParam blankTable = new ChangeLogParam();
            blankTable.setConnectionId(connId);
            assertThatThrownBy(() -> ctx.changeLogQuery.query(blankTable, user))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("schema.reload.tableName");

            ChangeLogParam nullStart = new ChangeLogParam();
            nullStart.setConnectionId(connId);
            nullStart.setTable("orders");
            assertThatThrownBy(() -> ctx.changeLogQuery.query(nullStart, user))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("data.trace.log.sTime");

            ChangeLogParam nullEnd = new ChangeLogParam();
            nullEnd.setConnectionId(connId);
            nullEnd.setTable("orders");
            nullEnd.setStartTime(1000L);
            assertThatThrownBy(() -> ctx.changeLogQuery.query(nullEnd, user))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("data.trace.log.eTime");

            // Exceeding default 7-day bound -> data.trace.log.time.too.large
            ChangeLogParam tooLarge = new ChangeLogParam();
            tooLarge.setConnectionId(connId);
            tooLarge.setTable("orders");
            tooLarge.setStartTime(1_000_000L);
            tooLarge.setEndTime(1_000_000L + 8L * 24 * 60 * 60 * 1000L);
            assertThatThrownBy(() -> ctx.changeLogQuery.query(tooLarge, user))
                    .isInstanceOf(BizException.class)
                    .extracting(e -> ((BizException) e).getErrorCode())
                    .isEqualTo("data.trace.log.time.too.large");

            // Unsupported storage type (rocksdb) -> empty logs with msg
            ChangeLogParam unsupportedStorage = new ChangeLogParam();
            unsupportedStorage.setConnectionId(rocksConnId);
            unsupportedStorage.setTable("orders");
            unsupportedStorage.setStartTime(1000L);
            unsupportedStorage.setEndTime(2000L);
            unsupportedStorage.setQueryConditions(List.of(record("id", 1)));
            ChangeLog rocksResult = ctx.changeLogQuery.query(unsupportedStorage, user);
            assertThat(rocksResult.getLogs()).isEmpty();
            assertThat(rocksResult.getMsg()).isNotBlank();

            // 2) Lock Defect D6a (TAP-14156): Inverted time range (endTime < startTime) produces negative delta and bypasses validation
            ChangeLogParam inverted = new ChangeLogParam();
            inverted.setConnectionId(connId);
            inverted.setTable("orders");
            inverted.setStartTime(1735000010000L);
            inverted.setEndTime(1735000000000L);
            inverted.setQueryConditions(List.of(record("id", 1)));

            Throwable thrown = null;
            try {
                ctx.changeLogQuery.query(inverted, user);
            } catch (Throwable t) {
                thrown = t;
            }
            Throwable finalThrown = thrown;
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14156",
                    "ChangeLogQuery.query 未拦截倒置时间区间（endTime < startTime），负差值绕过 maxQueryBoundDays 校验",
                    "BizException",
                    () -> assertThat(finalThrown)
                            .as("Inverted time range (endTime < startTime) should be rejected with BizException")
                            .isInstanceOf(BizException.class));
        }
    }

    @Test
    @DisplayName("Case 12 (Locks D6b / TAP-14156): ChangeLogQuery.shareCDCEnable 图谱标记与缺失租户隔离/禁用 CDC 过滤缺陷锁定")
    void should_enrich_share_cdc_enable_on_diagram_and_lock_tenant_and_disabled_cdc_defect() {
        try (DataTraceMongoItSupport ctx = DataTraceMongoItSupport.open("trace_c12_d6b")) {
            String mongoStorageId = ctx.saveExternalStorage("mongo-cdc", ExternalStorageType.mongodb.name());
            String rocksStorageId = ctx.saveExternalStorage("rocks-cdc", ExternalStorageType.rocksdb.name());

            // Valid CDC enabled connection (tenant-a)
            String enabledConn = ctx.saveDataSource("ds-enabled", "tenant-a", true, mongoStorageId);
            ctx.saveShareCdcMapping(enabledConn, "t_enabled", "rb_enabled", "tenant-a");

            // Disabled CDC connection (shareCdcEnable=false) that still has a ShareCdcTableMapping row
            String disabledConn = ctx.saveDataSource("ds-disabled", "tenant-a", false, rocksStorageId);
            ctx.saveShareCdcMapping(disabledConn, "t_disabled", "rb_disabled", "tenant-a");

            // Unmapped connection
            String unmappedConn = ctx.saveDataSource("ds-unmapped", "tenant-a", false, null);

            // Cross-tenant mapping (belongs to tenant-b)
            String otherTenantConn = ctx.saveDataSource("ds-tenant-b", "tenant-b", true, mongoStorageId);
            ctx.saveShareCdcMapping(otherTenantConn, "t_secret", "rb_secret", "tenant-b");

            LineageTableNode nEnabled = new LineageTableNode("t_enabled", enabledConn, "ds-enabled", "h1", null);
            nEnabled.setId("n-enabled");
            LineageTableNode nDisabled = new LineageTableNode("t_disabled", disabledConn, "ds-disabled", "h2", null);
            nDisabled.setId("n-disabled");
            LineageTableNode nUnmapped = new LineageTableNode("t_unmapped", unmappedConn, "ds-unmapped", "h3", null);
            nUnmapped.setId("n-unmapped");
            LineageTableNode nOtherTenant = new LineageTableNode("t_secret", otherTenantConn, "ds-tenant-b", "h4", null);
            nOtherTenant.setId("n-other-tenant");

            Dag dag = new Dag(Collections.emptyList(), List.of(nEnabled, nDisabled, nUnmapped, nOtherTenant));

            // Production call outside Strict XFAIL wrapper
            ctx.changeLogQuery.shareCDCEnable(dag);

            // Normal contract: enabled mapping -> true (no unableMsg), unmapped -> false (with unableMsg)
            assertThat(nEnabled.getAttrs().get("changeLogQueryEnable")).isEqualTo(true);
            assertThat(nEnabled.getAttrs()).doesNotContainKey("changeLogQueryUnableMsg");
            assertThat(nUnmapped.getAttrs().get("changeLogQueryEnable")).isEqualTo(false);
            assertThat(nUnmapped.getAttrs().get("changeLogQueryUnableMsg")).isNotNull();

            // Lock Defect D6b (TAP-14156): shareCDCEnable ignores DataSourceEntity.shareCdcEnable / ExternalStorageType.supported
            // and performs unscoped findAll(query) without tenant isolation!
            ItAssertions.expectKnownDefectAssertion(
                    "TAP-14156",
                    "ChangeLogQuery.shareCDCEnable 忽略 DataSourceEntity.shareCdcEnable 与 ExternalStorageType.supported 且无租户隔离",
                    "false",
                    () -> assertThat(nDisabled.getAttrs().get("changeLogQueryEnable"))
                            .as("Connection with shareCdcEnable=false and unsupported rocksdb storage must not be marked changeLogQueryEnable=true")
                            .isEqualTo(false));
        }
    }
}
