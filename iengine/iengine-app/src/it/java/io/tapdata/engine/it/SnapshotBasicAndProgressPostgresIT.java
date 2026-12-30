package io.tapdata.engine.it;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.tapdata.constant.BeanUtil;
import com.tapdata.entity.dataflow.SyncProgress;
import com.tapdata.entity.dataflow.TableBatchReadStatus;
import com.tapdata.entity.dataflow.batch.BatchOffsetUtil;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.ParentTaskDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.aspect.BatchReadFuncAspect;
import io.tapdata.aspect.taskmilestones.SnapshotReadTableErrorAspect;
import io.tapdata.common.sample.CollectorFactory;
import io.tapdata.entity.aspect.AspectManager;
import io.tapdata.entity.aspect.AspectObserver;
import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.flow.engine.V2.task.retry.task.TaskRetryFactory;
import io.tapdata.observable.metric.TaskSampleReporter;
import io.tapdata.observable.metric.TaskSampleRetriever;
import io.tapdata.pdk.apis.entity.ExecuteResult;
import io.tapdata.pdk.apis.entity.QueryOperator;
import io.tapdata.pdk.apis.functions.connector.source.BatchReadFunction;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.annotation.RequiresDbForge;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * ENG-02.1 全量进度统计、200 列宽表/大字段/嵌套 BSON 跨型保真、多页分页、readBatchSize<=0 负例、
 * TapEvent.time==null 阻断与 TableNode 过滤/自定义命令读（PostgreSQL 真库端到端）。
 *
 * <p>覆盖 {@code ENG-02-03}、{@code ENG-02-13}、{@code ENG-02.1-03}、{@code ENG-02.1-04}、
 * {@code ENG-02.1-05}、{@code ENG-02.1-06} 共 6 条 PostgreSQL 用例。
 */
@RequiresDbForge
@RequiresConnector({"postgres", "mongodb"})
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_POSTGRES)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-02.1 全量统计、200列宽表/TEXT/BLOB/嵌套BSON、多页分页、batchSize<=0、null time 与 TableNode 过滤/命令（PostgreSQL 真库端到端）")
class SnapshotBasicAndProgressPostgresIT {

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
    @DisplayName("ENG-02-03 多表全量实时进度 /measurement/full_statistics（当前表/完成表数/总行数精确一致）")
    void eng02_03_multiTableFullSnapshotStatisticsMatchRealSource() throws Exception {
        // 进程内测试底座未发射 ApplicationStartAspect，先注册 measurement V2 端点并启动 CollectorFactory/TaskSampleRetriever
        ObjectMapper om = new ObjectMapper();
        List<Map<String, Object>> reportedSamples = new CopyOnWriteArrayList<>();
        harness.tm().registerCustomEndpoint("POST", "measurement/query/v2",
                (method, resource, query, body) -> "{\"code\":\"ok\",\"data\":{\"taskCounterRecoverySchemaVersion\":1,\"samples\":{\"retriever\":[]}}}"
                        .getBytes(StandardCharsets.UTF_8));
        harness.tm().registerCustomEndpoint("POST", "measurement/points/v2", (method, resource, query, body) -> {
            JsonNode root = om.readTree(body);
            JsonNode samples = root.get("samples");
            if (samples != null && samples.isArray()) {
                for (JsonNode item : samples) {
                    Map<String, Object> entry = om.convertValue(item, new TypeReference<>() {
                    });
                    reportedSamples.add(entry);
                }
            }
            return "{\"code\":\"ok\",\"data\":[]}".getBytes(StandardCharsets.UTF_8);
        });
        HttpClientMongoOperator operator = BeanUtil.getBean(HttpClientMongoOperator.class);
        TaskSampleRetriever.getInstance().start(operator);
        CollectorFactory.getInstance("v2").start(new TaskSampleReporter(operator));

        EngineFeatureHarness.DbPair pair = newPgPair("s03_stat");
        String t1 = pair.table() + "_a";
        String t2 = pair.table() + "_b";
        String t3 = pair.table() + "_c";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(t1).bothTables(t2).bothTables(t3)) {
            for (String t : List.of(t1, t2, t3)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            }
            seedPgRows(pair.sourceJdbc(), t1, 120);
            seedPgRows(pair.sourceJdbc(), t2, 85);
            seedPgRows(pair.sourceJdbc(), t3, 45);
            long expectedTotalRows = 120 + 85 + 45;

            List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
            String taskIdHex = harness.newObjectIdHex();
            cleanup.task(taskIdHex);
            String srcNodeId = "pg-stat-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildMigrateTask(
                    taskIdHex, "it-eng021-eng02-03-stats",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2, t3));
            task.setTaskRecordId(harness.newObjectIdHex());
            task.setStartTime(new java.util.Date());
            TaskDtoBuilder.configureBatchAndConcurrency(task, 50, null, null, null, null);

            java.util.Set<String> observedProcessingTables = java.util.concurrent.ConcurrentHashMap.newKeySet();
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<io.tapdata.aspect.taskmilestones.SnapshotReadTableBeginAspect> tblBeginObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())
                        && aspect.getTableName() != null) {
                    observedProcessingTables.add(aspect.getTableName());
                }
            };
            am.registerAspectObserver(io.tapdata.aspect.taskmilestones.SnapshotReadTableBeginAspect.class, 1, tblBeginObs);
            try {
                String taskId = harness.prepareAndStartCdc(
                        pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(
                                TaskFixture.TableModelSpec.table(t1, fields),
                                TaskFixture.TableModelSpec.table(t2, fields),
                                TaskFixture.TableModelSpec.table(t3, fields)),
                        srcNodeId);

                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t1, 120L, Duration.ofSeconds(60));
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t2, 85L, Duration.ofSeconds(60));
                EngineFeatureHarness.awaitRowCount(pair.targetJdbc(), t3, 45L, Duration.ofSeconds(60));

                // 轮询等待 TaskSampleReporter 上报 measurement/points/v2 收敛：
                // (1) 同一终态 TASK 样本同时满足 tableTotal=3, snapshotTableTotal=3, snapshotRowTotal=250, snapshotInsertRowTotal=250
                // (2) 全部 3 张表的 TABLE 级样本（对应 MeasurementServiceV2Impl:1952 full_statistics）终态行数与完成率精确一致
                Map<String, Long> expectedPerTable = Map.of(t1, 120L, t2, 85L, t3, 45L);
                ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(300), () -> {
                    boolean taskTerminalMatched = extractTaskSampleValues(reportedSamples, taskId).stream()
                            .anyMatch(vs -> longField(vs, MetricCons.SS.VS.F_TABLE_TOTAL) == 3L
                                    && longField(vs, MetricCons.SS.VS.F_SNAPSHOT_TABLE_TOTAL) == 3L
                                    && longField(vs, MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL) == expectedTotalRows
                                    && longField(vs, MetricCons.SS.VS.F_SNAPSHOT_INSERT_ROW_TOTAL) == expectedTotalRows);
                    if (!taskTerminalMatched) {
                        return false;
                    }
                    Map<String, List<Map<String, Object>>> tableSamples = extractTableSampleValues(reportedSamples, taskId);
                    for (Map.Entry<String, Long> entry : expectedPerTable.entrySet()) {
                        List<Map<String, Object>> tblVs = tableSamples.getOrDefault(entry.getKey(), List.of());
                        boolean matched = tblVs.stream().anyMatch(vs ->
                                longField(vs, MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL) == entry.getValue()
                                        && longField(vs, MetricCons.SS.VS.F_SNAPSHOT_INSERT_ROW_TOTAL) == entry.getValue()
                                        && doubleField(vs, MetricCons.SS.VS.F_SNAPSHOT_SYNC_RATE) >= 1.0d);
                        if (!matched) {
                            return false;
                        }
                    }
                    return true;
                }, "measurement/points/v2 应上报同一终态 TASK 样本与 3 张表 TABLE 级 full_statistics 精确统计, taskVs="
                        + extractTaskSampleValues(reportedSamples, taskId)
                        + ", tableVs=" + extractTableSampleValues(reportedSamples, taskId));

                assertEquals(java.util.Set.of(t1, t2, t3), observedProcessingTables,
                        "全量过程必须依次上报全部 3 张当前处理表");
                Map<String, List<Map<String, Object>>> tableSamples = extractTableSampleValues(reportedSamples, taskId);
                for (Map.Entry<String, Long> entry : expectedPerTable.entrySet()) {
                    List<Map<String, Object>> tblVs = tableSamples.getOrDefault(entry.getKey(), List.of());
                    assertTrue(tblVs.stream().anyMatch(vs ->
                                    longField(vs, MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL) == entry.getValue()
                                            && longField(vs, MetricCons.SS.VS.F_SNAPSHOT_INSERT_ROW_TOTAL) == entry.getValue()
                                            && doubleField(vs, MetricCons.SS.VS.F_SNAPSHOT_SYNC_RATE) >= 1.0d),
                            "TABLE 级样本 " + entry.getKey() + " 必须精确匹配行数 " + entry.getValue() + " 且完成率=1.0，实际=" + tblVs);
                }
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
                harness.stopCleanly(taskId);
            } finally {
                am.unregisterAspectObserver(io.tapdata.aspect.taskmilestones.SnapshotReadTableBeginAspect.class, tblBeginObs);
            }
        }
    }

    @Test
    @DisplayName("ENG-02-13 200 列宽表、大字段（TEXT/BLOB）与 Mongo 嵌套文档转关系库默认文本/JSON 保真")
    void eng02_13_wideTable200ColsLargeTextBlobAndMongoNestedToPostgresFidelity() throws Exception {
        // Part 1: 真 PG -> PG 200 列宽表（含 id + 197 普通列 + 大 TEXT 32KB + 大 BYTEA 16KB），全量 + 增量零截断零错位
        EngineFeatureHarness.DbPair pgPair = newPgPair("s13_wide");
        String wideTable = pgPair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pgPair.sourceJdbc(), pgPair.targetJdbc())
                .bothTables(wideTable)) {
            StringBuilder ddl = new StringBuilder("CREATE TABLE \"").append(wideTable).append("\" (id INT PRIMARY KEY");
            List<Field> wideFields = new ArrayList<>(200);
            Field idF = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
            idF.setPrimaryKeyPosition(1);
            wideFields.add(idF);
            for (int c = 1; c <= 197; c++) {
                String col = "c_" + c;
                ddl.append(", ").append(col).append(" VARCHAR(64)");
                wideFields.add(TaskFixture.field(col, "character varying(64)", "{\"type\":10}", false, c + 1));
            }
            ddl.append(", big_text TEXT, big_blob BYTEA)");
            wideFields.add(TaskFixture.field("big_text", "text", "{\"type\":10}", false, 199));
            wideFields.add(TaskFixture.field("big_blob", "bytea", "{\"type\":4}", false, 200));
            pgPair.sourceJdbc().execute(ddl.toString());

            String largeText1 = "中文宽表保真_" + "T".repeat(32_000) + "_END1";
            byte[] largeBlob1 = new byte[16_384];
            for (int i = 0; i < largeBlob1.length; i++) {
                largeBlob1[i] = (byte) ((i * 31 + 7) & 0xFF);
            }
            insertWideRow(pgPair.sourceJdbc(), wideTable, 1, "snap", largeText1, largeBlob1);

            String wideTaskHex = harness.newObjectIdHex();
            cleanup.task(wideTaskHex);
            String srcNodeId = "pg-wide-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto wideTask = TaskDtoBuilder.buildMigrateTask(
                    wideTaskHex, "it-eng021-13-pg-wide-200",
                    pgPair.sourceSpec().id, pgPair.targetSpec().id, List.of(wideTable));
            String wideTaskId = harness.prepareAndStartCdc(
                    pgPair.sourceSpec(), pgPair.targetSpec(), wideTask,
                    List.of(TaskFixture.TableModelSpec.table(wideTable, wideFields)),
                    srcNodeId);

            EngineFeatureHarness.awaitRowCount(pgPair.targetJdbc(), wideTable, 1L, Duration.ofSeconds(60));
            assertEquals(200, pgPair.targetJdbc().columnOrder(wideTable).size(), "目标宽表必须精确建出 200 列");
            Map<String, Object> snapRow = pgPair.targetJdbc().queryRowByPk(wideTable, "id", 1);
            assertEquals(1, ((Number) snapRow.get("id")).intValue());
            for (int c = 1; c <= 197; c++) {
                assertEquals("snap_" + c, snapRow.get("c_" + c), "全量宽表第 c_" + c + " 列值错位或丢失");
            }
            assertEquals(largeText1, snapRow.get("big_text"), "32KB 大 TEXT 全量落库不得截断或乱码");
            assertArrayEquals(largeBlob1, (byte[]) snapRow.get("big_blob"), "16KB 大 BYTEA 全量落库不得截断或失真");

            // 增量写入第 2 行宽表记录验证全部 200 列 CDC 保真
            String largeText2 = "增量宽表_" + "C".repeat(24_000) + "_END2";
            byte[] largeBlob2 = "CDC_BINARY_PAYLOAD_".repeat(512).getBytes(StandardCharsets.UTF_8);
            insertWideRow(pgPair.sourceJdbc(), wideTable, 2, "cdc", largeText2, largeBlob2);
            EngineFeatureHarness.awaitRowCount(pgPair.targetJdbc(), wideTable, 2L, Duration.ofSeconds(60));
            Map<String, Object> cdcRow = pgPair.targetJdbc().queryRowByPk(wideTable, "id", 2);
            assertEquals(2, ((Number) cdcRow.get("id")).intValue());
            for (int c = 1; c <= 197; c++) {
                assertEquals("cdc_" + c, cdcRow.get("c_" + c), "增量宽表第 c_" + c + " 列值错位或丢失");
            }
            assertEquals(largeText2, cdcRow.get("big_text"), "大 TEXT 增量落库不得截断");
            assertArrayEquals(largeBlob2, (byte[]) cdcRow.get("big_blob"), "大 BYTEA 增量落库不得失真");
            assertTrue(harness.tm().getErrorEvents(wideTaskId).isEmpty());
            harness.stopCleanly(wideTaskId);
        }

        // Part 2: 真 MongoDB -> 真 PostgreSQL：嵌套 BSON 文档与数组经全量 + 增量转关系库 JSON 结构化等值保真
        EngineFeatureHarness.DbPair m2pPair = harness.mongoToPostgres("s13_m2p");
        String tbl = m2pPair.table();
        ObjectMapper jsonMapper = new ObjectMapper();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, null, m2pPair.targetJdbc())
                .targetTable(tbl)) {
            m2pPair.sourceMongo().collection(tbl).insertOne(new Document("_id", "doc1")
                    .append("title", "nested_snap")
                    .append("profile", new Document("city", "Shenzhen").append("vip", true).append("level", 5))
                    .append("tags", List.of("alpha", "中文标签", "beta")));

            List<Field> m2pFields = List.of(
                    pkField("_id", "STRING", "{\"type\":10}", 1),
                    TaskFixture.field("title", "STRING", "{\"type\":10}", false, 2),
                    TaskFixture.field("profile", "DOCUMENT", "{\"type\":7}", false, 3),
                    TaskFixture.field("tags", "ARRAY", "{\"type\":1}", false, 4)
            );
            String m2pTaskHex = harness.newObjectIdHex();
            cleanup.task(m2pTaskHex);
            TaskDto m2pTask = TaskDtoBuilder.buildMigrateTask(
                    m2pTaskHex, "it-eng021-13-mongo-nested-to-pg",
                    m2pPair.sourceSpec().id, m2pPair.targetSpec().id, List.of(tbl));
            String m2pTaskId = harness.prepareAndStartCdc(
                    m2pPair.sourceSpec(), m2pPair.targetSpec(), m2pTask,
                    List.of(TaskFixture.TableModelSpec.table(tbl, m2pFields)));

            EngineFeatureHarness.awaitRowCount(m2pPair.targetJdbc(), tbl, 1L, Duration.ofSeconds(60));
            Map<String, Object> r1 = m2pPair.targetJdbc().queryRowByPk(tbl, "_id", "doc1");
            assertNotNull(r1);
            assertEquals("nested_snap", r1.get("title"));
            JsonNode expectedProfile1 = jsonMapper.readTree("{\"city\":\"Shenzhen\",\"vip\":true,\"level\":5}");
            JsonNode expectedTags1 = jsonMapper.readTree("[\"alpha\",\"中文标签\",\"beta\"]");
            assertEquals(expectedProfile1, jsonMapper.readTree(String.valueOf(r1.get("profile"))),
                    "全量嵌套 BSON 转关系库 JSON 必须结构化完全相等");
            assertEquals(expectedTags1, jsonMapper.readTree(String.valueOf(r1.get("tags"))),
                    "全量 BSON 数组转关系库 JSON 必须结构化完全相等");

            // 增量嵌套 BSON 写入
            m2pPair.sourceMongo().collection(tbl).insertOne(new Document("_id", "doc2")
                    .append("title", "nested_cdc")
                    .append("profile", new Document("city", "Shanghai").append("score", 99))
                    .append("tags", List.of("cdc_tag_1", "cdc_tag_2")));
            EngineFeatureHarness.awaitRowCount(m2pPair.targetJdbc(), tbl, 2L, Duration.ofSeconds(60));
            Map<String, Object> r2 = m2pPair.targetJdbc().queryRowByPk(tbl, "_id", "doc2");
            assertEquals("nested_cdc", r2.get("title"));
            assertEquals(jsonMapper.readTree("{\"city\":\"Shanghai\",\"score\":99}"),
                    jsonMapper.readTree(String.valueOf(r2.get("profile"))),
                    "增量嵌套 BSON 转关系库 JSON 必须结构化完全相等");
            assertEquals(jsonMapper.readTree("[\"cdc_tag_1\",\"cdc_tag_2\"]"),
                    jsonMapper.readTree(String.valueOf(r2.get("tags"))),
                    "增量 BSON 数组转关系库 JSON 必须结构化完全相等");
            assertTrue(harness.tm().getErrorEvents(m2pTaskId).isEmpty());
            harness.stopCleanly(m2pTaskId);
        } finally {
            m2pPair.sourceMongo().dropCollection(tbl);
        }
    }

    @Test
    @DisplayName("ENG-02.1-03 跨多页 readBatchSize 精准分页（整除 100 / 余数 101 / 多页 350）零重零漏")
    void eng02_1_03_multiPageReadBatchSizeExactPaginationAndOffsetUpdates() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("s03_page");
        String t100 = pair.table() + "_100";
        String t101 = pair.table() + "_101";
        String t350 = pair.table() + "_350";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(t100).bothTables(t101).bothTables(t350)) {
            for (String t : List.of(t100, t101, t350)) {
                pair.sourceJdbc().execute("CREATE TABLE \"" + t + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            }
            seedPgRows(pair.sourceJdbc(), t100, 100);
            seedPgRows(pair.sourceJdbc(), t101, 101);
            seedPgRows(pair.sourceJdbc(), t350, 350);

            String taskIdHex = harness.newObjectIdHex();
            cleanup.task(taskIdHex);
            String srcNodeId = "pg-page-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng021-03-pg-pagination",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(t100, t101, t350));
            TaskDtoBuilder.configureBatchAndConcurrency(task, 100, null, null, null, null);

            Map<String, List<Integer>> batchSizesByTable = new java.util.concurrent.ConcurrentHashMap<>();
            Map<String, List<String>> postBatchStatusesByTable = new java.util.concurrent.ConcurrentHashMap<>();
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(taskIdHex, srcNodeId, cn -> {
                BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) ->
                        orig.batchRead(ctx, tapTable, offset, bs, (events, off) -> {
                            int sz = events == null ? 0 : events.size();
                            batchSizesByTable.computeIfAbsent(tapTable.getId(), k -> new CopyOnWriteArrayList<>()).add(sz);
                            // 先交给引擎处理（触发 HazelcastSourcePdkDataNode:693 的 BatchOffsetUtil.updateBatchOffset(..., RUNNING)）
                            consumer.accept(events, off);
                            // 在 updateBatchOffset 之后读取运行中源节点的真实 syncProgress.batchOffset 状态，核验逐批 RUNNING 位点
                            var liveSrc = Stage6BSnapshotSupport.findLiveSourceNode(taskIdHex);
                            if (liveSrc != null && liveSrc.getSyncProgress() != null) {
                                Object tableOffInfo = BatchOffsetUtil.getTableOffsetInfo(liveSrc.getSyncProgress(), tapTable.getId());
                                if (tableOffInfo instanceof Map<?, ?> m) {
                                    Object st = m.get(BatchOffsetUtil.BATCH_READ_CONNECTOR_STATUS);
                                    if (st != null) {
                                        postBatchStatusesByTable.computeIfAbsent(tapTable.getId(), k -> new CopyOnWriteArrayList<>())
                                                .add(String.valueOf(st));
                                    }
                                }
                            }
                        }));
            })) {
                List<Field> fields = Stage6BSnapshotSupport.simplePgFields();
                String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(
                                TaskFixture.TableModelSpec.table(t100, fields),
                                TaskFixture.TableModelSpec.table(t101, fields),
                                TaskFixture.TableModelSpec.table(t350, fields)),
                        srcNodeId, 90);

                assertEquals(100L, pair.targetJdbc().count(t100));
                assertEquals(101L, pair.targetJdbc().count(t101));
                assertEquals(350L, pair.targetJdbc().count(t350));

                // 核验多批回调精确分批行数：100=[100], 101=[100,1], 350=[100,100,100,50]
                assertEquals(List.of(100), batchSizesByTable.get(t100), "100 行整除 readBatchSize=100 应精确分 1 批 [100]");
                assertEquals(List.of(100, 1), batchSizesByTable.get(t101), "101 行余数 1 应精确分 2 批 [100, 1]");
                assertEquals(List.of(100, 100, 100, 50), batchSizesByTable.get(t350), "350 行应精确分 4 批 [100, 100, 100, 50]");

                // 核验每批在 updateBatchOffset 之后均逐批写入 RUNNING 位点状态
                assertEquals(List.of(TableBatchReadStatus.RUNNING.name()), postBatchStatusesByTable.get(t100));
                assertEquals(List.of(TableBatchReadStatus.RUNNING.name(), TableBatchReadStatus.RUNNING.name()),
                        postBatchStatusesByTable.get(t101));
                assertEquals(List.of(
                                TableBatchReadStatus.RUNNING.name(),
                                TableBatchReadStatus.RUNNING.name(),
                                TableBatchReadStatus.RUNNING.name(),
                                TableBatchReadStatus.RUNNING.name()),
                        postBatchStatusesByTable.get(t350));

                // 逐行逐列对账三张表
                for (String t : List.of(t100, t101, t350)) {
                    List<Map<String, Object>> srcRows = pair.sourceJdbc().queryRows("SELECT id, name FROM \"" + t + "\" ORDER BY id");
                    List<Map<String, Object>> tgtRows = pair.targetJdbc().queryRows("SELECT id, name FROM \"" + t + "\" ORDER BY id");
                    assertEquals(srcRows, tgtRows, "表 " + t + " 目标行集必须与源表逐行逐列完全一致");
                }
                assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());
            }
        }
    }

    @Test
    @DisplayName("ENG-02.1-04 readBatchSize <= 0（0 与 -10）缺少下界回退校验导致队列容量被钳制且非法 batchSize 穿透至连接器回归")
    void eng02_1_04_nonPositiveReadBatchSizeFailsFastOnQueueCapacity() {
        // 使用 assertAll 隔离 readBatchSize=0 与 readBatchSize=-10 两组参数，防止其中一组修复触发 XPASS 时短路另一组
        assertAll(
                () -> verifyNonPositiveReadBatchSizeCase(0),
                () -> verifyNonPositiveReadBatchSizeCase(-10)
        );
    }

    private void verifyNonPositiveReadBatchSizeCase(int badBatchSize) throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("s04_bs" + Math.abs(badBatchSize));
        String table = pair.table();
        String taskIdHex = harness.newObjectIdHex();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table).task(taskIdHex).taskRetry(taskIdHex)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "r1");

            String srcNodeId = "pg-badbs-" + Math.abs(badBatchSize) + "-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng021-04-bad-bs-" + badBatchSize,
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskDtoBuilder.configureBatchAndConcurrency(task, badBatchSize, null, null, null, null);
            TaskRetryFactory.getInstance().getTaskRetryService(task, 0L, 1_000L, 0L);

            AtomicInteger observedBatchSize = new AtomicInteger(Integer.MIN_VALUE);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(taskIdHex, srcNodeId, cn -> {
                BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) -> {
                    observedBatchSize.set(bs);
                    orig.batchRead(ctx, tapTable, offset, bs, consumer);
                });
            })) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(table, Stage6BSnapshotSupport.simplePgFields())),
                        srcNodeId);
                harness.runtime().awaitTaskStatus(taskId, 60,
                        TaskDto.STATUS_COMPLETE, TaskDto.STATUS_ERROR, "runError");
                String finalStatus = harness.runtime().getTaskStatus(taskId);
                List<Map<String, Object>> errs = harness.tm().getErrorEvents(taskId);
                String errText = String.valueOf(errs);

                boolean targetExistsAndHasOneRow = pair.targetJdbc().tableExists(table)
                        && pair.targetJdbc().count(table) == 1L;

                // 仅允许已证实的唯一缺陷组合（complete + observedBatchSize == badBatchSize + 无错误 + 正确落库 1 行）触发固定 snippet 命中 XFAIL；
                // 修复后可走参数校验快败或正数默认值回退并成功落库 1 行两条正向分支；其余任何无关故障、漏写或未调用连接器组合均硬失败不放行
                ItAssertions.expectKnownDefectAssertion(
                        "tapdata/tapdata-baseit#116/ENG-DEF-TBD-6B-15",
                        "HazelcastSourcePdkBaseNode#initSourceReadBatchSize:575-586 缺少 readBatchSize<=0 校验或默认回退，且 DynamicLinkedBlockingQueue#fixCapacity:56-64 静默将 capacity<=0 钳制为 100，导致 readBatchSize<=0 逃逸启动校验、原样穿透至连接器 batchRead 并静默跑完 complete",
                        "已知缺陷 6B-15：非正 readBatchSize 未被校验或回退而原样透传并静默 complete",
                        () -> {
                            boolean exactKnownDefect = TaskDto.STATUS_COMPLETE.equals(finalStatus)
                                    && observedBatchSize.get() == badBatchSize
                                    && errs.isEmpty()
                                    && targetExistsAndHasOneRow;
                            if (exactKnownDefect) {
                                fail("已知缺陷 6B-15：非正 readBatchSize 未被校验或回退而原样透传并静默 complete，badBatchSize="
                                        + badBatchSize + ", observedBatchSize=" + observedBatchSize.get());
                            }
                            boolean isError = TaskDto.STATUS_ERROR.equals(finalStatus) || "runError".equals(finalStatus);
                            if (isError) {
                                assertTrue(errText.contains("IllegalArgumentException")
                                                || errText.contains("readBatchSize")
                                                || errText.contains("batchSize")
                                                || errText.contains("capacity"),
                                        "任务进入 error 但非参数校验快败（不得放行无关故障），status=" + finalStatus + ", errors=" + errText);
                                assertFalse(pair.targetJdbc().tableExists(table) && pair.targetJdbc().count(table) > 0,
                                        "参数校验快败后不得落库数据");
                                return;
                            }
                            assertEquals(TaskDto.STATUS_COMPLETE, finalStatus,
                                    "非 error 终态必须为 complete，实际 status=" + finalStatus + ", errors=" + errText);
                            assertTrue(errs.isEmpty(), "正数回退完成时不得有错误事件，实际=" + errText);
                            assertTrue(observedBatchSize.get() > 0,
                                    "正数回退后的 batchRead 批量大小必须为正数，实际 observedBatchSize=" + observedBatchSize.get());
                            assertTrue(targetExistsAndHasOneRow,
                                    "正数回退完成后目标表必须精确落库 1 行");
                        });
            }
        }
    }

    @Test
    @DisplayName("ENG-02.1-05 全量读出 TapEvent.getTime() == null 快速失败阻断脏延迟事件")
    void eng02_1_05_snapshotEventWithNullTimeFailsFastWithoutMarkingTableOver() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("s05_nullts");
        String table = pair.table();
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .bothTables(table)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + table + "\" (id INT PRIMARY KEY, name VARCHAR(64))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)", 1, "bad_ts_row");

            String taskIdHex = harness.newObjectIdHex();
            cleanup.task(taskIdHex).taskRetry(taskIdHex);
            String srcNodeId = "pg-nullts-" + Stage6BSnapshotSupport.randomSuffix();
            TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                    taskIdHex, "it-eng021-05-null-event-time",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(table));
            TaskRetryFactory.getInstance().getTaskRetryService(task, 0L, 1_000L, 0L);

            AtomicBoolean tableErrorAspectFired = new AtomicBoolean(false);
            AtomicReference<String> errorTableName = new AtomicReference<>();
            AspectManager am = InstanceFactory.instance(AspectManager.class);
            AspectObserver<SnapshotReadTableErrorAspect> errObs = aspect -> {
                if (aspect != null && aspect.getDataProcessorContext() != null
                        && aspect.getDataProcessorContext().getTaskDto() != null
                        && taskIdHex.equals(aspect.getDataProcessorContext().getTaskDto().getId().toHexString())) {
                    tableErrorAspectFired.set(true);
                    errorTableName.set(aspect.getTableName());
                }
            };
            am.registerAspectObserver(SnapshotReadTableErrorAspect.class, 1, errObs);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(
                    taskIdHex, srcNodeId, cn -> {
                        BatchReadFunction orig = cn.getConnectorFunctions().getBatchReadFunction();
                        cn.getConnectorFunctions().supportBatchRead((ctx, tapTable, offset, bs, consumer) ->
                                orig.batchRead(ctx, tapTable, offset, bs, (events, off) -> {
                                    if (events != null && !events.isEmpty()) {
                                        events.get(0).setTime(null);
                                    }
                                    consumer.accept(events, off);
                                }));
                    })) {
                String taskId = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), task,
                        List.of(TaskFixture.TableModelSpec.table(table, Stage6BSnapshotSupport.simplePgFields())),
                        srcNodeId);
                cleanup.task(taskId);
                try {
                    harness.awaitTaskError(taskId, 60);
                    List<Map<String, Object>> errors = harness.awaitErrorEvents(taskId, Duration.ofSeconds(15));
                    String errText = String.valueOf(errors);
                    assertTrue(errText.contains("TapEvent.time") && errText.contains("NonNUll"),
                            "TapEvent.time==null 必须抛出包含 NonNUll 的 NodeException，实际=" + errText);
                    assertTrue(tableErrorAspectFired.get(), "必须触发 SnapshotReadTableErrorAspect");
                    assertEquals(table, errorTableName.get());
                    // 验证任务同步进度中该表绝未被误标为 OVER
                    String progressText = String.valueOf(harness.tm().getSyncProgressHistory(taskId));
                    assertFalse(progressText.contains("\"" + TableBatchReadStatus.OVER.name() + "\""),
                            "异常表绝不得误标 OVER，实际 syncProgress=" + progressText);
                    assertFalse(pair.targetJdbc().tableExists(table) && pair.targetJdbc().count(table) > 0,
                            "脏事件严禁落入目标 PG 表");
                } finally {
                    TaskRetryFactory.getInstance().removeTaskRetryService(taskId);
                }
            } finally {
                am.unregisterAspectObserver(SnapshotReadTableErrorAspect.class, errObs);
            }
        }
    }

    @Test
    @DisplayName("ENG-02.1-06 TableNode 表级过滤读（isTableFilter）与自定义命令读（executeCommandFunction）分支验证")
    void eng02_1_06_tableNodeFilterAndCustomCommandBranches() throws Exception {
        EngineFeatureHarness.DbPair pair = newPgPair("s06_tblbr");
        String srcTable = pair.table();
        String tgtFilter = srcTable + "_flt";
        String tgtCmdList = srcTable + "_cmd_list";
        String tgtCmdNonList = srcTable + "_cmd_nonlist";
        String tgtCmdErr = srcTable + "_cmd_err";
        try (Stage6BSnapshotSupport.PgCleanupScope cleanup = new Stage6BSnapshotSupport.PgCleanupScope(harness, pair.sourceJdbc(), pair.targetJdbc())
                .sourceTable(srcTable)
                .targetTable(tgtFilter).targetTable(tgtCmdList).targetTable(tgtCmdNonList).targetTable(tgtCmdErr)) {
            pair.sourceJdbc().execute("CREATE TABLE \"" + srcTable + "\" (id INT PRIMARY KEY, score INT, status VARCHAR(32))");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, score, status) VALUES (?, ?, ?)", 1, 90, "ACTIVE");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, score, status) VALUES (?, ?, ?)", 2, 40, "ACTIVE");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, score, status) VALUES (?, ?, ?)", 3, 85, "INACTIVE");
            pair.sourceJdbc().executeUpdate("INSERT INTO \"" + srcTable + "\" (id, score, status) VALUES (?, ?, ?)", 4, 95, "ACTIVE");

            List<Field> fields = scoreFields();

            // Branch 1: isTableFilter -> queryByAdvanceFilterFunction 拉取子集（status=ACTIVE && score>=80 -> id=1,4）
            TaskDto filterTask = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng021-06-pg-filter",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtFilter, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureTableFilter(filterTask, true, List.of(
                    Stage6BSnapshotSupport.op("status", "ACTIVE", Stage6BSnapshotSupport.EQUAL_VALUE),
                    Stage6BSnapshotSupport.op("score", 80, QueryOperator.GTE)), null, null);
            String t1Id = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), filterTask,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, fields)),
                    "pg-flt-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(t1Id);
            assertEquals(2L, pair.targetJdbc().count(tgtFilter), "表级过滤应仅同步 id=1,4 共 2 行");
            assertNotNull(pair.targetJdbc().queryRowByPk(tgtFilter, "id", 1));
            assertNotNull(pair.targetJdbc().queryRowByPk(tgtFilter, "id", 4));
            assertNull(pair.targetJdbc().queryRowByPk(tgtFilter, "id", 2));
            assertNull(pair.targetJdbc().queryRowByPk(tgtFilter, "id", 3));

            // Branch 2: executeCommandFunction 返回 List 转 TapInsertRecordEvent 落库
            Map<String, Object> sqlCmd = new LinkedHashMap<>();
            sqlCmd.put("command", "executeQuery");
            sqlCmd.put("params", new LinkedHashMap<>(Map.of(
                    "sql", "SELECT id, score, status FROM \"" + srcTable + "\" WHERE status = 'INACTIVE'")));
            TaskDto cmdListTask = TaskDtoBuilder.buildTableSyncTask(
                    harness.newObjectIdHex(), "it-eng021-06-pg-cmd-list",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtCmdList, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureCustomCommand(cmdListTask, true, sqlCmd);
            String t2Id = Stage6BSnapshotSupport.prepareAndRunFullSync(
                    harness, pair.sourceSpec(), pair.targetSpec(), cmdListTask,
                    List.of(TaskFixture.TableModelSpec.table(srcTable, fields)),
                    "pg-cmdl-" + Stage6BSnapshotSupport.randomSuffix(), 90);
            cleanup.task(t2Id);
            assertEquals(1L, pair.targetJdbc().count(tgtCmdList));
            assertNotNull(pair.targetJdbc().queryRowByPk(tgtCmdList, "id", 3));

            // Branch 3: executeCommandFunction 返回非 List（如 Map）打 trace 忽略不报错
            String t3Hex = harness.newObjectIdHex();
            String n3Id = "pg-cmdnl-" + Stage6BSnapshotSupport.randomSuffix();
            Map<String, Object> nonListCmd = new LinkedHashMap<>();
            nonListCmd.put("command", "executeQuery");
            nonListCmd.put("params", new LinkedHashMap<>(Map.of("sql", "SELECT 1")));
            TaskDto nonListTask = TaskDtoBuilder.buildTableSyncTask(
                    t3Hex, "it-eng021-06-pg-cmd-nonlist",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtCmdNonList, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureCustomCommand(nonListTask, true, nonListCmd);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t3Hex, n3Id, cn ->
                    cn.getConnectorFunctions().supportExecuteCommandFunction((ctx, cmd, consumer) ->
                            consumer.accept(new ExecuteResult<>().result(Map.of("nonList", true)))))) {
                String t3Id = Stage6BSnapshotSupport.prepareAndRunFullSync(
                        harness, pair.sourceSpec(), pair.targetSpec(), nonListTask,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, fields)), n3Id, 90);
                cleanup.task(t3Id);
                assertTrue(harness.tm().getErrorEvents(t3Id).isEmpty());
                assertFalse(pair.targetJdbc().tableExists(tgtCmdNonList) && pair.targetJdbc().count(tgtCmdNonList) > 0,
                        "非 List 自定义命令结果应忽略，不得写入记录");
            }

            // Branch 4: executeCommandFunction 返回 error 抛 NodeException("Execute error: ...")
            String t4Hex = harness.newObjectIdHex();
            cleanup.task(t4Hex).taskRetry(t4Hex);
            String n4Id = "pg-cmde-" + Stage6BSnapshotSupport.randomSuffix();
            Map<String, Object> errCmd = new LinkedHashMap<>();
            errCmd.put("command", "executeQuery");
            errCmd.put("params", new LinkedHashMap<>(Map.of("sql", "SELECT * FROM non_existent_table_xyz")));
            TaskDto errTask = TaskDtoBuilder.buildTableSyncTask(
                    t4Hex, "it-eng021-06-pg-cmd-err",
                    pair.sourceSpec().id, srcTable, pair.targetSpec().id, tgtCmdErr, ParentTaskDto.TYPE_INITIAL_SYNC);
            Stage6BSnapshotSupport.configureCustomCommand(errTask, true, errCmd);
            TaskRetryFactory.getInstance().getTaskRetryService(errTask, 0L, 1_000L, 0L);
            try (AutoCloseable hook = Stage6BSnapshotSupport.hookSourceConnectorOnInit(t4Hex, n4Id, cn ->
                    cn.getConnectorFunctions().supportExecuteCommandFunction((ctx, cmd, consumer) ->
                            consumer.accept(new ExecuteResult<>().error(new IllegalStateException("pg-bad-sql-boom")))))) {
                String t4Id = Stage6BSnapshotSupport.prepareAndSubmit(
                        harness, pair.sourceSpec(), pair.targetSpec(), errTask,
                        List.of(TaskFixture.TableModelSpec.table(srcTable, fields)), n4Id);
                harness.awaitTaskError(t4Id, 60);
                String errText = String.valueOf(harness.awaitErrorEvents(t4Id, Duration.ofSeconds(15)));
                assertTrue(errText.contains("Execute error:") && errText.contains("pg-bad-sql-boom"),
                        "自定义命令返回 error 必须抛出 Execute error NodeException，实际=" + errText);
            }
        }
    }

    private static EngineFeatureHarness.DbPair newPgPair(String prefix) {
        EngineFeatureHarness.DbPair pair = harness.postgresToPostgres(prefix);
        pair.sourceSpec().config.put("logPluginName", "pgoutput");
        return pair;
    }

    private static void seedPgRows(DirectDbVerifiers.DirectJdbcVerifier jdbc, String table, int count) throws Exception {
        try (Connection conn = jdbc.openConnection();
             PreparedStatement ps = conn.prepareStatement("INSERT INTO \"" + table + "\" (id, name) VALUES (?, ?)")) {
            for (int i = 1; i <= count; i++) {
                ps.setInt(1, i);
                ps.setString(2, table + "_row_" + i);
                ps.addBatch();
            }
            ps.executeBatch();
        }
    }

    private static void insertWideRow(
            DirectDbVerifiers.DirectJdbcVerifier jdbc, String table, int id, String prefix, String text, byte[] blob) throws Exception {
        StringBuilder cols = new StringBuilder("id");
        StringBuilder placeholders = new StringBuilder("?");
        for (int c = 1; c <= 197; c++) {
            cols.append(", c_").append(c);
            placeholders.append(", ?");
        }
        cols.append(", big_text, big_blob");
        placeholders.append(", ?, ?");
        try (Connection conn = jdbc.openConnection();
             PreparedStatement ps = conn.prepareStatement("INSERT INTO \"" + table + "\" (" + cols + ") VALUES (" + placeholders + ")")) {
            ps.setInt(1, id);
            for (int c = 1; c <= 197; c++) {
                ps.setString(c + 1, prefix + "_" + c);
            }
            ps.setString(199, text);
            ps.setBytes(200, blob);
            ps.executeUpdate();
        }
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> extractTaskSampleValues(List<Map<String, Object>> sampleRequests, String taskId) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> req : sampleRequests) {
            Object tagsObj = req.get("tags");
            if (!(tagsObj instanceof Map<?, ?> tags)) {
                continue;
            }
            if (!taskId.equals(String.valueOf(tags.get(MetricCons.Tags.F_TASK_ID)))) {
                continue;
            }
            if (!MetricCons.SampleType.TASK.code().equals(String.valueOf(tags.get(MetricCons.Tags.F_TYPE)))) {
                continue;
            }
            Object sampleObj = req.get("sample");
            if (sampleObj instanceof Map<?, ?> sampleMap) {
                Object vsObj = sampleMap.get("vs");
                if (vsObj instanceof Map<?, ?> vsMap) {
                    out.add((Map<String, Object>) vsMap);
                }
            }
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, List<Map<String, Object>>> extractTableSampleValues(List<Map<String, Object>> sampleRequests, String taskId) {
        Map<String, List<Map<String, Object>>> out = new LinkedHashMap<>();
        for (Map<String, Object> req : sampleRequests) {
            Object tagsObj = req.get("tags");
            if (!(tagsObj instanceof Map<?, ?> tags)) {
                continue;
            }
            if (!taskId.equals(String.valueOf(tags.get(MetricCons.Tags.F_TASK_ID)))) {
                continue;
            }
            if (!MetricCons.SampleType.TABLE.code().equals(String.valueOf(tags.get(MetricCons.Tags.F_TYPE)))) {
                continue;
            }
            Object tableNameObj = tags.get("table");
            Object sampleObj = req.get("sample");
            if (tableNameObj != null && sampleObj instanceof Map<?, ?> sampleMap) {
                Object vsObj = sampleMap.get("vs");
                if (vsObj instanceof Map<?, ?> vsMap) {
                    out.computeIfAbsent(String.valueOf(tableNameObj), k -> new ArrayList<>())
                            .add((Map<String, Object>) vsMap);
                }
            }
        }
        return out;
    }

    private static long longField(Map<String, Object> vs, String field) {
        Object v = vs.get(field);
        return v instanceof Number n ? n.longValue() : -1L;
    }

    private static double doubleField(Map<String, Object> vs, String field) {
        Object v = vs.get(field);
        return v instanceof Number n ? n.doubleValue() : -1.0d;
    }

    private static long maxLongField(List<Map<String, Object>> sampleValues, String field) {
        long max = -1L;
        for (Map<String, Object> vm : sampleValues) {
            Object v = vm.get(field);
            if (v instanceof Number n && n.longValue() > max) {
                max = n.longValue();
            }
        }
        return max;
    }

    private static Field pkField(String name, String dataType, String tapTypeJson, int pos) {
        Field f = TaskFixture.field(name, dataType, tapTypeJson, true, pos);
        f.setPrimaryKeyPosition(1);
        return f;
    }

    private static List<Field> scoreFields() {
        Field id = TaskFixture.field("id", "integer", "{\"type\":8}", true, 1);
        id.setPrimaryKeyPosition(1);
        Field score = TaskFixture.field("score", "integer", "{\"type\":8}", false, 2);
        Field status = TaskFixture.field("status", "character varying(32)", "{\"type\":10}", false, 3);
        return Arrays.asList(id, score, status);
    }
}
