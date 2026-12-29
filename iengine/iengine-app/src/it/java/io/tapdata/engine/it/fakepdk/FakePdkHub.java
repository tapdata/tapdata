package io.tapdata.engine.it.fakepdk;

import io.tapdata.entity.event.TapEvent;
import io.tapdata.entity.event.ddl.TapDDLUnknownEvent;
import io.tapdata.entity.event.ddl.TapDDLWarningEvent;
import io.tapdata.entity.event.ddl.entity.ValueChange;
import io.tapdata.entity.event.ddl.table.TapAlterFieldAttributesEvent;
import io.tapdata.entity.event.ddl.table.TapAlterFieldNameEvent;
import io.tapdata.entity.event.ddl.table.TapClearTableEvent;
import io.tapdata.entity.event.ddl.table.TapCreateTableEvent;
import io.tapdata.entity.event.ddl.table.TapDropFieldEvent;
import io.tapdata.entity.event.ddl.table.TapDropTableEvent;
import io.tapdata.entity.event.ddl.table.TapNewFieldEvent;
import io.tapdata.entity.event.dml.TapDeleteRecordEvent;
import io.tapdata.entity.event.dml.TapInsertRecordEvent;
import io.tapdata.entity.event.dml.TapRecordEvent;
import io.tapdata.entity.event.dml.TapUpdateRecordEvent;
import io.tapdata.entity.schema.TapField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.schema.type.TapNumber;
import io.tapdata.entity.schema.type.TapString;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.TestJarBuilder;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 内存虚拟 PDK 连接器控制总线（零外库 Engine IT 专用）。
 *
 * <p>每个测试连接独占一个 {@link Endpoint}，通过 {@link System#getProperties()} 的共享 Map
 * 与 PDK 子类加载器内的 {@link FakePdkConnector} 安全交换数据与事件，完全避免跨 ClassLoader 类型冲突。
 */
public final class FakePdkHub {

    public static final String DATABASE_TYPE = "fake-pdk";
    public static final String PDK_HASH = "fake-pdk-pdk-hash";
    public static final String JAR_FILE_NAME = "fake-pdk-connector-1.0-SNAPSHOT.jar";
    public static final String SPEC_DATA_TYPES_JSON = """
            {
              "STRING": {"to": "TapString", "byte": 65535},
              "INT": {"to": "TapNumber", "min": -2147483648, "max": 2147483647},
              "BIGINT": {"to": "TapNumber", "min": -9223372036854775808, "max": 9223372036854775807},
              "DOUBLE": {"to": "TapNumber", "precision": [1, 38], "scale": [0, 10]},
              "BOOLEAN": {"to": "TapBoolean"},
              "DATETIME": {"to": "TapDateTime", "fraction": [0, 6]}
            }
            """;

    private static final String SPEC_JSON = """
            {
              "properties": {
                "name": "FakePDK",
                "realName": "FakePDK",
                "id": "fake-pdk",
                "tags": ["schema-free", "Database"]
              },
              "configOptions": {
                "capabilities": [
                  {"id": "dynamic_schema"},
                  {"id": "dml_insert_policy", "alternatives": ["update_on_exists", "ignore_on_exists", "just_insert"]},
                  {"id": "dml_update_policy", "alternatives": ["ignore_on_nonexists", "insert_on_nonexists", "log_on_nonexists"]},
                  {"id": "dml_delete_policy", "alternatives": ["ignore_on_nonexists", "log_on_nonexists"]},
                  {"id": "source_support_exactly_once"},
                  {"id": "ddl_new_field_event"},
                  {"id": "ddl_drop_field_event"},
                  {"id": "ddl_alter_field_name_event"},
                  {"id": "ddl_alter_field_attributes_event"},
                  {"id": "ddl_create_table_event"},
                  {"id": "ddl_drop_table_event"},
                  {"id": "ddl_clear_table_event"},
                  {"id": "query_by_advance_filter_function"},
                  {"id": "count_by_partition_filter_function"},
                  {"id": "query_hash_by_advance_filter_function"},
                  {"id": "execute_command_function"}
                ],
                "connection": {
                  "type": "object",
                  "properties": {
                    "hubKey": {"type": "string", "title": "Hub Key"}
                  }
                }
              },
              "dataTypes": {
                "STRING": {"to": "TapString", "byte": 65535},
                "INT": {"to": "TapNumber", "min": -2147483648, "max": 2147483647},
                "BIGINT": {"to": "TapNumber", "min": -9223372036854775808, "max": 9223372036854775807},
                "DOUBLE": {"to": "TapNumber", "precision": [1, 38], "scale": [0, 10]},
                "BOOLEAN": {"to": "TapBoolean"},
                "DATETIME": {"to": "TapDateTime", "fraction": [0, 6]}
              }
            }
            """;

    private static volatile byte[] cachedJarBytes;

    private FakePdkHub() {
    }

    /** 打包并缓存 {@code fake-pdk-connector-1.0-SNAPSHOT.jar}（含 Manifest 供 PDKIntegration 按 io.tapdata/1.0-SNAPSHOT 匹配）。 */
    public static byte[] fakePdkJarBytes() {
        if (cachedJarBytes == null) {
            synchronized (FakePdkHub.class) {
                if (cachedJarBytes == null) {
                    cachedJarBytes = TestJarBuilder.create()
                            .manifestAttribute("Implementation-Vendor", "io.tapdata")
                            .manifestAttribute("Implementation-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Build-Time", "2026-12-17T00:00:00+0800")
                            .manifestAttribute("Git-Build-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("PDK-API-Version", "1.0-SNAPSHOT")
                            .manifestAttribute("Git-Commit-Id", "0000000")
                            .addClassWithInnerClasses(FakePdkConnector.class)
                            .addSpecJson("spec_fake_pdk.json", SPEC_JSON)
                            .addTextEntry("git.properties",
                                    "git.build.version=1.0-SNAPSHOT\n"
                                            + "git.commit.id=0000000000000000000000000000000000000000\n"
                                            + "git.commit.id.abbrev=0000000\n"
                                            + "git.branch=it\n")
                            .buildBytes();
                }
            }
        }
        return cachedJarBytes;
    }

    /** 创建并注册一个隔离的 Fake-PDK 虚拟连接控制句柄。 */
    public static Endpoint createEndpoint(String namePrefix) {
        String key = (namePrefix != null ? namePrefix : "ep") + "_" + UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        Endpoint endpoint = new Endpoint(key);
        registry().put(key, endpoint.rawState);
        return endpoint;
    }

    @SuppressWarnings("unchecked")
    private static ConcurrentHashMap<String, Map<String, Object>> registry() {
        synchronized (FakePdkHub.class) {
            Object existing = System.getProperties().get(FakePdkConnector.SYSTEM_HUB_PROP);
            if (existing instanceof ConcurrentHashMap<?, ?> map) {
                return (ConcurrentHashMap<String, Map<String, Object>>) map;
            }
            ConcurrentHashMap<String, Map<String, Object>> created = new ConcurrentHashMap<>();
            System.getProperties().put(FakePdkConnector.SYSTEM_HUB_PROP, created);
            return created;
        }
    }

    /** 单个 Fake-PDK 源/目标连接的测试控制句柄（支持种子数据、实时事件注入、故障注入与结果断言）。 */
    public static final class Endpoint implements AutoCloseable {
        private final String hubKey;
        private final Map<String, Object> rawState = new ConcurrentHashMap<>();
        private final Map<String, TapTable> tables = new ConcurrentHashMap<>();
        private final Map<String, List<Map<String, Object>>> batchRows = new ConcurrentHashMap<>();
        /** 有序事件流日志（1-based seq = index + 1），支持按 offsetState 精确重放与断点续跑 */
        private final List<TapEvent> streamLog = new CopyOnWriteArrayList<>();
        private final Object streamSignal = new Object();
        private final List<TapRecordEvent> writtenRecords = new CopyOnWriteArrayList<>();
        private final Map<String, Map<String, Map<String, Object>>> targetState = new ConcurrentHashMap<>();
        private final List<TapEvent> ddlEvents = new CopyOnWriteArrayList<>();
        private final Set<String> createdTables = ConcurrentHashMap.newKeySet();
        private final Set<String> clearedTables = ConcurrentHashMap.newKeySet();
        private final Set<String> droppedTables = ConcurrentHashMap.newKeySet();
        private final AtomicReference<Throwable> batchReadError = new AtomicReference<>();
        private final AtomicReference<Throwable> streamReadError = new AtomicReference<>();
        private final AtomicReference<Throwable> writeError = new AtomicReference<>();
        private final AtomicReference<Throwable> writeErrorPersistent = new AtomicReference<>();
        private final Map<String, Throwable> writeRowErrors = new ConcurrentHashMap<>();
        private final AtomicInteger writeAttempts = new AtomicInteger(0);
        private final AtomicReference<List<Object>> writeLogFatalOnce = new AtomicReference<>();
        private final AtomicReference<List<Object>> writeLogErrorOnce = new AtomicReference<>();
        private final AtomicReference<Throwable> processControlError = new AtomicReference<>();
        private final AtomicLong writeDelayMs = new AtomicLong(0L);
        private final AtomicLong streamOffset = new AtomicLong(0L);
        private final AtomicInteger streamReadInvocations = new AtomicInteger(0);
        private final AtomicInteger streamReadOneByOneInvocations = new AtomicInteger(0);
        private final AtomicInteger streamReadConsumerBatches = new AtomicInteger(0);
        private final List<String> lastStreamReadTables = new CopyOnWriteArrayList<>();
        private final List<Map<String, Object>> processControlEvents = new CopyOnWriteArrayList<>();
        private final List<TestItem> testItems = new CopyOnWriteArrayList<>();
        /** 不可变校验请求快照列表（纯 JDK Map，跨 ClassLoader 安全） */
        private final List<Map<String, Object>> capturedInspectCalls = new CopyOnWriteArrayList<>();
        /** 异构排序/类型/异常画像配置（纯 JDK Map，跨 ClassLoader 安全） */
        private final Map<String, Object> inspectProfile = new ConcurrentHashMap<>();
        /** 自定义查询命令响应桩（key = sql 或 "*"） */
        private final Map<String, Map<String, Object>> customQueryStubs = new ConcurrentHashMap<>();
        private final List<Object> flushedOffsets = new CopyOnWriteArrayList<>();
        private final AtomicInteger flushOffsetAttempts = new AtomicInteger(0);
        private final AtomicReference<Throwable> flushOffsetErrorOnce = new AtomicReference<>();
        private final AtomicReference<Throwable> flushOffsetPersistentError = new AtomicReference<>();
        private final Map<String, Object> getStreamOffsetResponses = new ConcurrentHashMap<>();
        private final Map<String, Throwable> getStreamOffsetErrors = new ConcurrentHashMap<>();
        private final List<String> capturedGetStreamOffsetArgs = new CopyOnWriteArrayList<>();
        private final AtomicReference<Throwable> timestampToStreamOffsetErrorOnce = new AtomicReference<>();
        private final AtomicReference<Throwable> timestampToStreamOffsetPersistentError = new AtomicReference<>();
        private final List<String> capturedTimestampToStreamOffsetArgs = new CopyOnWriteArrayList<>();
        private final AtomicReference<String> streamOffsetPadding = new AtomicReference<>();
        private final AtomicBoolean alertOnMissingBefore = new AtomicBoolean(false);

        Endpoint(String hubKey) {
            this.hubKey = hubKey;
            rawState.put("tables", tables);
            rawState.put("batchRows", batchRows);
            rawState.put("streamLog", streamLog);
            rawState.put("streamSignal", streamSignal);
            rawState.put("writtenRecords", writtenRecords);
            rawState.put("targetState", targetState);
            rawState.put("ddlEvents", ddlEvents);
            rawState.put("createdTables", createdTables);
            rawState.put("clearedTables", clearedTables);
            rawState.put("droppedTables", droppedTables);
            rawState.put("batchReadError", batchReadError);
            rawState.put("streamReadError", streamReadError);
            rawState.put("writeError", writeError);
            rawState.put("writeErrorPersistent", writeErrorPersistent);
            rawState.put("writeRowErrors", writeRowErrors);
            rawState.put("writeAttempts", writeAttempts);
            rawState.put("writeLogFatalOnce", writeLogFatalOnce);
            rawState.put("writeLogErrorOnce", writeLogErrorOnce);
            rawState.put("processControlError", processControlError);
            rawState.put("writeDelayMs", writeDelayMs);
            rawState.put("streamOffset", streamOffset);
            rawState.put("streamReadInvocations", streamReadInvocations);
            rawState.put("streamReadOneByOneInvocations", streamReadOneByOneInvocations);
            rawState.put("streamReadConsumerBatches", streamReadConsumerBatches);
            rawState.put("lastStreamReadTables", lastStreamReadTables);
            rawState.put("processControlEvents", processControlEvents);
            rawState.put("testItems", testItems);
            rawState.put("capturedInspectCalls", capturedInspectCalls);
            rawState.put("inspectProfile", inspectProfile);
            rawState.put("customQueryStubs", customQueryStubs);
            rawState.put("flushedOffsets", flushedOffsets);
            rawState.put("flushOffsetAttempts", flushOffsetAttempts);
            rawState.put("flushOffsetErrorOnce", flushOffsetErrorOnce);
            rawState.put("flushOffsetPersistentError", flushOffsetPersistentError);
            rawState.put("getStreamOffsetResponses", getStreamOffsetResponses);
            rawState.put("getStreamOffsetErrors", getStreamOffsetErrors);
            rawState.put("capturedGetStreamOffsetArgs", capturedGetStreamOffsetArgs);
            rawState.put("timestampToStreamOffsetErrorOnce", timestampToStreamOffsetErrorOnce);
            rawState.put("timestampToStreamOffsetPersistentError", timestampToStreamOffsetPersistentError);
            rawState.put("capturedTimestampToStreamOffsetArgs", capturedTimestampToStreamOffsetArgs);
            rawState.put("streamOffsetPadding", streamOffsetPadding);
            rawState.put("alertOnMissingBefore", alertOnMissingBefore);
            inspectProfile.put("defaultSortMode", "BINARY");
            inspectProfile.put("defaultNullSort", "NULLS_FIRST");
            inspectProfile.put("honorCollate", Boolean.TRUE);
            inspectProfile.put("honorNullSort", Boolean.TRUE);
            inspectProfile.put("emptyStringAsNull", Boolean.FALSE);
            inspectProfile.put("hashMode", "COMPUTE");
        }

        public String hubKey() {
            return hubKey;
        }

        public Endpoint withTable(TapTable table) {
            tables.put(table.getId(), table);
            return this;
        }

        /** 快速注册默认两列表结构（{@code id INT PK, name STRING}）。 */
        public Endpoint withDefaultTable(String tableName) {
            TapTable t = new TapTable(tableName);
            TapField id = new TapField("id", "INT")
                    .tapType(new TapNumber().minValue(java.math.BigDecimal.valueOf(-2147483648L))
                            .maxValue(java.math.BigDecimal.valueOf(2147483647L)))
                    .primaryKeyPos(1).nullable(false);
            id.setPrimaryKey(true);
            TapField name = new TapField("name", "STRING").tapType(new TapString().bytes(65535L)).nullable(true);
            t.add(id);
            t.add(name);
            return withTable(t);
        }

        public Endpoint seedBatchRow(String tableName, Map<String, Object> row) {
            batchRows.computeIfAbsent(tableName, k -> new CopyOnWriteArrayList<>()).add(new LinkedHashMap<>(row));
            return this;
        }

        public Endpoint seedBatchRows(String tableName, List<Map<String, Object>> rows) {
            List<Map<String, Object>> list = batchRows.computeIfAbsent(tableName, k -> new CopyOnWriteArrayList<>());
            for (Map<String, Object> r : rows) {
                list.add(new LinkedHashMap<>(r));
            }
            return this;
        }

        private void appendStreamEvent(TapEvent event) {
            if (event != null && event.getTime() == null) {
                event.setTime(System.currentTimeMillis());
            }
            streamLog.add(event);
            synchronized (streamSignal) {
                streamSignal.notifyAll();
            }
        }

        public Endpoint emitInsert(String tableName, Map<String, Object> after) {
            appendStreamEvent(TapInsertRecordEvent.create()
                    .table(tableName)
                    .after(new LinkedHashMap<>(after))
                    .referenceTime(System.currentTimeMillis()));
            return this;
        }

        /** 一次性批量追加多条 INSERT 事件后再唤醒 streamRead 线程，确保连接器单批次合并消费（用于验证节流多切片）。 */
        public Endpoint emitInsertBatch(String tableName, List<Map<String, Object>> rows) {
            long now = System.currentTimeMillis();
            List<TapEvent> events = new ArrayList<>(rows.size());
            for (Map<String, Object> after : rows) {
                TapInsertRecordEvent ev = TapInsertRecordEvent.create()
                        .table(tableName)
                        .after(new LinkedHashMap<>(after))
                        .referenceTime(now);
                ev.setTime(now);
                events.add(ev);
            }
            streamLog.addAll(events);
            synchronized (streamSignal) {
                streamSignal.notifyAll();
            }
            return this;
        }

        public Endpoint emitUpdate(String tableName, Map<String, Object> before, Map<String, Object> after) {
            TapUpdateRecordEvent ev = TapUpdateRecordEvent.create()
                    .table(tableName)
                    .after(new LinkedHashMap<>(after))
                    .referenceTime(System.currentTimeMillis());
            if (before != null) {
                ev.before(new LinkedHashMap<>(before));
            }
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitDelete(String tableName, Map<String, Object> before) {
            appendStreamEvent(TapDeleteRecordEvent.create()
                    .table(tableName)
                    .before(new LinkedHashMap<>(before))
                    .referenceTime(System.currentTimeMillis()));
            return this;
        }

        public Endpoint emitNewField(String tableName, TapField field) {
            long now = System.currentTimeMillis();
            TapNewFieldEvent ev = new TapNewFieldEvent();
            ev.setTableId(tableName);
            ev.setNewFields(Collections.singletonList(field));
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitDropField(String tableName, String fieldName) {
            long now = System.currentTimeMillis();
            TapDropFieldEvent ev = new TapDropFieldEvent();
            ev.setTableId(tableName);
            ev.setFieldName(fieldName);
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitRenameField(String tableName, String beforeName, String afterName) {
            long now = System.currentTimeMillis();
            TapAlterFieldNameEvent ev = new TapAlterFieldNameEvent();
            ev.setTableId(tableName);
            ev.setNameChange(new io.tapdata.entity.event.ddl.entity.ValueChange<>(beforeName, afterName));
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitEvent(TapEvent event) {
            appendStreamEvent(event);
            return this;
        }

        public Endpoint emitRawEvent(TapEvent event) {
            streamLog.add(event);
            synchronized (streamSignal) {
                streamSignal.notifyAll();
            }
            return this;
        }

        public Endpoint emitAlterFieldAttributes(String tableName, String fieldName, String newDataType) {
            long now = System.currentTimeMillis();
            TapAlterFieldAttributesEvent ev = new TapAlterFieldAttributesEvent();
            ev.setTableId(tableName);
            ev.setFieldName(fieldName);
            ev.setDataTypeChange(new ValueChange<>(null, newDataType));
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitClearTable(String tableName) {
            long now = System.currentTimeMillis();
            TapClearTableEvent ev = new TapClearTableEvent();
            ev.setTableId(tableName);
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitCreateTable(TapTable table) {
            long now = System.currentTimeMillis();
            TapCreateTableEvent ev = new TapCreateTableEvent();
            ev.setTableId(table.getId());
            ev.setTable(table);
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitDropTable(String tableName) {
            long now = System.currentTimeMillis();
            TapDropTableEvent ev = new TapDropTableEvent();
            ev.setTableId(tableName);
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitUnknownDdl(String tableName, String originDdl) {
            long now = System.currentTimeMillis();
            TapDDLUnknownEvent ev = new TapDDLUnknownEvent();
            ev.setTableId(tableName);
            ev.setOriginDDL(originDdl);
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint emitWarningDdl(String tableName, String warningMessage) {
            long now = System.currentTimeMillis();
            TapDDLWarningEvent ev = new TapDDLWarningEvent();
            ev.setTableId(tableName);
            ev.setWarningMessage(warningMessage);
            ev.setReferenceTime(now);
            ev.setTime(now);
            appendStreamEvent(ev);
            return this;
        }

        public Endpoint injectProcessControlErrorOnce(Throwable error) {
            processControlError.set(error);
            return this;
        }

        public int streamReadInvocations() {
            return streamReadInvocations.get();
        }

        public int streamReadOneByOneInvocations() {
            return streamReadOneByOneInvocations.get();
        }

        /** 返回 {@code streamRead} 向 {@code StreamReadConsumer#accept} 投递事件批次的总次数。 */
        public int streamReadConsumerBatches() {
            return streamReadConsumerBatches.get();
        }

        public List<String> lastStreamReadTables() {
            return new ArrayList<>(lastStreamReadTables);
        }

        public List<Map<String, Object>> processControlEvents() {
            return new ArrayList<>(processControlEvents);
        }

        public void awaitProcessControlEventCount(int minCount, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(100),
                    () -> processControlEvents.size() >= minCount,
                    "Fake-PDK 目标应收到至少 " + minCount + " 次 ProcessControl 回调，实际=" + processControlEvents.size());
        }

        public Endpoint injectBatchReadErrorOnce(Throwable error) {
            batchReadError.set(error);
            return this;
        }

        public Endpoint injectStreamReadErrorOnce(Throwable error) {
            streamReadError.set(error);
            return this;
        }

        public Endpoint injectWriteErrorOnce(Throwable error) {
            writeError.set(error);
            return this;
        }

        public Endpoint setWriteErrorPersistent(Throwable error) {
            writeErrorPersistent.set(error);
            return this;
        }

        /** 按记录字段匹配注入写失败（批写含匹配行即抛错，降级逐条写时仅该行抛错、正常行写入）。 */
        public Endpoint injectWriteErrorForRow(String field, Object matchValue, Throwable error) {
            writeRowErrors.put(field + "=" + matchValue, error);
            return this;
        }

        public Endpoint clearWriteRowErrors() {
            writeRowErrors.clear();
            return this;
        }

        public int writeAttempts() {
            return writeAttempts.get();
        }

        public Endpoint resetWriteAttempts() {
            writeAttempts.set(0);
            return this;
        }

        public Endpoint injectLogFatalOnWriteOnce(String message, Object... params) {
            List<Object> payload = new ArrayList<>();
            payload.add(message);
            if (params != null) {
                Collections.addAll(payload, params);
            }
            writeLogFatalOnce.set(payload);
            return this;
        }

        public Endpoint injectLogErrorOnWriteOnce(String message, Object... params) {
            List<Object> payload = new ArrayList<>();
            payload.add(message);
            if (params != null) {
                Collections.addAll(payload, params);
            }
            writeLogErrorOnce.set(payload);
            return this;
        }

        public Endpoint injectFlushOffsetErrorOnce(Throwable error) {
            flushOffsetErrorOnce.set(error);
            return this;
        }

        public Endpoint setFlushOffsetError(Throwable error) {
            flushOffsetPersistentError.set(error);
            return this;
        }

        public List<Object> flushedOffsets() {
            return new ArrayList<>(flushedOffsets);
        }

        /** 返回 {@code FlushOffsetFunction#flushOffset} 被实际调用的总次数（在抛注入故障前先递增，用于故障触发哨兵）。 */
        public int flushOffsetAttempts() {
            return flushOffsetAttempts.get();
        }

        public Endpoint clearFlushedOffsets() {
            flushedOffsets.clear();
            return this;
        }

        public void awaitFlushedOffsetCount(int minCount, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(100),
                    () -> flushedOffsets.size() >= minCount,
                    "Fake-PDK 源应收到至少 " + minCount + " 次 flushOffset 回调，实际=" + flushedOffsets.size());
        }

        public Endpoint stubGetStreamOffset(String key, Map<String, Object> offset) {
            getStreamOffsetResponses.put(key, new LinkedHashMap<>(offset));
            return this;
        }

        public Endpoint stubGetStreamOffsetNull(String key) {
            getStreamOffsetResponses.put(key, "__NULL__");
            return this;
        }

        public Endpoint stubGetStreamOffsetError(String key, Throwable error) {
            getStreamOffsetErrors.put(key, error);
            return this;
        }

        public List<String> capturedGetStreamOffsetArgs() {
            return new ArrayList<>(capturedGetStreamOffsetArgs);
        }

        public Endpoint injectTimestampToStreamOffsetErrorOnce(Throwable error) {
            timestampToStreamOffsetErrorOnce.set(error);
            return this;
        }

        public Endpoint setTimestampToStreamOffsetError(Throwable error) {
            timestampToStreamOffsetPersistentError.set(error);
            return this;
        }

        public List<String> capturedTimestampToStreamOffsetArgs() {
            return new ArrayList<>(capturedTimestampToStreamOffsetArgs);
        }

        public Endpoint withStreamOffsetPadding(String padding) {
            streamOffsetPadding.set(padding);
            return this;
        }

        public Endpoint alertOnMissingBefore(boolean enabled) {
            alertOnMissingBefore.set(enabled);
            return this;
        }

        public Endpoint writeDelayMs(long delayMs) {
            writeDelayMs.set(Math.max(0L, delayMs));
            return this;
        }

        public Endpoint withConnectionTestItems(List<TestItem> items) {
            testItems.clear();
            testItems.addAll(items);
            return this;
        }

        // ==================== 异构校验排序/类型画像与自定义查询桩 ====================

        /** 清空指定表的种子行（便于同端点复用修改数据）。 */
        public Endpoint clearBatchRows(String tableName) {
            batchRows.remove(tableName);
            return this;
        }

        /**
         * 配置默认排序行为与是否遵守下发的 {@code collateList}/{@code nullSort}。
         *
         * @param defaultSortMode  {@code "BINARY"} | {@code "CASE_INSENSITIVE"} | {@code "PG_LOCALE"}
         * @param defaultNullSort  {@code "NULLS_FIRST"} | {@code "NULLS_LAST"}
         * @param honorCollate     是否遵守 {@code TapAdvanceFilter.collateList}
         * @param honorNullSort    是否遵守 {@code SortOn.nullSort}
         */
        public Endpoint withInspectSortProfile(
                String defaultSortMode, String defaultNullSort, boolean honorCollate, boolean honorNullSort) {
            inspectProfile.put("defaultSortMode", defaultSortMode);
            inspectProfile.put("defaultNullSort", defaultNullSort);
            inspectProfile.put("honorCollate", honorCollate);
            inspectProfile.put("honorNullSort", honorNullSort);
            return this;
        }

        /** 快捷画像：模拟 MySQL 大小写不敏感默认排序（a, A, b, B）+ NULLS FIRST。 */
        public Endpoint asMysqlCaseInsensitiveProfile(boolean honorCollate) {
            return withInspectSortProfile("CASE_INSENSITIVE", "NULLS_FIRST", honorCollate, true);
        }

        /** 快捷画像：模拟 PostgreSQL 默认本地化排序 + NULLS LAST。 */
        public Endpoint asPostgresNullsLastProfile(boolean honorCollate, boolean honorNullSort) {
            return withInspectSortProfile("PG_LOCALE", "NULLS_LAST", honorCollate, honorNullSort);
        }

        /** 快捷画像：模拟 Oracle 空串转 NULL + NULLS LAST。 */
        public Endpoint asOracleEmptyAsNullProfile(boolean honorNullSort) {
            inspectProfile.put("emptyStringAsNull", Boolean.TRUE);
            return withInspectSortProfile("BINARY", "NULLS_LAST", true, honorNullSort);
        }

        /** 设置查询分批回调块大小（测试跨多批回调与 {@code firstData} 行为）。 */
        public Endpoint withQueryBatchChunkSize(int chunkSize) {
            inspectProfile.put("queryBatchChunkSize", Math.max(1, chunkSize));
            return this;
        }

        /** 注入单次查询异常（可选指定在第几批触发，0 表示首批前即抛出）。 */
        public Endpoint injectQueryErrorOnce(Throwable error, int atBatchIndex) {
            inspectProfile.put("queryErrorOnce", new AtomicReference<>(error));
            inspectProfile.put("queryErrorAtBatch", atBatchIndex);
            return this;
        }

        /** 注入单次哈希查询异常。 */
        public Endpoint injectHashErrorOnce(Throwable error) {
            inspectProfile.put("hashErrorOnce", new AtomicReference<>(error));
            return this;
        }

        /** 配置固定哈希返回值（可传 {@code null} 模拟非空表返回 null 摘要探针）。 */
        public Endpoint withFixedHash(String fixedHashValue) {
            inspectProfile.put("hashMode", "FIXED");
            if (fixedHashValue == null) {
                inspectProfile.remove("hashFixedValue");
            } else {
                inspectProfile.put("hashFixedValue", fixedHashValue);
            }
            return this;
        }

        /** 配置哈希查询不触发回调（模拟连接器漏回调）。 */
        public Endpoint withNoHashCallback() {
            inspectProfile.put("hashMode", "NO_CALLBACK");
            return this;
        }

        /** 恢复默认基于过滤后数据计算确定性 SHA-256 哈希。 */
        public Endpoint withComputedHash() {
            inspectProfile.put("hashMode", "COMPUTE");
            inspectProfile.remove("hashFixedValue");
            return this;
        }

        /** 为 {@code executeCommand} 自定义查询注册响应桩（{@code sqlKey="*"} 为通配默认）。 */
        public AtomicBoolean stubCustomQuery(
                String sqlKey,
                List<Map<String, String>> declaredColumns,
                List<List<Map<String, Object>>> batches,
                long delayMs,
                Throwable error) {
            AtomicBoolean cancelInvoked = new AtomicBoolean(false);
            Map<String, Object> stub = new LinkedHashMap<>();
            if (declaredColumns != null) {
                stub.put("columns", declaredColumns);
            }
            if (batches != null) {
                stub.put("batches", batches);
            }
            stub.put("delayMs", Math.max(0L, delayMs));
            if (error != null) {
                stub.put("error", error);
            }
            stub.put("cancelInvoked", cancelInvoked);
            customQueryStubs.put(sqlKey == null ? "*" : sqlKey.trim(), stub);
            return cancelInvoked;
        }

        /** 清空已捕获的校验请求快照。 */
        public Endpoint clearCapturedInspectCalls() {
            capturedInspectCalls.clear();
            return this;
        }

        /** 返回按调用顺序捕获的全部不可变校验请求快照。 */
        public List<Map<String, Object>> capturedInspectCalls() {
            return new ArrayList<>(capturedInspectCalls);
        }

        /** 按 PDK 方法名过滤已捕获的校验请求快照（如 {@code "queryByAdvanceFilter"}）。 */
        public List<Map<String, Object>> capturedInspectCalls(String methodName) {
            List<Map<String, Object>> out = new ArrayList<>();
            for (Map<String, Object> call : capturedInspectCalls) {
                if (methodName.equals(call.get("method"))) {
                    out.add(call);
                }
            }
            return out;
        }

        public long targetRowCount(String tableName) {
            Map<String, Map<String, Object>> m = targetState.get(tableName);
            return m == null ? 0L : m.size();
        }

        public Map<String, Object> targetRow(String tableName, Object pkValue) {
            Map<String, Map<String, Object>> m = targetState.get(tableName);
            if (m == null || pkValue == null) {
                return null;
            }
            Map<String, Object> row = m.get(String.valueOf(pkValue));
            return row == null ? null : new LinkedHashMap<>(row);
        }

        public Map<String, Map<String, Object>> targetRows(String tableName) {
            Map<String, Map<String, Object>> m = targetState.get(tableName);
            return m == null ? Collections.emptyMap() : new LinkedHashMap<>(m);
        }

        public List<TapRecordEvent> writtenRecords() {
            return new ArrayList<>(writtenRecords);
        }

        public List<TapEvent> ddlEvents() {
            return new ArrayList<>(ddlEvents);
        }

        public Set<String> createdTables() {
            return Set.copyOf(createdTables);
        }

        public Set<String> clearedTables() {
            return Set.copyOf(clearedTables);
        }

        public Set<String> droppedTables() {
            return Set.copyOf(droppedTables);
        }

        public void awaitTargetRowCount(String tableName, long expected, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(100),
                    () -> targetRowCount(tableName) == expected,
                    "Fake-PDK 目标表 " + tableName + " 行数应达到 " + expected + "，实际=" + targetRowCount(tableName));
        }

        public void awaitTargetRowValue(String tableName, Object pkValue, String field, Object expected, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(100), () -> {
                Map<String, Object> row = targetRow(tableName, pkValue);
                if (row == null) {
                    return false;
                }
                Object actual = row.get(field);
                return expected == null ? actual == null : String.valueOf(expected).equals(String.valueOf(actual));
            }, "Fake-PDK 目标表 " + tableName + " 主键 " + pkValue + " 字段 " + field + " 应收敛为 " + expected);
        }

        public void awaitDdlEventCount(int minCount, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(100),
                    () -> ddlEvents.size() >= minCount,
                    "Fake-PDK 目标收到 DDL 事件数应 >= " + minCount + "，实际=" + ddlEvents.size());
        }

        public <T extends TapEvent> List<T> ddlEventsOf(Class<T> eventClass) {
            List<T> matched = new ArrayList<>();
            for (TapEvent e : ddlEvents) {
                if (eventClass.isInstance(e)) {
                    matched.add(eventClass.cast(e));
                }
            }
            return matched;
        }

        public <T extends TapEvent> void awaitDdlEvent(Class<T> eventClass, Duration timeout) {
            ItAwait.awaitUntil(timeout, Duration.ofMillis(100),
                    () -> ddlEvents.stream().anyMatch(eventClass::isInstance),
                    "Fake-PDK 目标应收到类型为 " + eventClass.getSimpleName() + " 的 DDL 事件，实际已收=" + ddlEvents.size());
        }

        @Override
        public void close() {
            registry().remove(hubKey);
        }
    }
}
