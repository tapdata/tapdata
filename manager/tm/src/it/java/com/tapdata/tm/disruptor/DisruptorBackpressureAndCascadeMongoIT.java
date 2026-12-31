package com.tapdata.tm.disruptor;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.disruptor.constants.DisruptorTopicEnum;
import com.tapdata.tm.disruptor.handler.DisruptorExceptionHandler;
import com.tapdata.tm.disruptor.handler.UpdateRecordStatusEventHandler;
import com.tapdata.tm.disruptor.service.DisruptorService;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.task.bean.SyncTaskStatusDto;
import com.tapdata.tm.task.entity.TaskRecord;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

import static com.tapdata.tm.externalStorage.Stage8BTm09Support.COLL_SHARE_CDC_METRICS;
import static com.tapdata.tm.externalStorage.Stage8BTm09Support.shortTag;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Tag("tm-l1")
@DisplayName("TM-09.3 Disruptor 异步背压、异常隔离与级联清指标/停机联标（L1 真 Mongo）")
class DisruptorBackpressureAndCascadeMongoIT extends AbstractTmIntegrationTest {

    @Autowired
    private DisruptorService disruptorService;

    private MultiTenantAuthFixture.Identity adminId;
    private final List<String> createdTaskIds = new ArrayList<>();
    private final List<ObjectId> seededTaskObjectIds = new ArrayList<>();

    @BeforeEach
    void setUp() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("tm093d-" + shortTag());
    }

    @AfterEach
    void tearDown() {
        if (!createdTaskIds.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .deleteMany(new Document("taskId", new Document("$in", createdTaskIds)));
            mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                    .deleteMany(new Document("taskId", new Document("$in", createdTaskIds)));
            mongoTemplate.getCollection(TmTestData.COLL_ALARM_INFO)
                    .deleteMany(new Document("taskId", new Document("$in", createdTaskIds)));
            createdTaskIds.clear();
        }
        if (!seededTaskObjectIds.isEmpty()) {
            mongoTemplate.getCollection(TmTestData.COLL_TASK)
                    .deleteMany(new Document("_id", new Document("$in", seededTaskObjectIds)));
            seededTaskObjectIds.clear();
        }
    }

    @Test
    @DisplayName("TM-09.3-07 DisruptorService 超 RingBuffer(64) 容量突发交错异步背压消费零丢失")
    void tm09_3_07_shouldConsumeAllBurstEventsBeyondRingBufferWithoutLoss() {
        int pairs = 115;
        String batchTaskId = "burst-" + shortTag();
        createdTaskIds.add(batchTaskId);
        long baseTs = System.currentTimeMillis();

        for (int i = 0; i < pairs; i++) {
            TaskRecord record = new TaskRecord();
            ObjectId recordId = new ObjectId();
            record.setId(recordId);
            record.setTaskId(batchTaskId);
            record.setCreateAt(new Date(baseTs + i));
            disruptorService.sendMessage(DisruptorTopicEnum.CREATE_RECORD, record);

            SyncTaskStatusDto statusDto = new SyncTaskStatusDto();
            statusDto.setTaskId(batchTaskId);
            statusDto.setTaskName(batchTaskId);
            statusDto.setTaskRecordId(recordId.toHexString());
            statusDto.setTaskStatus(TaskDto.STATUS_RUNNING);
            statusDto.setAgentId("agent-burst");
            statusDto.setUserDetail(adminId.user());
            disruptorService.sendMessage(DisruptorTopicEnum.TASK_STATUS, statusDto);
        }

        ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(100), () -> {
            long createdCount = mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .countDocuments(new Document("taskId", batchTaskId));
            long runningCount = mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .countDocuments(new Document("taskId", batchTaskId)
                            .append("statusStack.status", TaskDto.STATUS_RUNNING));
            return createdCount == pairs && runningCount == pairs;
        }, "Disruptor 交错突发 230 条 CREATE_RECORD+TASK_STATUS 事件应全部落库且 statusStack 含 running");

        ForkJoinPool.commonPool().awaitQuiescence(5, TimeUnit.SECONDS);
        assertAll("115 条记录全部落库且按序写入 running 状态",
                () -> assertEquals(pairs, mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                        .countDocuments(new Document("taskId", batchTaskId))),
                () -> assertEquals(pairs, mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                        .countDocuments(new Document("taskId", batchTaskId)
                                .append("statusStack.status", TaskDto.STATUS_RUNNING))));
    }

    @Test
    @DisplayName("TM-09.3-08 DisruptorExceptionHandler 单条毒丸事件异常隔离不中断消费")
    void tm09_3_08_shouldIsolatePoisonEventExceptionAndContinueConsuming() {
        Logger handlerLogger = (Logger) LoggerFactory.getLogger(DisruptorExceptionHandler.class);
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        handlerLogger.addAppender(appender);
        try {
            disruptorService.sendMessage(null, "poison-payload");

            String normalTaskId = "after-poison-" + shortTag();
            createdTaskIds.add(normalTaskId);
            TaskRecord normalRecord = new TaskRecord();
            normalRecord.setId(new ObjectId());
            normalRecord.setTaskId(normalTaskId);
            disruptorService.sendMessage(DisruptorTopicEnum.CREATE_RECORD, normalRecord);

            ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                    () -> mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                            .countDocuments(new Document("taskId", normalTaskId)) == 1L,
                    "毒丸事件后正常 CREATE_RECORD 事件仍应完成消费并落库");

            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(50),
                    () -> appender.list.stream().anyMatch(e -> e.getFormattedMessage().contains("处理disruptor事件异常")),
                    "DisruptorExceptionHandler#handleEventException 应记录毒丸异常日志");
        } finally {
            handlerLogger.detachAppender(appender);
            appender.stop();
        }
    }

    @Test
    @DisplayName("TM-09.3-09 Disruptor CREATE_RECORD 级联清表指标与挖掘停机/恢复联标同步任务")
    void tm09_3_09_shouldCascadeClearMetricsOnCreateRecordAndFlagSyncTaskOnLogCollectorStatus() {
        String targetTaskId = new ObjectId().toHexString();
        String otherTaskId = new ObjectId().toHexString();
        createdTaskIds.addAll(List.of(targetTaskId, otherTaskId));

        mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS).insertMany(List.of(
                new Document("_id", new ObjectId()).append("taskId", targetTaskId).append("tableName", "t1").append("createAt", new Date()),
                new Document("_id", new ObjectId()).append("taskId", otherTaskId).append("tableName", "t2").append("createAt", new Date())));

        TaskRecord resetRecord = new TaskRecord();
        resetRecord.setId(new ObjectId());
        resetRecord.setTaskId(targetTaskId);
        disruptorService.sendMessage(DisruptorTopicEnum.CREATE_RECORD, resetRecord);

        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                () -> mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                        .countDocuments(new Document("taskId", targetTaskId)) == 0L,
                "CREATE_RECORD 应级联清空目标任务 ShareCdcTableMetrics");
        assertEquals(1L, mongoTemplate.getCollection(COLL_SHARE_CDC_METRICS)
                .countDocuments(new Document("taskId", otherTaskId)), "其他任务指标应保持完好");

        ObjectId logTaskId = new ObjectId();
        ObjectId syncTaskId = new ObjectId();
        seededTaskObjectIds.addAll(List.of(logTaskId, syncTaskId));
        String connId = new ObjectId().toHexString();
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", logTaskId)
                .append("name", seed.uniqueName("lc-alarm"))
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("restartFlag", false)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of(new Document("id", "lc-node")
                        .append("type", "logCollector")
                        .append("logCollectorConnConfigs", new Document(connId, new Document("tableNames", List.of("orders"))))))
                        .append("edges", List.of())));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", syncTaskId)
                .append("name", seed.uniqueName("sync-linked"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("shareCdcEnable", true)
                .append("shareCdcTaskId", Map.of(connId, logTaskId.toHexString()))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));

        createdTaskIds.add(logTaskId.toHexString());
        TaskRecord lcRecord = new TaskRecord();
        lcRecord.setId(new ObjectId());
        lcRecord.setTaskId(logTaskId.toHexString());
        disruptorService.sendMessage(DisruptorTopicEnum.CREATE_RECORD, lcRecord);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                () -> mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                        .countDocuments(new Document("_id", lcRecord.getId())) == 1L,
                "等待挖掘任务 TaskRecord 落库");

        sendStatusEvent(logTaskId, lcRecord.getId().toHexString(), TaskDto.STATUS_STOP);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
            Document sync = mongoTemplate.getCollection(TmTestData.COLL_TASK).find(new Document("_id", syncTaskId)).first();
            return Boolean.TRUE.equals(sync.getBoolean("shareCdcStop"))
                    && UpdateRecordStatusEventHandler.SHARE_CDC_TASK_STOP_WARNING_KEY.equals(sync.getString("shareCdcStopMessage"));
        }, "挖掘任务进入 stop(restartFlag=false) 应联标同步任务 shareCdcStop=true");

        sendStatusEvent(logTaskId, lcRecord.getId().toHexString(), TaskDto.STATUS_RUNNING);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
            Document sync = mongoTemplate.getCollection(TmTestData.COLL_TASK).find(new Document("_id", syncTaskId)).first();
            return Boolean.FALSE.equals(sync.getBoolean("shareCdcStop"))
                    && "".equals(sync.getString("shareCdcStopMessage"));
        }, "挖掘任务切回 running 应清零 shareCdcStop 与提示文案");

        sendStatusEvent(logTaskId, lcRecord.getId().toHexString(), TaskDto.STATUS_ERROR);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
            Document sync = mongoTemplate.getCollection(TmTestData.COLL_TASK).find(new Document("_id", syncTaskId)).first();
            return Boolean.TRUE.equals(sync.getBoolean("shareCdcStop"));
        }, "挖掘任务进入 error 应联标同步任务 shareCdcStop=true");

        sendStatusEvent(logTaskId, lcRecord.getId().toHexString(), TaskDto.STATUS_WAIT_RUN);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
            Document sync = mongoTemplate.getCollection(TmTestData.COLL_TASK).find(new Document("_id", syncTaskId)).first();
            return Boolean.FALSE.equals(sync.getBoolean("shareCdcStop"));
        }, "挖掘任务切回 wait_run 应清零 shareCdcStop 标记");

        mongoTemplate.getCollection(TmTestData.COLL_TASK).updateOne(
                new Document("_id", logTaskId), new Document("$set", new Document("restartFlag", true)));
        sendStatusEvent(logTaskId, lcRecord.getId().toHexString(), TaskDto.STATUS_STOP);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
            Document rec = mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .find(new Document("_id", lcRecord.getId())).first();
            List<Document> stack = rec.getList("statusStack", Document.class);
            return stack != null && stack.size() >= 5;
        }, "等待 restartFlag=true 时的 STOP 状态事件被消费");
        ForkJoinPool.commonPool().awaitQuiescence(5, TimeUnit.SECONDS);
        ItAssertions.assertRemainsTrue(Duration.ofMillis(200), Duration.ofMillis(50), () -> {
            Document sync = mongoTemplate.getCollection(TmTestData.COLL_TASK).find(new Document("_id", syncTaskId)).first();
            return !Boolean.TRUE.equals(sync.getBoolean("shareCdcStop"))
                    && "".equals(sync.getString("shareCdcStopMessage"));
        }, "restartFlag=true 停机期间 shareCdcStop 应持续保持 false 且文案为空");

        ObjectId logNoFlagId = new ObjectId();
        ObjectId syncNoFlagId = new ObjectId();
        seededTaskObjectIds.addAll(List.of(logNoFlagId, syncNoFlagId));
        String connNoFlag = new ObjectId().toHexString();
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", logNoFlagId)
                .append("name", seed.uniqueName("lc-no-flag"))
                .append("syncType", TaskDto.SYNC_TYPE_LOG_COLLECTOR)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId())
                .append("dag", new Document("nodes", List.of(new Document("id", "lc-no-flag-node")
                        .append("type", "logCollector")
                        .append("logCollectorConnConfigs", new Document(connNoFlag, new Document("tableNames", List.of("orders"))))))
                        .append("edges", List.of())));
        mongoTemplate.getCollection(TmTestData.COLL_TASK).insertOne(new Document("_id", syncNoFlagId)
                .append("name", seed.uniqueName("sync-no-flag"))
                .append("syncType", TaskDto.SYNC_TYPE_SYNC)
                .append("status", TaskDto.STATUS_RUNNING)
                .append("shareCdcEnable", true)
                .append("shareCdcTaskId", Map.of(connNoFlag, logNoFlagId.toHexString()))
                .append("is_deleted", false)
                .append("user_id", adminId.user().getUserId())
                .append("customId", adminId.user().getCustomerId()));
        createdTaskIds.add(logNoFlagId.toHexString());
        TaskRecord noFlagRecord = new TaskRecord();
        noFlagRecord.setId(new ObjectId());
        noFlagRecord.setTaskId(logNoFlagId.toHexString());
        disruptorService.sendMessage(DisruptorTopicEnum.CREATE_RECORD, noFlagRecord);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50),
                () -> mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                        .countDocuments(new Document("_id", noFlagRecord.getId())) == 1L,
                "等待缺失 restartFlag 任务的 TaskRecord 落库");
        sendStatusEvent(logNoFlagId, noFlagRecord.getId().toHexString(), TaskDto.STATUS_STOP);
        ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(50), () -> {
            Document rec = mongoTemplate.getCollection(TmTestData.COLL_TASK_RECORD)
                    .find(new Document("_id", noFlagRecord.getId())).first();
            List<Document> stack = rec.getList("statusStack", Document.class);
            return stack != null && !stack.isEmpty();
        }, "等待缺失 restartFlag 任务的 STOP 状态事件被消费");
        ForkJoinPool.commonPool().awaitQuiescence(5, TimeUnit.SECONDS);
        Document syncNoFlagAfter = mongoTemplate.getCollection(TmTestData.COLL_TASK)
                .find(new Document("_id", syncNoFlagId)).first();
        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#49/TM-DEF-121",
                "UpdateRecordStatusEventHandler#logCollectorAlarm:L120-123 判空顺序颠倒且 restartFlag 缺失时 Boolean 拆箱抛 NPE，被 CompletableFuture.runAsync 静默吞掉导致 shareCdcStop 联标失效",
                "shareCdcStop 应被置为 true",
                () -> assertTrue(Boolean.TRUE.equals(syncNoFlagAfter.getBoolean("shareCdcStop")),
                        "shareCdcStop 应被置为 true"));
    }

    private void sendStatusEvent(ObjectId taskId, String taskRecordId, String status) {
        SyncTaskStatusDto dto = new SyncTaskStatusDto();
        dto.setTaskId(taskId.toHexString());
        dto.setTaskName("lc-alarm");
        dto.setTaskRecordId(taskRecordId);
        dto.setTaskStatus(status);
        dto.setAgentId("agent-" + shortTag());
        dto.setUserDetail(adminId.user());
        disruptorService.sendMessage(DisruptorTopicEnum.TASK_STATUS, dto);
    }
}
