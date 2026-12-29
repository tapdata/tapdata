package com.tapdata.tm.task;

import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.TaskResetEventDto;
import com.tapdata.tm.it.harness.AbstractTmIntegrationTest;
import com.tapdata.tm.it.harness.MultiTenantAuthFixture;
import com.tapdata.tm.it.harness.TmTestData;
import com.tapdata.tm.schedule.TaskResetSchedule;
import com.tapdata.tm.task.service.TaskServiceImpl;
import io.tapdata.testsupport.util.ItAssertions;
import io.tapdata.testsupport.RequiresMongo;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * ENG-01.4 控制面真 MongoDB 验证：{@link TaskServiceImpl#afterRenew} / {@code resetUpdate()} 清空
 * {@code nodeCurrentEventTimestamp} 及全部历史进度/重试字段（TAP-13132），以及
 * {@link TaskResetSchedule#checkNoResponseOp()}、{@link TaskResetSchedule#resetRetry()} 与
 * {@link TaskResetSchedule#checkMoreThanResetTimes()} 全路径收口。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#114} 2 条真 MongoDB 控制面用例：
 * {@code ENG-01.4-07}、{@code ENG-01.4-08}。
 */
@RequiresMongo
@Tag("tm-l1")
@DisplayName("ENG-01.4 任务重置清零时间戳与 TaskResetSchedule 超时/重试/软删收口（MongoDB 真库）")
class TaskResetScheduleAndTimestampResetMongoIT extends AbstractTmIntegrationTest {

    private static final String COLL_TASK_RESET_LOGS = "TaskResetLogs";
    private static final String COLL_MESSAGE_QUEUE = "MessageQueue";

    @Autowired
    private TaskServiceImpl taskService;

    @Autowired
    private TaskResetSchedule taskResetSchedule;

    private MultiTenantAuthFixture.Identity adminId;
    private ObjectId srcConnId;
    private ObjectId tgtConnId;
    private final List<ObjectId> trackedTaskIds = new ArrayList<>();
    private final List<String> trackedMqReceivers = new ArrayList<>();

    @BeforeEach
    void setUpFixture() {
        seed.forceBuildProfile("DAAS");
        adminId = auth.admin("s6a-rst-" + shortTag());
        srcConnId = seed.seedConnection(seed.uniqueName("s6a-src"), "Mongodb", "mongodb-pdk-hash",
                Map.of("uri", "mongodb://127.0.0.1:27017"), adminId.user());
        tgtConnId = seed.seedConnection(seed.uniqueName("s6a-tgt"), "Mongodb", "mongodb-pdk-hash",
                Map.of("uri", "mongodb://127.0.0.1:27017"), adminId.user());
    }

    @AfterEach
    void tearDownFixture() {
        for (ObjectId tid : trackedTaskIds) {
            String hex = tid.toHexString();
            mongoTemplate.getCollection(TmTestData.COLL_TASK).deleteOne(new Document("_id", tid));
            mongoTemplate.getCollection(COLL_TASK_RESET_LOGS).deleteMany(new Document("taskId", hex));
        }
        trackedTaskIds.clear();
        for (String receiver : trackedMqReceivers) {
            mongoTemplate.getCollection(COLL_MESSAGE_QUEUE).deleteMany(new Document("receiver", receiver));
        }
        trackedMqReceivers.clear();
    }

    @Test
    @DisplayName("ENG-01.4-07 任务重置清空 nodeCurrentEventTimestamp 及全部历史进度/重试字段（TAP-13132）")
    void eng01_4_07_resetUpdateUnsetsNodeCurrentEventTimestampAndAllProgressRetryFields() throws Exception {
        String agentId = trackMqReceiver("agent-01407-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());

        ObjectId taskId = trackTask(seed.seedMigrateTask(
                seed.uniqueName("eng01407-ts"), TaskDto.STATUS_STOP,
                srcConnId, tgtConnId, List.of("orders"), adminId.user()));

        Document taskDoc = seed.findTaskDoc(taskId);
        List<Document> nodes = taskDoc.get("dag", Document.class).getList("nodes", Document.class);
        String srcNodeId = nodes.get(0).getString("id");
        long staleTs = System.currentTimeMillis() - 600_000L;

        // 预置全部需被 TaskServiceImpl#resetUpdate() $unset 清除的历史进度、时间戳与重试字段
        mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(taskId)),
                new Update()
                        .set("nodeCurrentEventTimestamp", Map.of(srcNodeId, staleTs))
                        .set("snapshotDoneAt", staleTs)
                        .set("currentEventTimestamp", staleTs)
                        .set("startTime", new Date(staleTs))
                        .set("stopTime", new Date(staleTs + 1000L))
                        .set("functionRetryEx", "SimulatedTransientException")
                        .set("taskRetryStatus", "running")
                        .set("functionRetryStatus", "running")
                        .set("attrs.syncProgress", Map.of(srcNodeId + ",tgt", "{\"syncStage\":\"CDC\"}"))
                        .set("attrs.milestone", Map.of("SNAPSHOT", Map.of("status", "FINISH"))),
                TmTestData.COLL_TASK);

        // 发起 renew 进入 renewing
        taskService.renew(taskId, adminId.user());
        assertEquals(TaskDto.STATUS_RENEWING, seed.findTaskDoc(taskId).getString("status"));

        // 模拟 Engine 经 TaskCleanerReporterImplV1#addEvent 上报 TASK_SUCCEED 至 TaskResetLogs 触发 afterRenew -> resetUpdate()
        postTaskResetLog(taskId.toHexString(), TaskResetEventDto.ResetStatusEnum.TASK_SUCCEED);

        // 旁路直查真 MongoDB Task 文档验证所有进度与重试字段全部被 $unset 清除
        Document afterReset = seed.findTaskDoc(taskId);
        Document attrsAfter = afterReset.get("attrs", Document.class);
        assertAll("TAP-13132: resetUpdate() 必须 $unset 清零全部历史时间戳、进度与重试字段",
                () -> assertEquals(TaskDto.STATUS_WAIT_START, afterReset.getString("status")),
                () -> assertFalse(afterReset.containsKey("nodeCurrentEventTimestamp"), "nodeCurrentEventTimestamp 必须被 $unset"),
                () -> assertFalse(afterReset.containsKey("snapshotDoneAt"), "snapshotDoneAt 必须被 $unset"),
                () -> assertFalse(afterReset.containsKey("currentEventTimestamp"), "currentEventTimestamp 必须被 $unset"),
                () -> assertFalse(afterReset.containsKey("startTime"), "startTime 必须被 $unset"),
                () -> assertFalse(afterReset.containsKey("stopTime"), "stopTime 必须被 $unset"),
                () -> assertFalse(afterReset.containsKey("functionRetryEx"), "functionRetryEx 必须被 $unset"),
                () -> assertFalse(afterReset.containsKey("taskRetryStatus"), "taskRetryStatus 必须被 $unset"),
                () -> assertFalse(afterReset.containsKey("functionRetryStatus"), "functionRetryStatus 必须被 $unset"),
                () -> assertNull(afterReset.get("nodeCurrentEventTimestamp")),
                () -> assertFalse(attrsAfter != null && attrsAfter.containsKey("syncProgress"), "syncProgress 必须清除"),
                () -> assertFalse(attrsAfter != null && attrsAfter.containsKey("milestone"), "milestone 必须清除")
        );
    }

    @Test
    @DisplayName("ENG-01.4-08 TaskResetSchedule 巡检无响应超时、TASK_FAILED 重试与删除超限软删收口")
    void eng01_4_08_taskResetScheduleHandlesOvertimeTaskFailedRetryAndMaxResetSoftDelete() throws Exception {
        String agentId = trackMqReceiver("agent-01408-" + shortTag());
        seed.seedOnlineWorker(agentId, adminId.user());
        Integer origTimeout = (Integer) ReflectionTestUtils.getField(taskResetSchedule, "timeoutInterval");
        Integer origResetAllTimes = (Integer) ReflectionTestUtils.getField(taskResetSchedule, "resetAllTimes");

        try {
            ReflectionTestUtils.setField(taskResetSchedule, "timeoutInterval", 5);
            ReflectionTestUtils.setField(taskResetSchedule, "resetAllTimes", 3);

            // (1) 仅有 START 日志且距今超过 timeoutInterval → checkNoResponseOp 驱动 DataFlowEvent.OVERTIME
            ObjectId overtimeRenewId = trackTask(seed.seedMigrateTask(
                    seed.uniqueName("eng01408-ot-renew"), TaskDto.STATUS_RENEWING,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            seedResetLogDirectly(overtimeRenewId.toHexString(), TaskResetEventDto.ResetStatusEnum.START,
                    new Date(System.currentTimeMillis() - Duration.ofSeconds(30).toMillis()));

            ObjectId overtimeDelId = trackTask(seed.seedMigrateTask(
                    seed.uniqueName("eng01408-ot-del"), TaskDto.STATUS_DELETING,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            seedResetLogDirectly(overtimeDelId.toHexString(), TaskResetEventDto.ResetStatusEnum.START,
                    new Date(System.currentTimeMillis() - Duration.ofSeconds(30).toMillis()));

            // (2) 含 TASK_FAILED 日志 → checkNoResponseOp 驱动 RENEW_DEL_FAILED 进入 renew_failed / delete_failed
            ObjectId failedRenewId = trackTask(seed.seedMigrateTask(
                    seed.uniqueName("eng01408-fail-renew"), TaskDto.STATUS_RENEWING,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            seedResetLogDirectly(failedRenewId.toHexString(), TaskResetEventDto.ResetStatusEnum.START, new Date());
            seedResetLogDirectly(failedRenewId.toHexString(), TaskResetEventDto.ResetStatusEnum.TASK_FAILED, new Date());

            ObjectId failedDelId = trackTask(seed.seedMigrateTask(
                    seed.uniqueName("eng01408-fail-del"), TaskDto.STATUS_DELETING,
                    srcConnId, tgtConnId, List.of("t1"), adminId.user()));
            seedResetLogDirectly(failedDelId.toHexString(), TaskResetEventDto.ResetStatusEnum.START, new Date());
            seedResetLogDirectly(failedDelId.toHexString(), TaskResetEventDto.ResetStatusEnum.TASK_FAILED, new Date());

            taskResetSchedule.checkNoResponseOp();

            assertEquals(TaskDto.STATUS_RENEW_FAILED, seed.findTaskDoc(overtimeRenewId).getString("status"),
                    "renewing 仅有超时 START 日志必须经 OVERTIME 进入 renew_failed");
            assertEquals(TaskDto.STATUS_DELETE_FAILED, seed.findTaskDoc(overtimeDelId).getString("status"),
                    "deleting 仅有超时 START 日志必须经 OVERTIME 进入 delete_failed");
            assertEquals(TaskDto.STATUS_RENEW_FAILED, seed.findTaskDoc(failedRenewId).getString("status"),
                    "renewing 含 TASK_FAILED 必须进入 renew_failed");
            assertEquals(TaskDto.STATUS_DELETE_FAILED, seed.findTaskDoc(failedDelId).getString("status"),
                    "deleting 含 TASK_FAILED 必须进入 delete_failed");

            // (3) resetRetry() 对 resetTimes < 3 的失败任务递增 resetTimes 并重新触发 renew / remove
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(failedRenewId)),
                    new Update().set("resetTimes", 1), TmTestData.COLL_TASK);
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(failedDelId)),
                    new Update().set("resetTimes", 1), TmTestData.COLL_TASK);
            // 暂将其他失败任务标记 resetTimes=3 以聚焦断言
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(overtimeRenewId)),
                    new Update().set("resetTimes", 3), TmTestData.COLL_TASK);
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(overtimeDelId)),
                    new Update().set("resetTimes", 3), TmTestData.COLL_TASK);

            taskResetSchedule.resetRetry();

            Document retriedRenew = seed.findTaskDoc(failedRenewId);
            Document retriedDel = seed.findTaskDoc(failedDelId);
            assertEquals(2, retriedRenew.getInteger("resetTimes"), "renew_failed 重试必须递增 resetTimes");
            assertEquals(TaskDto.STATUS_RENEWING, retriedRenew.getString("status"), "resetRetry 必须重新触发 renew 进入 renewing");
            assertEquals(1, seed.findMessageQueueDocs(agentId).size(), "renew_failed 重试必须下发 1 条 OP_TYPE_RENEW MQ");
            assertEquals(2, retriedDel.getInteger("resetTimes"), "delete_failed 重试必须递增 resetTimes");

            // 锁住真实生产缺陷 ENG-DEF-TBD-6A-10：
            // TaskResetSchedule#resetRetry:L222 对 delete_failed 调用 taskService.remove(id, user)，
            // 进而触发 stateMachineService.executeAboutTask(taskDto, DataFlowEvent.DELETE, user)（TaskServiceImpl:L1741），
            // 但 TaskStateMachineConfig:L101-108 仅配置了 RENEW_FAILED -> RENEW/DELETE，完全漏配 DELETE_FAILED 的任何出边（包括 DELETE -> DELETING），
            // 导致每次删除重试均抛出 "Failed to change status from delete_failed,transition does not exist" 并被 resetRetry catch 吞掉，
            // 从未进入 deleting 也未向引擎补发删除 MQ，空转 resetAllTimes 次后直接被强置软删遗留孤儿复制槽/外存。
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#114/ENG-DEF-TBD-6A-10",
                    "TaskStateMachineConfig:L101-108 漏配 DELETE_FAILED --(DELETE)--> DELETING 迁移边，致 TaskResetSchedule#resetRetry 对 delete_failed 调用 taskService.remove 必定失败被吞、无法补发删除 MQ",
                    "expected: <deleting> but was: <delete_failed>",
                    () -> assertEquals(TaskDto.STATUS_DELETING, retriedDel.getString("status"),
                            "resetRetry 对 delete_failed 重新触发 remove 必须进入 deleting"));
            assertEquals(1, seed.findMessageQueueDocs(agentId).size(),
                    "缺陷现状实证：delete_failed 重试被状态机拒绝，未向引擎补发删除 MQ（仍仅有 renew_failed 的 1 条 MQ）");

            // (4) delete_failed 达到 resetTimes >= 3 且无待重试任务时，由 resetRetry() 调用 checkMoreThanResetTimes() 置 is_deleted=true 收口
            // 先将因 ENG-DEF-TBD-6A-10 仍滞留 delete_failed (resetTimes=2 < 3) 的 failedDelId 移出待重试集合，以隔离验证超限任务收口
            mongoTemplate.updateFirst(Query.query(Criteria.where("_id").is(failedDelId)),
                    new Update().set("status", TaskDto.STATUS_STOP), TmTestData.COLL_TASK);

            taskResetSchedule.resetRetry();

            Document softDeletedDoc = seed.findTaskDoc(overtimeDelId);
            Document nonDeletedRenewDoc = seed.findTaskDoc(overtimeRenewId);
            assertTrue(Boolean.TRUE.equals(softDeletedDoc.getBoolean("is_deleted")),
                    "delete_failed 任务达到 resetTimes>=3 后 checkMoreThanResetTimes() 必须置 is_deleted=true 收口，严禁永久滞留");
            assertFalse(Boolean.TRUE.equals(nonDeletedRenewDoc.getBoolean("is_deleted")),
                    "renew_failed 超限任务不得被 checkMoreThanResetTimes() 误软删");
        } finally {
            if (origTimeout != null) {
                ReflectionTestUtils.setField(taskResetSchedule, "timeoutInterval", origTimeout);
            }
            if (origResetAllTimes != null) {
                ReflectionTestUtils.setField(taskResetSchedule, "resetAllTimes", origResetAllTimes);
            }
        }
    }

    private void postTaskResetLog(String taskId, TaskResetEventDto.ResetStatusEnum statusEnum) throws Exception {
        String payload = "{\"taskId\":\"" + taskId + "\",\"status\":\"" + statusEnum.name()
                + "\",\"describe\":\"task_reset_end\",\"level\":\"INFO\",\"totalEvent\":2,\"succeedEvent\":2,\"failedEvent\":0}";
        mockMvc.perform(asUser(post("/api/TaskResetLogs")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload), adminId.user()))
                .andExpect(status().isOk());
    }

    private void seedResetLogDirectly(String taskId, TaskResetEventDto.ResetStatusEnum statusEnum, Date time) {
        mongoTemplate.getCollection(COLL_TASK_RESET_LOGS).insertOne(new Document()
                .append("taskId", taskId)
                .append("status", statusEnum.name())
                .append("describe", statusEnum == TaskResetEventDto.ResetStatusEnum.START ? "task_reset_start" : "task_reset_end")
                .append("level", "INFO")
                .append("time", time));
    }

    private ObjectId trackTask(ObjectId id) {
        trackedTaskIds.add(id);
        return id;
    }

    private String trackMqReceiver(String receiver) {
        trackedMqReceivers.add(receiver);
        return receiver;
    }

    private static String shortTag() {
        return UUID.randomUUID().toString().replace("-", "").substring(0, 6);
    }
}
