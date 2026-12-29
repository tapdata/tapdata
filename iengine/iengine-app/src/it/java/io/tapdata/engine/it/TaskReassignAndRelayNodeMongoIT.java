package io.tapdata.engine.it;

import com.hazelcast.jet.core.Processor;
import com.tapdata.constant.ConnectorConstant;
import com.tapdata.entity.Connections;
import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.mongo.HttpClientMongoOperator;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.flow.engine.V2.monitor.impl.TaskPingTimeMonitor;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastPdkSourceAndTargetTableNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourcePdkDataNode;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.flow.engine.V2.schedule.TapdataTaskScheduler;
import io.tapdata.flow.engine.V2.task.TaskClient;
import io.tapdata.flow.engine.V2.task.TerminalMode;
import io.tapdata.flow.engine.V2.util.ConsumerImpl;
import io.tapdata.flow.engine.V2.util.SupplierImpl;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.testsupport.ItAwait;
import io.tapdata.testsupport.LogCapture;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.RequiresConnector;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.data.mongodb.core.query.Criteria.where;

/**
 * ENG-01.5 TM 改派新引擎静默自停防双跑（红线 #12）、心跳瞬断重试/超时边界、{@code taskRecordId}/错误态失配、
 * 双参 {@code remove(taskId, taskClient)} 防误杀新 run、{@code taskLock} 冲突延后不阻塞调度线程，
 * 以及中继表节点（{@link HazelcastPdkSourceAndTargetTableNode}）协同与并发/中断回归（MongoDB 副本集真库）。
 *
 * <p>覆盖 {@code tapdata/tapdata-baseit#115} 8 条 MongoDB 用例：
 * {@code ENG-01-08}、{@code ENG-01.5-03} ~ {@code ENG-01.5-09}。
 */
@RequiresMongo
@RequiresConnector("mongodb")
@Tag(ItTags.ENGINE_L1)
@Tag(ItTags.CARRIER_MONGO)
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-01.5 TM 改派静默自停、防误杀新 run 与中继表节点协同（MongoDB 真库）")
class TaskReassignAndRelayNodeMongoIT {

    private static EngineFeatureHarness harness;

    @BeforeAll
    static void setUpHarness() throws Exception {
        harness = EngineFeatureHarness.openWithoutDbForge();
    }

    @AfterAll
    static void tearDownHarness() {
        if (harness != null) {
            harness.close();
        }
    }

    @Test
    @DisplayName("ENG-01-08 D1.7 运行中被 TM 改派新引擎时静默自停且不覆写 TM 归属（红线 #12）")
    void eng01_08_silentStopWhenReassignedByTmPreservesNewAgentOwnership() {
        EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("reassign_d17");
        String coll = pair.table();
        pair.sourceMongo().collection(coll).insertOne(new Document("_id", 1).append("name", "seed_reassign"));

        TaskDto task = TaskDtoBuilder.buildMigrateTask(
                harness.newObjectIdHex(), "it-eng01-08-reassign",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(coll));
        String taskId = harness.prepareAndStartCdc(pair, task, Stage6ALifecycleSupport.mongoIntPkFields());
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);

        AtomicInteger stoppedApiHits = new AtomicInteger(0);
        try {
            EngineFeatureHarness.awaitMongoCount(pair.targetMongo(), coll, 1L, Duration.ofSeconds(45));
            harness.tm().registerCustomEndpoint("POST", "Task/stopped/" + taskId, (m, r, q, body) -> {
                stoppedApiHits.incrementAndGet();
                return "{\"code\":\"ok\",\"data\":{}}".getBytes(StandardCharsets.UTF_8);
            });

            String newAgentId = "agent-peer-takeover";
            String newRecordId = "rec-takeover-" + taskId.substring(16);
            harness.tm().atomicReassignTask(taskId, newAgentId, newRecordId);
            // 模拟新引擎已认领并处于 running 态
            harness.tm().updateField(ConnectorConstant.TASK_COLLECTION, taskId, "status", TaskDto.STATUS_RUNNING);

            // 等待本引擎通过心跳/扫描感知改派并静默自停释放本地 TaskClient
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> !scheduler.getTaskClientMap().containsKey(taskId),
                    "被 TM 改派新引擎后本引擎必须静默自停并释放 TaskClient");

            // 红线 #12：持续观察 2s 确认未调用 Task/stopped 且 TM 保持 running + 新 agentId
            ItAssertions.assertRemainsTrue(Duration.ofSeconds(2), Duration.ofMillis(200), () -> {
                Map<String, Object> doc = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
                return stoppedApiHits.get() == 0
                        && doc != null
                        && TaskDto.STATUS_RUNNING.equals(doc.get("status"))
                        && newAgentId.equals(doc.get("agentId"))
                        && newRecordId.equals(doc.get("taskRecordId"));
            }, "红线 #12：静默自停绝不得调用 TM Task/stopped 或覆写新引擎归属");
        } finally {
            harness.tm().clearCustomEndpoints();
            harness.tm().updateField(ConnectorConstant.TASK_COLLECTION, taskId, "status", TaskDto.STATUS_STOP);
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.5-03 DAAS 模式下 TM 瞬断（<=jobHeartTimeout）心跳重试保活与超时后 INTERNAL_STOP 边界")
    void eng01_5_03_daasTransientHttpFailureRetriesWithinWindowAndStopsAfterTimeout() throws Exception {
        HttpClientMongoOperator httpOp = Stage6ALifecycleSupport.newFastFailHttpOperator(harness);
        String taskId = harness.newObjectIdHex();
        String agentId = harness.runtime().getInstanceNo();

        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("_id", taskId);
        doc.put("name", "it-eng015-03-heart-window");
        doc.put("status", TaskDto.STATUS_RUNNING);
        doc.put("agentId", agentId);
        doc.put("taskRecordId", "rec-03");
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, doc);

        // 缩短 jobHeartTimeout 至 1500ms（finally 必还原 60000ms）
        updateSetting("jobHeartTimeout", "1500");
        TaskDto localTask = new TaskDto();
        localTask.setId(new ObjectId(taskId));
        localTask.setName("it-eng015-03-heart-window");
        localTask.setAgentId(agentId);
        localTask.setTaskRecordId("rec-03");

        AtomicBoolean stopped = new AtomicBoolean(false);
        AtomicReference<TerminalMode> terminalRef = new AtomicReference<>();
        TaskPingTimeMonitor monitor = new TaskPingTimeMonitor(
                localTask,
                httpOp,
                new SupplierImpl<>(() -> {
                    stopped.set(true);
                    return true;
                }),
                new ConsumerImpl<>(terminalRef::set));

        Query query = new Query(where("_id").is(localTask.getId())
                .and("status").nin(TaskDto.STATUS_ERROR, TaskDto.STATUS_SCHEDULE_FAILED)
                .and("agentId").is(agentId)
                .and("taskRecordId").is("rec-03"));
        Update update = new Update().set("pingTime", System.currentTimeMillis());

        try (LogCapture logs = LogCapture.start(TaskPingTimeMonitor.class)) {
            // 1. 首次健康 ping 建立 latestSuccessPingTime
            monitor.taskPingTimeUseHttp(query, update);
            long firstSuccessTs = (long) ReflectionTestUtils.getField(monitor, "latestSuccessPingTime");
            assertTrue(firstSuccessTs > 0L);

            // 2. 瞬断（<=1500ms）：记录 ping_failed_retry 且任务存活
            harness.tm().injectHttpFault("Task/update", 500, 1);
            monitor.taskPingTimeUseHttp(query, update);
            harness.tm().clearHttpFaults();

            assertTrue(logs.contains("WARN", "TaskHA event=ping_failed_retry"), "窗口内异常应记录 ping_failed_retry");
            assertFalse(stopped.get(), "窗口内瞬断绝不得自停");

            // 3. 恢复连通后刷新 latestSuccessPingTime
            ReflectionTestUtils.setField(monitor, "latestSuccessPingTime", firstSuccessTs - 500L);
            monitor.taskPingTimeUseHttp(query, update);
            long refreshedTs = (long) ReflectionTestUtils.getField(monitor, "latestSuccessPingTime");
            assertTrue(refreshedTs >= firstSuccessTs, "恢复后必须刷新 latestSuccessPingTime");

            // 4. 异常持续超 jobHeartTimeout（回拨 latestSuccessPingTime 模拟已持续 2500ms > 1500ms）→ giveup + INTERNAL_STOP
            ReflectionTestUtils.setField(monitor, "latestSuccessPingTime", System.currentTimeMillis() - 2500L);
            harness.tm().injectHttpFault("Task/update", 500, 1);
            monitor.taskPingTimeUseHttp(query, update);
            harness.tm().clearHttpFaults();

            assertTrue(logs.contains("WARN", "TaskHA event=ping_failed_giveup"), "超窗异常必须记录 ping_failed_giveup");
            assertEquals(TerminalMode.INTERNAL_STOP, terminalRef.get());
            assertTrue(stopped.get(), "超窗异常必须触发本地自停");
            assertEquals(TaskDto.STATUS_RUNNING, harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId).get("status"),
                    "心跳超窗本地自停不得覆写 TM status");
        } finally {
            monitor.close();
            harness.tm().clearHttpFaults();
            updateSetting("jobHeartTimeout", "60000");
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.5-04 taskRecordId 变更或 TM 状态落入 error/schedule_failed 时心跳查询失配静默自停")
    void eng01_5_04_taskRecordIdOrErrorStatusMismatchTriggersSilentSelfStop() throws Exception {
        HttpClientMongoOperator httpOp = (HttpClientMongoOperator) harness.runtime().getBean(com.tapdata.mongo.ClientMongoOperator.class);
        String agentId = harness.runtime().getInstanceNo();

        // 覆盖 3 种 agentId 保持不变但条件失配场景：新 taskRecordId、status=error、status=schedule_failed
        List<Map<String, String>> cases = List.of(
                Map.of("label", "new_record_id", "tmStatus", TaskDto.STATUS_RUNNING, "tmRecordId", "rec-new-run"),
                Map.of("label", "status_error", "tmStatus", TaskDto.STATUS_ERROR, "tmRecordId", "rec-local"),
                Map.of("label", "status_schedule_failed", "tmStatus", TaskDto.STATUS_SCHEDULE_FAILED, "tmRecordId", "rec-local")
        );

        for (Map<String, String> c : cases) {
            String taskId = harness.newObjectIdHex();
            Map<String, Object> tmDoc = new LinkedHashMap<>();
            tmDoc.put("_id", taskId);
            tmDoc.put("name", "it-eng015-04-" + c.get("label"));
            tmDoc.put("status", c.get("tmStatus"));
            tmDoc.put("agentId", agentId);
            tmDoc.put("taskRecordId", c.get("tmRecordId"));
            harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, tmDoc);

            TaskDto localTask = new TaskDto();
            localTask.setId(new ObjectId(taskId));
            localTask.setName("it-eng015-04-" + c.get("label"));
            localTask.setAgentId(agentId);
            localTask.setTaskRecordId("rec-local");

            AtomicBoolean stopped = new AtomicBoolean(false);
            AtomicReference<TerminalMode> mode = new AtomicReference<>();
            TaskPingTimeMonitor monitor = new TaskPingTimeMonitor(
                    localTask, httpOp,
                    new SupplierImpl<>(() -> {
                        stopped.set(true);
                        return true;
                    }),
                    new ConsumerImpl<>(mode::set));

            try {
                monitor.start();
                ItAwait.awaitUntil(Duration.ofSeconds(10), Duration.ofMillis(100),
                        () -> stopped.get() && mode.get() == TerminalMode.INTERNAL_STOP,
                        "场景 " + c.get("label") + " 必须因心跳查询失配返回 modifiedCount=0 触发静默自停");

                // TM 上新 taskRecordId 或错误终态不被干扰覆写
                Map<String, Object> docAfter = harness.tm().findById(ConnectorConstant.TASK_COLLECTION, taskId);
                assertEquals(c.get("tmStatus"), docAfter.get("status"));
                assertEquals(c.get("tmRecordId"), docAfter.get("taskRecordId"));
                assertEquals(agentId, docAfter.get("agentId"));
            } finally {
                monitor.close();
                harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
            }
        }
    }

    @Test
    @DisplayName("ENG-01.5-05 改派扫描双参 remove(taskId, taskClient) 防误杀并发替换的新 run")
    void eng01_5_05_scanRescheduledTasksTwoArgRemoveProtectsReplacedNewRun() throws Exception {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        String taskId = harness.newObjectIdHex();
        TaskDto oldDto = new TaskDto();
        oldDto.setId(new ObjectId(taskId));
        oldDto.setName("it-eng015-05-cas-remove");

        TaskDto newDto = new TaskDto();
        newDto.setId(new ObjectId(taskId));
        newDto.setName("it-eng015-05-cas-remove-new");

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> oldClient = mock(TaskClient.class);
        when(oldClient.getTask()).thenReturn(oldDto);
        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> newClient = mock(TaskClient.class);
        when(newClient.getTask()).thenReturn(newDto);

        // TM 端将任务标记为改派给另一引擎，并在引擎执行 GET Task 校验期间并发替换 taskClientMap 为 newClient
        Map<String, Object> tmDoc = new LinkedHashMap<>();
        tmDoc.put("_id", taskId);
        tmDoc.put("name", oldDto.getName());
        tmDoc.put("status", TaskDto.STATUS_RUNNING);
        tmDoc.put("agentId", "other-agent-05");
        harness.tm().upsert(ConnectorConstant.TASK_COLLECTION, tmDoc);

        AtomicBoolean swapped = new AtomicBoolean(false);
        harness.tm().registerCustomEndpoint("GET", "Task", (m, r, q, body) -> {
            if (String.valueOf(q).contains(taskId) && swapped.compareAndSet(false, true)) {
                scheduler.getTaskClientMap().put(taskId, newClient);
            }
            String json = "{\"code\":\"ok\",\"data\":[{\"_id\":\"" + taskId
                    + "\",\"status\":\"running\",\"agentId\":\"other-agent-05\"}]}";
            return json.getBytes(StandardCharsets.UTF_8);
        });

        @SuppressWarnings("unchecked")
        Map<String, TaskClient<TaskDto>> internalStopMap =
                (Map<String, TaskClient<TaskDto>>) ReflectionTestUtils.getField(scheduler, "internalStopTaskClientMap");
        assertNotNull(internalStopMap);

        scheduler.getTaskClientMap().put(taskId, oldClient);
        try (LogCapture logs = LogCapture.start(TapdataTaskScheduler.class)) {
            ReflectionTestUtils.invokeMethod(scheduler, "scanAndInternalStopRescheduledTasks");

            assertTrue(swapped.get(), "自定义端点应在 isTaskRescheduledToAnotherAgent 查询期间并发替换 newClient");
            assertTrue(logs.contains("INFO", "skip_internal_stop_rescheduled_task")
                            && logs.contains("INFO", "reason=task_client_removed_or_replaced"),
                    "双参 remove 失败必须记录 skip_internal_stop_rescheduled_task 与 reason=task_client_removed_or_replaced");
            assertEquals(newClient, scheduler.getTaskClientMap().get(taskId),
                    "新 run 的 newClient 必须完好留在 taskClientMap 中，严禁被误删");
            assertFalse(internalStopMap.containsKey(taskId),
                    "新 run 绝不得被放入 internalStopTaskClientMap");
        } finally {
            harness.tm().clearCustomEndpoints();
            scheduler.getTaskClientMap().remove(taskId);
            internalStopMap.remove(taskId);
            harness.tm().deleteById(ConnectorConstant.TASK_COLLECTION, taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.5-06 internalStopTask 遇 taskLock 冲突留待下轮重试且不阻塞单线程 taskControlScheduler")
    void eng01_5_06_internalStopDefersOnTaskLockContentionAndDoesNotBlockControlScheduler() throws Exception {
        TapdataTaskScheduler scheduler = harness.runtime().getBean(TapdataTaskScheduler.class);
        String taskId = harness.newObjectIdHex();
        TaskDto dto = new TaskDto();
        dto.setId(new ObjectId(taskId));
        dto.setName("it-eng015-06-lock-defer");

        @SuppressWarnings("unchecked")
        TaskClient<TaskDto> stoppedClient = mock(TaskClient.class);
        when(stoppedClient.getTask()).thenReturn(dto);
        when(stoppedClient.stop()).thenReturn(true);

        @SuppressWarnings("unchecked")
        Map<String, TaskClient<TaskDto>> internalStopMap =
                (Map<String, TaskClient<TaskDto>>) ReflectionTestUtils.getField(scheduler, "internalStopTaskClientMap");
        Object taskLockObj = ReflectionTestUtils.getField(scheduler, "taskLock");
        assertNotNull(internalStopMap);
        assertNotNull(taskLockObj);

        CountDownLatch lockAcquired = new CountDownLatch(1);
        CountDownLatch releaseLock = new CountDownLatch(1);
        ExecutorService lockHolder = Executors.newSingleThreadExecutor();
        internalStopMap.put(taskId, stoppedClient);

        try (LogCapture logs = LogCapture.start(TapdataTaskScheduler.class)) {
            // 在独立线程中占住同一 taskId 的 taskLock 超过 1s
            CompletableFuture<Void> holderFuture = CompletableFuture.runAsync(() -> {
                try {
                    ReflectionTestUtils.invokeMethod(taskLockObj, "run", taskId, (Runnable) () -> {
                        lockAcquired.countDown();
                        try {
                            releaseLock.await(10, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    });
                } catch (Exception ignored) {
                }
            }, lockHolder);
            assertTrue(lockAcquired.await(5, TimeUnit.SECONDS), "测试线程应成功占住 taskLock");

            // 第 1 轮调用 internalStopTask：拿不到锁（1s 超时）打 warn 并保留在 map 中等待下轮重试
            ReflectionTestUtils.invokeMethod(scheduler, "internalStopTask");
            assertTrue(logs.contains("WARN", "failed because of task lock, will retry later"),
                    "遇 taskLock 冲突必须记录 failed because of task lock, will retry later");
            assertTrue(internalStopMap.containsKey(taskId),
                    "本轮未拿到 taskLock 的条目必须保留至下轮重试");

            // 验证单线程 taskControlScheduler 仍正常推进另一健康 MongoDB 任务的启动
            EngineFeatureHarness.DbPair pair = harness.mongoToMongoWithGate("lock_nonblock");
            pair.sourceMongo().collection(pair.table()).insertOne(new Document("_id", 1).append("name", "alive"));
            TaskDto healthyTask = TaskDtoBuilder.buildFullSyncTask(
                    harness.newObjectIdHex(), "it-eng015-06-healthy",
                    pair.sourceSpec().id, pair.targetSpec().id, List.of(pair.table()));
            TaskFixture.prepareCustom(harness.runtime(), healthyTask,
                    List.of(pair.sourceSpec(), pair.targetSpec()),
                    Map.of(TaskDtoBuilder.SOURCE_NODE_ID, List.of(
                            TaskFixture.TableModelSpec.table(pair.table(), Stage6ALifecycleSupport.mongoIntPkFields()))));
            String healthyId = harness.runtime().submitTask(healthyTask);
            harness.trackTask(healthyId);
            harness.runtime().awaitTaskStatus(healthyId, 60, TaskDto.STATUS_COMPLETE);
            assertEquals(1L, pair.targetMongo().count(pair.table()), "单线程控制调度器未被阻塞，其他任务正常推进完成");

            // 释放锁后第 2 轮调用 internalStopTask：成功清理并从 internalStopTaskClientMap 移除
            releaseLock.countDown();
            holderFuture.get(5, TimeUnit.SECONDS);
            ReflectionTestUtils.invokeMethod(scheduler, "internalStopTask");
            assertFalse(internalStopMap.containsKey(taskId), "释放 taskLock 后下一轮 internalStopTask 必须完成清理并移除条目");
        } finally {
            releaseLock.countDown();
            lockHolder.shutdownNow();
            internalStopMap.remove(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.5-07 中继表节点首启须待前段全量完成再启动后段源读（A -> Relay B -> C 真 MongoDB）")
    void eng01_5_07_relayTableNodeStartsSourceOnlyAfterFrontPipelineInitialSyncCompletes() {
        // 构建物理隔离的 3 副本集库 A(源) -> B(中继表) -> C(目标)
        MongoTestGate.IsolatedMongoDatabase dbA = MongoTestGate.openReplicaSetDatabase("relay_a");
        MongoTestGate.IsolatedMongoDatabase dbB = MongoTestGate.openReplicaSetDatabase("relay_b");
        MongoTestGate.IsolatedMongoDatabase dbC = MongoTestGate.openReplicaSetDatabase("relay_c");
        harness.onClose(dbA::close);
        harness.onClose(dbB::close);
        harness.onClose(dbC::close);

        String uriA = MongoTestGate.withDatabase(dbA.uri(), dbA.databaseName());
        String uriB = MongoTestGate.withDatabase(dbB.uri(), dbB.databaseName());
        String uriC = MongoTestGate.withDatabase(dbC.uri(), dbC.databaseName());
        DirectDbVerifiers.DirectMongoVerifier mongoA = DirectDbVerifiers.mongo(uriA, dbA.databaseName());
        DirectDbVerifiers.DirectMongoVerifier mongoB = DirectDbVerifiers.mongo(uriB, dbB.databaseName());
        DirectDbVerifiers.DirectMongoVerifier mongoC = DirectDbVerifiers.mongo(uriC, dbC.databaseName());
        harness.onClose(mongoA::close);
        harness.onClose(mongoB::close);
        harness.onClose(mongoC::close);

        String coll = harness.uniqueTable("relay");
        mongoA.collection(coll).insertMany(List.of(
                new Document("_id", 1).append("name", "relay_1"),
                new Document("_id", 2).append("name", "relay_2")));

        TaskFixture.ConnSpec specA = TaskFixture.ConnSpec.mongodbUri(harness.newObjectIdHex(), uriA, dbA.databaseName()).name("src-A");
        TaskFixture.ConnSpec specB = TaskFixture.ConnSpec.mongodbUri(harness.newObjectIdHex(), uriB, dbB.databaseName()).name("relay-B");
        TaskFixture.ConnSpec specC = TaskFixture.ConnSpec.mongodbUri(harness.newObjectIdHex(), uriC, dbC.databaseName()).name("tgt-C");

        // --- 对照 1：TYPE_INITIAL_SYNC 中继表 A -> B -> C（initSourceInitialCounter 正常初始化）---
        String fullTaskId = harness.newObjectIdHex();
        String fullColl = coll + "_full";
        mongoA.collection(fullColl).insertMany(List.of(
                new Document("_id", 1).append("name", "relay_full_1"),
                new Document("_id", 2).append("name", "relay_full_2")));

        TableNode fA = tableNode("fn-src-a", "srcA", specA.id, fullColl);
        TableNode fB = tableNode("fn-relay-b", "relayB", specB.id, fullColl);
        TableNode fC = tableNode("fn-tgt-c", "tgtC", specC.id, fullColl);
        TaskDto fullTask = new TaskDto();
        fullTask.setId(new ObjectId(fullTaskId));
        fullTask.setName("it-eng015-07-relay-full-ctrl");
        fullTask.setType(TaskDto.TYPE_INITIAL_SYNC);
        fullTask.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        fullTask.setShareCdcEnable(false);
        fullTask.setDag(DAG.build(new Dag(
                List.of(new Edge("fn-src-a", "fn-relay-b"), new Edge("fn-relay-b", "fn-tgt-c")),
                List.of(fA, fB, fC))));

        TaskFixture.prepareCustom(harness.runtime(), fullTask, List.of(specA, specB, specC),
                Map.of(
                        "fn-src-a", List.of(TaskFixture.TableModelSpec.table(fullColl, Stage6ALifecycleSupport.mongoIntPkFields())),
                        "fn-relay-b", List.of(TaskFixture.TableModelSpec.table(fullColl, Stage6ALifecycleSupport.mongoIntPkFields()))));

        try (LogCapture fullLogs = LogCapture.startByNames("io.tapdata.flow.engine.V2.node.hazelcast.data.pdk", "job-file-log-" + fullTaskId)) {
            harness.runtime().submitTask(fullTask);
            harness.trackTask(fullTaskId);
            harness.runtime().awaitTaskStatus(fullTaskId, 90, TaskDto.STATUS_COMPLETE);

            // 前段全量完后触发 targetAllInitialCompleteNotifyExecute 启动后段源读，A -> B -> C 全量送达
            assertEquals(2L, mongoB.count(fullColl), "中继表 B 必须收到前段 2 行全量");
            assertEquals(2L, mongoC.count(fullColl), "后段目标 C 必须经中继表后段源读收到 2 行");
            assertTrue(fullLogs.contains("INFO", "Full synchronization of the front pipeline has been completed and subsequent reading is started"),
                    "TYPE_INITIAL_SYNC 对照组前段全量完后必须记录启动后段源读日志");
        } finally {
            harness.stopIfRunning(fullTaskId);
        }

        // --- 对照 2（真实生产缺陷回归）：TYPE_INITIAL_SYNC_CDC 无 MergeNode 的 A -> B -> C 中继表任务 ---
        // HazelcastTaskService#initSourceInitialCounter (L1172) 仅在 TYPE_INITIAL_SYNC 或含 MergeNode 时初始化
        // SOURCE_INITIAL_COUNTER_<nodeId>，导致 initial_sync+cdc 中继表前段全量完成后永不触发 allInitialCompleteNotify()！
        String taskId = harness.newObjectIdHex();
        TableNode nodeA = tableNode("node-src-a", "srcA", specA.id, coll);
        TableNode nodeB = tableNode("node-relay-b", "relayB", specB.id, coll);
        TableNode nodeC = tableNode("node-tgt-c", "tgtC", specC.id, coll);
        Dag dagDef = new Dag(
                List.of(new Edge("node-src-a", "node-relay-b"), new Edge("node-relay-b", "node-tgt-c")),
                List.of(nodeA, nodeB, nodeC));

        TaskDto task = new TaskDto();
        task.setId(new ObjectId(taskId));
        task.setName("it-eng015-07-relay-e2e");
        task.setType(TaskDto.TYPE_INITIAL_SYNC_CDC);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        task.setShareCdcEnable(false);
        task.setDag(DAG.build(dagDef));

        TaskFixture.prepareCustom(harness.runtime(), task, List.of(specA, specB, specC),
                Map.of(
                        "node-src-a", List.of(TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields())),
                        "node-relay-b", List.of(TaskFixture.TableModelSpec.table(coll, Stage6ALifecycleSupport.mongoIntPkFields()))));

        try (LogCapture logs = LogCapture.startByNames("io.tapdata.flow.engine.V2.node.hazelcast.data.pdk", "job-file-log-" + taskId)) {
            harness.runtime().submitTask(task);
            harness.trackTask(taskId);
            harness.runtime().awaitTaskStatus(taskId, 90, TaskDto.STATUS_RUNNING);

            // 前段 A -> B 全量完成并落入 B，且 relayB 打印 "Process after all table(s) initial sync are finished"
            EngineFeatureHarness.awaitMongoCount(mongoB, coll, 2L, Duration.ofSeconds(45));
            ItAwait.awaitUntil(Duration.ofSeconds(30), Duration.ofMillis(200),
                    () -> logs.contains("INFO", "Process after all table(s) initial sync are finished"),
                    "前段 A->B 全量应已完成并回调 handleTapdataCompleteSnapshotEvent");

            // 观察 3s 确认后段是否被触发启动（当前缺陷下永不启动，C 保持 0 行且未打印启动后段源读日志）
            ItAssertions.expectKnownDefectAssertion(
                    "tapdata/tapdata-baseit#115/ENG-DEF-TBD-6A-07",
                    "HazelcastTaskService#initSourceInitialCounter (L1172) 仅对 TYPE_INITIAL_SYNC 或含 MergeNode 初始化 SOURCE_INITIAL_COUNTER_<nodeId>，导致 initial_sync+cdc 中继表任务首启前段全量完后永不触发 targetAllInitialCompleteNotifyExecute，后段源读永久卡死",
                    "initial_sync+cdc relay node must start downstream source after front snapshot completes",
                    () -> {
                        try {
                            ItAwait.awaitUntil(Duration.ofSeconds(5), Duration.ofMillis(200),
                                    () -> mongoC.count(coll) == 2L
                                            && logs.contains("INFO", "Full synchronization of the front pipeline has been completed and subsequent reading is started"),
                                    "initial_sync+cdc relay node must start downstream source after front snapshot completes");
                        } catch (AssertionError e) {
                            throw new AssertionError("initial_sync+cdc relay node must start downstream source after front snapshot completes (mongoC.count="
                                    + mongoC.count(coll) + ")", e);
                        }
                    });
            harness.stopCleanly(taskId);
        } finally {
            harness.stopIfRunning(taskId);
        }
    }

    @Test
    @DisplayName("ENG-01.5-08 中继表节点在 TYPE_CDC 或 isSourceHaveSyncProgress()==true 时 doInit 直启后段源读（含非本节点前缀对照）")
    void eng01_5_08_relayNodeDoInitStartsSourceDirectlyOnCdcOrOwnSyncProgressOnly() {
        // 场景 A：TYPE_CDC → doInit 直启 startSource
        ProbeRelayNode cdcNode = buildProbeRelayNode(TaskDto.TYPE_CDC, "relay-n8", null);
        Processor.Context jetCtx = mock(Processor.Context.class);
        cdcNode.doInit(jetCtx);
        assertEquals(1, cdcNode.targetStarts.get());
        assertEquals(1, cdcNode.sourceStarts.get(), "TYPE_CDC 时 doInit 必须直接调用 startSource");

        // 场景 B：initial_sync+cdc 且 attrs.syncProgress 含 "<relayNodeId>,..." 键 → 直启 startSource
        Map<String, Object> ownAttrs = new LinkedHashMap<>();
        ownAttrs.put("syncProgress", Map.of(
                "[\"relay-n8\",\"tgt-node\"]", "{\"syncStage\":\"CDC\",\"streamOffset\":\"off1\"}"));
        ProbeRelayNode withOwnProgress = buildProbeRelayNode(TaskDto.TYPE_INITIAL_SYNC_CDC, "relay-n8", ownAttrs);
        withOwnProgress.doInit(jetCtx);
        assertEquals(1, withOwnProgress.targetStarts.get());
        assertEquals(1, withOwnProgress.sourceStarts.get(), "存在以本节点 ID 为前缀的 syncProgress 时 doInit 必须直启 startSource");

        // 场景 C 对照：initial_sync+cdc 但 attrs.syncProgress 仅含其他节点前缀键 → 保持等待不直启 startSource
        Map<String, Object> otherAttrs = new LinkedHashMap<>();
        otherAttrs.put("syncProgress", Map.of(
                "[\"other-src\",\"relay-n8\"]", "{\"syncStage\":\"CDC\",\"streamOffset\":\"off1\"}"));
        ProbeRelayNode withOtherProgress = buildProbeRelayNode(TaskDto.TYPE_INITIAL_SYNC_CDC, "relay-n8", otherAttrs);
        withOtherProgress.doInit(jetCtx);
        assertEquals(1, withOtherProgress.targetStarts.get());
        assertEquals(0, withOtherProgress.sourceStarts.get(),
                "仅含非本节点前缀键（other-src,relay-n8）时 isSourceHaveSyncProgress 必须为 false 并保持等待");
    }

    @Test
    @DisplayName("ENG-01.5-09 中继表节点 startSource 幂等防重入双启、独立 S/T 线程组与 sleep(1s) 中断未复位缺陷回归")
    void eng01_5_09_relayStartSourceIdempotentThreadGroupsAndInterruptFlagResetDefectRegression() throws Exception {
        // 1. 验证独立 S/T 线程组名与并发多次调用 startSource 幂等防重入（source.init 仅 1 次）
        DataProcessorContext ctx = newRelayDataProcessorContext(TaskDto.TYPE_INITIAL_SYNC_CDC, "relay-09", null);
        HazelcastPdkSourceAndTargetTableNode node = new HazelcastPdkSourceAndTargetTableNode(ctx);
        assertTrue(ctx.getSourceThreadGroupName().contains("_S_relay-09_"),
                "源线程组名必须含独立 _S_ 标识，实际=" + ctx.getSourceThreadGroupName());
        assertTrue(ctx.getTargetThreadGroupName().contains("_T_relay-09_"),
                "目标线程组名必须含独立 _T_ 标识，实际=" + ctx.getTargetThreadGroupName());

        HazelcastSourcePdkDataNode mockSource = mock(HazelcastSourcePdkDataNode.class);
        when(mockSource.complete()).thenReturn(true);
        doNothing().when(mockSource).init(any());
        doNothing().when(mockSource).setHazelcastTaskNodeOffer(any());
        ReflectionTestUtils.setField(node, "source", mockSource);

        Processor.Context jetCtx = mock(Processor.Context.class);
        CountDownLatch ready = new CountDownLatch(3);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(3);
        try {
            List<CompletableFuture<Void>> futures = new ArrayList<>();
            for (int i = 0; i < 3; i++) {
                futures.add(CompletableFuture.runAsync(() -> {
                    ready.countDown();
                    try {
                        go.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    ReflectionTestUtils.invokeMethod(node, "startSource", jetCtx);
                }, pool));
            }
            assertTrue(ready.await(5, TimeUnit.SECONDS));
            go.countDown();
            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).get(10, TimeUnit.SECONDS);
            verify(mockSource, times(1)).init(jetCtx);
        } finally {
            pool.shutdownNow();
            Object completePool = ReflectionTestUtils.getField(node, "callCompleteMethodThreadPool");
            if (completePool instanceof ExecutorService es) {
                es.shutdownNow();
            }
        }

        // 2. 缺陷回归：startSource 内部 TimeUnit.SECONDS.sleep(1L) 被中断直接 return 时，
        //    既未将 sourceStartFlag 复回 false，也未恢复 Thread.currentThread().interrupt() 中断位！
        DataProcessorContext intCtx = newRelayDataProcessorContext(TaskDto.TYPE_INITIAL_SYNC_CDC, "relay-09-int", null);
        HazelcastPdkSourceAndTargetTableNode intNode = new HazelcastPdkSourceAndTargetTableNode(intCtx);
        HazelcastSourcePdkDataNode intSource = mock(HazelcastSourcePdkDataNode.class);
        ReflectionTestUtils.setField(intNode, "source", intSource);

        AtomicBoolean interruptedAfterReturn = new AtomicBoolean(false);
        Thread worker = new Thread(() -> {
            Thread.currentThread().interrupt();
            ReflectionTestUtils.invokeMethod(intNode, "startSource", jetCtx);
            interruptedAfterReturn.set(Thread.currentThread().isInterrupted());
        }, "it-eng015-09-interrupt-probe");
        worker.start();
        worker.join(5_000L);
        assertFalse(worker.isAlive(), "中断探针线程应立即退出");
        verify(intSource, times(0)).init(any());

        AtomicBoolean flagAfterInterrupt = (AtomicBoolean) ReflectionTestUtils.getField(intNode, "sourceStartFlag");
        assertNotNull(flagAfterInterrupt);

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#115/ENG-DEF-TBD-6A-02",
                "HazelcastPdkSourceAndTargetTableNode#startSource (L87-L91) 捕获 InterruptedException 直接 return，既未复位 sourceStartFlag=false 也未恢复中断位，导致后段源读永久卡死",
                "sourceStartFlag must reset to false and preserve interrupt status",
                () -> assertTrue(!flagAfterInterrupt.get() && interruptedAfterReturn.get(),
                        "sourceStartFlag must reset to false and preserve interrupt status: flag="
                                + flagAfterInterrupt.get() + ", interrupted=" + interruptedAfterReturn.get()));
    }

    private void updateSetting(String key, String value) {
        List<Map<String, Object>> settings = harness.tm().find("Settings");
        boolean found = false;
        for (Map<String, Object> s : settings) {
            if (key.equals(s.get("key"))) {
                s.put("value", value);
                s.put("default_value", value);
                found = true;
            }
        }
        if (!found) {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("_id", key);
            item.put("key", key);
            item.put("value", value);
            item.put("default_value", value);
            settings.add(item);
        }
        harness.tm().put("Settings", settings);
        io.tapdata.common.SettingService settingService = harness.runtime().getBean(io.tapdata.common.SettingService.class);
        if (settingService != null) {
            settingService.loadSettings();
        }
    }

    private static TableNode tableNode(String id, String name, String connId, String tableName) {
        TableNode n = new TableNode();
        n.setId(id);
        n.setName(name);
        n.setConnectionId(connId);
        n.setTableName(tableName);
        n.setDatabaseType("mongodb");
        return n;
    }

    private static DataProcessorContext newRelayDataProcessorContext(
            String taskType, String nodeId, Map<String, Object> attrs) {
        TableNode relayNode = tableNode(nodeId, "relay_" + nodeId, new ObjectId().toHexString(), "t_relay");
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setName("it-relay-" + nodeId);
        task.setType(taskType);
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        if (attrs != null) {
            task.setAttrs(attrs);
        }
        task.setDag(DAG.build(new Dag(Collections.emptyList(), List.of(relayNode))));
        Connections srcConn = new Connections();
        srcConn.setName("src_conn");
        Connections tgtConn = new Connections();
        tgtConn.setName("tgt_conn");
        return DataProcessorContext.newBuilder()
                .withTaskDto(task)
                .withNode(relayNode)
                .withSourceConn(srcConn)
                .withTargetConn(tgtConn)
                .build();
    }

    private static ProbeRelayNode buildProbeRelayNode(String taskType, String nodeId, Map<String, Object> attrs) {
        DataProcessorContext ctx = newRelayDataProcessorContext(taskType, nodeId, attrs);
        ProbeRelayNode node = new ProbeRelayNode(ctx);
        ReflectionTestUtils.setField(node, "obsLogger", mock(ObsLogger.class));
        return node;
    }

    private static final class ProbeRelayNode extends HazelcastPdkSourceAndTargetTableNode {
        final AtomicInteger targetStarts = new AtomicInteger();
        final AtomicInteger sourceStarts = new AtomicInteger();

        ProbeRelayNode(DataProcessorContext ctx) {
            super(ctx);
        }

        @Override
        protected void startTarget(Processor.Context context) {
            targetStarts.incrementAndGet();
        }

        @Override
        protected void startSource(Processor.Context context) {
            sourceStarts.incrementAndGet();
        }
    }
}
