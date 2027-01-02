package com.tapdata.tm.monitor;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.tapdata.tm.autoinspect.service.TaskAutoInspectResultsService;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.ResponseMessage;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.metrics.MetricCons;
import com.tapdata.tm.commons.schema.DataSourceConnectionDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.progress.BatchOperationDto;
import com.tapdata.tm.commons.task.dto.progress.TaskSnapshotProgress;
import com.tapdata.tm.config.security.SimpleGrantedAuthority;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.ds.service.impl.DataSourceService;
import com.tapdata.tm.message.service.MessageService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.metadatainstance.service.MetaDataHistoryService;
import com.tapdata.tm.monitor.constant.Granularity;
import com.tapdata.tm.monitor.controller.MeasureController;
import com.tapdata.tm.monitor.entity.MeasurementEntity;
import com.tapdata.tm.monitor.service.MeasurementServiceV2Impl;
import com.tapdata.tm.monitor.vo.SyncStatusStatisticsVo;
import com.tapdata.tm.monitor.vo.TableSyncStaticVo;
import com.tapdata.tm.task.bean.FullSyncVO;
import com.tapdata.tm.task.bean.TableStatus;
import com.tapdata.tm.task.controller.SnapshotEdgeProgressController;
import com.tapdata.tm.task.controller.TaskController;
import com.tapdata.tm.task.entity.SnapshotEdgeProgressEntity;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.SnapshotEdgeProgressRepository;
import com.tapdata.tm.task.repository.TaskRepository;
import com.tapdata.tm.task.service.SnapshotEdgeProgressService;
import com.tapdata.tm.task.service.TaskCollectionObjService;
import com.tapdata.tm.task.service.TaskRecordService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.TaskServiceImpl;
import com.tapdata.tm.userLog.service.UserLogService;
import io.tapdata.common.sample.request.Sample;
import io.tapdata.testsupport.MongoTestGate;
import io.tapdata.testsupport.RequiresMongo;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.regex.PatternSyntaxException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * TM-12.2 L1 MongoDB 集成测试：全量同步进度统计（D-06 / TAP-14166）、SnapshotEdgeProgress 读写清理与任务删除孤儿残留（D-07 / TAP-14167）。
 */
@Timeout(60)
@Tag("tm-l1")
@RequiresMongo
@DisplayName("TM-12.2 L1 全量进度分页统计、SnapshotEdgeProgress 与任务删除清理实测")
class MeasurementFullSyncAndCleanupMongoIT {

    @Test
    @DisplayName("TM-12.2-L1-11 (Seed TM-09-10): full_statistics 分页与 table_sync_status_statistics 计数，正则特殊表名锁定 D-06 (TAP-14166)")
    void shouldVerifyFullStatisticsAndLockD06UnescapedTableNameRegex() throws Exception {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_11_full_stats");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                ObjectId taskObjectId = new ObjectId();
                String taskId = taskObjectId.toHexString();
                String taskRecordId = new ObjectId().toHexString();
                UserDetail admin = rootUser();

                TaskDto taskDto = new TaskDto();
                taskDto.setId(taskObjectId);
                taskDto.setTaskRecordId(taskRecordId);
                taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                taskDto.setType("initial_sync+cdc");
                taskDto.setStatus(TaskDto.STATUS_RUNNING);
                taskDto.setDag(new DAG(new io.github.openlg.graphlib.Graph<>()));

                TaskService taskService = mock(TaskService.class);
                when(taskService.findOne(any(Query.class), any(UserDetail.class))).thenReturn(taskDto);

                MeasurementServiceV2Impl service = new MeasurementServiceV2Impl(
                        CompletableFuture.completedFuture(mongo), mock(MetadataInstancesService.class), taskService);
                MeasureController controller = new MeasureController() {
                    @Override
                    public UserDetail getLoginUser() {
                        return admin;
                    }
                };
                controller.setMeasurementServiceV2(service);

                // 写入 3 张表：DONE、ING、特殊表名 tbl$1(a) (NOT_START)
                insertTableMeasurement(mongo, taskId, taskRecordId, "orders_done", 100L, 100L, 1.0D);
                insertTableMeasurement(mongo, taskId, taskRecordId, "orders_ing", 50L, 100L, 0.5D);
                insertTableMeasurement(mongo, taskId, taskRecordId, "tbl$1(a)", 0L, 200L, 0.0D);

                // 1) GET /api/measurement/full_statistics 分页校验
                ResponseMessage<Page<TableSyncStaticVo>> page1 = controller.querySyncStatic(taskRecordId, null, null, 1, 2);
                assertEquals("ok", page1.getCode());
                assertEquals(3L, page1.getData().getTotal());
                assertEquals(2, page1.getData().getItems().size());

                ResponseMessage<Page<TableSyncStaticVo>> page2 = controller.querySyncStatic(taskRecordId, null, null, 2, 2);
                assertEquals("ok", page2.getCode());
                assertEquals(3L, page2.getData().getTotal());
                assertEquals(1, page2.getData().getItems().size());

                // 2) GET /api/measurement/table_sync_status_statistics 计数校验
                ResponseMessage<List<SyncStatusStatisticsVo>> statusStats =
                        controller.queryTableSyncStatusStatistics(taskId, taskRecordId);
                assertEquals("ok", statusStats.getCode());
                assertEquals(3, statusStats.getData().size(), "应分组统计 **Done**、**Wait** 与运行中表 3 类状态");

                // 3) 正则特殊表名 tbl$1(a) 查询失败（未转义 $ 与 () 导致 0 条匹配）
                ResponseMessage<Page<TableSyncStaticVo>> specialMatch =
                        controller.querySyncStatic(taskRecordId, "tbl$1(a)", null, 1, 20);
                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14166",
                        "MeasurementServiceV2Impl.querySyncByTableName 未对 tableName 做 Pattern.quote 转义，查询 tbl$1(a) 时因 $ 被解析为行尾锚点而返回 0 条",
                        "expected: <1> but was: <0>",
                        () -> assertEquals(1L, specialMatch.getData().getTotal(),
                                "按字面表名 tbl$1(a) 过滤应精确命中 1 条记录"));

                // 4) 含未闭合括号的正则元字符表名直接抛出 PatternSyntaxException
                ItAssertions.expectKnownDefectException(
                        "TAP-14166",
                        "MeasurementServiceV2Impl.querySyncByTableName 未转义正则元字符，传入未闭合括号 tbl$1(a 抛出 PatternSyntaxException",
                        PatternSyntaxException.class,
                        "Unclosed group",
                        () -> controller.querySyncStatic(taskRecordId, "tbl$1(a", null, 1, 20));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-12: SnapshotEdgeProgressController batchUpsert、TaskController syncOverview/syncTableView 与 renewNotSendMq 清理")
    void shouldBatchUpsertProgressQueryOverviewAndTableViewAndCleanOnRenew() {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_12_edge_progress");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                ObjectId taskObjectId = new ObjectId();
                String taskId = taskObjectId.toHexString();
                ObjectId srcConnId = new ObjectId();
                ObjectId tgtConnId = new ObjectId();
                UserDetail admin = rootUser();

                // 构造带 DAG 节点的 TaskEntity 并落库
                DatabaseNode srcNode = new DatabaseNode();
                srcNode.setId("src-node-1");
                srcNode.setConnectionId(srcConnId.toHexString());
                DatabaseNode tgtNode = new DatabaseNode();
                tgtNode.setId("tgt-node-1");
                tgtNode.setConnectionId(tgtConnId.toHexString());
                io.github.openlg.graphlib.Graph<com.tapdata.tm.commons.dag.Node, com.tapdata.tm.commons.dag.Edge> graph =
                        new io.github.openlg.graphlib.Graph<>();
                graph.setNode(srcNode.getId(), srcNode);
                graph.setNode(tgtNode.getId(), tgtNode);
                DAG dag = new DAG(graph);

                TaskEntity taskEntity = new TaskEntity();
                taskEntity.setId(taskObjectId);
                taskEntity.setName("tm122-progress-task");
                taskEntity.setStatus(TaskDto.STATUS_RENEWING);
                taskEntity.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                taskEntity.setDag(dag);
                mongo.insert(taskEntity, "Task");

                // 构造基于真实 MongoTemplate 的 SnapshotEdgeProgressService
                SnapshotEdgeProgressRepository progressRepo = mock(SnapshotEdgeProgressRepository.class);
                when(progressRepo.getMongoOperations()).thenReturn(mongo);
                when(progressRepo.findOne(any(Query.class))).thenAnswer(inv ->
                        Optional.ofNullable(mongo.findOne(inv.getArgument(0), SnapshotEdgeProgressEntity.class)));
                when(progressRepo.findAll(any(Query.class))).thenAnswer(inv ->
                        mongo.find(inv.getArgument(0), SnapshotEdgeProgressEntity.class));
                when(progressRepo.count(any(Query.class))).thenAnswer(inv ->
                        mongo.count(inv.getArgument(0), SnapshotEdgeProgressEntity.class));
                when(progressRepo.deleteAll(any(Query.class))).thenAnswer(inv ->
                        mongo.remove(inv.getArgument(0), SnapshotEdgeProgressEntity.class).getDeletedCount());

                DataSourceService dataSourceService = mock(DataSourceService.class);
                DataSourceConnectionDto srcDs = new DataSourceConnectionDto();
                srcDs.setId(srcConnId);
                srcDs.setName("src_mysql");
                DataSourceConnectionDto tgtDs = new DataSourceConnectionDto();
                tgtDs.setId(tgtConnId);
                tgtDs.setName("tgt_mongo");
                when(dataSourceService.findAll(any(Query.class))).thenReturn(List.of(srcDs, tgtDs));

                SnapshotEdgeProgressService progressService = new SnapshotEdgeProgressService(progressRepo);
                ReflectionTestUtils.setField(progressService, "dataSourceService", dataSourceService);

                SnapshotEdgeProgressController progressController = new SnapshotEdgeProgressController();
                ReflectionTestUtils.setField(progressController, "snapshotEdgeProgressService", progressService);

                // 1) 通过 SnapshotEdgeProgressController.batchUpsert 写入 TASK_PROGRESS 与 EDGE_PROGRESS
                long startTs = System.currentTimeMillis() - 10_000L;
                TaskSnapshotProgress taskProg = new TaskSnapshotProgress();
                taskProg.setTaskId(taskId);
                taskProg.setType(TaskSnapshotProgress.ProgressType.TASK_PROGRESS);
                taskProg.setStatus(TaskSnapshotProgress.ProgressStatus.running);
                taskProg.setStartTs(startTs);
                taskProg.setWaitForRunNumber(100L);
                taskProg.setFinishNumber(40L);

                TaskSnapshotProgress edgeProg = new TaskSnapshotProgress();
                edgeProg.setTaskId(taskId);
                edgeProg.setType(TaskSnapshotProgress.ProgressType.EDGE_PROGRESS);
                edgeProg.setStatus(TaskSnapshotProgress.ProgressStatus.running);
                edgeProg.setSrcNodeId("src-node-1");
                edgeProg.setTgtNodeId("tgt-node-1");
                edgeProg.setSrcConnId(srcConnId.toHexString());
                edgeProg.setTgtConnId(tgtConnId.toHexString());
                edgeProg.setSrcTableName("orders");
                edgeProg.setTgtTableName("orders_copy");
                edgeProg.setStartTs(startTs);
                edgeProg.setWaitForRunNumber(100L);
                edgeProg.setFinishNumber(40L);

                BatchOperationDto op1 = new BatchOperationDto();
                op1.setOp(BatchOperationDto.BatchOp.insert);
                op1.setDocument(taskProg);
                BatchOperationDto op2 = new BatchOperationDto();
                op2.setOp(BatchOperationDto.BatchOp.insert);
                op2.setDocument(edgeProg);

                ResponseMessage<Void> upsertResp = progressController.batchUpsert(List.of(op1, op2));
                assertEquals("ok", upsertResp.getCode());
                assertEquals(2L, mongo.count(new Query(), SnapshotEdgeProgressEntity.class));

                // 2) 通过 TaskController.syncOverview 与 syncTableView 验证查询视图
                TaskController taskController = new TaskController() {
                    @Override
                    public UserDetail getLoginUser() {
                        return admin;
                    }
                };
                ReflectionTestUtils.setField(taskController, "snapshotEdgeProgressService", progressService);

                ResponseMessage<FullSyncVO> overviewResp = taskController.syncOverview(taskId);
                assertEquals("ok", overviewResp.getCode());
                assertNotNull(overviewResp.getData());
                assertEquals(40.0D, overviewResp.getData().getProgress());
                assertEquals(100L, overviewResp.getData().getTotalDataNum());

                ResponseMessage<Page<TableStatus>> tableViewResp = taskController.syncTableView(taskId, 0L, 20);
                assertEquals("ok", tableViewResp.getCode());
                assertEquals(1L, tableViewResp.getData().getTotal());
                TableStatus ts = tableViewResp.getData().getItems().get(0);
                assertEquals("src_mysql", ts.getSrcName());
                assertEquals("tgt_mongo", ts.getTgtName());
                assertEquals(40.0D, ts.getProgress());

                // 3) 通过 TaskServiceImpl.renewNotSendMq 重置任务 -> 清理 SnapshotEdgeProgress
                TaskRepository taskRepository = mock(TaskRepository.class);
                when(taskRepository.update(any(Query.class), any(Update.class), any(UserDetail.class)))
                        .thenAnswer(inv -> mongo.updateFirst(inv.getArgument(0), inv.getArgument(1), "Task"));
                TaskServiceImpl taskServiceImpl = new TaskServiceImpl(taskRepository);
                ReflectionTestUtils.setField(taskServiceImpl, "snapshotEdgeProgressService", progressService);

                TaskDto renewDto = new TaskDto();
                renewDto.setId(taskObjectId);
                renewDto.setName("tm122-progress-task");
                renewDto.setStatus(TaskDto.STATUS_RENEWING);
                renewDto.setDag(dag);
                renewDto.setAttrs(new HashMap<>());

                taskServiceImpl.renewNotSendMq(renewDto, admin);
                assertEquals(0L, mongo.count(Query.query(Criteria.where("taskId").is(taskId)), SnapshotEdgeProgressEntity.class),
                        "renewNotSendMq 重置后应清空该任务的 TASK_PROGRESS 与 EDGE_PROGRESS 记录");
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    @Test
    @DisplayName("TM-12.2-L1-14: 删除已停止任务 afterRemove 遗留 AgentMeasurementV2 与 SnapshotEdgeProgress 孤儿文档锁定 D-07 (TAP-14167)")
    void shouldLockD07TaskDeleteLeavesOrphanedMeasurementAndSnapshotProgress() {
        String mongoUri = MongoTestGate.requireMongoUri();
        String dbName = MongoTestGate.resolveDatabaseName(mongoUri, "tm122_l1_14_delete_orphans");
        try (MongoClient client = MongoClients.create(mongoUri)) {
            MongoTemplate mongo = new MongoTemplate(client, dbName);
            try {
                ObjectId taskObjectId = new ObjectId();
                String taskId = taskObjectId.toHexString();
                UserDetail admin = rootUser();

                TaskEntity stoppedTask = new TaskEntity();
                stoppedTask.setId(taskObjectId);
                stoppedTask.setName("tm122-delete-orphan-task");
                stoppedTask.setStatus(TaskDto.STATUS_STOP);
                stoppedTask.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                stoppedTask.set_deleted(false);
                mongo.insert(stoppedTask, "Task");

                // 写入关联的 AgentMeasurementV2 与 SnapshotEdgeProgress 文档
                insertTableMeasurement(mongo, taskId, "rec-del-1", "orphan_tbl", 10L, 10L, 1.0D);
                Document progressDoc = new Document()
                        .append("taskId", taskId)
                        .append("subTaskId", taskId)
                        .append("type", TaskSnapshotProgress.ProgressType.TASK_PROGRESS.name())
                        .append("status", TaskSnapshotProgress.ProgressStatus.done.name())
                        .append("startTs", System.currentTimeMillis())
                        .append("waitForRunNumber", 10L)
                        .append("finishNumber", 10L);
                mongo.getCollection("TaskProgress").insertOne(progressDoc);

                assertEquals(1L, mongo.count(Query.query(Criteria.where("tags.taskId").is(taskId)), MeasurementEntity.COLLECTION_NAME));
                assertEquals(1L, mongo.count(Query.query(Criteria.where("taskId").is(taskId)), SnapshotEdgeProgressEntity.class));

                TaskRepository taskRepository = mock(TaskRepository.class);
                when(taskRepository.update(any(Query.class), any(Update.class)))
                        .thenAnswer(inv -> mongo.updateFirst(inv.getArgument(0), inv.getArgument(1), "Task"));

                TaskServiceImpl taskServiceImpl = new TaskServiceImpl(taskRepository);
                ReflectionTestUtils.setField(taskServiceImpl, "taskAutoInspectResultsService", mock(TaskAutoInspectResultsService.class));
                ReflectionTestUtils.setField(taskServiceImpl, "messageService", mock(com.tapdata.tm.message.service.MessageServiceImpl.class));
                ReflectionTestUtils.setField(taskServiceImpl, "userLogService", mock(UserLogService.class));
                ReflectionTestUtils.setField(taskServiceImpl, "metadataInstancesService", mock(com.tapdata.tm.metadatainstance.service.MetadataInstancesServiceImpl.class));
                ReflectionTestUtils.setField(taskServiceImpl, "historyService", mock(MetaDataHistoryService.class));
                ReflectionTestUtils.setField(taskServiceImpl, "taskCollectionObjService", mock(TaskCollectionObjService.class));
                ReflectionTestUtils.setField(taskServiceImpl, "taskRecordService", mock(TaskRecordService.class));

                TaskDto deleteDto = new TaskDto();
                deleteDto.setId(taskObjectId);
                deleteDto.setName("tm122-delete-orphan-task");
                deleteDto.setDeleteName("tm122-delete-orphan-task");
                deleteDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
                deleteDto.setStatus(TaskDto.STATUS_STOP);

                // 执行生产 TaskServiceImpl.afterRemove
                taskServiceImpl.afterRemove(deleteDto, admin);

                Document deletedTask = mongo.getCollection("Task").find(new Document("_id", taskObjectId)).first();
                assertNotNull(deletedTask);
                assertTrue(Boolean.TRUE.equals(deletedTask.getBoolean("is_deleted")), "任务应已被标记 is_deleted=true");

                long remainingMeasurements = mongo.count(Query.query(Criteria.where("tags.taskId").is(taskId)), MeasurementEntity.COLLECTION_NAME);
                long remainingProgress = mongo.count(Query.query(Criteria.where("taskId").is(taskId)), SnapshotEdgeProgressEntity.class);

                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14167",
                        "TaskServiceImpl.afterRemove 未调用 measurementServiceV2.deleteTaskMeasurement，删除任务后 AgentMeasurementV2 残留孤儿文档",
                        "expected: <0> but was: <1>",
                        () -> assertEquals(0L, remainingMeasurements,
                                "删除任务后 AgentMeasurementV2 不应残留孤儿文档"));

                ItAssertions.expectKnownDefectAssertion(
                        "TAP-14167",
                        "TaskServiceImpl.afterRemove 未调用 snapshotEdgeProgressService.deleteAll，删除任务后 SnapshotEdgeProgress 残留孤儿文档",
                        "expected: <0> but was: <1>",
                        () -> assertEquals(0L, remainingProgress,
                                "删除任务后 SnapshotEdgeProgress 不应残留孤儿文档"));
            } finally {
                MongoTestGate.cleanupDatabase(client, mongoUri, dbName);
            }
        }
    }

    private static void insertTableMeasurement(MongoTemplate mongo, String taskId, String taskRecordId,
                                               String tableName, long inserted, long total, double syncRate) {
        Sample sample = new Sample();
        sample.setDate(new Date());
        sample.setVs(Map.of(
                MetricCons.SS.VS.F_SNAPSHOT_INSERT_ROW_TOTAL, inserted,
                MetricCons.SS.VS.F_SNAPSHOT_ROW_TOTAL, total,
                MetricCons.SS.VS.F_SNAPSHOT_SYNC_RATE, syncRate));
        MeasurementEntity entity = new MeasurementEntity();
        entity.setGranularity(Granularity.GRANULARITY_MINUTE);
        entity.setDate(new Date());
        entity.setTags(Map.of(
                MetricCons.Tags.F_TYPE, MetricCons.SampleType.TABLE.code(),
                MetricCons.Tags.F_TASK_ID, taskId,
                MetricCons.Tags.F_TASK_RECORD_ID, taskRecordId,
                MetricCons.Tags.F_TABLE, tableName));
        entity.setSamples(List.of(sample));
        mongo.insert(entity, MeasurementEntity.COLLECTION_NAME);
    }

    private static UserDetail rootUser() {
        UserDetail detail = new UserDetail(
                new ObjectId().toHexString(),
                "tm122-root",
                "tm122-root",
                "pwd",
                "DAAS",
                "code",
                true, true, true, true,
                Collections.singletonList(new SimpleGrantedAuthority("ADMIN")));
        return detail;
    }
}
