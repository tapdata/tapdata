package io.tapdata.engine.it;

import com.tapdata.entity.Connections;
import com.tapdata.validator.ConnectionValidateResult;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.common.utils.StopWatch;
import io.tapdata.engine.it.fakepdk.FakePdkConnector;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.index.TwoDbRedlineViolationException;
import io.tapdata.flow.engine.V2.task.preview.TaskPreviewService;
import io.tapdata.node.pdk.ConnectorNodeService;
import io.tapdata.pdk.apis.entity.TestItem;
import io.tapdata.pdk.core.api.PDKIntegration;
import io.tapdata.services.PdkCountService;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 零外库验收 {@link EngineNonTaskRunnerHarness}：连接测试 3 态、PDK 模型发现、抓包服务获取与两库红线断言。
 */
@EngineFakePdk
class EngineNonTaskRunnerHarnessIT {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    @ResourceLock(Resources.SYSTEM_PROPERTIES)
    @DisplayName("TAP-13836 非文件源查询和批读均沿用共享实例，节点配置不影响统计")
    void nonFilePreviewReusesSharedNode(boolean batchOnly) throws Throwable {
        String key = FakePdkConnector.DISABLED_CAPS_PROP;
        String previous = System.setProperty(key, batchOnly ? "queryByAdvanceFilter" : "");
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            var pair = h.fakePdkToFakePdk("shared_preview");
            pair.source().seedBatchRow(pair.table(), Map.of("id", 1, "name", "shared-row"));
            var schema = EngineNonTaskRunnerHarness.on(h).discoverSchema(pair.sourceSpec(), List.of(pair.table()), 10).get(0);
            var connection = new Connections();
            connection.setId(pair.sourceSpec().id);
            var registry = ConnectorNodeService.getInstance();
            String sharedId = ConnectorNodeService.globalAssociateId(connection);
            assertNull(registry.getConnectorNode(sharedId));
            try {
                for (boolean configured : List.of(true, false, true)) {
                    TaskDto task = TaskDtoBuilder.buildTableSyncTask(new ObjectId().toHexString(), "shared-preview",
                            connection.getId(), pair.table(), pair.targetSpec().id, pair.table(), TaskDto.TYPE_INITIAL_SYNC);
                    var source = (TableNode) task.getDag().getSourceNodes().get(0);
                    source.setPreviewTapTable(schema);
                    source.setPreviewQualifiedName(pair.table());
                    source.setNodeConfig(configured ? Map.of("hashSplit", false) : Map.of());
                    var before = registry.getConnectorNode(sharedId);
                    var result = new TaskPreviewService().previewTask(task, List.of(TaskDtoBuilder.SOURCE_NODE_ID),
                            1, StopWatch.create("shared-preview"));
                    assertEquals(200, result.getCode(), result.getErrorStack());
                    assertEquals("shared-row", result.nodeResult(source.getId()).getData().get(0).get("name"));
                    var read = result.getStats().getReadStats().get(source.getId());
                    assertEquals(batchOnly ? "SOURCE_BATCH_READ" : "SOURCE_QUERY_BY_ADVANCE_FILTER", read.getMethod());
                    assertEquals(1, read.getRows());
                    assertNull(TaskPreviewService.taskPreviewInstance(task));
                    var shared = registry.getConnectorNode(sharedId);
                    assertNotNull(shared);
                    if (before != null) {
                        assertSame(before, shared);
                    }
                    var config = shared.getConnectorContext().getNodeConfig();
                    assertTrue(config == null || config.isEmpty());
                    var count = new PdkCountService().count(connection.getId(), pair.table(), "table");
                    assertEquals(200, count.getCode(), count.getErrorStack());
                    assertEquals(1, count.getRows());
                    assertSame(shared, registry.getConnectorNode(sharedId));
                }
            } finally {
                var node = registry.getConnectorNode(sharedId);
                if (node != null) {
                    registry.removeConnectorNode(sharedId);
                    try {
                        node.connectorStop();
                    } finally {
                        PDKIntegration.releaseAssociateId(sharedId);
                    }
                }
            }
        } finally {
            if (previous == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, previous);
            }
        }
    }


    @Test
    @DisplayName("TAP-13836 文件源预览保留节点配置，并发请求结束后释放各自的 PDK 实例")
    void filePreviewConnector() throws Throwable {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            var pair = h.fakePdkToFakePdk("file_preview");
            var runners = EngineNonTaskRunnerHarness.on(h);
            pair.source().seedBatchRow(pair.table(), Map.of("id", 1, "name", "preview-sentinel"));
            TapTable schema = runners.discoverSchema(pair.sourceSpec(), List.of(pair.table()), 10).get(0);
            h.runtime().tm().updateField("Connections", pair.sourceSpec().id, "definitionTags", List.of("File"));
            String taskId = new ObjectId().toHexString();
            TaskDto task = filePreviewTask(taskId, pair, schema, "first.csv");
            // TaskPreviewService is a remote service, not a Spring bean in this harness.
            var result = new TaskPreviewService().previewTask(task, List.of(TaskDtoBuilder.SOURCE_NODE_ID),
                    1, StopWatch.create("file-preview"));
            assertEquals(200, result.getCode(), result.getErrorStack());
            var read = result.getStats().getReadStats().get(TaskDtoBuilder.SOURCE_NODE_ID);
            assertEquals(1, read.getRows());
            assertNotEquals("MOCK", read.getMethod());
            assertEquals("preview-sentinel", result.nodeResult(TaskDtoBuilder.SOURCE_NODE_ID).getData().get(0).get("name"));
            assertNull(TaskPreviewService.taskPreviewInstance(task));

            // Hold both connectors open at the same time, with identical task, source and connection IDs.
            var barrier = new CyclicBarrier(2);
            var pool = Executors.newFixedThreadPool(2);
            try {
                var a = pool.submit(() -> inspectPreview(filePreviewTask(taskId, pair, schema, "a.csv"), barrier));
                var b = pool.submit(() -> inspectPreview(filePreviewTask(taskId, pair, schema, "b.csv"), barrier));
                assertNotEquals(a.get(45, TimeUnit.SECONDS), b.get(45, TimeUnit.SECONDS));
            } finally {
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(10, TimeUnit.SECONDS));
            }
        }
    }

    private static TaskDto filePreviewTask(String id, EngineFeatureHarness.FakePdkPair pair, TapTable schema, String path) {
        TaskDto task = TaskDtoBuilder.buildTableSyncTask(id, "file-preview", pair.sourceSpec().id,
                pair.table(), pair.targetSpec().id, pair.table(), TaskDto.TYPE_INITIAL_SYNC);
        TableNode source = (TableNode) task.getDag().getSourceNodes().get(0);
        source.setPreviewTapTable(schema);
        source.setPreviewQualifiedName(pair.table());
        source.setNodeConfig(Map.of("filePathString", path, "recursive", false));
        return task;
    }

    private static String inspectPreview(TaskDto task, CyclicBarrier barrier) {
        var registry = ConnectorNodeService.getInstance();
        class InspectingPreview extends TaskPreviewService {
            private String id;

            @Override
            protected void previewPrivate(TaskDto dto, StopWatch watch) {
                TableNode source = (TableNode) dto.getDag().getSourceNodes().get(0);
                id = taskPreviewInstance(dto).requireFileAssociateId(source.getId());
                try {
                    barrier.await(20, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new IllegalStateException(e);
                }
                var node = registry.getConnectorNode(id);
                assertNotNull(node);
                assertEquals(source.getNodeConfig(), node.getConnectorContext().getNodeConfig());
            }
        }
        var preview = new InspectingPreview();
        var result = preview.previewTask(task, List.of(TaskDtoBuilder.SOURCE_NODE_ID), 1, StopWatch.create("file-preview"));
        assertEquals(200, result.getCode(), result.getErrorStack());
        assertNotNull(preview.id);
        assertNull(registry.getConnectorNode(preview.id));
        assertNull(TaskPreviewService.taskPreviewInstance(task));
        return preview.id;
    }

    @Test
    @DisplayName("非任务 Runner 零外库闭环：ConnectionValidator 3 态 + discoverSchema 过滤 + TwoDbRedline 两库红线")
    void shouldVerifyNonTaskRunnersOnFakePdk() throws Throwable {
        try (EngineFeatureHarness h = EngineFeatureHarness.openWithoutDbForge()) {
            EngineNonTaskRunnerHarness runners = EngineNonTaskRunnerHarness.on(h);
            EngineFeatureHarness.FakePdkPair pair = h.fakePdkToFakePdk("nontask");
            pair.source()
                    .withDefaultTable("t_alpha")
                    .withDefaultTable("t_beta")
                    .withConnectionTestItems(List.of(
                            new TestItem("Check Connectivity", TestItem.RESULT_SUCCESSFULLY, "OK"),
                            new TestItem("Check Optional Feature", TestItem.RESULT_SUCCESSFULLY_WITH_WARN, "Warn")));

            // 1. ConnectionValidator 真实 PDK 测试连接（PASS + WARN）
            ConnectionValidateResult passResult = runners.testConnection(pair.sourceSpec());
            assertNotNull(passResult);
            assertEquals("ready", passResult.getStatus(), "仅含 PASS+WARN 应判为 ready");

            // 2. 注入 FAIL 检查项 → 验证失败态
            pair.source().withConnectionTestItems(List.of(
                    new TestItem("Check Auth", TestItem.RESULT_FAILED, "bad password")));
            ConnectionValidateResult failResult = runners.testConnection(pair.sourceSpec());
            assertNotNull(failResult);
            assertEquals("invalid", failResult.getStatus(), "含 FAIL 项应判为 invalid");

            // 3. discoverSchema 全量与过滤
            List<TapTable> allTables = runners.discoverSchema(pair.sourceSpec(), null, 10);
            Set<String> allNames = allTables.stream().map(TapTable::getId).collect(Collectors.toSet());
            assertTrue(allNames.contains("t_alpha") && allNames.contains("t_beta"));

            List<TapTable> onlyAlpha = runners.discoverSchema(pair.sourceSpec(), List.of("t_alpha"), 10);
            assertEquals(1, onlyAlpha.size());
            assertEquals("t_alpha", onlyAlpha.get(0).getId());

            // 4. TwoDbRedline 两库红线正反对照
            assertThrows(TwoDbRedlineViolationException.class, () ->
                    runners.assertTwoDbRedline(
                            "mongodb://user:pass@127.0.0.1:27017/tapdata_platform?authSource=admin",
                            "mongodb://127.0.0.1:27017/tapdata_platform"));
            assertDoesNotThrow(() ->
                    runners.assertTwoDbRedline(
                            "mongodb://127.0.0.1:27017/user_serving_db",
                            "mongodb://127.0.0.1:27017/tapdata_platform"));
        }
    }
}
