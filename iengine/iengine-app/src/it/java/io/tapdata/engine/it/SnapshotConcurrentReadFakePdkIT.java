package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.engine.it.fakepdk.FakePdkHub;
import io.tapdata.exception.TapCodeException;
import io.tapdata.flow.engine.V2.exception.TapConcurrentReadTableExCode_36;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastSourceConcurrentReadDataNode;
import io.tapdata.testsupport.annotation.ItTags;
import io.tapdata.testsupport.annotation.ReleaseOnly;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/**
 * ENG-02.2 多表并发全量读构造器边界守卫（Fake-PDK 零外库，{@code release-only}）。
 *
 * <p>覆盖 {@code ENG-02.2-01}、{@code ENG-02.2-02} 共 2 条零外库用例。
 */
@ReleaseOnly
@Tag(ItTags.ENGINE_FAKE_PDK)
@Tag(ItTags.CARRIER_FAKE_PDK)
@Tag("engine-l1-lite")
@DisplayName("ENG-02.2 多表并发全量读节点类型校验与线程数 0/-1 边界（Fake-PDK 零外库，release-only）")
class SnapshotConcurrentReadFakePdkIT {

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
    @DisplayName("ENG-02.2-01 非 DatabaseNode 构造 HazelcastSourceConcurrentReadDataNode 抛 36002（ILLEGAL_NODE_TYPE）")
    void eng02_2_01_nonDatabaseNodeThrows36002IllegalNodeType() {
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        TaskDto tDto = new TaskDto();
        tDto.setId(new org.bson.types.ObjectId());
        tDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC);
        org.mockito.Mockito.when(ctx.getTaskDto()).thenReturn(tDto);
        TableNode tableNode = new TableNode();
        tableNode.setId("tbl-node-invalid");
        tableNode.setTableName("t_orders");
        doReturn(tableNode).when(ctx).getNode();

        TapCodeException ex = assertThrows(TapCodeException.class,
                () -> new HazelcastSourceConcurrentReadDataNode(ctx));
        assertEquals(TapConcurrentReadTableExCode_36.ILLEGAL_NODE_TYPE, ex.getCode(),
                "非 DatabaseNode 必须精确抛出 36002 错误码");
        assertEquals("36002", ex.getCode());
        String[] params = ex.getDynamicDescriptionParameters();
        assertNotNull(params, "必须附带动态参数说明期望类型与实际类型");
        List<String> paramList = Arrays.asList(params);
        assertTrue(paramList.contains(DatabaseNode.class.getName()),
                "动态参数应包含期望类 DatabaseNode，实际=" + paramList);
        assertTrue(paramList.contains(TableNode.class.getName()),
                "动态参数应包含实际类 TableNode，实际=" + paramList);
    }

    @Test
    @DisplayName("ENG-02.2-02 concurrentReadThreadNumber=0 退化为 1 与负数 -1 抛 IllegalArgumentException 边界")
    void eng02_2_02_threadNumberZeroDegradesToOneAndNegativeThrowsIllegalArgument() {
        // 1. threadNumber=0 -> 构造器退化为 1，并在真引擎多表全量同步下完整落库
        DataProcessorContext zeroCtx = mock(DataProcessorContext.class);
        TaskDto zeroTaskDto = new TaskDto();
        zeroTaskDto.setId(new org.bson.types.ObjectId());
        zeroTaskDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC);
        org.mockito.Mockito.when(zeroCtx.getTaskDto()).thenReturn(zeroTaskDto);
        DatabaseNode zeroDb = new DatabaseNode();
        zeroDb.setId("db-zero");
        zeroDb.setEnableConcurrentRead(true);
        zeroDb.setConcurrentReadThreadNumber(0);
        doReturn(zeroDb).when(zeroCtx).getNode();

        HazelcastSourceConcurrentReadDataNode zeroNode = new HazelcastSourceConcurrentReadDataNode(zeroCtx);
        try {
            assertEquals(1, ReflectionTestUtils.getField(zeroNode, "concurrentReadThreadNumber"),
                    "concurrentReadThreadNumber=0 必须退化为 1");
        } finally {
            var pool = (java.util.concurrent.ExecutorService) ReflectionTestUtils.getField(zeroNode, "concurrentReadThreadPool");
            if (pool != null) {
                pool.shutdownNow();
            }
        }

        EngineFeatureHarness.FakePdkPair pair = harness.fakePdkToFakePdk("conc02_zero");
        String t1 = pair.table() + "_1";
        String t2 = pair.table() + "_2";
        String t3 = pair.table() + "_3";
        for (String t : List.of(t1, t2, t3)) {
            pair.source().withDefaultTable(t);
            pair.target().withDefaultTable(t);
            for (int i = 1; i <= 4; i++) {
                pair.source().seedBatchRow(t, Stage6BSnapshotSupport.row(i, t + "_" + i));
            }
        }

        TaskDto task = TaskDtoBuilder.buildFullSyncTask(
                harness.newObjectIdHex(), "it-eng022-02-zero-thread",
                pair.sourceSpec().id, pair.targetSpec().id, List.of(t1, t2, t3));
        Stage6BSnapshotSupport.configureConcurrentRead(task, true, 0);
        List<Field> fields = TaskFixture.defaultTableFields(FakePdkHub.DATABASE_TYPE);
        String taskId = Stage6BSnapshotSupport.prepareAndRunFullSync(
                harness, pair.sourceSpec(), pair.targetSpec(), task,
                List.of(
                        TaskFixture.TableModelSpec.table(t1, fields),
                        TaskFixture.TableModelSpec.table(t2, fields),
                        TaskFixture.TableModelSpec.table(t3, fields)),
                TaskDtoBuilder.SOURCE_NODE_ID, 60);
        for (String t : List.of(t1, t2, t3)) {
            pair.target().awaitTargetRowCount(t, 4, Duration.ofSeconds(30));
            for (int i = 1; i <= 4; i++) {
                assertEquals(t + "_" + i, pair.target().targetRow(t, i).get("name"));
            }
        }
        assertTrue(harness.tm().getErrorEvents(taskId).isEmpty());

        // 2. threadNumber=-1 -> L40 仅判断 ==0 未防御 <0，new ThreadPoolExecutor(-1, -1, ...) 抛 IllegalArgumentException
        DataProcessorContext negCtx = mock(DataProcessorContext.class);
        TaskDto negTaskDto = new TaskDto();
        negTaskDto.setId(new org.bson.types.ObjectId());
        negTaskDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC);
        org.mockito.Mockito.when(negCtx.getTaskDto()).thenReturn(negTaskDto);
        DatabaseNode negDb = new DatabaseNode();
        negDb.setId("db-neg");
        negDb.setEnableConcurrentRead(true);
        negDb.setConcurrentReadThreadNumber(-1);
        doReturn(negDb).when(negCtx).getNode();

        assertThrows(IllegalArgumentException.class,
                () -> new HazelcastSourceConcurrentReadDataNode(negCtx),
                "threadNumber=-1 未防御负数应由 ThreadPoolExecutor 抛出 IllegalArgumentException");
    }
}
