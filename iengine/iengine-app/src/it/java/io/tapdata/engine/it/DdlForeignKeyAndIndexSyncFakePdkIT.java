package io.tapdata.engine.it;

import com.tapdata.entity.task.context.DataProcessorContext;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import io.tapdata.entity.event.ddl.index.TapCreateIndexEvent;
import io.tapdata.entity.schema.TapConstraint;
import io.tapdata.entity.schema.TapConstraintMapping;
import io.tapdata.entity.schema.TapIndex;
import io.tapdata.entity.schema.TapIndexField;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.flow.engine.V2.index.PdkIndexService;
import io.tapdata.flow.engine.V2.node.hazelcast.data.pdk.HazelcastTargetPdkDataNode;
import io.tapdata.observable.logging.ObsLogger;
import io.tapdata.pdk.apis.context.TapConnectorContext;
import io.tapdata.pdk.apis.functions.ConnectorFunctions;
import io.tapdata.pdk.apis.functions.connection.GetTableInfoFunction;
import io.tapdata.pdk.apis.functions.connection.TableInfo;
import io.tapdata.pdk.apis.functions.connector.target.CreateConstraintFunction;
import io.tapdata.pdk.apis.functions.connector.target.CreateIndexFunction;
import io.tapdata.pdk.apis.functions.connector.target.QueryConstraintsFunction;
import io.tapdata.pdk.apis.functions.connector.target.QueryIndexesFunction;
import io.tapdata.pdk.apis.spec.TapNodeSpecification;
import io.tapdata.pdk.core.api.ConnectorNode;
import io.tapdata.schema.TapTableMap;
import io.tapdata.testsupport.annotation.EngineFakePdk;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * ENG-06.5 {@link PdkIndexService} 忠实读写通道契约与 {@code syncIndex}/{@code createForeignKeyConstraints} 缺函数降级（Fake-PDK 零外库）。
 *
 * <p>覆盖 {@code ENG-06.5-08}、{@code ENG-06.5-09} 共 2 条 Fake-PDK 原子用例。
 */
@EngineFakePdk
@Tag("engine-l1-lite")
@Tag(ItTags.PR_ON_CHANGE)
@DisplayName("ENG-06.5 PdkIndexService 无状态忠实通道与 syncIndex/外键缺函数降级（Fake-PDK 零外库）")
class DdlForeignKeyAndIndexSyncFakePdkIT {

    @Test
    @DisplayName("ENG-06.5-08 PdkIndexService 多批次累积查询不过滤、缺 QueryIndexesFunction 返回空列表、缺 CreateIndexFunction 显式抛 UnsupportedOperationException")
    void eng06_5_08_pdkIndexServiceFaithfulReadWriteContract() throws Throwable {
        PdkIndexService service = new PdkIndexService();
        TapTable table = new TapTable("orders");

        // 1. queryIndexes 跨多批次 consumer 回调累积全部物理索引（含同名/不同列），不做任何过滤
        TapIndex idx1 = new TapIndex().name("idx_dup_name").unique(false)
                .indexField(new TapIndexField().name("col_a").fieldAsc(true));
        TapIndex idx2 = new TapIndex().name("idx_dup_name").unique(true)
                .indexField(new TapIndexField().name("col_b").fieldAsc(false));
        TapIndex idx3 = new TapIndex().name("idx_c").unique(false)
                .indexField(new TapIndexField().name("col_c").fieldAsc(true));

        QueryIndexesFunction multiBatchQuery = (ctx, t, consumer) -> {
            consumer.accept(List.of(idx1));
            consumer.accept(null);
            consumer.accept(List.of(idx2, idx3));
        };
        ConnectorFunctions readFuncs = new ConnectorFunctions();
        readFuncs.supportQueryIndexes(multiBatchQuery);
        ConnectorNode readConn = mockConnectorNode(readFuncs, List.of());

        List<TapIndex> queried = service.queryIndexes(readConn, table);
        assertEquals(3, queried.size(), "PdkIndexService#queryIndexes 必须跨多批次忠实累积全部 3 条索引且不按名过滤");
        assertEquals(List.of(idx1, idx2, idx3), queried);

        // 2. 缺 QueryIndexesFunction 返回空列表不抛异常
        ConnectorNode noQueryConn = mockConnectorNode(new ConnectorFunctions(), List.of());
        List<TapIndex> emptyResult = service.queryIndexes(noQueryConn, table);
        assertTrue(emptyResult.isEmpty(), "缺 QueryIndexesFunction 应返回空列表不抛异常");

        // 3. createIndex 正向忠实下发
        List<TapCreateIndexEvent> sent = new ArrayList<>();
        ConnectorFunctions writeFuncs = new ConnectorFunctions();
        writeFuncs.supportCreateIndex((ctx, t, ev) -> sent.add(ev));
        ConnectorNode writeConn = mockConnectorNode(writeFuncs, List.of());
        TapCreateIndexEvent createEv = new TapCreateIndexEvent().indexList(List.of(idx2));
        createEv.setTableId("orders");
        service.createIndex(writeConn, table, createEv);
        assertEquals(1, sent.size(), "PdkIndexService#createIndex 应忠实下发创建事件");
        assertEquals(idx2, sent.get(0).getIndexList().get(0));

        // 4. createIndex 缺 CreateIndexFunction 显式抛 UnsupportedOperationException，绝不静默跳过
        ConnectorNode noCreateConn = mockConnectorNode(new ConnectorFunctions(), List.of());
        UnsupportedOperationException ex = assertThrows(
                UnsupportedOperationException.class,
                () -> service.createIndex(noCreateConn, table, createEv));
        assertEquals("Connector does not support create index", ex.getMessage());
    }

    @Test
    @DisplayName("ENG-06.5-09 syncIndex 缺 3 类函数静默跳过（红线 #2）与 queryConstraints 缺失/失败后继续下发路径")
    void eng06_5_09_syncIndexMissingFunctionsSkipAndQueryConstraintsFallbackPath() throws Throwable {
        TapTable table = new TapTable("orders_fk_idx");
        TapIndex srcIdx = new TapIndex().name("idx_code").unique(false)
                .indexField(new TapIndexField().name("code").fieldAsc(true));
        table.setIndexList(List.of(srcIdx));

        TapConstraint fk1 = new TapConstraint("fk_orders_cust", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("customers")
                .add(new TapConstraintMapping().foreignKey("cust_id").referenceKey("id"));
        TapConstraint fk2 = new TapConstraint("fk_orders_prod", TapConstraint.ConstraintType.FOREIGN_KEY)
                .referencesTable("products")
                .add(new TapConstraintMapping().foreignKey("prod_id").referenceKey("id"));
        table.setConstraintList(List.of(fk1, fk2));

        TapTableMap<String, TapTable> tapTableMap = TapTableMap.create("tgt-skip-node");
        tapTableMap.putNew(table.getId(), table, "qn_" + table.getId());

        DatabaseNode nodeDto = new DatabaseNode();
        nodeDto.setId("tgt-skip-node");
        nodeDto.setSyncIndexEnable(true);
        nodeDto.setSyncForeignKeyEnable(true);

        TaskDto taskDto = new TaskDto();
        taskDto.setSyncType(TaskDto.SYNC_TYPE_MIGRATE);
        taskDto.setType(com.tapdata.tm.commons.task.dto.ParentTaskDto.TYPE_INITIAL_SYNC_CDC);
        DataProcessorContext ctx = mock(DataProcessorContext.class);
        when(ctx.getNode()).thenReturn((com.tapdata.tm.commons.dag.Node) nodeDto);
        when(ctx.getTaskDto()).thenReturn(taskDto);
        when(ctx.getTapTableMap()).thenReturn(tapTableMap);

        CreateIndexFunction spyCreateIdx = mock(CreateIndexFunction.class);
        GetTableInfoFunction okTableInfo = (c, t) -> TableInfo.create().numOfRows(10L);
        QueryIndexesFunction okQueryIdx = (c, t, consumer) -> consumer.accept(Collections.emptyList());

        // 1a. 缺 CreateIndexFunction
        ObsLogger logNoCreate = mock(ObsLogger.class);
        ConnectorFunctions fNoCreate = new ConnectorFunctions();
        fNoCreate.supportGetTableInfoFunction(okTableInfo);
        fNoCreate.supportQueryIndexes(okQueryIdx);
        TargetAccess nodeNoCreate = new TargetAccess(ctx, mockConnectorNode(fNoCreate, List.of()), logNoCreate);
        nodeNoCreate.callSyncIndex(table.getId(), table, table.getIndexList(), true);
        verify(logNoCreate).warn(contains("does not support create index"));

        // 1b. 缺 GetTableInfoFunction
        ObsLogger logNoInfo = mock(ObsLogger.class);
        ConnectorFunctions fNoInfo = new ConnectorFunctions();
        fNoInfo.supportCreateIndex(spyCreateIdx);
        fNoInfo.supportQueryIndexes(okQueryIdx);
        TargetAccess nodeNoInfo = new TargetAccess(ctx, mockConnectorNode(fNoInfo, List.of()), logNoInfo);
        nodeNoInfo.callSyncIndex(table.getId(), table, table.getIndexList(), true);
        verify(logNoInfo).warn(contains("does not support get table information"));
        verify(spyCreateIdx, never()).createIndex(any(), any(), any());

        // 1c. 缺 QueryIndexesFunction
        ObsLogger logNoQuery = mock(ObsLogger.class);
        ConnectorFunctions fNoQuery = new ConnectorFunctions();
        fNoQuery.supportCreateIndex(spyCreateIdx);
        fNoQuery.supportGetTableInfoFunction(okTableInfo);
        TargetAccess nodeNoQuery = new TargetAccess(ctx, mockConnectorNode(fNoQuery, List.of()), logNoQuery);
        nodeNoQuery.callSyncIndex(table.getId(), table, table.getIndexList(), true);
        verify(logNoQuery).warn(contains("does not support query index"));
        verify(spyCreateIdx, never()).createIndex(any(), any(), any());

        // 2a. 外键缺失 queryConstraintsFunction 或 createConstraintFunction 直接跳过
        AtomicInteger createFkCalls = new AtomicInteger(0);
        ConnectorFunctions fOnlyCreateFk = new ConnectorFunctions();
        fOnlyCreateFk.supportCreateConstraint((c, t, ev, create) -> createFkCalls.incrementAndGet());
        TargetAccess nodeMissingQueryFk = new TargetAccess(
                ctx, mockConnectorNode(fOnlyCreateFk, List.of("disableForeignKey")), mock(ObsLogger.class));
        nodeMissingQueryFk.callCreateForeignKeys(tapTableMap, Set.of(table.getId()));
        assertEquals(0, createFkCalls.get(), "缺 QueryConstraintsFunction 时应直接跳过外键下发");

        // 2b. queryConstraints 在回调已收集部分外键后抛异常：打 warn 后仍将已收集的 tobeCreateForeignKeys 继续下发
        ObsLogger queryErrLog = mock(ObsLogger.class);
        List<List<TapConstraint>> dispatchedConstraints = new ArrayList<>();
        QueryConstraintsFunction partialFailQuery = (c, t, consumer) -> {
            // 先触发 consumer 收集全部 2 条待建外键，随后抛异常模拟查询收尾错误
            consumer.accept(Collections.emptyList());
            throw new RuntimeException("query constraints tail error");
        };
        CreateConstraintFunction captureCreateFk = (c, t, ev, create) -> {
            if (create && ev.getConstraintList() != null) {
                dispatchedConstraints.add(new ArrayList<>(ev.getConstraintList()));
            }
        };
        ConnectorFunctions fPartialFail = new ConnectorFunctions();
        fPartialFail.supportQueryConstraints(partialFailQuery);
        fPartialFail.supportCreateConstraint(captureCreateFk);
        TargetAccess nodePartialFail = new TargetAccess(
                ctx, mockConnectorNode(fPartialFail, List.of("disableForeignKey")), queryErrLog);
        nodePartialFail.callCreateForeignKeys(tapTableMap, Set.of(table.getId()));

        verify(queryErrLog).warn(contains("check whether the foreign key already exists, the query fails"), any(), any());
        assertEquals(1, dispatchedConstraints.size(), "queryConstraints 抛异常后仍应继续调用 createConstraintFunction");
        assertEquals(2, dispatchedConstraints.get(0).size(), "已收集的 2 条 tobeCreateForeignKeys 必须继续下发");
    }

    private static ConnectorNode mockConnectorNode(ConnectorFunctions functions, List<String> tags) {
        ConnectorNode connectorNode = mock(ConnectorNode.class);
        TapConnectorContext connectorContext = mock(TapConnectorContext.class);
        TapNodeSpecification spec = new TapNodeSpecification();
        spec.setId("fake-sink");
        spec.setTags(tags);
        when(connectorContext.getSpecification()).thenReturn(spec);
        when(connectorNode.getConnectorContext()).thenReturn(connectorContext);
        when(connectorNode.getConnectorFunctions()).thenReturn(functions);
        doAnswer(inv -> {
            ((Runnable) inv.getArgument(0)).run();
            return null;
        }).when(connectorNode).applyClassLoaderContext(any(Runnable.class));
        return connectorNode;
    }

    private static final class TargetAccess extends HazelcastTargetPdkDataNode {
        private final ConnectorNode connectorNode;

        TargetAccess(DataProcessorContext ctx, ConnectorNode connectorNode, ObsLogger obsLogger) {
            super(ctx);
            this.connectorNode = connectorNode;
            this.obsLogger = obsLogger;
        }

        @Override
        public ConnectorNode getConnectorNode() {
            return connectorNode;
        }

        @Override
        protected boolean isRunning() {
            return true;
        }

        void callSyncIndex(String tableId, TapTable tapTable, List<TapIndex> indexList, boolean autoCreateTable) {
            syncIndex(tableId, tapTable, indexList, autoCreateTable);
        }

        void callCreateForeignKeys(TapTableMap<String, TapTable> tapTableMap, Set<String> tableIds) {
            createForeignKeyConstraints(tapTableMap, tableIds);
        }
    }
}
