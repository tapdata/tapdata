package com.tapdata.tm.dag;

import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Edge;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.check.DAGCheckUtil;
import com.tapdata.tm.commons.dag.logCollector.LogCollectorNode;
import com.tapdata.tm.commons.dag.nodes.CacheNode;
import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.dag.nodes.TableNode;
import com.tapdata.tm.commons.dag.process.FieldRenameProcessorNode;
import com.tapdata.tm.commons.dag.process.JoinProcessorNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.Message;
import io.tapdata.testsupport.annotation.ItTags;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * TM-02.2（tapdata/tapdata-baseit#8，PR 改动触发，L1-lite 4 条原子用例）：
 * DAG 静态拓扑校验（尾节点非数据节点、日志挖掘/共享缓存豁免、表达式选表豁免、禁用节点剔除与 Join 节点单输入级联禁用）。
 */
@Tag(ItTags.TM_L1_LITE)
@Tag(ItTags.CARRIER_L1_LITE)
@Tag(ItTags.PR_ON_CHANGE)
@Timeout(30)
@DisplayName("TM-02.2 DAG 静态拓扑校验、豁免与 Join 级联禁用（L1-lite）")
class DagStaticValidationIT {

    @Test
    @DisplayName("TM-02.2-01 尾节点非数据节点触发 DAG.TailIsNotData 静态校验错误且不误报源节点错误")
    void tm02_2_01_shouldReportTailIsNotDataWhenSinkIsProcessorNode() {
        // 1. 最小链路：源 TableNode -> 加工节点 FieldRenameProcessorNode（无目标数据节点）
        TableNode src1 = tableNode("src-1", "orders");
        FieldRenameProcessorNode proc1 = new FieldRenameProcessorNode();
        proc1.setId("proc-1");
        proc1.setName("rename-1");

        DAG twoNodeDag = buildDag(List.of(src1, proc1), List.of(new Edge("src-1", "proc-1")));
        Set<String> codesTwoNode = collectErrorCodes(twoNodeDag.validate());
        assertAll("源数据节点 -> 加工节点必须报 DAG.TailIsNotData 且不误报源错误",
                () -> assertTrue(codesTwoNode.contains("DAG.TailIsNotData"), "缺少 DAG.TailIsNotData，实际=" + codesTwoNode),
                () -> assertFalse(codesTwoNode.contains("DAG.SourceIsNotData"), "不应误报 DAG.SourceIsNotData，实际=" + codesTwoNode)
        );

        // 2. 双数据节点满足 >=2 后再接加工尾节点（src-1 -> mid-tbl -> proc-2），精确隔离仅报 DAG.TailIsNotData
        TableNode src2 = tableNode("src-2", "orders");
        TableNode midTbl = tableNode("mid-tbl", "orders_mid");
        FieldRenameProcessorNode proc2 = new FieldRenameProcessorNode();
        proc2.setId("proc-2");
        proc2.setName("rename-tail");

        DAG threeNodeDag = buildDag(List.of(src2, midTbl, proc2),
                List.of(new Edge("src-2", "mid-tbl"), new Edge("mid-tbl", "proc-2")));
        Set<String> codesThreeNode = collectErrorCodes(threeNodeDag.validate());
        assertEquals(Set.of("DAG.TailIsNotData"), codesThreeNode, "满足数据节点>=2时应仅报 DAG.TailIsNotData");
    }

    @Test
    @DisplayName("TM-02.2-02 日志挖掘与共享缓存 DAG 豁免静态拓扑校验（无边单节点不报 DAG.NotEdges/DAG.NodeTooFew）")
    void tm02_2_02_shouldExemptLogCollectorAndShareCacheDagsFromStaticValidation() {
        // 1. 源节点 catalog=logCollector 的单节点无边 DAG
        LogCollectorNode logNode = new LogCollectorNode();
        logNode.setId("lc-1");
        logNode.setName("log-collector");
        DAG logCollectorDag = buildDag(List.of(logNode), List.of());

        assertTrue(logCollectorDag.isLogCollectorDag());
        Map<String, List<Message>> logErrors = logCollectorDag.validate();
        assertTrue(logErrors.isEmpty(), "日志挖掘 DAG 应豁免静态拓扑校验，实际错误=" + logErrors);

        // 2. 任意节点 catalog=memCache 的单节点无边 DAG（及带孤立节点的共享缓存 DAG）
        CacheNode cacheNode = new CacheNode();
        cacheNode.setId("mc-1");
        cacheNode.setName("mem-cache");
        DAG shareCacheDag = buildDag(List.of(cacheNode), List.of());

        assertTrue(shareCacheDag.isShareCacheDag());
        Map<String, List<Message>> cacheErrors = shareCacheDag.validate();
        assertTrue(cacheErrors.isEmpty(), "共享缓存 DAG 应豁免静态拓扑校验，实际错误=" + cacheErrors);

        // 3. 日志挖掘 / 共享缓存 DAG 即使携带悬空边，validate() 遍历节点时也不应因 null 顶点抛 NPE
        DAG danglingLogDag = buildDag(List.of(logNode), List.of(new Edge("lc-1", "ghost-node")));
        assertTrue(danglingLogDag.validate().isEmpty(), "日志挖掘 DAG 携带悬空目标边调用 validate() 不得抛 NPE");
        DAG danglingCacheDag = buildDag(List.of(cacheNode), List.of(new Edge("mc-1", "ghost-node")));
        assertTrue(danglingCacheDag.validate().isEmpty(), "共享缓存 DAG 携带悬空目标边调用 validate() 不得抛 NPE");
    }

    @Test
    @DisplayName("TM-02.2-03 迁移任务表达式选表豁免 DAG.MigrateTaskNotContainsTable，非 expression 精准报错")
    void tm02_2_03_shouldExemptExpressionTableSelectionFromMigrateNotContainsTable() {
        // 1. migrateTableSelectType = "expression" 且 tableNames 为空 -> 放行
        DatabaseNode exprSrc = databaseNode("src-expr", null, "expression");
        DatabaseNode exprTgt = databaseNode("tgt-expr", null, null);
        DAG exprDag = buildDag(List.of(exprSrc, exprTgt), List.of(new Edge("src-expr", "tgt-expr")));
        assertTrue(exprDag.validate().isEmpty(), "expression 选表应豁免 DAG.MigrateTaskNotContainsTable");

        // 2. migrateTableSelectType = null 且 tableNames 为空 -> DAG.MigrateTaskNotContainsTable
        DatabaseNode nullTypeSrc = databaseNode("src-null", List.of(), null);
        DatabaseNode nullTypeTgt = databaseNode("tgt-null", null, null);
        DAG nullTypeDag = buildDag(List.of(nullTypeSrc, nullTypeTgt), List.of(new Edge("src-null", "tgt-null")));
        assertEquals(Set.of("DAG.MigrateTaskNotContainsTable"), collectErrorCodes(nullTypeDag.validate()));

        // 3. migrateTableSelectType = "selectable" 且 tableNames 为空 -> DAG.MigrateTaskNotContainsTable
        DatabaseNode selectableSrc = databaseNode("src-sel", List.of(), "selectable");
        DatabaseNode selectableTgt = databaseNode("tgt-sel", null, null);
        DAG selectableDag = buildDag(List.of(selectableSrc, selectableTgt), List.of(new Edge("src-sel", "tgt-sel")));
        assertEquals(Set.of("DAG.MigrateTaskNotContainsTable"), collectErrorCodes(selectableDag.validate()));
    }

    @Test
    @DisplayName("TM-02.2-04 禁用节点剔除与 DAGCheckUtil#checkJoinNode 单输入禁用/缺失自动级联禁用并产出 DAG.JonNode")
    void tm02_2_04_shouldFilterDisabledNodesAndCascadeDisableJoinNodeWithInvalidInputs() {
        // 1. 合法链路外带一个 attrs.disabled=true 的孤立节点 -> DAG#validate 先剔除禁用节点后校验通过
        TableNode src = tableNode("s1", "orders");
        TableNode tgt = tableNode("t1", "orders_out");
        FieldRenameProcessorNode disabledIsolated = new FieldRenameProcessorNode();
        disabledIsolated.setId("disabled-iso");
        disabledIsolated.setName("disabled-isolated");
        disabledIsolated.setAttrs(new HashMap<>(Map.of("disabled", true)));

        DAG dagWithDisabledIsolated = buildDag(List.of(src, tgt, disabledIsolated), List.of(new Edge("s1", "t1")));
        assertTrue(dagWithDisabledIsolated.validate().isEmpty(), "已禁用孤立节点被剔除后合法 DAG 应校验通过");

        // 2. 未禁用的 JoinProcessorNode 经 DAG#validate：两个源之一已 attrs.disabled=true（剔除后输入边数变为 1 != 2）
        TableNode leftSrc = tableNode("left-1", "orders");
        TableNode rightDisabledSrc = tableNode("right-1", "customers");
        rightDisabledSrc.setAttrs(new HashMap<>(Map.of("disabled", true)));
        JoinProcessorNode joinInDag = new JoinProcessorNode();
        joinInDag.setId("join-1");
        joinInDag.setName("orders-join-customers");
        joinInDag.setLeftNodeId("left-1");
        joinInDag.setRightNodeId("right-1");
        TableNode joinTarget = tableNode("tgt-join", "orders_wide");

        DAG joinDag = buildDag(
                List.of(leftSrc, rightDisabledSrc, joinInDag, joinTarget),
                List.of(
                        new Edge("left-1", "join-1"),
                        new Edge("right-1", "join-1"),
                        new Edge("join-1", "tgt-join")));
        Set<String> joinValidateCodes = collectErrorCodes(joinDag.validate());
        assertTrue(joinValidateCodes.contains("DAG.JonNode"),
                "单输入被禁用导致 Join 输入不为 2 时必须产出源码拼写 DAG.JonNode，实际=" + joinValidateCodes);

        // 3. 直接调用 DAGCheckUtil#checkJoinNode 覆盖三个精确分支：输入数!=2、前驱节点缺失、前驱节点已禁用 -> 均产出 DAG.JonNode 且将 Join 节点置 disabled=true
        // 分支 A: 仅 1 条输入边
        JoinProcessorNode joinOneInput = new JoinProcessorNode();
        joinOneInput.setId("j-one");
        joinOneInput.setName("join-one-input");
        joinOneInput.setLeftNodeId("a");
        joinOneInput.setRightNodeId("b");
        List<Message> msgsOne = new ArrayList<>();
        DAGCheckUtil.checkJoinNode(joinOneInput, List.of(new Edge("a", "j-one")), msgsOne);
        assertAll("输入边数!=2 时产出 DAG.JonNode 并级联禁用 Join 节点",
                () -> assertEquals(1, msgsOne.size()),
                () -> assertEquals("DAG.JonNode", msgsOne.get(0).getCode()),
                () -> assertTrue(joinOneInput.isDisabled()),
                () -> assertTrue(joinOneInput.disabledNode())
        );

        // 分支 B: 2 条输入边但其中一个前驱节点缺失（dag.getNode == null）
        TableNode existLeft = tableNode("exist-l", "orders");
        JoinProcessorNode joinMissingPred = new JoinProcessorNode();
        joinMissingPred.setId("j-miss");
        joinMissingPred.setName("join-missing-pred");
        joinMissingPred.setLeftNodeId("exist-l");
        joinMissingPred.setRightNodeId("ghost-r");
        DAG missingPredDag = buildDag(List.of(existLeft, joinMissingPred), List.of());
        joinMissingPred.setDag(missingPredDag);
        List<Message> msgsMiss = new ArrayList<>();
        DAGCheckUtil.checkJoinNode(joinMissingPred,
                List.of(new Edge("exist-l", "j-miss"), new Edge("ghost-r", "j-miss")), msgsMiss);
        assertAll("前驱节点缺失时产出 DAG.JonNode 并级联禁用 Join 节点",
                () -> assertEquals(1, msgsMiss.size()),
                () -> assertEquals("DAG.JonNode", msgsMiss.get(0).getCode()),
                () -> assertTrue(joinMissingPred.isDisabled()),
                () -> assertTrue(joinMissingPred.disabledNode())
        );

        // 分支 C: 2 条输入边且两个前驱都在 DAG 中，但右前驱 attrs.disabled=true
        TableNode activeLeft = tableNode("act-l", "orders");
        TableNode disabledRight = tableNode("dis-r", "customers");
        disabledRight.setAttrs(new HashMap<>(Map.of("disabled", true)));
        JoinProcessorNode joinDisabledPred = new JoinProcessorNode();
        joinDisabledPred.setId("j-dis");
        joinDisabledPred.setName("join-disabled-pred");
        joinDisabledPred.setLeftNodeId("act-l");
        joinDisabledPred.setRightNodeId("dis-r");
        DAG disabledPredDag = buildDag(
                List.of(activeLeft, disabledRight, joinDisabledPred),
                List.of(new Edge("act-l", "j-dis"), new Edge("dis-r", "j-dis")));
        List<Message> msgsDis = new ArrayList<>();
        DAGCheckUtil.checkJoinNode(joinDisabledPred, disabledPredDag.getEdges(), msgsDis);
        assertAll("前驱节点已禁用时产出 DAG.JonNode 并级联禁用 Join 节点",
                () -> assertEquals(1, msgsDis.size()),
                () -> assertEquals("DAG.JonNode", msgsDis.get(0).getCode()),
                () -> assertTrue(joinDisabledPred.isDisabled()),
                () -> assertTrue(joinDisabledPred.disabledNode())
        );
    }

    @Test
    @DisplayName("TM-02.2-05 A -> B <-> C 环图构造不触发 parseLinkedNode 死循环 OOM 并返回 DAG.IsCyclic")
    void tm02_2_05_shouldNotOomOnCyclicDagAndReportIsCyclic() {
        TableNode nodeA = tableNode("node-a", "orders");
        FieldRenameProcessorNode nodeB = new FieldRenameProcessorNode();
        nodeB.setId("node-b");
        nodeB.setName("proc-b");
        TableNode nodeC = tableNode("node-c", "orders_out");

        DAG cyclicDag = buildDag(
                List.of(nodeA, nodeB, nodeC),
                List.of(new Edge("node-a", "node-b"), new Edge("node-b", "node-c"), new Edge("node-c", "node-b")));

        Set<String> codes = collectErrorCodes(cyclicDag.validate());
        assertTrue(codes.contains("DAG.IsCyclic"), "环图必须产出 DAG.IsCyclic，实际=" + codes);
    }

    private static TableNode tableNode(String id, String tableName) {
        TableNode node = new TableNode();
        node.setId(id);
        node.setName(tableName);
        node.setTableName(tableName);
        node.setConnectionId("conn-" + id);
        return node;
    }

    private static DatabaseNode databaseNode(String id, List<String> tableNames, String selectType) {
        DatabaseNode node = new DatabaseNode();
        node.setId(id);
        node.setName(id);
        node.setConnectionId("conn-" + id);
        node.setTableNames(tableNames);
        node.setMigrateTableSelectType(selectType);
        return node;
    }

    private static DAG buildDag(List<Node> nodes, List<Edge> edges) {
        Dag raw = new Dag();
        raw.setNodes(nodes);
        raw.setEdges(edges);
        return DAG.build(raw);
    }

    private static Set<String> collectErrorCodes(Map<String, List<Message>> messages) {
        return messages.values().stream()
                .flatMap(List::stream)
                .map(Message::getCode)
                .collect(Collectors.toSet());
    }
}
