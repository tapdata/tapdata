package com.tapdata.tm.task.service;

import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.process.FieldCalcProcessorNode;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.entity.TaskDagCheckLog;
import com.tapdata.tm.task.service.impl.dagcheckstrategy.FieldCalculateStrategyImpl;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * ENG-09.6（{@code FIELD_CALC_PROCESSOR}）TM DAG 校验伴生集成测试（零外库）：
 * 验证 {@link FieldCalculateStrategyImpl#getLogs(TaskDto, UserDetail, Locale)} 在单合法节点、
 * 空名称节点及多字段计算节点场景下的日志契约，并锁定 {@code TAP-14172}（{@code anyMatch} 反转缺陷）。
 *
 * <p>Refs {@code tapdata/tapdata-baseit#178}.</p>
 */
class FieldCalcDagCheckIT {

    @Test
    @DisplayName("ENG-09.6-006 (TM): FieldCalculateStrategyImpl.getLogs 空名称与多节点校验并锁定 TAP-14172")
    void shouldReportAccurateDagCheckLogsForFieldCalcNodes() {
        FieldCalculateStrategyImpl strategy = new FieldCalculateStrategyImpl();
        UserDetail user = new UserDetail("u-fc", "fc-tester", "fc-tester", "pwd", "user", "acc", false, false, false, false, List.of());

        // 1. 单合法节点基线：应产出 1 条 INFO PASS 日志且无 ERROR
        FieldCalcProcessorNode validSingle = calcNode("fc-valid-1", "PriceCalc");
        List<TaskDagCheckLog> singleLogs = strategy.getLogs(syncTaskWithNodes(List.of(validSingle)), user, Locale.US);
        assertNotNull(singleLogs);
        assertEquals(1, singleLogs.size());
        assertEquals(Level.INFO, singleLogs.get(0).getGrade());
        assertEquals("fc-valid-1", singleLogs.get(0).getNodeId());

        // 2. 空名称节点：应仅产出 ERROR（FIELD_CALC_NAME_EMPTY），绝不应同时紧跟一条矛盾的 INFO PASS
        FieldCalcProcessorNode emptyNameNode = calcNode("fc-empty", "");
        List<TaskDagCheckLog> emptyLogs = strategy.getLogs(syncTaskWithNodes(List.of(emptyNameNode)), user, Locale.US);
        assertNotNull(emptyLogs);
        assertTrue(emptyLogs.stream().anyMatch(l -> "fc-empty".equals(l.getNodeId()) && Level.ERROR.equals(l.getGrade())),
                "空名称节点必须产生 Level.ERROR 校验日志");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14172",
                "FieldCalculateStrategyImpl.java:L49-L55 误用 anyMatch 而非 noneMatch，节点名称为空报 ERROR 后紧跟一条矛盾的 FIELD_CALC_PASS INFO 日志",
                "TAP-14172",
                () -> assertFalse(
                        emptyLogs.stream().anyMatch(l -> "fc-empty".equals(l.getNodeId()) && Level.INFO.equals(l.getGrade())),
                        "TAP-14172: 名称为空的节点报 ERROR 后绝不应再产出 Level.INFO PASS 日志，实际 logs=" + emptyLogs.size()));

        // 3. 多合法节点场景：两个合法节点均应各自产出 1 条 INFO PASS 日志
        FieldCalcProcessorNode validA = calcNode("fc-a", "CalcA");
        FieldCalcProcessorNode validB = calcNode("fc-b", "CalcB");
        List<TaskDagCheckLog> multiLogs = strategy.getLogs(syncTaskWithNodes(List.of(validA, validB)), user, Locale.US);
        assertNotNull(multiLogs);
        assertTrue(multiLogs.stream().anyMatch(l -> "fc-a".equals(l.getNodeId()) && Level.INFO.equals(l.getGrade())),
                "第一个合法节点 fc-a 应产生 Level.INFO PASS 日志");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14172",
                "FieldCalculateStrategyImpl.java:L49-L55 误用 anyMatch，多节点场景下第二个合法节点丢失 FIELD_CALC_PASS INFO 日志",
                "TAP-14172",
                () -> assertTrue(
                        multiLogs.stream().anyMatch(l -> "fc-b".equals(l.getNodeId()) && Level.INFO.equals(l.getGrade())),
                        "TAP-14172: 第二个合法节点 fc-b 应同样产生 Level.INFO PASS 日志，实际 logs=" + multiLogs.size()));
    }

    private static FieldCalcProcessorNode calcNode(String id, String name) {
        FieldCalcProcessorNode node = new FieldCalcProcessorNode();
        node.setId(id);
        node.setName(name);
        return node;
    }

    private static TaskDto syncTaskWithNodes(List<com.tapdata.tm.commons.dag.Node> nodes) {
        TaskDto task = new TaskDto();
        task.setId(new ObjectId());
        task.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        Dag dag = new Dag();
        dag.setNodes(nodes);
        dag.setEdges(List.of());
        task.setDag(DAG.build(dag));
        return task;
    }
}
