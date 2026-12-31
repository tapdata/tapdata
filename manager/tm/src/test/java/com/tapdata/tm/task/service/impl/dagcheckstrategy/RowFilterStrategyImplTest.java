package com.tapdata.tm.task.service.impl.dagcheckstrategy;

import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.process.RowFilterProcessorNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.entity.TaskDagCheckLog;
import com.tapdata.tm.utils.MessageUtil;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-09.10 TM 侧行过滤 DAG 校验策略离线单测：
 * 验证正常配置输出 {@code ROW_FILTER_PASS}，并锁定 {@code RowFilterStrategyImpl.java:L57}
 * 误用 {@code anyMatch} 导致空名称或空表达式报错时仍错误追加 {@code ROW_FILTER_PASS} 的生产缺陷。
 *
 * <p>Refs {@code tapdata/tapdata-baseit#182}.</p>
 */
class RowFilterStrategyImplTest {

    private final RowFilterStrategyImpl strategy = new RowFilterStrategyImpl();

    @Test
    @DisplayName("有效行过滤节点应仅输出一条 INFO 级别的 ROW_FILTER_PASS 日志")
    void shouldEmitPassLogForValidRowFilterNode() {
        RowFilterProcessorNode node = new RowFilterProcessorNode();
        node.setId("rf-valid-1");
        node.setName("ValidRowFilter");
        node.setAction("retain");
        node.setExpression("record.id > 0");

        List<TaskDagCheckLog> logs = invokeGetLogs(node);

        assertNotNull(logs);
        assertEquals(1, logs.size());
        assertEquals(Level.INFO, logs.get(0).getGrade());
        assertEquals("ROW_FILTER_PASS", logs.get(0).getLog());
    }

    @Test
    @DisplayName("空名称或空表达式应输出 ERROR 且不应追加 ROW_FILTER_PASS（锁定 RowFilterStrategyImpl.java:L57 anyMatch 缺陷）")
    void shouldNotEmitPassLogWhenNameOrExpressionIsEmpty() {
        RowFilterProcessorNode emptyExprNode = new RowFilterProcessorNode();
        emptyExprNode.setId("rf-empty-expr");
        emptyExprNode.setName("EmptyExprFilter");
        emptyExprNode.setAction("retain");
        emptyExprNode.setExpression("");

        List<TaskDagCheckLog> exprLogs = invokeGetLogs(emptyExprNode);
        assertTrue(exprLogs.stream().anyMatch(l -> Level.ERROR == l.getGrade() && "ROW_FILTER_EXP_EMPTY".equals(l.getLog())),
                "空表达式应输出 ERROR 级别 ROW_FILTER_EXP_EMPTY 日志");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#182/ENG-DEF-RF-05",
                "RowFilterStrategyImpl.java:L57 误用 anyMatch 代替 noneMatch，导致空表达式写入 ERROR 后仍错误追加 ROW_FILTER_PASS",
                "ENG-DEF-RF-05",
                () -> assertFalse(
                        exprLogs.stream().anyMatch(l -> Level.INFO == l.getGrade() && "ROW_FILTER_PASS".equals(l.getLog())),
                        "ENG-DEF-RF-05: 存在 ROW_FILTER_EXP_EMPTY ERROR 时不应追加 ROW_FILTER_PASS 日志，实际日志=" + exprLogs));

        RowFilterProcessorNode emptyNameNode = new RowFilterProcessorNode();
        emptyNameNode.setId("rf-empty-name");
        emptyNameNode.setName("");
        emptyNameNode.setAction("retain");
        emptyNameNode.setExpression("record.id > 0");

        List<TaskDagCheckLog> nameLogs = invokeGetLogs(emptyNameNode);
        assertTrue(nameLogs.stream().anyMatch(l -> Level.ERROR == l.getGrade() && "ROW_FILTER_NAME_EMPTY".equals(l.getLog())),
                "空名称应输出 ERROR 级别 ROW_FILTER_NAME_EMPTY 日志");

        ItAssertions.expectKnownDefectAssertion(
                "tapdata/tapdata-baseit#182/ENG-DEF-RF-05",
                "RowFilterStrategyImpl.java:L57 误用 anyMatch 代替 noneMatch，导致空名称写入 ERROR 后仍错误追加 ROW_FILTER_PASS",
                "ENG-DEF-RF-05",
                () -> assertFalse(
                        nameLogs.stream().anyMatch(l -> Level.INFO == l.getGrade() && "ROW_FILTER_PASS".equals(l.getLog())),
                        "ENG-DEF-RF-05: 存在 ROW_FILTER_NAME_EMPTY ERROR 时不应追加 ROW_FILTER_PASS 日志，实际日志=" + nameLogs));
    }

    private List<TaskDagCheckLog> invokeGetLogs(RowFilterProcessorNode node) {
        DAG dag = mock(DAG.class);
        when(dag.getNodes()).thenReturn(List.of(node));

        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        taskDto.setDag(dag);

        UserDetail userDetail = mock(UserDetail.class);
        when(userDetail.getUserId()).thenReturn("it-user");

        try (MockedStatic<MessageUtil> msgMock = Mockito.mockStatic(MessageUtil.class)) {
            msgMock.when(() -> MessageUtil.getDagCheckMsg(any(), anyString()))
                    .thenAnswer(inv -> inv.getArgument(1, String.class));
            msgMock.when(() -> MessageUtil.getDagCheckMsg(any(), anyString(), any()))
                    .thenAnswer(inv -> inv.getArgument(1, String.class));
            msgMock.when(() -> MessageUtil.dagNodeName(any(), any()))
                    .thenReturn(null);
            return strategy.getLogs(taskDto, userDetail, Locale.ENGLISH);
        }
    }
}
