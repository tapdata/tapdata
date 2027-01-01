package com.tapdata.tm.task.service.impl.dagcheckstrategy;

import com.tapdata.tm.commons.alarm.Level;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.dag.process.FieldAddDelProcessorNode;
import com.tapdata.tm.commons.dag.process.FieldProcessorNode;
import com.tapdata.tm.commons.schema.Field;
import com.tapdata.tm.commons.schema.MetadataInstancesDto;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.task.entity.TaskDagCheckLog;
import io.tapdata.testsupport.util.ItAssertions;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * ENG-09.3 TM 侧 DAG 校验策略 {@link FieldAddDelStrategyImpl} 集成测试（{@code tm-l1-lite}，零外部 MongoDB）：
 * <ul>
 *   <li>验证正常部分删列场景输出单条 {@code INFO}（{@code FIELD_ADD_ALL_PASS}）且无 {@code ERROR}；</li>
 *   <li>以 Strict XFAIL 锁定生产缺陷 {@code ENG-09.3-DEF-04}：
 *     <ol>
 *       <li>{@code FieldAddDelStrategyImpl.java:L80} 误将 {@code noneMatch} 写成 {@code anyMatch}，
 *           导致报出 {@code FIELD_ADD_NAME_EMPTY} 或 {@code FIELD_ADD_ALL_DELETE} ERROR 后必然追加 {@code FIELD_ADD_ALL_PASS} INFO；</li>
 *       <li>{@code FieldAddDelStrategyImpl.java:L63-L72} 在 {@code deleteAllFields=true} 且 {@code operations} 为空时漏报全删错误；</li>
 *       <li>{@code FieldAddDelStrategyImpl.java:L63-L72} 在 {@code deleteAllFields=true} 且存在 {@code REMOVE(operand="false")} 撤回字段时误报 {@code FIELD_ADD_ALL_DELETE}。</li>
 *     </ol>
 *   </li>
 * </ul>
 *
 * <p>Refs {@code tapdata/tapdata-baseit#175}.</p>
 */
@Tag("tm-l1-lite")
class FieldAddDelStrategyIT {

    @Test
    @DisplayName("ENG-09.3-TM-01: 正常部分删列仅输出 PASS INFO，无 ERROR 日志")
    void shouldPassWhenRemovingSubsetOfFields() {
        UserDetail user = mockUser("user-pass");
        MetadataInstancesService metadataService = mock(MetadataInstancesService.class);
        FieldAddDelStrategyImpl strategy = new FieldAddDelStrategyImpl();
        strategy.setMetadataInstancesService(metadataService);

        FieldAddDelProcessorNode node = new FieldAddDelProcessorNode();
        node.setId("fad-node-ok");
        node.setName("字段增删-正常");
        node.setDeleteAllFields(false);
        node.setOperations(List.of(op("REMOVE", "secret", "true")));

        when(metadataService.findByNodeId("fad-node-ok", user))
                .thenReturn(List.of(metaWithFields("id", "name", "secret")));

        TaskDto taskDto = syncTaskWithNode(node);
        List<TaskDagCheckLog> logs = strategy.getLogs(taskDto, user, Locale.US);

        assertNotNull(logs);
        assertEquals(1, logs.size(), "正常删列应仅返回 1 条 PASS INFO 日志");
        assertEquals(Level.INFO, logs.get(0).getGrade());
        assertFalse(logs.stream().anyMatch(l -> Level.ERROR.equals(l.getGrade())), "正常删列不应产生 ERROR 日志");
    }

    @Test
    @DisplayName("ENG-09.3-TM-02: 锁定 DEF-04 — L80 anyMatch 反转、deleteAllFields 空操作漏报与撤回字段误报")
    void shouldLockFieldAddDelStrategyDefects() {
        UserDetail user = mockUser("user-def04");
        MetadataInstancesService metadataService = mock(MetadataInstancesService.class);
        FieldAddDelStrategyImpl strategy = new FieldAddDelStrategyImpl();
        strategy.setMetadataInstancesService(metadataService);

        // 1. 节点名为空：L55 产出 FIELD_ADD_NAME_EMPTY ERROR，但 L80 anyMatch 反转又追加了 FIELD_ADD_ALL_PASS INFO
        FieldAddDelProcessorNode emptyNameNode = new FieldAddDelProcessorNode();
        emptyNameNode.setId("fad-empty-name");
        emptyNameNode.setName("");
        emptyNameNode.setDeleteAllFields(false);
        emptyNameNode.setOperations(List.of(op("REMOVE", "secret", "true")));
        when(metadataService.findByNodeId("fad-empty-name", user))
                .thenReturn(List.of(metaWithFields("id", "name", "secret")));

        List<TaskDagCheckLog> emptyNameLogs = strategy.getLogs(syncTaskWithNode(emptyNameNode), user, Locale.US);
        assertNotNull(emptyNameLogs);
        assertTrue(emptyNameLogs.stream().anyMatch(l -> Level.ERROR.equals(l.getGrade())),
                "节点名为空应产出 FIELD_ADD_NAME_EMPTY ERROR");

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14144",
                "FieldAddDelStrategyImpl.java:L80 误写 anyMatch（应为 noneMatch），报出 FIELD_ADD_NAME_EMPTY ERROR 后必然追加 FIELD_ADD_ALL_PASS INFO",
                "ENG-09.3-DEF-04",
                () -> assertFalse(emptyNameLogs.stream().anyMatch(l -> Level.INFO.equals(l.getGrade())),
                        "ENG-09.3-DEF-04: 存在 ERROR 时不应追加 FIELD_ADD_ALL_PASS INFO，实际日志=" + emptyNameLogs));

        // 2. deleteAllFields=true 且 operations 为空：应报 FIELD_ADD_ALL_DELETE ERROR，但 L63 CollectionUtils.isNotEmpty(operations) 导致漏报
        FieldAddDelProcessorNode delAllEmptyOpsNode = new FieldAddDelProcessorNode();
        delAllEmptyOpsNode.setId("fad-delall-empty-ops");
        delAllEmptyOpsNode.setName("全删无操作");
        delAllEmptyOpsNode.setDeleteAllFields(true);
        delAllEmptyOpsNode.setOperations(List.of());
        when(metadataService.findByNodeId("fad-delall-empty-ops", user))
                .thenReturn(List.of(metaWithFields("id", "name")));

        List<TaskDagCheckLog> delAllEmptyOpsLogs = strategy.getLogs(syncTaskWithNode(delAllEmptyOpsNode), user, Locale.US);
        assertNotNull(delAllEmptyOpsLogs);

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14144",
                "FieldAddDelStrategyImpl.java:L63-L72 在 deleteAllFields=true 且 operations 为空时跳过判定导致漏报 FIELD_ADD_ALL_DELETE",
                "ENG-09.3-DEF-04",
                () -> assertTrue(delAllEmptyOpsLogs.stream().anyMatch(l -> Level.ERROR.equals(l.getGrade())),
                        "ENG-09.3-DEF-04: deleteAllFields=true 且无撤回/新增操作时应报 FIELD_ADD_ALL_DELETE ERROR，实际日志=" + delAllEmptyOpsLogs));

        // 3. deleteAllFields=true 且存在 REMOVE(operand="false") 撤回字段：字段并未全删，但 L68-L71 忽略 operand="false" 误报 FIELD_ADD_ALL_DELETE
        FieldAddDelProcessorNode delAllWithRollbackNode = new FieldAddDelProcessorNode();
        delAllWithRollbackNode.setId("fad-delall-rollback");
        delAllWithRollbackNode.setName("全删但已撤回主键");
        delAllWithRollbackNode.setDeleteAllFields(true);
        delAllWithRollbackNode.setOperations(List.of(op("REMOVE", "id", "false")));
        when(metadataService.findByNodeId("fad-delall-rollback", user))
                .thenReturn(List.of(metaWithFields("id", "name")));

        List<TaskDagCheckLog> rollbackLogs = strategy.getLogs(syncTaskWithNode(delAllWithRollbackNode), user, Locale.US);
        assertNotNull(rollbackLogs);

        ItAssertions.expectKnownDefectAssertion(
                "TAP-14144",
                "FieldAddDelStrategyImpl.java:L63-L72 在 deleteAllFields=true 且存在 REMOVE(operand=\"false\") 撤回字段时误报 FIELD_ADD_ALL_DELETE",
                "ENG-09.3-DEF-04",
                () -> assertFalse(rollbackLogs.stream().anyMatch(l -> Level.ERROR.equals(l.getGrade())),
                        "ENG-09.3-DEF-04: 存在 REMOVE(operand=false) 撤回保留字段时不应误报 FIELD_ADD_ALL_DELETE ERROR，实际日志=" + rollbackLogs));
    }

    private static UserDetail mockUser(String userId) {
        UserDetail user = mock(UserDetail.class);
        when(user.getUserId()).thenReturn(userId);
        return user;
    }

    private static TaskDto syncTaskWithNode(Node<?> node) {
        TaskDto taskDto = new TaskDto();
        taskDto.setId(new ObjectId());
        taskDto.setSyncType(TaskDto.SYNC_TYPE_SYNC);
        DAG dag = mock(DAG.class);
        when(dag.getNodes()).thenReturn(List.of(node));
        taskDto.setDag(dag);
        return taskDto;
    }

    private static MetadataInstancesDto metaWithFields(String... fieldNames) {
        MetadataInstancesDto dto = new MetadataInstancesDto();
        List<Field> fields = new ArrayList<>();
        for (String name : fieldNames) {
            Field f = new Field();
            f.setFieldName(name);
            fields.add(f);
        }
        dto.setFields(fields);
        return dto;
    }

    private static FieldProcessorNode.Operation op(String op, String field, String operand) {
        FieldProcessorNode.Operation o = new FieldProcessorNode.Operation();
        o.setId("op-" + op + "-" + field);
        o.setOp(op);
        o.setField(field);
        o.setOperand(operand);
        return o;
    }
}
