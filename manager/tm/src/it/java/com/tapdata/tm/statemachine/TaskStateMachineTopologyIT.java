package com.tapdata.tm.statemachine;

import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.statemachine.config.TaskStateMachineConfig;
import com.tapdata.tm.statemachine.configuration.StateMachineBuilder;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.enums.TaskState;
import com.tapdata.tm.statemachine.model.StateContext;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.model.TaskStateContext;
import com.tapdata.tm.statemachine.model.TaskStateTrigger;
import com.tapdata.tm.statemachine.model.Transition;
import org.bson.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.data.mongodb.core.query.Update;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("tm-l1-lite")
class TaskStateMachineTopologyIT {

    private static final Map<TaskState, Map<DataFlowEvent, TaskState>> EXPECTED_EDGES = buildExpectedEdges();

    private static Map<TaskState, Map<DataFlowEvent, TaskState>> buildExpectedEdges() {
        Map<TaskState, Map<DataFlowEvent, TaskState>> m = new EnumMap<>(TaskState.class);
        m.put(TaskState.EDIT, Map.of(
                DataFlowEvent.CONFIRM, TaskState.WAIT_START,
                DataFlowEvent.DELETE, TaskState.DELETING,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.WAIT_START, Map.of(
                DataFlowEvent.CONFIRM, TaskState.WAIT_START,
                DataFlowEvent.RENEW, TaskState.RENEWING,
                DataFlowEvent.DELETE, TaskState.DELETING,
                DataFlowEvent.START, TaskState.SCHEDULING,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.SCHEDULING, Map.of(
                DataFlowEvent.STOP, TaskState.SCHEDULING_FAILED,
                DataFlowEvent.FORCE_STOP, TaskState.SCHEDULING_FAILED,
                DataFlowEvent.SCHEDULE_FAILED, TaskState.SCHEDULING_FAILED,
                DataFlowEvent.OVERTIME, TaskState.SCHEDULING_FAILED,
                DataFlowEvent.SCHEDULE_SUCCESS, TaskState.WAITING_RUN,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.SCHEDULING_FAILED, Map.of(
                DataFlowEvent.START, TaskState.SCHEDULING,
                DataFlowEvent.OVERTIME, TaskState.SCHEDULING,
                DataFlowEvent.CONFIRM, TaskState.SCHEDULING_FAILED,
                DataFlowEvent.SCHEDULE_FAILED, TaskState.SCHEDULING_FAILED,
                DataFlowEvent.RENEW, TaskState.RENEWING,
                DataFlowEvent.DELETE, TaskState.DELETING,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.WAITING_RUN, Map.of(
                DataFlowEvent.OVERTIME, TaskState.SCHEDULING,
                DataFlowEvent.SCHEDULE_RESTART, TaskState.SCHEDULING,
                DataFlowEvent.RUNNING, TaskState.RUNNING,
                DataFlowEvent.STOP, TaskState.STOPPING,
                DataFlowEvent.FORCE_STOP, TaskState.STOPPED,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.RUNNING, Map.of(
                DataFlowEvent.OVERTIME, TaskState.SCHEDULING,
                DataFlowEvent.EXIT, TaskState.SCHEDULING,
                DataFlowEvent.COMPLETED, TaskState.DONE,
                DataFlowEvent.ERROR, TaskState.ERROR,
                DataFlowEvent.STOP, TaskState.STOPPING,
                DataFlowEvent.FORCE_STOP, TaskState.STOPPED,
                DataFlowEvent.RUNNING, TaskState.RUNNING
        ));
        m.put(TaskState.ERROR, Map.of(
                DataFlowEvent.CONFIRM, TaskState.ERROR,
                DataFlowEvent.START, TaskState.SCHEDULING,
                DataFlowEvent.RENEW, TaskState.RENEWING,
                DataFlowEvent.DELETE, TaskState.DELETING,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.STOPPING, Map.of(
                DataFlowEvent.ERROR, TaskState.ERROR,
                DataFlowEvent.COMPLETED, TaskState.DONE,
                DataFlowEvent.STOPPED, TaskState.STOPPED,
                DataFlowEvent.FORCE_STOP, TaskState.STOPPED,
                DataFlowEvent.OVERTIME, TaskState.STOPPED
        ));
        m.put(TaskState.STOPPED, Map.of(
                DataFlowEvent.CONFIRM, TaskState.STOPPED,
                DataFlowEvent.STOPPED, TaskState.STOPPED,
                DataFlowEvent.FORCE_STOP, TaskState.STOPPED,
                DataFlowEvent.START, TaskState.SCHEDULING,
                DataFlowEvent.RENEW, TaskState.RENEWING,
                DataFlowEvent.DELETE, TaskState.DELETING,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.RENEWING, Map.of(
                DataFlowEvent.RENEW_DEL_FAILED, TaskState.RENEW_FAILED,
                DataFlowEvent.OVERTIME, TaskState.RENEW_FAILED,
                DataFlowEvent.RENEW_DEL_SUCCESS, TaskState.WAIT_START,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.RENEW_FAILED, Map.of(
                DataFlowEvent.CONFIRM, TaskState.RENEW_FAILED,
                DataFlowEvent.RENEW, TaskState.RENEWING,
                DataFlowEvent.DELETE, TaskState.DELETING,
                DataFlowEvent.RENEW_DEL_FAILED, TaskState.RENEW_FAILED,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.DELETING, Map.of(
                DataFlowEvent.RENEW_DEL_FAILED, TaskState.DELETE_FAILED,
                DataFlowEvent.OVERTIME, TaskState.DELETE_FAILED,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        m.put(TaskState.DONE, Map.of(
                DataFlowEvent.CONFIRM, TaskState.DONE,
                DataFlowEvent.START, TaskState.SCHEDULING,
                DataFlowEvent.RENEW, TaskState.RENEWING,
                DataFlowEvent.DELETE, TaskState.DELETING,
                DataFlowEvent.COMPLETED, TaskState.DONE,
                DataFlowEvent.ERROR, TaskState.ERROR
        ));
        return m;
    }

    private static StateMachineExecutor<TaskState, DataFlowEvent> buildExecutor() {
        TaskStateMachineConfig config = new TaskStateMachineConfig();
        StateMachineExecutor<TaskState, DataFlowEvent> executor = new StateMachineExecutor<>();
        executor.initStateTransition(config, null);
        return executor;
    }

    private static void assertGroupTopology(List<TaskState> states, int expectedUniqueEdges, int expectedMissingCombos) {
        Map<TaskState, Map<DataFlowEvent, Transition<TaskState, DataFlowEvent>>> actual =
                buildExecutor().getStateTransitionMap();
        int uniqueEdges = 0;
        int missingCombos = 0;
        for (TaskState source : states) {
            Map<DataFlowEvent, TaskState> expected = EXPECTED_EDGES.get(source);
            Map<DataFlowEvent, Transition<TaskState, DataFlowEvent>> transitions = actual.get(source);
            assertThat(transitions).as("state %s transitions", source).isNotNull();
            assertThat(transitions).hasSameSizeAs(expected);
            for (DataFlowEvent event : DataFlowEvent.values()) {
                if (expected.containsKey(event)) {
                    Transition<TaskState, DataFlowEvent> transition = transitions.get(event);
                    assertThat(transition).as("%s + %s", source, event).isNotNull();
                    assertThat(transition.getTarget()).as("%s + %s target", source, event).isEqualTo(expected.get(event));
                    uniqueEdges++;
                } else {
                    assertThat(transitions).as("%s should not accept %s", source, event).doesNotContainKey(event);
                    missingCombos++;
                }
            }
        }
        assertThat(uniqueEdges).isEqualTo(expectedUniqueEdges);
        assertThat(missingCombos).isEqualTo(expectedMissingCombos);
    }

    @Test
    @DisplayName("TM-03.1-01: 14 态 × 18 事件基数核验，71 次声明含 2 条精确重复边，去重后 69 唯一边")
    void tm031_01_shouldVerifyEnumCardinalityAndDeduplicatedTransitionCount() {
        assertThat(TaskState.values()).hasSize(14);
        assertThat(DataFlowEvent.values()).hasSize(18);
        assertThat(TaskState.values().length * DataFlowEvent.values().length).isEqualTo(252);

        List<String> declared = new ArrayList<>();
        Map<String, Integer> counts = new LinkedHashMap<>();
        StateMachineBuilder<TaskState, DataFlowEvent> recordingBuilder = new StateMachineBuilder<>() {
            @Override
            public StateMachineBuilder<TaskState, DataFlowEvent> transition(
                    TaskState source, TaskState target, DataFlowEvent event) {
                String key = source.name() + "+" + event.name() + "->" + target.name();
                declared.add(key);
                counts.merge(key, 1, Integer::sum);
                return super.transition(source, target, event);
            }
        };

        new TaskStateMachineConfig().configure(recordingBuilder);

        assertThat(declared).hasSize(71);
        List<String> duplicates = counts.entrySet().stream()
                .filter(e -> e.getValue() > 1)
                .map(Map.Entry::getKey)
                .toList();
        assertThat(duplicates).containsExactlyInAnyOrder(
                "RUNNING+ERROR->ERROR",
                "STOPPING+ERROR->ERROR"
        );
        assertThat(counts).hasSize(69);

        int executorEdges = buildExecutor().getStateTransitionMap().values().stream()
                .mapToInt(Map::size)
                .sum();
        assertThat(executorEdges).isEqualTo(69);
    }

    @Test
    @DisplayName("TM-03.1-02: EDIT / WAIT_START / SCHEDULING 三态 14 条合法边与 40 非法组合")
    void tm031_02_shouldMatchEditWaitStartSchedulingOutboundTopology() {
        assertGroupTopology(
                List.of(TaskState.EDIT, TaskState.WAIT_START, TaskState.SCHEDULING),
                14,
                40
        );
    }

    @Test
    @DisplayName("TM-03.1-03: SCHEDULING_FAILED / WAITING_RUN / RUNNING 三态 20 条合法边与 34 非法组合")
    void tm031_03_shouldMatchSchedulingFailedWaitingRunRunningOutboundTopology() {
        assertGroupTopology(
                List.of(TaskState.SCHEDULING_FAILED, TaskState.WAITING_RUN, TaskState.RUNNING),
                20,
                34
        );
    }

    @Test
    @DisplayName("TM-03.1-04: ERROR / STOPPING / STOPPED 三态 17 条合法边与 37 非法组合")
    void tm031_04_shouldMatchErrorStoppingStoppedOutboundTopology() {
        assertGroupTopology(
                List.of(TaskState.ERROR, TaskState.STOPPING, TaskState.STOPPED),
                17,
                37
        );
    }

    @Test
    @DisplayName("TM-03.1-05: RENEWING / RENEW_FAILED / DELETING / DONE 四态 18 条合法边与总计 69 唯一边")
    void tm031_05_shouldMatchRenewingRenewFailedDeletingDoneOutboundTopology() {
        assertGroupTopology(
                List.of(TaskState.RENEWING, TaskState.RENEW_FAILED, TaskState.DELETING, TaskState.DONE),
                18,
                54
        );
        int totalExpected = EXPECTED_EDGES.values().stream().mapToInt(Map::size).sum();
        assertThat(totalExpected).isEqualTo(69);
    }

    @Test
    @DisplayName("TM-03.1-06: 终态 DELETE_FAILED 零出边，全部 18 事件抛 Transition.Not.Found")
    void tm031_06_shouldRejectAll18EventsOnDeleteFailedWithNotFound() {
        StateMachineExecutor<TaskState, DataFlowEvent> executor = buildExecutor();
        assertThat(executor.getStateTransitionMap()).doesNotContainKey(TaskState.DELETE_FAILED);

        for (DataFlowEvent event : DataFlowEvent.values()) {
            TaskStateContext ctx = contextOf(TaskState.DELETE_FAILED, event);

            BizException ex = assertThrows(BizException.class, () -> executor.handleEvent(ctx));
            assertThat(ex.getErrorCode()).as("DELETE_FAILED + %s", event).isEqualTo("Transition.Not.Found");
        }
    }

    @Test
    @DisplayName("TM-03.1-07: setOperTime 全部 14 态字段更新矩阵（pingTime Long 与 $unset ldpNewTables）")
    void tm031_07_shouldVerifySetOperTimeMatrixAcrossAll14States() throws Exception {
        TaskStateMachineConfig config = new TaskStateMachineConfig();
        Method setOperTime = TaskStateMachineConfig.class.getDeclaredMethod("setOperTime", String.class, Update.class);
        setOperTime.setAccessible(true);

        for (TaskState state : TaskState.values()) {
            Update update = new Update();
            setOperTime.invoke(config, state.getName(), update);
            Document updateDoc = update.getUpdateObject();
            Document set = updateDoc.get("$set", Document.class);
            Document unset = updateDoc.get("$unset", Document.class);

            switch (state.getName()) {
                case TaskDto.STATUS_WAIT_RUN -> {
                    assertThat(set.keySet()).containsExactlyInAnyOrder("scheduledTime", "pingTime");
                    assertThat(set.get("pingTime")).isInstanceOf(Long.class);
                    assertThat(unset).isNull();
                }
                case TaskDto.STATUS_STOPPING -> {
                    assertThat(set.keySet()).containsExactly("stoppingTime");
                    assertThat(unset).isNull();
                }
                case TaskDto.STATUS_RUNNING -> {
                    assertThat(set.keySet()).containsExactlyInAnyOrder("runningTime", "pingTime");
                    assertThat(set.get("pingTime")).isInstanceOf(Long.class);
                    assertThat(unset.keySet()).containsExactly("ldpNewTables");
                }
                case TaskDto.STATUS_ERROR -> {
                    assertThat(set.keySet()).containsExactlyInAnyOrder("errorTime", "stopTime", "scheduleDate");
                    assertThat(set.get("scheduleDate")).isNull();
                    assertThat(unset).isNull();
                }
                case TaskDto.STATUS_STOP -> {
                    assertThat(set.keySet()).containsExactly("stopTime");
                    assertThat(unset).isNull();
                }
                case TaskDto.STATUS_COMPLETE -> {
                    assertThat(set.keySet()).containsExactlyInAnyOrder("stopTime", "finishTime");
                    assertThat(unset).isNull();
                }
                case TaskDto.STATUS_SCHEDULING -> {
                    assertThat(set.keySet()).containsExactly("schedulingTime");
                    assertThat(unset).isNull();
                }
                default -> assertThat(updateDoc).as("state %s should not write oper times", state).isEmpty();
            }
        }
    }

    @Test
    @DisplayName("TM-03.1-08: StateMachineExecutor 四类异常分支纯内存契约校验")
    void tm031_08_shouldEnforceAllFourStateMachineExecutorExceptionBranches() {
        StateMachineExecutor<TaskState, DataFlowEvent> emptyExecutor = new StateMachineExecutor<>();
        TaskStateContext ctx = contextOf(TaskState.EDIT, DataFlowEvent.CONFIRM);
        BizException emptyEx = assertThrows(BizException.class, () -> emptyExecutor.handleEvent(ctx));
        assertThat(emptyEx.getErrorCode()).isEqualTo("IllegalArgument");
        assertThat(emptyEx.getArgs()).containsExactly("transition");

        AtomicBoolean actionCalled = new AtomicBoolean(false);
        AtomicBoolean afterCalled = new AtomicBoolean(false);
        Transition<TaskState, DataFlowEvent> guardedTransition =
                new Transition<>(TaskState.EDIT, TaskState.WAIT_START, DataFlowEvent.CONFIRM)
                        .action(c -> {
                            actionCalled.set(true);
                            return StateMachineResult.ok(1L);
                        })
                        .guard(c -> false)
                        .afterAction(c -> afterCalled.set(true));
        StateMachineExecutor<TaskState, DataFlowEvent> executor = new StateMachineExecutor<>();
        executor.getStateTransitionMap().put(TaskState.EDIT, Map.of(DataFlowEvent.CONFIRM, guardedTransition));

        BizException unsupportedEvent = assertThrows(BizException.class,
                () -> executor.handleEvent(contextOf(TaskState.EDIT, DataFlowEvent.START)));
        assertThat(unsupportedEvent.getErrorCode()).isEqualTo("Transition.Not.Supported");

        BizException guardRejected = assertThrows(BizException.class,
                () -> executor.handleEvent(contextOf(TaskState.EDIT, DataFlowEvent.CONFIRM)));
        assertThat(guardRejected.getErrorCode()).isEqualTo("Transition.Not.Supported");
        assertThat(actionCalled).isFalse();
        assertThat(afterCalled).isFalse();

        BizException missingSource = assertThrows(BizException.class,
                () -> executor.handleEvent(contextOf(TaskState.DELETE_FAILED, DataFlowEvent.CONFIRM)));
        assertThat(missingSource.getErrorCode()).isEqualTo("Transition.Not.Found");
    }

    private static TaskStateContext contextOf(TaskState source, DataFlowEvent event) {
        TaskStateContext ctx = new TaskStateContext();
        ctx.setSource(source);
        ctx.setEvent(event);
        return ctx;
    }
}
