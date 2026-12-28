/**
 * @title: SubTaskStateMachineConfig
 * @description:
 * @author lk
 * @date 2021/11/24
 */
package com.tapdata.tm.statemachine.config;

import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.behavior.BehaviorCode;
import com.tapdata.tm.behavior.entity.BehaviorEntity;
import com.tapdata.tm.behavior.service.BehaviorService;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.statemachine.annotation.EnableStateMachine;
import com.tapdata.tm.statemachine.configuration.AbstractStateMachineConfigurer;
import com.tapdata.tm.statemachine.configuration.StateMachineBuilder;
import com.tapdata.tm.statemachine.enums.DataFlowEvent;
import com.tapdata.tm.statemachine.enums.TaskState;
import com.tapdata.tm.statemachine.model.StateContext;
import com.tapdata.tm.statemachine.model.StateMachineResult;
import com.tapdata.tm.statemachine.model.TaskStateContext;
import java.util.Date;
import java.util.HashMap;
import java.util.function.Function;

import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.repository.TaskRepository;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;

@EnableStateMachine
@Slf4j
public class TaskStateMachineConfig extends AbstractStateMachineConfigurer<TaskState, DataFlowEvent> {


	@Override
	public void configure(StateMachineBuilder<TaskState, DataFlowEvent> builder) {
		builder.transition(TaskState.EDIT, TaskState.WAIT_START, DataFlowEvent.CONFIRM)
				.transition(TaskState.EDIT, TaskState.DELETING, DataFlowEvent.DELETE)
				.transition(TaskState.EDIT, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.WAIT_START, TaskState.WAIT_START, DataFlowEvent.CONFIRM)
				.transition(TaskState.WAIT_START, TaskState.RENEWING, DataFlowEvent.RENEW)
				.transition(TaskState.WAIT_START, TaskState.DELETING, DataFlowEvent.DELETE)
				.transition(TaskState.WAIT_START, TaskState.SCHEDULING, DataFlowEvent.START)
				.transition(TaskState.WAIT_START, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.SCHEDULING, TaskState.SCHEDULING_FAILED, DataFlowEvent.STOP)
				.transition(TaskState.SCHEDULING, TaskState.SCHEDULING_FAILED, DataFlowEvent.FORCE_STOP)
				.transition(TaskState.SCHEDULING, TaskState.SCHEDULING_FAILED, DataFlowEvent.SCHEDULE_FAILED)
				.transition(TaskState.SCHEDULING, TaskState.SCHEDULING_FAILED, DataFlowEvent.OVERTIME)
				.transition(TaskState.SCHEDULING, TaskState.WAITING_RUN, DataFlowEvent.SCHEDULE_SUCCESS)
				.transition(TaskState.SCHEDULING, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.SCHEDULING_FAILED, TaskState.SCHEDULING, DataFlowEvent.START)
				.transition(TaskState.SCHEDULING_FAILED, TaskState.SCHEDULING, DataFlowEvent.OVERTIME)
				.transition(TaskState.SCHEDULING_FAILED, TaskState.SCHEDULING_FAILED, DataFlowEvent.CONFIRM)
				.transition(TaskState.SCHEDULING_FAILED, TaskState.SCHEDULING_FAILED, DataFlowEvent.SCHEDULE_FAILED)
				.transition(TaskState.SCHEDULING_FAILED, TaskState.RENEWING, DataFlowEvent.RENEW)
				.transition(TaskState.SCHEDULING_FAILED, TaskState.DELETING, DataFlowEvent.DELETE)
				.transition(TaskState.SCHEDULING_FAILED, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.WAITING_RUN, TaskState.SCHEDULING, DataFlowEvent.OVERTIME)
				.transition(TaskState.WAITING_RUN, TaskState.SCHEDULING, DataFlowEvent.SCHEDULE_RESTART)
				.transition(TaskState.WAITING_RUN, TaskState.RUNNING, DataFlowEvent.RUNNING)
				.transition(TaskState.WAITING_RUN, TaskState.STOPPING, DataFlowEvent.STOP)
				.transition(TaskState.WAITING_RUN, TaskState.STOPPED, DataFlowEvent.FORCE_STOP)
				.transition(TaskState.WAITING_RUN, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.RUNNING, TaskState.SCHEDULING, DataFlowEvent.OVERTIME)
				.transition(TaskState.RUNNING, TaskState.SCHEDULING, DataFlowEvent.EXIT)
				.transition(TaskState.RUNNING, TaskState.DONE, DataFlowEvent.COMPLETED)
				.transition(TaskState.RUNNING, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.RUNNING, TaskState.STOPPING, DataFlowEvent.STOP)
				.transition(TaskState.RUNNING, TaskState.STOPPED, DataFlowEvent.FORCE_STOP)
				.transition(TaskState.RUNNING, TaskState.RUNNING, DataFlowEvent.RUNNING)
				.transition(TaskState.RUNNING, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.ERROR, TaskState.ERROR, DataFlowEvent.CONFIRM)
				.transition(TaskState.ERROR, TaskState.SCHEDULING, DataFlowEvent.START)
				.transition(TaskState.ERROR, TaskState.RENEWING, DataFlowEvent.RENEW)
				.transition(TaskState.ERROR, TaskState.DELETING, DataFlowEvent.DELETE)
				.transition(TaskState.ERROR, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.STOPPING, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.STOPPING, TaskState.DONE, DataFlowEvent.COMPLETED)
				.transition(TaskState.STOPPING, TaskState.STOPPED, DataFlowEvent.STOPPED)
				.transition(TaskState.STOPPING, TaskState.STOPPED, DataFlowEvent.FORCE_STOP)
				.transition(TaskState.STOPPING, TaskState.STOPPED, DataFlowEvent.OVERTIME)
				.transition(TaskState.STOPPING, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.STOPPED, TaskState.STOPPED, DataFlowEvent.CONFIRM)
				.transition(TaskState.STOPPED, TaskState.STOPPED, DataFlowEvent.STOPPED)
				.transition(TaskState.STOPPED, TaskState.STOPPED, DataFlowEvent.FORCE_STOP)
				.transition(TaskState.STOPPED, TaskState.SCHEDULING, DataFlowEvent.START)
				.transition(TaskState.STOPPED, TaskState.RENEWING, DataFlowEvent.RENEW)
				.transition(TaskState.STOPPED, TaskState.DELETING, DataFlowEvent.DELETE)
				.transition(TaskState.STOPPED, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.RENEWING, TaskState.RENEW_FAILED, DataFlowEvent.RENEW_DEL_FAILED)
				.transition(TaskState.RENEWING, TaskState.RENEW_FAILED, DataFlowEvent.OVERTIME)
				.transition(TaskState.RENEWING, TaskState.WAIT_START, DataFlowEvent.RENEW_DEL_SUCCESS)
				.transition(TaskState.RENEWING, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.RENEW_FAILED, TaskState.RENEW_FAILED, DataFlowEvent.CONFIRM)
				.transition(TaskState.RENEW_FAILED, TaskState.RENEWING, DataFlowEvent.RENEW)
				.transition(TaskState.RENEW_FAILED, TaskState.DELETING, DataFlowEvent.DELETE)
				.transition(TaskState.RENEW_FAILED, TaskState.RENEW_FAILED, DataFlowEvent.RENEW_DEL_FAILED)
				.transition(TaskState.RENEW_FAILED, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.DELETING, TaskState.DELETE_FAILED, DataFlowEvent.RENEW_DEL_FAILED)
				.transition(TaskState.DELETING, TaskState.DELETE_FAILED, DataFlowEvent.OVERTIME)
				.transition(TaskState.DELETING, TaskState.ERROR, DataFlowEvent.ERROR)
				.transition(TaskState.DONE, TaskState.DONE, DataFlowEvent.CONFIRM)
				.transition(TaskState.DONE, TaskState.SCHEDULING, DataFlowEvent.START)
				.transition(TaskState.DONE, TaskState.RENEWING, DataFlowEvent.RENEW)
				.transition(TaskState.DONE, TaskState.DELETING, DataFlowEvent.DELETE)
				.transition(TaskState.DONE, TaskState.DONE, DataFlowEvent.COMPLETED)
				.transition(TaskState.DONE, TaskState.ERROR, DataFlowEvent.ERROR);
	}

	@Override
	public Class<? extends StateContext<TaskState, DataFlowEvent>> getContextClass() {
		return TaskStateContext.class;
	}

	@Autowired
	private MongoTemplate mongoTemplate;

	@Autowired
	private TaskRepository taskRepository;

	@Autowired
	private BehaviorService behaviorService;


	public Function<StateContext<TaskState, DataFlowEvent>, StateMachineResult> commonAction() {
		return (stateContext) ->{
			if (stateContext instanceof TaskStateContext){
				Update update = Update.update("status", stateContext.getTarget().getName());
				setOperTime(stateContext.getTarget().getName(), update);

				TaskDto task = ((TaskStateContext) stateContext).getData();
				Criteria criteria = Criteria.where("_id").is(task.getId())
						.and("status").is(stateContext.getSource().getName());
				if (stateContext.getEvent() == DataFlowEvent.SCHEDULE_SUCCESS
						&& StringUtils.isNotBlank(task.getAgentId())) {
					criteria.and("agentId").is(task.getAgentId());
					if (task.getAttrs() != null && task.getAttrs().get("throttleRunEpoch") != null) {
						criteria.and("attrs.throttleRunEpoch").is(task.getAttrs().get("throttleRunEpoch"));
					}
				}
				Query query = Query.query(criteria);

				UserDetail userDetail = stateContext.getUserDetail();
				query = taskRepository.applyUserDetail(query, userDetail);
				UpdateResult updateResult = mongoTemplate.updateFirst(query, update, TaskEntity.class);

				try {
					BehaviorEntity behavior = new BehaviorEntity();
					behavior.setCode(BehaviorCode.taskStatusChange.name());
					behavior.setAttrs(new HashMap<>());
					behavior.getAttrs().put("id", task.getId());
					behavior.getAttrs().put("status", stateContext.getSource().getName());
					behavior.getAttrs().put("name", task.getName());
					behavior.getAttrs().put("syncType", task.getSyncType());
					behavior.getAttrs().put("type", task.getType());
					behaviorService.trace(behavior, userDetail);
				} catch (Exception e) {
					log.error("Trace task status behavior failed", e);
				}

				if (updateResult.getMatchedCount() == 0) {
					return StateMachineResult.fail("update status failed");
				}

				if (updateResult.wasAcknowledged() && updateResult.getMatchedCount() > 0){
					stateContext.setNeedPostProcessor(true);
					((TaskStateContext)stateContext).getData().setStatus(stateContext.getTarget().getName());
				}
				return StateMachineResult.ok(updateResult.getModifiedCount());
			}
			return StateMachineResult.fail("stateContext is not instance of SubTaskStateContext");
		};
	}

	private void setOperTime(String status, Update update){
		Date date = new Date();
		switch (status) {
			case TaskDto.STATUS_WAIT_RUN:  //  scheduled对应scheduledTime
				// Seed pingTime (epoch-millis long, matching the engine's TaskPingTimeMonitor) so a
				// freshly-dispatched task is not treated as "stale" before the engine's first task
				// heartbeat lands — otherwise the overtime watchdog can demote it right after start.
				update.set("scheduledTime", date).set("pingTime", date.getTime());
				break;
			case TaskDto.STATUS_STOPPING:  // stopping对应stoppingTime
				update.set("stoppingTime", date);
				break;
			case TaskDto.STATUS_RUNNING:  //  running对应runningTime
				update.set("runningTime", date).set("pingTime", date.getTime()).unset("ldpNewTables");
				break;
			case TaskDto.STATUS_ERROR:  //  error对应errorTime和finishTime
				update.set("errorTime", date).set("stopTime", date).set("scheduleDate", null);
				break;
			case TaskDto.STATUS_STOP:  //  error对应errorTime和finishTime
				update.set("stopTime", date);
				break;
			case TaskDto.STATUS_COMPLETE:  //  error对应errorTime和finishTime
				update.set("stopTime", date).set("finishTime", date);
				break;
			case TaskDto.STATUS_SCHEDULING:  //  error对应errorTime和finishTime
				update.set("schedulingTime", date);
				break;
			default:
				break;
		}
	}
}
