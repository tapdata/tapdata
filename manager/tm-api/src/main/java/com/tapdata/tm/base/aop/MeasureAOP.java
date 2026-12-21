package com.tapdata.tm.base.aop;

import cn.hutool.core.date.DateUnit;
import cn.hutool.core.date.DateUtil;
import com.google.common.collect.Maps;
import com.tapdata.tm.Settings.service.AlarmSettingService;
import com.tapdata.tm.alarm.constant.AlarmComponentEnum;
import com.tapdata.tm.alarm.constant.AlarmStatusEnum;
import com.tapdata.tm.alarm.constant.AlarmTypeEnum;
import com.tapdata.tm.alarm.entity.AlarmInfo;
import com.tapdata.tm.alarm.service.AlarmService;
import com.tapdata.tm.commons.dag.DAG;
import com.tapdata.tm.commons.dag.Node;
import com.tapdata.tm.commons.task.constant.AlarmKeyEnum;
import com.tapdata.tm.commons.task.dto.Dag;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmRuleDto;
import com.tapdata.tm.commons.task.dto.alarm.AlarmSettingDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.message.constant.Level;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.MongoUtils;
import io.tapdata.common.sample.request.SampleRequest;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.aspectj.lang.JoinPoint;
import org.aspectj.lang.annotation.AfterReturning;
import org.aspectj.lang.annotation.Aspect;
import org.bson.types.ObjectId;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;


@Aspect
@Component
public class MeasureAOP {
    public static final String GREATER = "GREATER";
    public static final String LESS = "LESS";

    private final TaskService taskService;
    private final AlarmService alarmService;
    private final UserService userService;
    private final AlarmSettingService alarmSettingService;
//    private final InspectService inspectService;
    private final Map<String, Map<String, AtomicInteger>> obsMap = Maps.newConcurrentMap();

    private static final String TASK_ID = "taskId";
    private static final String CURRENT_EVENT_TIMESTAMP = "currentEventTimestamp";
    private static final String SNAPSHOT_DONE_AT = "snapshotDoneAt";
    private static final String[] MEASURE_TASK_FIELDS = {
            "_id",
            "user_id",
            "agentId",
            "name",
            CURRENT_EVENT_TIMESTAMP,
            "alarmSettings",
            "alarmRules",
            SNAPSHOT_DONE_AT,
            "status",
            "dag.edges",
            "dag.nodes.id",
            "dag.nodes.type",
            "dag.nodes.name",
            "dag.nodes.connectionId",
            "dag.nodes.alarmRules",
            "dag.nodes.alarmSettings"
    };

    private static DAG newEmptyDag() {
        return DAG.build(new Dag(Collections.emptyList(), Collections.emptyList()));
    }

    public MeasureAOP(TaskService taskService, AlarmService alarmService, UserService userService,AlarmSettingService alarmSettingService) {
        this.taskService = taskService;
        this.alarmService = alarmService;
        this.userService = userService;
        this.alarmSettingService = alarmSettingService;
    }


    @AfterReturning("execution(* com.tapdata.tm.monitor.service.MeasurementServiceV2.addAgentMeasurement(..))")
    @SuppressWarnings("unchecked")
    public void addAgentMeasurement(JoinPoint joinPoint) {
        List<SampleRequest> samples = (List<SampleRequest>) joinPoint.getArgs()[0];
        if (CollectionUtils.isEmpty(samples)) {
            return;
        }
        Set<ObjectId> taskObjectIds = new LinkedHashSet<>();
        Map<String, String> rawToCanonicalTaskId = new HashMap<>();
        for (SampleRequest sampleRequest : samples) {
            if (sampleRequest == null || sampleRequest.getTags() == null) {
                continue;
            }
            String rawTaskId = sampleRequest.getTags().get(TASK_ID);
            if (StringUtils.isNotBlank(rawTaskId)) {
                ObjectId oid = MongoUtils.toObjectId(rawTaskId);
                if (oid != null) {
                    taskObjectIds.add(oid);
                    rawToCanonicalTaskId.put(rawTaskId, oid.toHexString());
                }
            }
        }
        Map<String, TaskDto> taskDtoMap = new HashMap<>();
        Map<String, UserDetail> userDetailMap = new HashMap<>();
        Map<String, List<AlarmSettingDto>> alarmSettingMap = new HashMap<>();
        if (!taskObjectIds.isEmpty()) {
            Query taskQuery = Query.query(Criteria.where("_id").in(taskObjectIds));
            taskQuery.fields().include(MEASURE_TASK_FIELDS);
            List<TaskDto> taskDtos = taskService.findAll(taskQuery);
            if (CollectionUtils.isNotEmpty(taskDtos)) {
                for (TaskDto taskDto : taskDtos) {
                    if (taskDto == null || taskDto.getId() == null) {
                        continue;
                    }
                    if (taskDto.getDag() == null) {
                        taskDto.setDag(newEmptyDag());
                    }
                    taskDtoMap.put(taskDto.getId().toHexString(), taskDto);
                }
            }
            for (TaskDto taskDto : taskDtoMap.values()) {
                String userId = taskDto.getUserId();
                if (StringUtils.isBlank(userId) || userDetailMap.containsKey(userId)) {
                    continue;
                }
                UserDetail userDetail = userService.loadUserById(MongoUtils.toObjectId(userId));
                if (userDetail != null) {
                    userDetailMap.put(userId, userDetail);
                    alarmSettingMap.put(userDetail.getUserId(), alarmSettingService.findAllAlarmSetting(userDetail));
                }
            }
        }
        Map<String, Map<String, List<AlarmRuleDto>>> ruleMapCache = new HashMap<>();
        samples.forEach(sampleRequest -> {
            if (sampleRequest == null || sampleRequest.getTags() == null || sampleRequest.getSample() == null) {
                return;
            }
            String type = sampleRequest.getTags().get("type");
            String taskId = sampleRequest.getTags().get(TASK_ID);
            Map<String, Number> vs = sampleRequest.getSample().getVs();
            if (vs == null) {
                return;
            }

            if (StringUtils.isNotBlank(taskId)) {
                String canonicalTaskId = rawToCanonicalTaskId.getOrDefault(taskId, taskId);
                TaskDto taskDto = taskDtoMap.get(canonicalTaskId);
                if (taskDto == null) {
                    return;
                }
                // task alarm
                Map<String, List<AlarmRuleDto>> ruleMap = ruleMapCache.computeIfAbsent(canonicalTaskId, k -> alarmService.getAlarmRuleDtos(taskDto));
                if (null != ruleMap && !ruleMap.isEmpty()) {
                    UserDetail userDetail = userDetailMap.get(taskDto.getUserId());
                    List<AlarmSettingDto> alarmSettingDtos = userDetail != null ? alarmSettingMap.get(userDetail.getUserId()) : null;
                    if ("task".equals(type)) {
                        boolean checkOpen = alarmService.checkOpen(taskDto, null, AlarmKeyEnum.TASK_INCREMENT_DELAY, null, alarmSettingDtos);
                        if (checkOpen) {
                            List<AlarmRuleDto> taskRules = ruleMap.get(canonicalTaskId);
                            if (taskRules == null && !canonicalTaskId.equals(taskId)) {
                                taskRules = ruleMap.get(taskId);
                            }
                            Optional.ofNullable(taskRules).ifPresent(rules -> {
                                Map<AlarmKeyEnum, AlarmRuleDto> collect = rules.stream().collect(Collectors.toMap(AlarmRuleDto::getKey, Function.identity(), (e1, e2) -> e1));
                                if (!collect.isEmpty()) {
                                    taskIncrementDelayAlarm(taskDto, canonicalTaskId, vs.get("replicateLag"), collect.get(AlarmKeyEnum.TASK_INCREMENT_DELAY));
                                }
                            });
                        }
                        setTaskSnapshotDate(vs, canonicalTaskId, taskDto, userDetail, alarmSettingDtos);
                    } else if ("node".equals(type)) {
                        String nodeId = sampleRequest.getTags().get("nodeId");
                        Optional.ofNullable(ruleMap.get(nodeId)).ifPresent(rules -> {
                            Map<AlarmKeyEnum, AlarmRuleDto> collect = rules.stream().collect(Collectors.toMap(AlarmRuleDto::getKey, Function.identity(), (e1, e2) -> e1));
                            if (!collect.isEmpty()) {
                                DAG dag = taskDto.getDag();
                                Node node = dag != null ? dag.getNode(nodeId) : null;
                                if (node == null) {
                                    return;
                                }
                                Optional<Node> sourceNode = dag.getSources().stream().filter(n -> n.getId().equals(nodeId)).findFirst();
                                Optional<Node> targetNode = dag.getTargets().stream().filter(n -> n.getId().equals(nodeId)).findFirst();
                                String[] template;
                                String nodeName = node.getName();
                                boolean checkOpen;
                                if (sourceNode.isPresent()) {
                                    checkOpen = alarmService.checkOpen(taskDto, nodeId, AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME, null, alarmSettingDtos);
                                    template = getTemplate(AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME, true);
                                } else if (targetNode.isPresent()) {
                                    checkOpen = alarmService.checkOpen(taskDto, nodeId, AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME, null, alarmSettingDtos);
                                    template = getTemplate(AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME, false);
                                } else {
                                    checkOpen = alarmService.checkOpen(taskDto, nodeId, AlarmKeyEnum.PROCESSNODE_AVERAGE_HANDLE_CONSUME, null, alarmSettingDtos);
                                    template = getTemplate(AlarmKeyEnum.PROCESSNODE_AVERAGE_HANDLE_CONSUME, null);
                                }

                                if (checkOpen) {
                                    supplmentDelayAvg(taskDto, canonicalTaskId, vs.get(template[1]), collect.get(AlarmKeyEnum.valueOf(template[0])), nodeId, nodeName, template);
                                }
                            }
                        });

                    }
                }
            }
        });
    }

    protected void setTaskSnapshotDate(Map<String, Number> vs, String taskId, TaskDto taskDto, UserDetail userDetail) {
        setTaskSnapshotDate(vs, taskId, taskDto, userDetail, null);
    }

    protected void setTaskSnapshotDate(Map<String, Number> vs, String taskId, TaskDto taskDto, UserDetail userDetail, List<AlarmSettingDto> alarmSettingDtos) {
        Number snapshotStartAt = vs.get("snapshotStartAt");
        Number snapshotDoneAt = vs.get(SNAPSHOT_DONE_AT);
        if (Objects.isNull(taskDto.getSnapshotDoneAt()) && Objects.nonNull(snapshotStartAt) && Objects.nonNull(snapshotDoneAt) && TaskDto.STATUS_RUNNING.equals(taskDto.getStatus())) {
            boolean checkFullOpen = alarmSettingDtos != null
                    ? alarmService.checkOpen(taskDto, null, AlarmKeyEnum.TASK_FULL_COMPLETE, null, alarmSettingDtos)
                    : alarmService.checkOpen(taskDto, null, AlarmKeyEnum.TASK_FULL_COMPLETE, null, userDetail);
            if (checkFullOpen) {
                String now = DateUtil.now();
                Long diff = snapshotDoneAt.longValue() - snapshotStartAt.longValue();

                Map<String, Object> param = Maps.newHashMap();
                param.put("costTime", diff);
                param.put("snapDoneDate", now);
                param.put("alarmDate", now);
                param.put("taskName", taskDto.getName());

                AlarmInfo alarmInfo = AlarmInfo.builder().status(AlarmStatusEnum.ING).level(Level.NORMAL).component(AlarmComponentEnum.FE)
                        .type(AlarmTypeEnum.SYNCHRONIZATIONTASK_ALARM).agentId(taskDto.getAgentId()).taskId(taskId)
                        .name(taskDto.getName()).summary("TASK_FULL_COMPLETE").metric(AlarmKeyEnum.TASK_FULL_COMPLETE)
                        .param(param)
                        .build();

                alarmInfo.setUserId(taskDto.getUserId());
                alarmService.save(alarmInfo);
            }
        }

        Number currentEventTimestamp = vs.get(CURRENT_EVENT_TIMESTAMP);
        if (Objects.isNull(taskDto.getCurrentEventTimestamp()) && Objects.nonNull(currentEventTimestamp) && currentEventTimestamp.longValue() > 0L && TaskDto.STATUS_RUNNING.equals(taskDto.getStatus())) {
            boolean checkCdcOpen = alarmSettingDtos != null
                    ? alarmService.checkOpen(taskDto, null, AlarmKeyEnum.TASK_INCREMENT_START, null, alarmSettingDtos)
                    : alarmService.checkOpen(taskDto, null, AlarmKeyEnum.TASK_INCREMENT_START, null, userDetail);
            if (checkCdcOpen) {
                Map<String, Object> param = Maps.newHashMap();
                param.put("cdcTime", DateUtil.date(currentEventTimestamp.longValue()).toDateStr());
                param.put("alarmDate", DateUtil.now());
                param.put("taskName", taskDto.getName());

                AlarmInfo alarmInfo = AlarmInfo.builder().status(AlarmStatusEnum.ING).level(Level.NORMAL).component(AlarmComponentEnum.FE)
                        .type(AlarmTypeEnum.SYNCHRONIZATIONTASK_ALARM).agentId(taskDto.getAgentId()).taskId(taskId)
                        .name(taskDto.getName()).summary("TASK_INCREMENT_START").metric(AlarmKeyEnum.TASK_INCREMENT_START)
                        .param(param)
                        .build();
                alarmInfo.setUserId(taskDto.getUserId());
                alarmService.save(alarmInfo);
            }
        }

        Update update = new Update();

        if (Objects.nonNull(snapshotDoneAt) && !snapshotDoneAt.equals(taskDto.getSnapshotDoneAt())) {
            update.set(SNAPSHOT_DONE_AT, snapshotDoneAt);
        }
        if (Objects.nonNull(currentEventTimestamp) && !currentEventTimestamp.equals(taskDto.getCurrentEventTimestamp())
                && !currentEventTimestamp.equals(0)) {
            update.set(CURRENT_EVENT_TIMESTAMP, currentEventTimestamp);
        }

        if (update.getUpdateObject().size() > 0) {
            taskService.update(Query.query(Criteria.where("_id").is(MongoUtils.toObjectId(taskId))), update);
        }
    }

    protected void taskIncrementDelayAlarm(TaskDto task, String taskId, Number replicateLag, AlarmRuleDto alarmRuleDto) {
        // check task start cdc
        if (Objects.isNull(task.getCurrentEventTimestamp()) || Objects.isNull(replicateLag)) {
            return;
        }

        String key = taskId + "-" + "replicateLag";

        AtomicInteger taskReplicateLagCount = new AtomicInteger();

        Map<String, AtomicInteger> infoMap = obsMap.get(taskId);
        if (Objects.nonNull(infoMap) && Objects.nonNull(infoMap.get(key))) {
            taskReplicateLagCount.set(infoMap.get(key).intValue());
        } else if (Objects.isNull(infoMap)){
            infoMap = Maps.newHashMap();
        }

        String flag = alarmRuleDto.getEqualsFlag() == -1 ? LESS : GREATER;

        boolean b;
        if (alarmRuleDto.getEqualsFlag() == -1) {
            b = replicateLag.intValue() <= alarmRuleDto.getMs();
        } else if (alarmRuleDto.getEqualsFlag() == 1) {
            b = replicateLag.intValue() >= alarmRuleDto.getMs();
        } else {
            b = false;
        }
        if (b) {
            taskReplicateLagCount.incrementAndGet();
        } else {
            taskReplicateLagCount.set(0);
        }
        infoMap.put(key, taskReplicateLagCount);
        obsMap.put(taskId, infoMap);

        List<AlarmInfo> alarmInfos = alarmService.find(taskId, null, AlarmKeyEnum.TASK_INCREMENT_DELAY);

        AlarmInfo alarmInfo = AlarmInfo.builder().component(AlarmComponentEnum.FE)
                .type(AlarmTypeEnum.SYNCHRONIZATIONTASK_ALARM).agentId(task.getAgentId()).taskId(taskId)
                .name(task.getName()).metric(AlarmKeyEnum.TASK_INCREMENT_DELAY)
                .build();
        alarmInfo.setUserId(task.getUserId());
        String alarmDate = DateUtil.now();
        Map<String, Object> param = Maps.newHashMap();
        if (taskReplicateLagCount.get() >= alarmRuleDto.getPoint()) {
            String summary;
            Optional<AlarmInfo> first = alarmInfos.stream().filter(info -> AlarmStatusEnum.ING.equals(info.getStatus())).findFirst();
            param.put("flag", flag);
            param.put("alarmDate", alarmDate);
            param.put("taskName", task.getName());
            param.put("threshold", alarmRuleDto.getMs());
            param.put("currentValue", replicateLag);

            boolean needInspect = false;
            if (first.isPresent()) {
                AlarmInfo data = first.get();
                alarmInfo.setId(data.getId());

                long continued = DateUtil.between(data.getFirstOccurrenceTime(), DateUtil.date(), DateUnit.MINUTE);
                if (continued > 0) {
                    summary = "TASK_INCREMENT_DELAY_ALWAYS";
                    param.put("continueTime", continued);
                } else {
                    summary = "TASK_INCREMENT_DELAY_START";
                }

                if (data.getTally() == 1 || data.getTally() == 2) {
                    needInspect = true;
                }
            } else {
                summary = "TASK_INCREMENT_DELAY_START";
                needInspect = true;
            }

            alarmInfo.setStatus(AlarmStatusEnum.ING);
            alarmInfo.setFirstOccurrenceTime(null);
            alarmInfo.setParam(param);
            alarmInfo.setLevel(Level.WARNING);
            alarmInfo.setSummary(summary);
            alarmService.save(alarmInfo);
        } else {
            Optional<AlarmInfo> first = alarmInfos.stream().filter(info -> AlarmStatusEnum.ING.equals(info.getStatus()) || AlarmStatusEnum.RECOVER.equals(info.getStatus())).findFirst();
            if (first.isPresent()) {
                String summary = "TASK_INCREMENT_DELAY_RECOVER";

                param.put("alarmDate", alarmDate);
                param.put("taskName", task.getName());
                param.put("currentValue", replicateLag);
                alarmInfo.setParam(param);

                alarmInfo.setId(first.get().getId());
                alarmInfo.setLevel(Level.RECOVERY);
                alarmInfo.setStatus(AlarmStatusEnum.RECOVER);
                alarmInfo.setSummary(summary);
                alarmInfo.setRecoveryTime(DateUtil.date());
                alarmInfo.setLastOccurrenceTime(null);
                alarmService.save(alarmInfo);
            }
        }
    }

    protected void supplmentDelayAvg(TaskDto task, String taskId, Number number, AlarmRuleDto alarmRuleDto, String nodeId, String nodeName, String[] template) {
        if (Objects.isNull(number) || Objects.isNull(alarmRuleDto)) {
            return;
        }

        AlarmKeyEnum alarmKeyEnum = AlarmKeyEnum.valueOf(template[0]);
        String avgName = template[1];

        String key = nodeId + "-" + avgName;

        AtomicInteger count = new AtomicInteger();
        Map<String, AtomicInteger> infoMap = obsMap.get(taskId);
        if (Objects.nonNull(infoMap) && Objects.nonNull(infoMap.get(key))) {
            count.set(infoMap.get(key).intValue());
        } else if (Objects.isNull(infoMap)){
            infoMap = Maps.newHashMap();
        }

        String flag = alarmRuleDto.getEqualsFlag() == -1 ? "LESS" : "GREATER";
        AtomicInteger delay = new AtomicInteger(0);

        int current = Math.abs(number.intValue());
        boolean b;
        if (alarmRuleDto.getEqualsFlag() == -1) {
            b = current <= alarmRuleDto.getMs();
        } else if (alarmRuleDto.getEqualsFlag() == 1) {
            b = current >= alarmRuleDto.getMs();
        } else {
            b = false;
        }
        if (b) {
            delay.set(current);
            count.incrementAndGet();
        } else {
            count.set(0);
        }
        infoMap.put(key, count);
        obsMap.put(taskId, infoMap);

        List<AlarmInfo> alarmInfos = alarmService.find(taskId, nodeId, alarmKeyEnum);

        AlarmInfo alarmInfo = AlarmInfo.builder().component(AlarmComponentEnum.FE)
                .type(AlarmTypeEnum.SYNCHRONIZATIONTASK_ALARM).agentId(task.getAgentId()).taskId(taskId)
                .name(task.getName()).metric(alarmKeyEnum)
                .nodeId(nodeId).node(nodeName)
                .build();
        alarmInfo.setUserId(task.getUserId());
        Map<String, Object> param = Maps.newHashMap();
        String alarmDate = DateUtil.now();
        param.put("alarmDate", alarmDate);
        param.put("taskName", task.getName());
        param.put("nodeName", nodeName);
        param.put("flag", flag);
        param.put("threshold", alarmRuleDto.getMs());
        param.put("currentValue", delay.get());
        // 【Warning】任务[MySQL-2-Oracle] 的源节点[CUSTOMER]平均处理耗时超过阈值500ms，当前值：899ms，请关注！告警时间：2022-08-08 12:23:12
        if (count.get() >= alarmRuleDto.getPoint()) {
            String summary;
            Optional<AlarmInfo> first = alarmInfos.stream().filter(info -> AlarmStatusEnum.ING.equals(info.getStatus())).findFirst();
            if (first.isPresent()) {
                AlarmInfo data = first.get();
                alarmInfo.setId(data.getId());

                long continued = DateUtil.between(data.getFirstOccurrenceTime(), DateUtil.date(), DateUnit.MINUTE);
                if (continued > 0) {
                    param.put("continueTime", continued);
                    summary = template[3];
                } else {
                    summary = template[2];
                }

            } else {
                summary = template[2];
            }
            alarmInfo.setLastOccurrenceTime(null);
            alarmInfo.setStatus(AlarmStatusEnum.ING);
            alarmInfo.setFirstOccurrenceTime(null);
            alarmInfo.setParam(param);
            alarmInfo.setLevel(Level.WARNING);
            alarmInfo.setSummary(summary);

            alarmService.save(alarmInfo);
        } else {
            Optional<AlarmInfo> first = alarmInfos.stream().filter(info -> AlarmStatusEnum.ING.equals(info.getStatus()) || AlarmStatusEnum.RECOVER.equals(info.getStatus())).findFirst();
            if (first.isPresent()) {
                //Number current = samples.get(0).getVs().get(avgName);
                String summary = template[4];

                alarmInfo.setId(first.get().getId());
                alarmInfo.setLevel(Level.RECOVERY);
                alarmInfo.setSummary(summary);
                alarmInfo.setRecoveryTime(DateUtil.date());
                alarmInfo.setFirstOccurrenceTime(null);
                alarmInfo.setParam(param);
                alarmInfo.setStatus(AlarmStatusEnum.RECOVER);
                alarmService.save(alarmInfo);
            }
        }
    }

    private String[] getTemplate(AlarmKeyEnum alarmKeyEnum, Boolean source) {
        String[] result = null;
        if (alarmKeyEnum == AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME) {
            if (source) {
                result = new String[]{AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME.name(), "snapshotSourceReadTimeCostAvg",
                        "DATANODE_AVERAGE_HANDLE_CONSUME_START",
                        "DATANODE_AVERAGE_HANDLE_CONSUME_ALWAYS",
                        "DATANODE_AVERAGE_HANDLE_CONSUME_RECOVER"};
            } else {
                result = new String[]{AlarmKeyEnum.DATANODE_AVERAGE_HANDLE_CONSUME.name(), "targetWriteTimeCostAvg",
                        "TARGET_AVERAGE_HANDLE_CONSUME_START",
                        "TARGET_AVERAGE_HANDLE_CONSUME_ALWAYS",
                        "TARGET_AVERAGE_HANDLE_CONSUME_RECOVER"};
            }
        } else if (alarmKeyEnum == AlarmKeyEnum.PROCESSNODE_AVERAGE_HANDLE_CONSUME) {
            result = new String[]{AlarmKeyEnum.PROCESSNODE_AVERAGE_HANDLE_CONSUME.name(), "timeCostAvg",
                    "PROCESSNODE_AVERAGE_HANDLE_CONSUME_START",
                    "PROCESSNODE_AVERAGE_HANDLE_CONSUME_ALWAYS",
                    "PROCESSNODE_AVERAGE_HANDLE_CONSUME_RECOVER"};
        }

        return result;
    }

    public void removeObsInfoByTaskId(String taskId) {
        obsMap.remove(taskId);
    }

    public void removeObsInfoByTaskIdAndKey(String taskId, String key) {
        if (obsMap.containsKey(taskId)) {
            Map<String, AtomicInteger> integerMap = obsMap.get(taskId);
            if (Objects.nonNull(integerMap)) {
                integerMap.remove(key);
            }
        }
    }
}
