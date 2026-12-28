package com.tapdata.tm.schedule;

import com.tapdata.tm.commons.dag.nodes.DatabaseNode;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.task.bean.TransformWsResp;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.commons.schema.MetadataTransformerDto;
import com.tapdata.tm.task.service.TransformSchemaService;
import com.tapdata.tm.transform.service.MetadataTransformerService;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.MongoUtils;
import com.tapdata.tm.commons.util.ThrowableUtils;
import com.tapdata.tm.ws.handler.TransformerStatusPushHandler;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import net.javacrumbs.shedlock.spring.annotation.SchedulerLock;
import org.apache.commons.collections4.CollectionUtils;
import org.bson.Document;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import java.util.*;
import java.util.stream.Collectors;

/**
 * @Author: Zed
 * @Date: 2022/3/5
 * @Description:
 */
@Component
@Slf4j
@Setter(onMethod_ = {@Autowired})
public class TransformerSchedule {

    private MetadataTransformerService transformerService;

    private TransformSchemaService transformSchemaService;
    private TaskService taskService;

    private UserService userService;

    /**
     * 每五秒执行一次，发送推演消息记录
     */
    @Scheduled(fixedDelay = 5 * 1000)
    @SchedulerLock(name ="task_transform_retry", lockAtMostFor = "5s", lockAtLeastFor = "5s")
    public void transformer() {
        Thread.currentThread().setName(getClass().getSimpleName() + "-transformer");
        ws();
        error();
        completeJsTransformer();
    }

    public void error() {
        try {
            //获取当前节点监听的任务id
            log.debug("start check transform error list");
            Criteria criteria = Criteria.where("status").is(MetadataTransformerDto.StatusEnum.running.name()).and("pingTime").lt(System.currentTimeMillis() - (12 * 1000));
            Query query = new Query(criteria);

            Update update = new Update().set("status", MetadataTransformerDto.StatusEnum.error.name());
            transformerService.updateMany(query, update);
        } catch (Exception e) {
            log.error("TransformerSchedule error {}", ThrowableUtils.getStackTraceByPn(e));
        }
    }

    public void ws() {
        log.debug("start transform ws message push.");
        //获取当前节点监听的任务id
        Set<String> taskIds = TransformerStatusPushHandler.transformMap.keySet();
        if (CollectionUtils.isEmpty(taskIds)) {
            return;
        }
        //查询所有的当前监听的，并且在推演过程中的任务

        Criteria criteria = Criteria.where("dataFlowId").in(taskIds).and("pingTime").gte(System.currentTimeMillis() - (8 *1000));
        Query query = new Query(criteria);
        List<MetadataTransformerDto> transformers = transformerService.findAll(query);

        List<TaskDto> taskEntityList = taskService.findAllTasksByIds(new ArrayList<>(taskIds));
        Map<String, TaskDto> taskMap = taskEntityList.stream().collect(Collectors.toMap(t->t.getId().toHexString(), n -> n));


        log.debug("find transform record num = {}", transformers.size());
        for (MetadataTransformerDto transformer : transformers) {
            try {
                String dataFlowId = transformer.getDataFlowId();
                TaskDto taskDto = taskMap.get(dataFlowId);
                String sinkNodeId = transformer.getStageId();

                DatabaseNode databaseNode = taskDto.getDag().getTargets().stream()
                        .filter(node -> sinkNodeId.equals(node.getId())).map(m -> (DatabaseNode) m).findFirst().orElse(null);

                Assert.notNull(databaseNode, "databaseNode must be not null!");
                if (!Objects.isNull(databaseNode.getSyncObjects())) {
                    List<String> objectNames = databaseNode.getSyncObjects().get(0).getObjectNames();
                    if(objectNames.size() != transformer.getTotal()) {
                        continue;
                    }
                }

                long useTime = System.currentTimeMillis() - transformer.getBeginTimestamp();
                int total = transformer.getTotal();
                int finished = transformer.getFinished();
                double progress = total <= 0 ? 0d : finished / (total * 1d);
                TransformWsResp build = TransformWsResp.builder()
                        .progress(progress)
                        .total(total)
                        .finished(finished)
                        .status(transformer.getStatus())
                        .stageId(transformer.getStageId())
                        .build();

                int remainingTime = (progress >= 1d || total <= 0) ? 0 : (int) (useTime / (1 - progress));
                build.setRemainingTime(remainingTime);
                build.setProgress(((int) (progress * 100)) / 100d);

                TransformerStatusPushHandler.sendTransformMessage(dataFlowId, build);
            } catch (Exception e) {
                log.error("TransformerSchedule ws error", e);
            }
        }
    }


    //对于js节点推演总是存在一些一直推演中的问题，可能是引擎连接断了，于是加上兜底方案，如果在较长一段时间后，还是推演失败，就走tm推演。
    public void completeJsTransformer() {

        try {
            //查询较长时间没有推演结束的任务，较长时间定义为30秒。   private String transformUuid;
            //    private Boolean transformed;
            long currentTime = System.currentTimeMillis();
            long cutoffTime = currentTime - 30000;
            String currentTimeString = String.valueOf(cutoffTime);
            Criteria baseCriteria = Criteria.where("transformed").ne(true)
                    .and("is_deleted").ne(true)
                    .and("syncType").in(TaskDto.SYNC_TYPE_MIGRATE, TaskDto.SYNC_TYPE_SYNC)
                    .and("dag.nodes.type").in(
                            "migrate_js_processor",
                            "js_processor",
                            "standard_js_processor",
                            "standard_migrate_js_processor",
                            "custom_processor",
                            "python_processor",
                            "migrate_python_processor",
                            "huawei_drs_kafka_convertor");
            Criteria criteria = withTransformUuidLtCriteria(baseCriteria, cutoffTime, currentTimeString);

            Query query = new Query(criteria);
            List<TaskDto> taskDtos = taskService.findAll(query);
            if (CollectionUtils.isEmpty(taskDtos)) {
                return;
            }

            List<TaskDto> retryTasks = new ArrayList<>();
            for (TaskDto taskDto : taskDtos) {
                //对于数据复制，100个表20秒的返回时间计算。
                if (TaskDto.SYNC_TYPE_MIGRATE.equals(taskDto.getSyncType())) {
                    if (taskDto.getDag() == null) {
                        continue;
                    }
                    LinkedList<DatabaseNode> sourceNode = taskDto.getDag().getSourceNode();
                    if (CollectionUtils.isEmpty(sourceNode)) {
                        continue;
                    }

                    DatabaseNode databaseNode = sourceNode.get(0);
                    int i = databaseNode.tableSize();
                    int needTimes = 200 * i;
                    String transformUuid = taskDto.getTransformUuid();
                    long startTime;
                    try {
                        startTime = Long.parseLong(transformUuid);
                    } catch (NumberFormatException e) {
                        log.warn("Invalid transformUuid '{}' for task {}", transformUuid, taskDto.getId());
                        continue;
                    }
                    if ((startTime + needTimes) < currentTime) {
                        retryTasks.add(taskDto);
                    }

                } else {
                    //对于数据开发的任务，30秒基本可以走兜底方案了。
                    retryTasks.add(taskDto);
                }

            }


            for (TaskDto taskDto : retryTasks) {
                try {
                    UserDetail user = userService.loadUserById(MongoUtils.toObjectId(taskDto.getUserId()));
                    transformSchemaService.transformSchema(taskDto, user, false);
                } catch (Exception e) {
                    log.info("task transform retry error, task name = {}", taskDto.getName());
                }
            }
        } catch (Exception e) {
            log.warn("task transform retry error!");
        }
    }

    private static Criteria withTransformUuidLtCriteria(Criteria baseCriteria, long cutoffTime, String cutoffTimeString) {
        Document convertToLong = new Document("$convert", new Document("input", "$transformUuid")
                .append("to", "long")
                .append("onError", null)
                .append("onNull", null));
        Document fallbackStringLt = new Document("$cond", Arrays.asList(
                new Document("$eq", Arrays.asList(new Document("$type", "$transformUuid"), "string")),
                new Document("$lt", Arrays.asList("$transformUuid", cutoffTimeString)),
                false));
        Document compareExpr = new Document("$cond", Arrays.asList(
                new Document("$ne", Arrays.asList("$$num", null)),
                new Document("$lt", Arrays.asList("$$num", cutoffTime)),
                fallbackStringLt));
        Document letExpr = new Document("$let", new Document("vars", new Document("num", convertToLong))
                .append("in", compareExpr));
        return new Criteria().andOperator(baseCriteria, Criteria.expr(() -> letExpr));
    }


}
