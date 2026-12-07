package com.tapdata.tm.userLog.service;

import cn.hutool.core.bean.BeanUtil;
import com.tapdata.manager.common.utils.StringUtils;
import com.tapdata.tm.audit.AuditAction;
import com.tapdata.tm.audit.AuditEvent;
import com.tapdata.tm.audit.AuditEventService;
import com.tapdata.tm.audit.AuditOperationRegistry;
import com.tapdata.tm.audit.AuditOutcome;
import com.tapdata.tm.audit.AuditPhase;
import com.tapdata.tm.audit.AuditRequestContext;
import com.tapdata.tm.audit.LegacyAuditMapping;
import com.tapdata.tm.base.dto.*;
import com.tapdata.tm.base.service.BaseService;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.user.service.UserServiceImpl;
import com.tapdata.tm.userLog.constant.Modular;
import com.tapdata.tm.userLog.constant.Operation;
import com.tapdata.tm.userLog.constant.UserLogTemplateKey;
import com.tapdata.tm.userLog.constant.UserLogType;
import com.tapdata.tm.userLog.dto.UserLogDto;
import com.tapdata.tm.userLog.dto.User;
import com.tapdata.tm.userLog.entity.UserLogs;
import com.tapdata.tm.utils.SensitiveDataMasker;
import com.tapdata.tm.userLog.repository.UserLogRepository;
import com.tapdata.tm.utils.MessageUtil;
import com.tapdata.tm.utils.MongoUtils;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.bson.types.ObjectId;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.MessageSource;
import org.springframework.stereotype.Service;

import java.util.*;

@Slf4j
@Service
public class UserLogServiceImpl extends BaseService implements UserLogService{
    @Autowired
    private UserLogRepository userLogRepository;
    @Autowired
    UserServiceImpl userService;

    @Autowired
    MessageSource messageSource;

    @Autowired(required = false)
    private AuditEventService auditEventService;

    @Autowired(required = false)
    private AuditOperationRegistry auditOperationRegistry;

    private final String DESC_PREFIX = "desc.";

    public UserLogServiceImpl(@NonNull UserLogRepository repository) {
        super(repository, UserLogDto.class, UserLogs.class);
    }


    /**
     * 根据日期筛选，可以生成的方法来做
     * @param filterStr
     * @param userDetail
     * @return
     */
  /*  public Page<UserLogDto> find(String filterStr, UserDetail userDetail) {
        Filter filter = JSONUtil.toBean(filterStr, Filter.class);
        Query query = new Query();
        TmPageable tmPageable = new TmPageable();

        //page由limit 和skip计算的来
        Integer page = (filter.getSkip() / filter.getLimit()) + 1;
        tmPageable.setPage(page);
        tmPageable.setSize(filter.getLimit());
        Sort sort = Sort.by("createTime").descending();
        tmPageable.setSort(sort);


        Criteria criteria = Criteria.where("userId").is(userDetail.getUserId());
        Where where = filter.getWhere();
        Long start = (Long) where.get("start");
        Long end = (Long) where.get("end");
        List<Criteria> dateFilter=new ArrayList<>();
        if (null != start) {
            Date startDate = new Date(start);
            dateFilter.add(Criteria.where("createTime").gte(startDate) );
        }

        if (null != end) {
            Date endDate = new Date(end);
            dateFilter.add(  Criteria.where("createTime").lte(endDate));
        }
        if (CollectionUtils.isNotEmpty(dateFilter)){
            criteria.andOperator(dateFilter);
        }
        query.addCriteria(criteria);
        Long total = userLogRepository.getMongoOperations().count(query, UserLogs.class);
        List records = userLogRepository.getMongoOperations().find(query.with(tmPageable), UserLogs.class);

        List<UserLogDto> userLogDtoList=new ArrayList<>();

        if (CollectionUtils.isNotEmpty(records)){
            records.forEach(userLog->{
                UserLogDto userLogDto=BeanUtil.copyProperties(userLog,UserLogDto.class);
                userLogDtoList.add(userLogDto);
            });
        }

        Page<UserLogDto> result = new Page(total, userLogDtoList);
        return result;
    }*/

    /**
     * operationTypeOptions: [
     * // 连接
     * { label: '创建连接', value: 'connection_create', desc: '创建了连接【@{parameter1}】' },
     * { label: '编辑连接', value: 'connection_update', desc: '编辑了连接【@{parameter1}】的配置信息' },
     * { label: '复制连接', value: 'connection_copy', desc: '复制了连接[${parameter1}]为【@{parameter2}】' },
     * { label: '删除连接', value: 'connection_delete', desc: '删除了连接【${parameter1}】' },
     * // 任务
     * { label: '创建任务', value: 'migration_create', desc: '创建了任务【@{parameter1}】' },
     * { label: '启动任务', value: 'migration_start', desc: '启动了任务【@{parameter1}】' },
     * { label: '编辑任务', value: 'migration_update', desc: '编辑了任务【@{parameter1}】的配置信息' },
     * { label: '复制任务', value: 'migration_copy', desc: '复制了任务[${parameter2}] 为【@{parameter1}】' },
     * { label: '重置任务', value: 'migration_reset', desc: '重置了任务【@{parameter1}】' },
     * { label: '删除任务', value: 'migration_delete', desc: '删除了任务【${parameter1}】' },
     * { label: '停止任务', value: 'migration_stop', desc: '停止了任务【@{parameter1}】' },
     * { label: '强制停止任务', value: 'migration_forceStop', desc: '强制停止了任务【@{parameter1}】' },
     * // Agent
     * { label: '修改Agent名称', value: 'agent_rename', desc: '将Agent名称[${parameter2}]修改为【@{parameter1}】' },
     * { label: 'Agent升级', value: 'agent_update', desc: '进行了Agent升级' },
     * // 校验
     * { label: '新建数据校验', value: 'inspect_create', desc: '新建了数据校验任务【@{parameter1}】' },
     * { label: '执行数据校验', value: 'inspect_start', desc: '执行数据校验任务【@{parameter1}】' },
     * // { label: '编辑数据校验', value: 'inspect_update', desc: '编辑了数据校验任务【@{parameter1}】' },
     * { label: '删除数据校验', value: 'inspect_delete', desc: '删除了数据校验任务【${parameter1}】' },
     * // 二次校验
     * {
     * label: '执行差异校验',
     * value: 'differenceInspect_start',
     * desc: '对数据校验任务【@{parameter1}】执行了差异校验'
     * },
     * // 通知
     * { label: '已读全部通知', value: 'message_readAll', desc: '设置全部通知为已读' },
     * { label: '删除全部通知', value: 'message_deleteAll', desc: '删除了全部通知' },
     * { label: '标记通知为已读', value: 'message_read', desc: '将选中的通知全部标记为已读' },
     * { label: '删除通知', value: 'message_delete', desc: '将选中的通知全部删除' },
     * { label: '修改通知设置', value: 'userNotification_update', desc: '修改了系统通知设置' }
     * ]
     *
     * @param modular
     * @param userDetail
     * @param sourceId
     * @param type
     */
    private void addUserLog(Modular modular, Operation operation, UserDetail userDetail, ObjectId sourceId, UserLogType type, String parameter1, String parameter2, Boolean rename) {
        addUserLog(modular, operation, userDetail, sourceId, type, parameter1, parameter2, rename, false);
    }

    protected void addUserLog(Modular modular, Operation operation, UserDetail userDetail, ObjectId sourceId, UserLogType type, String parameter1, String parameter2, Boolean rename, boolean systemStart) {
        addUserLog(modular, operation, userDetail, sourceId, type, parameter1, parameter2, null, rename, systemStart);
    }

    public void addUserLog(Modular modular, Operation operation, UserDetail userDetail, String sourceId, String parameter1, String parameter2, String parameter3) {
        ObjectId sourceObjectId = sourceId != null ? new ObjectId(sourceId) : null;
        addUserLog(modular, operation, userDetail, sourceObjectId, UserLogType.USER_OPERATION, parameter1, parameter2, parameter3, false, false);
    }

    protected void addUserLog(Modular modular, Operation operation, UserDetail userDetail, ObjectId sourceId, UserLogType type, String parameter1, String parameter2, String parameter3, Boolean rename, boolean systemStart) {
        if (recordAsAuditEvent(modular, operation, userDetail, sourceId, parameter1, parameter2, systemStart)) {
            return;
        }
        try {
            UserLogs userLogs = new UserLogs();
            userLogs.setModular(modular.getValue());
            userLogs.setOperation(operation != null ? operation.getValue() : null);
            userLogs.setUserId(userDetail.getUserId());
            String userName = StringUtils.isEmpty(userDetail.getUsername()) ? userDetail.getEmail() : userDetail.getUsername();
            userLogs.setUsername(systemStart ? "system" : userName);
            userLogs.setSourceId(sourceId);
            userLogs.setType(type.getValue());

            // 写入边界同样脱敏，避免任何调用方把凭证明文落库
            userLogs.setParameter1(SensitiveDataMasker.maskAuditField(modular.getValue(), "parameter1", parameter1));
            userLogs.setParameter2(SensitiveDataMasker.mask(parameter2));
            userLogs.setParameter3(SensitiveDataMasker.mask(parameter3));

            User user = new User();
            BeanUtil.copyProperties(userDetail, user);
            userLogs.setUser(user);
            userLogs.setCreateAt(new Date());
            userLogs.setLastUpdAt(new Date());
            userLogs.setLastUpdBy(userDetail.getUsername());
            userLogs.setRename(rename);
            //userLogRepository.getMongoOperations().insert(userLogs);
            userLogRepository.insert(userLogs, userDetail);

        } catch (Exception e) {
            log.error("执行插入操作日志失败", e);
        }
    }

    /**
     * 旧调用统一转写为审计事件：在 @Audited 接口内由切面负责记录，这里不再重复；
     * 无法映射的组合返回 false，继续按旧格式记录。
     */
    protected boolean recordAsAuditEvent(Modular modular, Operation operation, UserDetail userDetail, ObjectId sourceId,
                                         String parameter1, String parameter2, boolean systemStart) {
        AuditRequestContext context = AuditRequestContext.current();
        if (context != null && context.inAuditedScope()) {
            return true;
        }
        AuditAction action = LegacyAuditMapping.map(modular, operation);
        if (action == null || auditEventService == null) {
            return false;
        }
        if (action == AuditAction.LOGOUT && !systemStart && userDetail == null) {
            return true;
        }
        AuditEvent event = AuditEvent.of(action, action.isAsync() ? AuditOutcome.ACCEPTED : AuditOutcome.SUCCESS);
        if (action.isAsync()) {
            event.setPhase(AuditPhase.REQUEST);
        }
        String name = LegacyAuditMapping.parameterIsSecret(modular) ? null : parameter1;
        String objectId = sourceId == null ? null : sourceId.toHexString();
        if (action == AuditAction.LOGOUT && objectId == null && StringUtils.isBlank(name) && userDetail != null) {
            objectId = userDetail.getUserId();
            name = StringUtils.isBlank(userDetail.getUsername()) ? userDetail.getEmail() : userDetail.getUsername();
        }
        event.object(objectId, name);
        if (!LegacyAuditMapping.parameterIsSecret(modular) && StringUtils.isNotBlank(parameter2)) {
            event.setSummary(parameter2);
        }
        if (systemStart) {
            event.system();
        }
        String operationId = auditEventService.currentOperationId();
        event.setOperationId(operationId);
        auditEventService.record(event, systemStart ? null : userDetail);
        if (action.isAsync() && auditOperationRegistry != null && sourceId != null) {
            auditOperationRegistry.register(action.getObjectType(), sourceId.toHexString(), operationId, action, name);
        }
        return true;
    }

    public void addUserLog(Modular modular, Operation OperationType, UserDetail userDetail, String sourceId, String parameter1, String parameter2, Boolean rename) {
        ObjectId sourceObjectId = sourceId != null ? new ObjectId(sourceId) : null;
        addUserLog(modular, OperationType, userDetail, sourceObjectId, UserLogType.USER_OPERATION, parameter1, parameter2, rename);
    }

    public void addUserLog(Modular modular, Operation OperationType, UserDetail userDetail, String sourceId, String parameter1) {
        ObjectId sourceObjectId = sourceId != null ? new ObjectId(sourceId) : null;
        addUserLog(modular, OperationType, userDetail, sourceObjectId, UserLogType.USER_OPERATION, parameter1, null, false);
    }

    public void addUserLog(Modular modular, Operation OperationType, UserDetail userDetail, String sourceId, String parameter1, Object systemStart) {
        ObjectId sourceObjectId = sourceId != null ? new ObjectId(sourceId) : null;
        addUserLog(modular, OperationType, userDetail, sourceObjectId, UserLogType.USER_OPERATION, parameter1, null, false, systemStart instanceof Boolean ? (boolean)systemStart : systemStart != null);
    }

    public void addUserLog(Modular modular, Operation OperationType, UserDetail userDetail , String parameter1) {
        addUserLog(modular, OperationType, userDetail, null, UserLogType.USER_OPERATION, parameter1, null, false);
    }


    /**
     * 给当前登录的用户添加操作日志
     *
     * @param modular
     * @param OperationType
     * @param sourceId
     * @param parameter1
     */
    public void addUserLog(Modular modular, Operation OperationType, String userId, String sourceId, String parameter1) {
        ObjectId sourceObjectId =null;
        if (StringUtils.isNotBlank(sourceId)){
            sourceObjectId= new ObjectId(sourceId);
        }
        UserDetail userDetail = userService.loadUserById(MongoUtils.toObjectId(userId));
        addUserLog(modular, OperationType, userDetail, sourceObjectId, UserLogType.USER_OPERATION, parameter1, null, false);
    }

    public void addUserLog(Modular modular, Operation OperationType, String parameter1, UserDetail userDetail ) {
        addUserLog(modular, OperationType, userDetail, null, UserLogType.USER_OPERATION, parameter1, null, false);
    }



    @Override
    protected void beforeSave(BaseDto dto, UserDetail userDetail) {

    }

    public Page<UserLogDto> find(Filter filter, UserDetail userDetail) {
        return find(filter, userDetail, false);
    }

    @Override
    public Page<UserLogDto> find(Filter filter, UserDetail userDetail, boolean allData) {

        if (filter == null) {
            filter = new Filter();
        }

        List<UserLogs> entityList = allData ? userLogRepository.findAll(filter) : userLogRepository.findAll(filter, userDetail);

        long total = allData ? userLogRepository.count(filter.getWhere()) : userLogRepository.count(filter.getWhere(), userDetail);

        List<UserLogDto> items = convertToDto(entityList, UserLogDto.class, "password");
        // 历史数据可能已落库明文凭证，读取边界统一脱敏后再格式化文案
        items.forEach(item -> {
            item.setParameter1(SensitiveDataMasker.maskAuditField(item.getModular(), "parameter1", item.getParameter1()));
            item.setParameter2(SensitiveDataMasker.mask(item.getParameter2()));
            item.setParameter3(SensitiveDataMasker.mask(item.getParameter3()));
            item.setDesc(SensitiveDataMasker.mask(item.getDesc()));
            item.setUrl(SensitiveDataMasker.mask(item.getUrl()));
        });
        Locale locale = MessageUtil.getLocale();
        items.forEach(item -> item.setI18nMessage(renderI18nMessage(item, locale)));

        return new Page<>(total, items);
    }

    /** 升级前历史记录的原自然语言描述，供审计页面兼容展示。 */
    public String renderLegacyMessage(UserLogDto dto, Locale locale) {
        try {
            return renderI18nMessage(dto, locale);
        } catch (Exception e) {
            return null;
        }
    }

    protected String renderI18nMessage(UserLogDto dto, Locale locale) {
        String modular = valueOrEmpty(dto.getModular());
        String operation = valueOrEmpty(dto.getOperation());
        String specificKey = UserLogTemplateKey.specificOperation(modular, operation);
        String defaultKey = UserLogTemplateKey.defaultOperation(operation);

        String template = MessageUtil.getBundleMessageOrNull(locale, UserLogTemplateKey.BUNDLE_NAME, specificKey);
        if (template == null) {
            template = MessageUtil.getBundleMessageOrNull(locale, UserLogTemplateKey.BUNDLE_NAME, defaultKey);
        }
        if (template == null) {
            log.warn("User log i18n template not found, modular: {}, operation: {}, specificKey: {}, defaultKey: {}",
                    modular, operation, specificKey, defaultKey);
            return fallbackI18nMessage(dto, modular, operation);
        }

        return MessageUtil.formatString(template, buildTemplateParams(locale, modular));
    }

    private Map<String, Object> buildTemplateParams(Locale locale, String modular) {
        Map<String, Object> params = new HashMap<>();
        params.put("moduleName", getModuleName(locale, modular));
        return params;
    }

    private String getModuleName(Locale locale, String modular) {
        String moduleKey = UserLogTemplateKey.moduleName(modular);
        String moduleName = MessageUtil.getBundleMessageOrNull(locale, UserLogTemplateKey.BUNDLE_NAME, moduleKey);
        if (moduleName == null) {
            log.warn("User log i18n module name not found, modular: {}, moduleKey: {}", modular, moduleKey);
            return modular;
        }
        return moduleName;
    }

    private String fallbackI18nMessage(UserLogDto dto, String modular, String operation) {
        return valueOrEmpty(dto.getUsername()) + " " + modular + "." + operation + " " + valueOrEmpty(dto.getParameter1());
    }

    private String valueOrEmpty(String value) {
        return value == null ? "" : value;
    }
}
