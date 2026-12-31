package com.tapdata.tm.ds.service.impl;

import cn.hutool.core.bean.BeanUtil;
import cn.hutool.core.date.DateUtil;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.BasicDBObject;
import com.mongodb.ConnectionString;
import com.mongodb.client.result.UpdateResult;
import com.tapdata.tm.Settings.constant.CategoryEnum;
import com.tapdata.tm.Settings.constant.KeyEnum;
import com.tapdata.tm.Settings.constant.SettingsEnum;
import com.tapdata.tm.Settings.entity.Settings;
import com.tapdata.tm.Settings.service.SettingsService;
import com.tapdata.tm.agent.service.AgentGroupService;
import com.tapdata.tm.apiServer.enums.TimeGranularity;
import com.tapdata.tm.base.dto.Filter;
import com.tapdata.tm.base.dto.Page;
import com.tapdata.tm.base.dto.Where;
import com.tapdata.tm.base.entity.BaseEntity;
import com.tapdata.tm.base.exception.BizException;
import com.tapdata.tm.base.field.BaseEntityFields;
import com.tapdata.tm.classification.dto.ClassificationDto;
import com.tapdata.tm.classification.service.ClassificationService;
import com.tapdata.tm.commons.base.dto.BaseDto;
import com.tapdata.tm.commons.dag.AccessNodeTypeEnum;
import com.tapdata.tm.commons.externalStorage.ExternalStorageDto;
import com.tapdata.tm.commons.schema.*;
import com.tapdata.tm.commons.schema.bean.PlatformInfo;
import com.tapdata.tm.commons.schema.bean.Schema;
import com.tapdata.tm.commons.schema.bean.Table;
import com.tapdata.tm.commons.task.dto.ImportModeEnum;
import com.tapdata.tm.commons.task.dto.TaskDto;
import com.tapdata.tm.commons.util.*;
import com.tapdata.tm.config.security.UserDetail;
import com.tapdata.tm.dataflow.dto.DataFlowDto;
import com.tapdata.tm.dataflow.service.DataFlowService;
import com.tapdata.tm.discovery.service.DefaultDataDirectoryService;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentCheckRequest;
import com.tapdata.tm.ds.dto.ConnectionAgentConflictReport;
import com.tapdata.tm.ds.dto.BatchUpdateAgentSettingsResponse;
import com.tapdata.tm.ds.dto.ConnectionStats;
import com.tapdata.tm.ds.dto.ConnectionWithName;
import com.tapdata.tm.ds.dto.UpdateTagsDto;
import com.tapdata.tm.ds.entity.DataSourceEntity;
import com.tapdata.tm.ds.repository.DataSourceRepository;
import com.tapdata.tm.ds.utils.DataSourceServiceUtil;
import com.tapdata.tm.ds.utils.UriRootConvertUtils;
import com.tapdata.tm.ds.vo.SupportListVo;
import com.tapdata.tm.ds.vo.ValidateTableVo;
import com.tapdata.tm.externalStorage.service.ExternalStorageService;
import com.tapdata.tm.file.service.FileService;
import com.tapdata.tm.group.handler.ResourceHandler;
import com.tapdata.tm.job.dto.JobDto;
import com.tapdata.tm.job.service.JobService;
import com.tapdata.tm.libSupported.entity.LibSupportedsEntity;
import com.tapdata.tm.libSupported.repository.LibSupportedsRepository;
import com.tapdata.tm.livedataplatform.dto.LiveDataPlatformDto;
import com.tapdata.tm.livedataplatform.service.LiveDataPlatformService;
import com.tapdata.tm.messagequeue.dto.MessageQueueDto;
import com.tapdata.tm.messagequeue.service.MessageQueueService;
import com.tapdata.tm.metadatainstance.service.MetadataInstancesService;
import com.tapdata.tm.metadatainstance.vo.SourceTypeEnum;
import com.tapdata.tm.module.dto.ModulesDto;
import com.tapdata.tm.modules.entity.field.ModulesField;
import com.tapdata.tm.modules.service.ModulesService;
import com.tapdata.tm.permissions.DataPermissionHelper;
import com.tapdata.tm.permissions.constants.DataPermissionActionEnums;
import com.tapdata.tm.permissions.constants.DataPermissionMenuEnums;
import com.tapdata.tm.report.dto.ConfigureSourceBatch;
import com.tapdata.tm.report.service.UserDataReportService;
import com.tapdata.tm.proxy.dto.SubscribeDto;
import com.tapdata.tm.proxy.dto.SubscribeResponseDto;
import com.tapdata.tm.proxy.service.impl.ProxyService;
import com.tapdata.tm.task.entity.TaskEntity;
import com.tapdata.tm.task.service.LdpService;
import com.tapdata.tm.task.service.LogCollectorService;
import com.tapdata.tm.task.service.TaskService;
import com.tapdata.tm.task.service.batchup.BatchUpChecker;
import com.tapdata.tm.user.service.UserService;
import com.tapdata.tm.utils.*;
import com.tapdata.tm.v2.api.pool.repository.ConnectionPoolInfoRepository;
import com.tapdata.tm.worker.entity.Worker;
import com.tapdata.tm.worker.entity.field.ConnectionPoolField;
import com.tapdata.tm.worker.service.WorkerService;
import io.tapdata.entity.mapping.DefaultExpressionMatchingMap;
import io.tapdata.entity.schema.TapTable;
import io.tapdata.entity.utils.InstanceFactory;
import io.tapdata.entity.utils.JsonParser;
import io.tapdata.entity.utils.TypeHolder;
import io.tapdata.pdk.apis.entity.Capability;
import io.tapdata.pdk.apis.entity.ConnectionOptions;
import jakarta.servlet.http.HttpServletResponse;
import lombok.Data;
import lombok.NonNull;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.bson.Document;
import org.bson.types.ObjectId;
import org.quartz.CronScheduleBuilder;
import org.quartz.CronTrigger;
import org.quartz.TriggerBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Lazy;
import org.springframework.data.domain.Sort;
import org.springframework.data.mongodb.core.aggregation.Aggregation;
import org.springframework.data.mongodb.core.aggregation.AggregationResults;
import org.springframework.data.mongodb.core.query.Criteria;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.net.URL;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_KEY_CONFIG_PATH;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_KEY_MASK;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.SSL_PASSPHRASE_CONFIG_PATH;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.hasMaskedSslValue;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.isSslField;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.isAccessCodeSession;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.restoreSslSecrets;
import static com.tapdata.tm.ds.utils.DataSourceServiceUtil.withoutSslPlaceholders;
import static com.tapdata.tm.ds.utils.UriRootConvertUtils.isMaskedMongoUri;
import static com.tapdata.tm.ds.utils.UriRootConvertUtils.restoreMaskedMongoUri;
import static com.tapdata.tm.utils.MongoUtils.toObjectId;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.group;
import static org.springframework.data.mongodb.core.aggregation.Aggregation.match;

/**
 * @Author: Zed
 * @Date: 2021/8/20
 * @Description:
 */
@Service
@Slf4j
//@Setter(onMethod_ = {@Autowired})
public class DataSourceServiceImpl extends DataSourceService{
    private static final int MAX_BATCH_AGENT_SETTINGS_SIZE = 100;
    public static final String DATABASE_TYPE_HUMP = "databaseType";
    public static final String PDK_HASH = "pdkHash";
    public static final String DATABASE_TYPE = "database_type";

    private final static String connectNameReg = "^([\u4e00-\u9fa5]|[A-Za-z])[\\s\\S]*$";
    @Value("${gateway.secret:}")
    private String gatewaySecret;
    @Value("#{'${spring.profiles.include:idaas}'.split(',')}")
    private List<String> productList;
    @Autowired
    private SettingsService settingsService;
    private final Object checkCloudLock = new Object();
    @Lazy
    @Autowired
    private ClassificationService classificationService;
    @Lazy
    @Autowired
    private MetadataInstancesService metadataInstancesService;
    @Autowired
    private WorkerService workerService;
    @Autowired
    private MetadataUtil metadataUtil;
    @Autowired
    private JobService jobService;
    @Autowired
    private DataFlowService dataFlowService;
    @Autowired
    private TaskService taskService;
    @Autowired @Lazy
    private ConnectionAgentConflictService connectionAgentConflictService;
    @Autowired
    private MessageQueueService messageQueueService;
    @Autowired
    private ModulesService modulesService;
    @Autowired
    private LibSupportedsRepository libSupportedsRepository;
    @Autowired
    private DataSourceDefinitionService dataSourceDefinitionService;
    @Autowired
    private DefaultDataDirectoryService defaultDataDirectoryService;
    @Autowired
    private UserService userService;

    @Autowired
    @Lazy
    private LogCollectorService logCollectorService;
	@Autowired
	private ExternalStorageService externalStorageService;

	@Autowired
	private LiveDataPlatformService liveDataPlatformService;

	@Autowired
	private LdpService ldpService;

	@Autowired
    private AgentGroupService agentGroupService;
    @Autowired
    private UserDataReportService userDataReportService;
    @Autowired
    private FileService fileService;
    @Autowired
    private BatchUpChecker batchUpChecker;
    @Autowired
    private ConnectionPoolInfoRepository connectionPoolInfoRepository;


    public DataSourceServiceImpl(@NonNull DataSourceRepository repository) {
        super(repository);
    }

    public DataSourceConnectionDto add(DataSourceConnectionDto connectionDto, UserDetail userDetail) {
        requireUnmaskedConnectionCredentials(connectionDto);
        Boolean submit = connectionDto.getSubmit();
        connectionDto.setLastUpdAt(new Date());
        checkMongoUri(connectionDto);
        Map<String,Object> config = connectionDto.getConfig();
        connectionDto = save(connectionDto, userDetail);
        connectionDto.setConfig(config);
        desensitizeMongoConnection(connectionDto);
        boolean updateSchema = connectionDto.getUpdateSchema() != null && connectionDto.getUpdateSchema();
        sendTestConnection(connectionDto, updateSchema, submit, userDetail);
        connectionDto.setConfig(null);
        sanitizeBrowserResponse(connectionDto, userDetail);
        defaultDataDirectoryService.addConnection(connectionDto, userDetail);
        ConfigureSourceBatch configureSourceBatch = new ConfigureSourceBatch();
        configureSourceBatch.setPdkId(connectionDto.getDefinitionPdkId());
        userDataReportService.produceData(configureSourceBatch);
        return connectionDto;
    }

    public DataSourceConnectionDto addWithSpecifiedId(DataSourceConnectionDto connectionDto, UserDetail userDetail) {
        requireUnmaskedConnectionCredentials(connectionDto);
        Boolean submit = connectionDto.getSubmit();
        connectionDto.setLastUpdAt(new Date());

        beforeSave(connectionDto, userDetail);
        checkMongoUri(connectionDto);
        repository.insert(convertToEntity(DataSourceEntity.class, connectionDto), userDetail);

        connectionDto = findById(connectionDto.getId(), userDetail);

        desensitizeMongoConnection(connectionDto);
        sendTestConnection(connectionDto, false, submit, userDetail);
        sanitizeBrowserResponse(connectionDto, userDetail);
        defaultDataDirectoryService.addConnection(connectionDto, userDetail);
        return connectionDto;
    }

    private void checkRepeatName(UserDetail user, String name, ObjectId id) {
        //检查是否存在名称相同的数据源连接，存在的话，则不允许。（还可以检验一下关键字）
        if (StringUtils.isNotBlank(name) && checkRepeatNameBool(user, name, id)) {
            log.warn("data source connections name is already exist, name = {}", name);
            throw new BizException("Datasource.RepeatName", "Data source connections name is already exist");
        }
    }

    protected boolean checkRepeatNameBool(UserDetail user, String name, ObjectId id) {
        log.debug("check connection repeat name, name = {}, id = {}, user = {}", name, id, user == null ? null : user.getUserId());
        Criteria criteria = Criteria.where("name").is(name);
        if (id != null) {
            criteria.and("_id").ne(id);
        }
        Query query = Query.query(criteria);
        long count = repository.count(query, user);
        return count > 0;
    }


    /**
     * 测试连接  和编辑数据源的时候，都调用方法
     *
     * @param user
     * @param updateDto
     * @return
     */
    public DataSourceConnectionDto update(UserDetail user, DataSourceConnectionDto updateDto, boolean changeLast) {
        boolean agentSettingsSubmitted = StringUtils.isNotBlank(updateDto.getAccessNodeType())
                || updateDto.getAccessNodeProcessId() != null || updateDto.getPriorityProcessId() != null;
        Boolean submit = updateDto.getSubmit();
        String oldName = updateCheck(user, updateDto);
        checkMongoUri(updateDto);

        ObjectId id = updateDto.getId();
        DataSourceConnectionDto oldConnection = null;
        if (Objects.nonNull(id)) {
            oldConnection = findById(id);
            if (DataSourceConnectionDto.STATUS_TESTING.equals(updateDto.getStatus()) && !DataSourceConnectionDto.STATUS_TESTING.equals(oldConnection.getStatus())) {
                updateDto.setLastStatus(oldConnection.getStatus());
            }
        }
        //Fix: TAP-2686, After manually specifying the agent and saving it, the specified agent information should not be automatically cleared
        DataSourceServiceUtil.setAccessNodeInfoFromOldConnectionDto(oldConnection, updateDto);
        if (agentSettingsSubmitted && oldConnection != null && !sameAgentSettings(oldConnection, updateDto)) {
            DataSourceConnectionDto normalized = agentSettings(updateDto.getAccessNodeType(), updateDto.getAccessNodeProcessId(), updateDto.getPriorityProcessId());
            normalizeAgentSettings(normalized, user);
            copyAgentSettings(normalized, updateDto);
            DataSourceConnectionDto proposed = new DataSourceConnectionDto();
            org.springframework.beans.BeanUtils.copyProperties(oldConnection, proposed);
            copyAgentSettings(normalized, proposed);
            DataSourceConnectionDto existing = oldConnection;
            DataSourceConnectionDto candidate = updateDto;
            return DataPermissionMenuEnums.Connections.checkAndSetFilter(user, DataPermissionActionEnums.Edit, () -> {
                if (repository.count(Query.query(Criteria.where("_id").is(existing.getId())), user) != 1) {
                    throw new BizException("Datasource.NotFound", "Connection not found or not editable");
                }
                connectionAgentConflictService.assertNoConflicts(Collections.singletonMap(existing.getId().toHexString(), proposed), user);
                // Task ACL checks use their own permission scope. Restore the connection Edit scope for persistence.
                return DataPermissionMenuEnums.Connections.checkAndSetFilter(user, DataPermissionActionEnums.Edit,
                        () -> applyConnectionUpdate(user, candidate, existing, changeLast, oldName, submit, true));
            });
        }
        return applyConnectionUpdate(user, updateDto, oldConnection, changeLast, oldName, submit, false);
    }

    private DataSourceConnectionDto applyConnectionUpdate(UserDetail user, DataSourceConnectionDto updateDto,
                                                          DataSourceConnectionDto oldConnection, boolean changeLast,
                                                          String oldName, Boolean submit, boolean agentSettingsChanged) {
        Map<String, Object> config = updateDto.getConfig();
        if (oldConnection != null) {

            if (((updateDto.getShareCdcEnable() != null && updateDto.getShareCdcEnable())
                    || (oldConnection.getShareCdcEnable() != null && oldConnection.getShareCdcEnable()))
                    && updateDto.getShareCDCExternalStorageId() != null && !updateDto.getShareCDCExternalStorageId().equals(oldConnection.getShareCDCExternalStorageId())) {
                //查询当前数据源存在的运行中的任务，存在则不允许修改，给出报错。
                Boolean canUpdate = logCollectorService.checkUpdateConfig(updateDto.getId().toHexString(), user);
                if (!canUpdate) {
                    throw new BizException("LogCollect.ExternalStorageUpdateError");
                }
            }
            if (Objects.nonNull(config)) {
                Map<String, Object> dataConfig = oldConnection.getConfig();
                if (CollectionUtils.isNotEmpty(updateDto.getPasswordTag())) {
                    updateDto.getPasswordTag().forEach(v -> {
                        if (dataConfig.containsKey(v) && !config.containsKey(v)) {
                            config.put(v, dataConfig.get(v));
                        }
                    });
                }
            }
        }

        DataSourceEntity entity = convertToEntity(DataSourceEntity.class, updateDto);

        Update update = repository.buildUpdateSet(entity, user);
        if (agentSettingsChanged) {
            update.set("accessNodeType", updateDto.getAccessNodeType())
                    .set("accessNodeProcessId", updateDto.getAccessNodeProcessId())
                    .set("accessNodeProcessIdList", updateDto.getAccessNodeProcessIdList())
                    .set("priorityProcessId", updateDto.getPriorityProcessId());
        }

        if (StringUtils.equals(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), updateDto.getAccessNodeType())) {
            update.set("accessNodeProcessId", null);
            update.set("accessNodeProcessIdList", Lists.of());
        }

        if (updateDto.getLoadAllTables() != null && updateDto.getLoadAllTables()) {
            update.set("table_filter", null);
        }

        if (changeLast) {
            updateById(updateDto.getId(), update, user);
        } else {
            updateByIdNotChangeLast(updateDto.getId(), update, user);
        }

        updateDto = findById(updateDto.getId(), user);

        updateAfter(user, updateDto, oldName, submit);

        return sanitizeBrowserResponse(updateDto, user);
    }

    @Override
    public BatchUpdateAgentSettingsResponse batchUpdateAgentSettings(
            BatchUpdateAgentSettingsRequest request,
            UserDetail userDetail
    ) {
        PreparedAgentChange change = prepareAgentChange(request, userDetail);
        List<ObjectId> objectIds = change.ids;
        DataSourceConnectionDto normalizedSettings = change.settings;
        connectionAgentConflictService.assertNoConflicts(change.overrides, userDetail);

        Query updateQuery = new Query(Criteria.where("_id").in(objectIds));
        Update update = new Update()
                .set("accessNodeType", normalizedSettings.getAccessNodeType())
                .set("accessNodeProcessId", normalizedSettings.getAccessNodeProcessId())
                .set("accessNodeProcessIdList", normalizedSettings.getAccessNodeProcessIdList())
                .set("priorityProcessId", normalizedSettings.getPriorityProcessId())
                .set("status", DataSourceEntity.STATUS_INVALID)
                .set("lastUpdAt", new Date())
                .set("lastUpdBy", userDetail.getUserId())
                .unset("testTime")
                .unset("errorMsg");
        UpdateResult updateResult = DataPermissionMenuEnums.Connections.checkAndSetFilter(userDetail, DataPermissionActionEnums.Edit,
                () -> repository.update(updateQuery, update, userDetail));
        if (updateResult.getMatchedCount() != objectIds.size()) {
            log.warn("Batch agent settings update matched an unexpected number of connections. requestId={}, expected={}, matched={}",
                    request.getRequestId(), objectIds.size(), updateResult.getMatchedCount());
            throw new BizException("Datasource.NotFound", "Connections changed or are no longer editable");
        }

        List<String> updatedConnectionIds = objectIds.stream().map(ObjectId::toHexString).collect(Collectors.toList());
        log.info("Batch agent settings update completed. requestId={}, updatedCount={}, connectionIds={}",
                request.getRequestId(), updateResult.getMatchedCount(), updatedConnectionIds);

        BatchUpdateAgentSettingsResponse response = new BatchUpdateAgentSettingsResponse();
        response.setRequestId(request.getRequestId());
        response.setUpdatedCount(updateResult.getMatchedCount());
        response.setUpdatedConnectionIds(updatedConnectionIds);
        return response;
    }

    @Override
    public ConnectionAgentConflictReport checkConnectionAgentSettings(ConnectionAgentCheckRequest request, UserDetail user) {
        PreparedAgentChange change = prepareAgentChange(request, user);
        return connectionAgentConflictService.findConflicts(change.overrides, user, request.getSkip(), request.getLimit());
    }

    @Override
    public com.tapdata.tm.ds.dto.ConnectionTaskAgentResult updateConflictTaskAgents(
            com.tapdata.tm.ds.dto.ConnectionTaskAgentRequest request, UserDetail user) {
        PreparedAgentChange change = prepareAgentChange(request, user);
        return connectionAgentConflictService.updateTaskAgents(change.overrides, request, user);
    }

    private PreparedAgentChange prepareAgentChange(BatchUpdateAgentSettingsRequest request, UserDetail userDetail) {
        if (request == null || request.getSettings() == null || CollectionUtils.isEmpty(request.getConnectionIds())) {
            throw new BizException("IllegalArgument", "connectionIds and settings are required");
        }

        List<String> connectionIds = request.getConnectionIds();
        if (connectionIds.size() > MAX_BATCH_AGENT_SETTINGS_SIZE) {
            throw new BizException("IllegalArgument", "connectionIds cannot contain more than " + MAX_BATCH_AGENT_SETTINGS_SIZE + " items");
        }
        if (connectionIds.stream().anyMatch(StringUtils::isBlank)) {
            throw new BizException("IllegalArgument", "connectionIds must be non-empty and unique");
        }
        Set<ObjectId> distinctObjectIds = new LinkedHashSet<>();
        try {
            for (String connectionId : connectionIds) {
                if (!distinctObjectIds.add(new ObjectId(connectionId))) {
                    throw new BizException("IllegalArgument", "connectionIds must be non-empty and unique");
                }
            }
        } catch (IllegalArgumentException e) {
            throw new BizException("IllegalArgument", e, "connectionIds must contain valid object ids");
        }
        List<ObjectId> objectIds = new ArrayList<>(distinctObjectIds);

        BatchUpdateAgentSettingsRequest.AgentSettings settings = request.getSettings();
        DataSourceConnectionDto normalizedSettings = new DataSourceConnectionDto();
        String requestedAccessNodeType = StringUtils.trimToNull(settings.getAccessNodeType());
        normalizedSettings.setAccessNodeType(requestedAccessNodeType);
        normalizedSettings.setAccessNodeProcessId(settings.getAccessNodeProcessId());
        normalizedSettings.setPriorityProcessId(settings.getPriorityProcessId());
        if (AccessNodeTypeEnum.isUserManually(requestedAccessNodeType)) {
            String processId = StringUtils.trimToNull(settings.getAccessNodeProcessId());
            normalizedSettings.setAccessNodeProcessIdList(
                    processId == null ? Collections.emptyList() : Collections.singletonList(processId));
        }

        if (!(request instanceof ConnectionAgentCheckRequest)) normalizeAgentSettings(normalizedSettings, userDetail);

        long editableCount = repository.count(new Query(Criteria.where("_id").in(objectIds)), userDetail);
        if (editableCount != objectIds.size()) {
            throw new BizException("Datasource.NotFound", "Connections not found or not editable by the current user");
        }

        Query query = Query.query(Criteria.where("_id").in(objectIds));
        query.fields().include("_id", "name", "user_id", "accessNodeType", "accessNodeProcessId", "accessNodeProcessIdList", "priorityProcessId");
        List<DataSourceConnectionDto> existing = findAllDto(query, userDetail);
        if (existing.size() != objectIds.size()) throw new BizException("Datasource.NotFound", "Connections changed or are no longer editable");
        if (request instanceof ConnectionAgentCheckRequest && existing.stream().allMatch(connection -> sameAgentSettings(connection, normalizedSettings))) {
            return new PreparedAgentChange(objectIds, normalizedSettings, Collections.emptyMap());
        }
        if (request instanceof ConnectionAgentCheckRequest) normalizeAgentSettings(normalizedSettings, userDetail);
        Map<String, DataSourceConnectionDto> overrides = new LinkedHashMap<>();
        for (DataSourceConnectionDto connection : existing) {
            if (sameAgentSettings(connection, normalizedSettings)) continue;
            DataSourceConnectionDto proposed = new DataSourceConnectionDto();
            org.springframework.beans.BeanUtils.copyProperties(connection, proposed);
            copyAgentSettings(normalizedSettings, proposed);
            overrides.put(connection.getId().toHexString(), proposed);
        }
        return new PreparedAgentChange(objectIds, normalizedSettings, overrides);
    }

    private record PreparedAgentChange(List<ObjectId> ids, DataSourceConnectionDto settings,
                                       Map<String, DataSourceConnectionDto> overrides) {}

    private DataSourceConnectionDto agentSettings(String type, String processId, String priority) {
        DataSourceConnectionDto settings = new DataSourceConnectionDto();
        settings.setAccessNodeType(type);
        settings.setAccessNodeProcessId(processId);
        settings.setPriorityProcessId(priority);
        if (AccessNodeTypeEnum.isUserManually(type)) settings.setAccessNodeProcessIdList(
                StringUtils.isBlank(processId) ? Collections.emptyList() : Collections.singletonList(processId.trim()));
        return settings;
    }

    private boolean sameAgentSettings(DataSourceConnectionDto first, DataSourceConnectionDto second) {
        return StringUtils.equalsIgnoreCase(first.getAccessNodeType(), second.getAccessNodeType())
                && StringUtils.equals(StringUtils.trimToNull(first.getAccessNodeProcessId()), StringUtils.trimToNull(second.getAccessNodeProcessId()))
                && StringUtils.equals(StringUtils.trimToNull(first.getPriorityProcessId()), StringUtils.trimToNull(second.getPriorityProcessId()));
    }

    private void copyAgentSettings(DataSourceConnectionDto source, DataSourceConnectionDto target) {
        target.setAccessNodeType(source.getAccessNodeType());
        target.setAccessNodeProcessId(source.getAccessNodeProcessId());
        target.setAccessNodeProcessIdList(source.getAccessNodeProcessIdList());
        target.setPriorityProcessId(source.getPriorityProcessId());
    }

    private void preparePasswordTagsForUpdateResponse(DataSourceConnectionDto saved, UserDetail user) {
        DataSourceDefinitionDto definition = StringUtils.isNotBlank(saved.getPdkHash())
                ? dataSourceDefinitionService.findByPdkHash(saved.getPdkHash(), Integer.MAX_VALUE, user)
                : dataSourceDefinitionService.getByDataSourceType(saved.getDatabase_type(), user);
        if (definition == null || definition.getProperties() == null
                || !(definition.getProperties().get("connection") instanceof Map<?, ?> connection)
                || !(connection.get("properties") instanceof Map<?, ?> properties)) {
            // The write succeeded. Without the schema the response cannot distinguish passwords from ordinary settings.
            saved.setConfig(null);
            return;
        }
        saved.setPasswordTag(passwordFields(properties));
    }

    private static Set<String> passwordFields(Map<?, ?> properties) {
        Set<String> fields = new HashSet<>();
        properties.forEach((key, value) -> {
            if (key instanceof String name && value instanceof Map<?, ?> field && "Password".equals(field.get("x-component"))) {
                fields.add(name);
            }
        });
        return fields;
    }

    public void generatePasswordTag(DataSourceConnectionDto dto, UserDetail user) {
        DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.getByDataSourceType(dto.getDatabase_type(), user);
        Object connection = definitionDto.getProperties().get("connection");
        if (connection instanceof LinkedHashMap<?,?>) {
            modulesService.analyzeApiServerKey(dto, (LinkedHashMap) connection, null);
        }
        dto.setPasswordTag(passwordFields((Map<?, ?>) ((Map<?, ?>) connection).get("properties")));
    }

    protected void assertProcessNode(String nodeType, String accessProcessId, Collection<String> processNodeListWithGroup) {
        if (!AccessNodeTypeEnum.isManually(nodeType)) {
            return;
        }
        if (AccessNodeTypeEnum.isGroupManually(nodeType)) {
            if(StringUtils.isBlank(accessProcessId)) {
                throw new BizException("IllegalArgument", "accessNodeProcessId is required for agent group allocation");
            }
            return;
        }
        if (CollectionUtils.isEmpty(processNodeListWithGroup)) {
            throw new BizException("IllegalArgument", "accessNodeProcessId is required for manual agent allocation");
        }
    }

    private DataSourceConnectionDto normalizeAgentSettings(DataSourceConnectionDto settings, UserDetail userDetail) {
        String requestedType = StringUtils.trimToNull(settings.getAccessNodeType());
        if (requestedType == null) {
            throw new BizException("IllegalArgument", "accessNodeType is required");
        }
        AccessNodeTypeEnum accessNodeType = Arrays.stream(AccessNodeTypeEnum.values())
                .filter(type -> type.name().equalsIgnoreCase(requestedType))
                .findFirst()
                .orElseThrow(() -> new BizException("IllegalArgument", "Unsupported accessNodeType: " + requestedType));

        settings.setAccessNodeType(accessNodeType.name());
        settings.setAccessNodeProcessId(StringUtils.trimToNull(settings.getAccessNodeProcessId()));
        settings.setPriorityProcessId(StringUtils.trimToNull(settings.getPriorityProcessId()));

        if (accessNodeType == AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION) {
            settings.setAccessNodeProcessId(null);
            settings.setAccessNodeProcessIdList(Collections.emptyList());
            return settings;
        }

        assertProcessNode(accessNodeType.name(), settings.getAccessNodeProcessId(), settings.getAccessNodeProcessIdList());
        if (accessNodeType == AccessNodeTypeEnum.MANUALLY_SPECIFIED_BY_THE_USER) {
            if (settings.getPriorityProcessId() != null) {
                throw new BizException("IllegalArgument", "priorityProcessId is only supported for agent group allocation");
            }
            settings.setAccessNodeProcessId(settings.getAccessNodeProcessIdList().iterator().next());
            checkAccessNodeAvailable(accessNodeType.name(), settings.getAccessNodeProcessIdList(), userDetail);
            return settings;
        }

        List<String> groupAgentIds = agentGroupService.getProcessNodeListByGroupId(
                Collections.singletonList(settings.getAccessNodeProcessId()), accessNodeType.name(), userDetail);
        if (settings.getPriorityProcessId() != null
                && (CollectionUtils.isEmpty(groupAgentIds) || !groupAgentIds.contains(settings.getPriorityProcessId()))) {
            throw new BizException("IllegalArgument", "priorityProcessId must belong to the selected agent group");
        }
        return settings;
    }
    //返回oldName, 表示更换名称
    public String updateCheck(UserDetail user, DataSourceConnectionDto updateDto) {
        List<String> processNodeListWithGroup = updateDto.getAccessNodeProcessIdList();

        //校验数据源的名称是否合法
        checkName(updateDto.getName());
        checkRepeatName(user, updateDto.getName(), updateDto.getId());
        DataSourceConnectionDto connectionDto = findById(updateDto.getId(), user);
        if (connectionDto == null) {
            throw new BizException("Datasource.NotFound", "Data source connections not found or not belong to current user");
        }
        // should encode the password even if the username not exist
        if (StringUtils.isNotBlank(updateDto.getPlain_password())) {
            restoreAccessNodeType(updateDto, connectionDto, processNodeListWithGroup);
        }

        if (StringUtils.isNotBlank(updateDto.getAccessNodeType())) {
            normalizeAgentSettings(updateDto, user);
        }

        if ((StringUtils.isNotBlank(connectionDto.getDatabase_username()) || StringUtils.isNotBlank(updateDto.getDatabase_username()))
                && StringUtils.isNotBlank(updateDto.getPlain_password())) {
            updateDto.setDatabase_password(AES256Util.Aes256Encode(updateDto.getPlain_password()));
        }

        String oldName = null;
        if (!connectionDto.getName().equals(updateDto.getName())) {
            oldName = connectionDto.getName();
        }

        updateDto.setTestTime(System.currentTimeMillis());

        //设置agentTags
        setAgentTag(updateDto);

        String submittedUri = updateDto.getDatabase_uri();
        boolean maskedUri = isMaskedMongoUri(submittedUri);
        String uri = maskedUri
                ? resolveMongoEdits(updateDto, connectionDto)
                : patchDataFilter(updateDto, connectionDto.getDatabase_password());

        updateDto.setPlain_password("");
        updateDto.setDatabase_uri(uri);


        if (updateDto.getConfig() != null) {
            Map<String, Object> storedConfig = connectionDto.getConfig();
            Map<String, Object> config = restoreSslSecrets(updateDto.getConfig(), storedConfig);
            synchronizeSubmittedSslMirrors(config, updateDto, connectionDto);
            requireUnmaskedSslValues(null, null, config);
            updateDto.setConfig(config);
            generatePasswordTag(updateDto, user);
            if (storedConfig != null && CollectionUtils.isNotEmpty(updateDto.getPasswordTag())) {
                updateDto.getPasswordTag().forEach(v -> {
                    Object password = config.get(v);
                    if (password == null || StringUtils.isBlank((String) password)) {
                        if (StringUtils.isNotBlank((String) storedConfig.get(v))) {
                            config.put(v, storedConfig.get(v));
                        }
                    }
                });
            }

            // generatePasswordTag can map config.uri back onto database_uri.
            if (isMaskedMongoUri(config.get("uri"))) {
                if (maskedUri) {
                    config.put("uri", uri);
                } else {
                    restoreMongoConfigUri(config, submittedUri, connectionDto);
                }
                if (maskedUri || isMaskedMongoUri(updateDto.getDatabase_uri())) {
                    updateDto.setDatabase_uri((String) config.get("uri"));
                }
            }
        } else {
            updateDto.setConfig(copyConfigWithChangedSslMirrors(updateDto, connectionDto));
        }

        restoreSslMirrors(updateDto, connectionDto);

//        校验数据源定义的，暂时可以先不管
//        if (updateDto.getConfig() != null) {
//            DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.getByDataSourceType(connectionDto.getDatabaseType(), user);
//            if (definitionDto == null) {
//                throw new BizException("Data source definition not found");
//            }
//
//            boolean ok = JsonSchemaUtils.checkDataSourceDefinition(definitionDto, updateDto.getConfig());
//            if (!ok) {
//                throw new BizException("Data source connections config is invalid");
//            }
//        }
        return oldName;
    }

    /**
     * check flow engine available
     *
     * @param accessNodeType          accessNodeType
     * @param accessNodeProcessIdList accessNodeProcessIdList
     * @param userDetail              user
     */
    public void checkAccessNodeAvailable(String accessNodeType, List<String> accessNodeProcessIdList, UserDetail userDetail) {
        //todo 这个接口应该移动到workService
        if (StringUtils.equals(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name(), accessNodeType) ||
                AccessNodeTypeEnum.isGroupManually(accessNodeType) ||
                CollectionUtils.isEmpty(accessNodeProcessIdList)) {
            return;
        }

        List<Worker> availableAgentByAccessNode = workerService.findAvailableAgentByAccessNode(userDetail, accessNodeProcessIdList);

        if (CollectionUtils.isEmpty(availableAgentByAccessNode)) {
            throw new BizException("Datasource.AgentNotFound", "Data source flow engine not found or not belong to current user");
        }

    }

    /**
     * 加载schema 前端入参accessNodeType没有数据 反序列化会给默认值，保存的时候会覆盖原数据
     *
     * @param updateDto     更新数据
     * @param connectionDto 原数据
     */
    protected void restoreAccessNodeType(DataSourceConnectionDto updateDto, DataSourceConnectionDto connectionDto, List<String> accessNodeProcessIdList) {
        if (updateDto.isAccessNodeTypeEmpty() && CollectionUtils.isNotEmpty(accessNodeProcessIdList)) {
            updateDto.setAccessNodeType(connectionDto.getAccessNodeType());
            //updateDto.setAccessNodeProcessId(accessNodeProcessIdList.get(0));
            updateDto.setAccessNodeProcessIdList(accessNodeProcessIdList);
            updateDto.setAccessNodeTypeEmpty(false);
        }
    }


    private static String resolveMongoEdits(DataSourceConnectionDto submitted, DataSourceConnectionDto stored) {
        Object storedUri = configUri(stored);
        Object connectorUri = configUri(submitted);
        DataSourceConnectionDto edits = new DataSourceConnectionDto();
        edits.setDatabase_uri(submitted.getDatabase_uri());
        if (connectorUri instanceof String uri && isMaskedMongoUri(uri)
                && !UriRootConvertUtils.sameMongoAddress(uri, storedUri)) {
            edits.setDatabase_uri(uri);
        }

        // Derive the same defaults as GET, including the implicit MongoDB port.
        DataSourceConnectionDto echoed = new DataSourceConnectionDto();
        echoed.setDatabase_type(submitted.getDatabase_type());
        echoed.setDatabase_uri(storedUri instanceof String uri && StringUtils.isNotBlank(uri)
                ? uri : stored.getDatabase_uri());
        desensitizeMongoConnection(echoed);

        edits.setPlain_password(submitted.getPlain_password());
        if (!Objects.equals(submitted.getDatabase_host(), echoed.getDatabase_host())) {
            edits.setDatabase_host(submitted.getDatabase_host());
        }
        if (!Objects.equals(submitted.getDatabase_username(), echoed.getDatabase_username())) {
            edits.setDatabase_username(submitted.getDatabase_username());
        }
        if (!Objects.equals(submitted.getDatabase_name(), echoed.getDatabase_name())) {
            edits.setDatabase_name(submitted.getDatabase_name());
        }
        if (!Objects.equals(submitted.getAdditionalString(), echoed.getAdditionalString())) {
            edits.setAdditionalString(submitted.getAdditionalString());
        }
        return UriRootConvertUtils.applyMongoEdits(edits, connectorUri, stored.getDatabase_uri(), storedUri);
    }

    private String patchDataFilter(DataSourceConnectionDto updateDto, String databasePassword) {
        log.debug("build mongo uri, connectionId = {}", updateDto.getId());
        String result = null;
        if (DataSourceEnum.isMongoDB(updateDto.getDatabase_type()) || DataSourceEnum.isGridFs(updateDto.getDatabase_type())) {

            if (StringUtils.isNotBlank(updateDto.getDatabase_username()) && StringUtils.isBlank(updateDto.getPlain_password())) {
                updateDto.setDatabase_password(databasePassword);
            }
            result = UriRootConvertUtils.constructUri(updateDto);
        }

        return result;
    }


    @Override
    public DataSourceConnectionDto replaceById(ObjectId id, DataSourceConnectionDto dto, UserDetail user) {
        return sanitizeBrowserResponse(
                replaceEncryptedConnection(Query.query(Criteria.where("_id").is(id)), dto, user),
                user);
    }

    @Override
    public DataSourceConnectionDto replaceOrInsert(DataSourceConnectionDto dto, UserDetail user) {
        ObjectId id = dto.getId();
        boolean accessCode = isAccessCodeSession(user);
        if (accessCode && hasCredentialPlaceholder(dto)) {
            ignoreAccessCodePlaceholders(dto, id == null ? null : findById(id, user));
        }
        if (id == null) {
            return sanitizeBrowserResponse(insertConnection(dto, user), user);
        }
        if (accessCode) {
            DataSourceEntity entity = convertToEntity(DataSourceEntity.class, dto);
            repository.encryptConfig(entity);
            Query query = Query.query(Criteria.where("_id").is(id));
            DataSourceEntity replaced = repository.replaceOrInsert(query, entity, user);
            if (replaced == null && repository.existsById(id)) {
                throw new BizException("Datasource.NotFound");
            }
            return convertToDto(replaced, DataSourceConnectionDto.class);
        }
        return DataPermissionHelper.check(user, DataPermissionMenuEnums.Connections, DataPermissionActionEnums.Edit,
                DataPermissionMenuEnums.Connections.getDataType(), id.toHexString(),
                () -> sanitizeBrowserResponse(replaceBrowserConnection(dto, user), user), () -> {
                    throw new BizException("NotAuthorized");
                });
    }

    private DataSourceConnectionDto replaceBrowserConnection(DataSourceConnectionDto dto, UserDetail user) {
        ObjectId id = dto.getId();
        DataSourceConnectionDto existing = findById(id, user);
        if (existing == null) {
            if (repository.existsById(id)) {
                throw new BizException("Datasource.NotFound");
            }
            return insertConnection(dto, user);
        }
        dto.setDatabase_type(existing.getDatabase_type());
        dto.setPdkHash(existing.getPdkHash());
        dto.setPdkType(existing.getPdkType());

        Map<String, Object> submitted = dto.getConfig();
        if (submitted == null) {
            Map<String, Object> updatedConfig = copyConfigWithChangedSslMirrors(dto, existing);
            dto.setConfig(updatedConfig == null ? existing.getConfig() : updatedConfig);
        } else {
            Map<String, Object> config = restoreSslSecrets(submitted, existing.getConfig());
            synchronizeSubmittedSslMirrors(config, dto, existing);
            requireUnmaskedSslValues(null, null, config);
            restoreMongoConfigUri(config, dto.getDatabase_uri(), existing);
            dto.setConfig(config);
        }
        dto.setDatabase_uri(restoreMaskedMongoUri(dto.getDatabase_uri(), submitted == null ? null : submitted.get("uri"),
                existing.getDatabase_uri(), configUri(existing)));
        restoreSslMirrors(dto, existing);

        Query query = Query.query(Criteria.where("_id").is(id));
        repository.applyUserDetail(query, user);
        return replaceEncryptedConnection(query, dto, user);
    }

    private DataSourceConnectionDto replaceEncryptedConnection(Query query, DataSourceConnectionDto dto, UserDetail user) {
        DataSourceEntity entity = convertToEntity(DataSourceEntity.class, dto);
        repository.encryptConfig(entity);
        return convertToDto(repository.replaceById(query, entity, user), DataSourceConnectionDto.class);
    }

    private DataSourceConnectionDto insertConnection(DataSourceConnectionDto dto, UserDetail user) {
        requireUnmaskedConnectionCredentials(dto);
        // Insert only: a connection created concurrently must not be overwritten.
        DataSourceEntity entity = repository.insert(convertToEntity(DataSourceEntity.class, dto), user);
        repository.decryptConfig(entity);
        return convertToDto(entity, DataSourceConnectionDto.class);
    }

    private static void requireUnmaskedConnectionCredentials(DataSourceConnectionDto connection) {
        requireUnmaskedSslValues(connection.getSslKey(), connection.getSslPass(), connection.getConfig());
        requireUnmaskedMongoUris(connection.getDatabase_uri(), connection.getConfig());
    }

    private static void requireUnmaskedSslValues(Object key, Object passphrase, Map<?, ?> config) {
        if (SSL_KEY_MASK.equals(key) || SSL_KEY_MASK.equals(passphrase)
                || hasMaskedSslValue(config)) {
            throw new BizException("Datasource.SslCredentialRequired");
        }
    }

    @Override
    public DataSourceConnectionDto upsertByWhere(Where where, DataSourceConnectionDto dto, UserDetail user) {
        if (!isAccessCodeSession(user)) {
            requireUnmaskedConnectionCredentials(dto);
        } else if (hasCredentialPlaceholder(dto)) {
            DataSourceConnectionDto stored = repository.findOne(where, user)
                    .map(entity -> convertToDto(entity, DataSourceConnectionDto.class)).orElse(null);
            ignoreAccessCodePlaceholders(dto, stored);
        }
        return sanitizeBrowserResponse(super.upsertByWhere(where, dto, user), user);
    }

    private static boolean prepareConnectionUpdate(Document update, UserDetail user) {
        if (update == null) {
            return true;
        }
        boolean accessCode = isAccessCodeSession(user);
        for (String operator : List.of("$set", "$setOnInsert")) {
            if (!(update.get(operator) instanceof Map<?, ?> fields)) {
                continue;
            }
            if (accessCode) {
                Document cleaned = new Document();
                fields.forEach((key, value) -> appendUnmaskedField(cleaned, key.toString(), value));
                if (cleaned.isEmpty()) {
                    update.remove(operator);
                } else {
                    update.put(operator, cleaned);
                }
            } else {
                requireUnmaskedConnectionUpdate(fields);
            }
        }
        return !update.isEmpty();
    }

    private static void requireUnmaskedConnectionUpdate(Map<?, ?> fields) {
        Map<?, ?> config = fields.get("config") instanceof Map<?, ?> nested ? nested : null;
        requireUnmaskedSslValues(fields.get(SSL_KEY_CONFIG_PATH), fields.get(SSL_PASSPHRASE_CONFIG_PATH), config);
        fields.forEach((key, value) -> {
            if (key instanceof String path && path.startsWith("config.")
                    && ((isSslField(path) && SSL_KEY_MASK.equals(value)) || hasMaskedSslValue(value))) {
                throw new BizException("Datasource.SslCredentialRequired");
            }
        });
        requireUnmaskedMongoUris(fields.get("database_uri"), config);
        requireUnmaskedMongoUris(fields.get("config.uri"), null);
    }

    // Split masked containers into individual updates so replacing a parent cannot erase a skipped credential.
    private static void appendUnmaskedField(Document fields, String path, Object value) {
        boolean config = "config".equals(path) || path.startsWith("config.");
        if ((isSslField(path) && SSL_KEY_MASK.equals(value))
                || (("database_uri".equals(path) || "config.uri".equals(path)) && isMaskedMongoUri(value))) {
            return;
        }
        boolean maskedUri = "config".equals(path) && value instanceof Map<?, ?> map && isMaskedMongoUri(map.get("uri"));
        if (config && (maskedUri || hasMaskedSslValue(value))) {
            if (value instanceof Map<?, ?> map) {
                map.forEach((key, child) -> appendUnmaskedField(fields, path + "." + key, child));
            } else if (value instanceof List<?> list) {
                for (int i = 0; i < list.size(); i++) {
                    appendUnmaskedField(fields, path + "." + i, list.get(i));
                }
            }
        } else {
            fields.put(path, value);
        }
    }

    private static void requireUnmaskedMongoUris(Object databaseUri, Map<?, ?> config) {
        if (isMaskedMongoUri(databaseUri) || (config != null && isMaskedMongoUri(config.get("uri")))) {
            throw new BizException("Datasource.MongoUriPasswordRequired");
        }
    }

    private static Object configUri(DataSourceConnectionDto connection) {
        return connection.getConfig() == null ? null : connection.getConfig().get("uri");
    }

    private static void restoreMongoConfigUri(Map<String, Object> config, String submittedUri, DataSourceConnectionDto stored) {
        if (config.get("uri") instanceof String uri && isMaskedMongoUri(uri)) {
            config.put("uri", restoreMaskedMongoUri(uri, submittedUri, configUri(stored), stored.getDatabase_uri()));
        }
    }

    private static boolean hasCredentialPlaceholder(DataSourceConnectionDto dto) {
        return SSL_KEY_MASK.equals(dto.getSslKey()) || SSL_KEY_MASK.equals(dto.getSslPass())
                || hasMaskedSslValue(dto.getConfig()) || isMaskedMongoUri(dto.getDatabase_uri()) || isMaskedMongoUri(configUri(dto));
    }

    private static void ignoreAccessCodePlaceholders(DataSourceConnectionDto dto, DataSourceConnectionDto existing) {
        DataSourceConnectionDto stored = existing == null ? new DataSourceConnectionDto() : existing;
        String submittedUri = dto.getDatabase_uri();
        Object configUri = configUri(dto);
        dto.setDatabase_uri(UriRootConvertUtils.resolveMongoUri(submittedUri, configUri,
                stored.getDatabase_uri(), configUri(stored)));
        if (dto.getConfig() != null) {
            Map<String, Object> config = restoreSslSecrets(withoutSslPlaceholders(dto.getConfig()), stored.getConfig());
            synchronizeSubmittedSslMirrors(config, dto, stored);
            if (configUri instanceof String uri && isMaskedMongoUri(uri)) {
                config.compute("uri", (key, value) -> UriRootConvertUtils.resolveMongoUri(uri, submittedUri,
                        configUri(stored), stored.getDatabase_uri()));
            }
            dto.setConfig(config);
        } else if (existing != null) {
            Map<String, Object> changed = copyConfigWithChangedSslMirrors(dto, existing);
            dto.setConfig(changed == null ? existing.getConfig() : changed);
        }
        restoreSslMirrors(dto, stored);
    }

    private static Map<String, Object> copyConfigWithChangedSslMirrors(DataSourceConnectionDto submitted,
                                                                       DataSourceConnectionDto stored) {
        Map<String, Object> config = stored.getConfig();
        if (config == null || !(isExplicitSslMirrorChange(submitted.getSslKey(), stored.getSslKey())
                || isExplicitSslMirrorChange(submitted.getSslPass(), stored.getSslPass()))) {
            return null;
        }
        Map<String, Object> updated = restoreSslSecrets(config, config);
        synchronizeSubmittedSslMirrors(updated, submitted, stored);
        return updated;
    }

    private static void synchronizeSubmittedSslMirrors(Map<String, Object> config,
                                                       DataSourceConnectionDto submitted, DataSourceConnectionDto stored) {
        synchronizeSubmittedSslMirror(config, stored.getConfig(), SSL_KEY_CONFIG_PATH, submitted.getSslKey(), stored.getSslKey());
        synchronizeSubmittedSslMirror(config, stored.getConfig(), SSL_PASSPHRASE_CONFIG_PATH, submitted.getSslPass(), stored.getSslPass());
    }

    private static void synchronizeSubmittedSslMirror(Map<String, Object> config, Map<String, Object> storedConfig,
                                                       String path, String submitted, String stored) {
        if (isExplicitSslMirrorChange(submitted, stored)) {
            Map<String, Object> fields = sslMirrorFields(config, storedConfig, path, stored);
            if (fields != null) {
                fields.put(path, submitted);
            }
        }
    }

    // A nested field mirrors the legacy value only when the stored values agree at a unique path.
    private static Map<String, Object> sslMirrorFields(Map<String, Object> config, Map<String, Object> storedConfig,
                                                        String field, String stored) {
        if (config == null || config.containsKey(field) || (storedConfig != null && storedConfig.containsKey(field))) {
            return config;
        }
        if (storedConfig == null || StringUtils.isBlank(stored)) {
            return null;
        }
        List<Map<String, Object>> matches = new ArrayList<>();
        findNestedMirrors(config, storedConfig, field, stored, matches);
        return matches.size() == 1 ? matches.get(0) : null;
    }

    private static void findNestedMirrors(Object config, Object saved, String field, String stored,
                                          List<Map<String, Object>> matches) {
        if (saved instanceof Map<?, ?> previous && config instanceof Map<?, ?> current) {
            if (stored.equals(previous.get(field))) {
                matches.add((Map<String, Object>) current);
            }
            previous.forEach((key, value) -> findNestedMirrors(current.get(key), value, field, stored, matches));
        } else if (saved instanceof List<?> oldItems && config instanceof List<?> items) {
            for (int i = 0; i < Math.min(oldItems.size(), items.size()); i++) {
                findNestedMirrors(items.get(i), oldItems.get(i), field, stored, matches);
            }
        }
    }

    private static boolean isExplicitSslMirrorChange(String submitted, String stored) {
        return submitted != null && !SSL_KEY_MASK.equals(submitted) && !Objects.equals(submitted, stored);
    }

    private static void restoreSslMirrors(DataSourceConnectionDto submitted, DataSourceConnectionDto stored) {
        Map<String, Object> config = submitted.getConfig();
        submitted.setSslKey(restoreSslMirror(config, stored.getConfig(), SSL_KEY_CONFIG_PATH,
                submitted.getSslKey(), stored.getSslKey()));
        submitted.setSslPass(restoreSslMirror(config, stored.getConfig(), SSL_PASSPHRASE_CONFIG_PATH,
                submitted.getSslPass(), stored.getSslPass()));
    }

    private static String restoreSslMirror(Map<String, Object> config, Map<String, Object> storedConfig,
                                           String path, String submitted, String stored) {
        if (isExplicitSslMirrorChange(submitted, stored)) {
            return submitted;
        }
        Map<String, Object> fields = sslMirrorFields(config, storedConfig, path, stored);
        return stored != null && fields != null && fields.containsKey(path) ? Objects.toString(fields.get(path), "") : stored;
    }

    private void checkUser(UserDetail user, String id) {
        Where where = Where.where("_id", toObjectId(id));
        long count = count(where, user);
        if (count < 1) {
            throw new BizException("Datasource.NotFound", "Data source connections not found or not belong to current user");
        }
    }

    @Override
    public void buildPdkRealName(List<DataSourceConnectionDto> connectionDto, UserDetail user) {
        Set<String> pdkHashList = connectionDto.stream()
                .filter(Objects::nonNull)
                .map(DataSourceConnectionDto::getPdkHash)
                .filter(StringUtils::isNotBlank)
                .collect(Collectors.toSet());
        if (pdkHashList.isEmpty()) {
            return;
        }
        List<DataSourceDefinitionDto> all = dataSourceDefinitionService.findByPdkHashList(pdkHashList, user);
        Map<String, String> mapPdkHash = all.stream().filter(e -> StringUtils.isNotBlank(e.getRealName())).collect(Collectors.toMap(DataSourceDefinitionDto::getPdkHash, DataSourceDefinitionDto::getRealName, (e1, e2) -> e2));
        connectionDto.forEach(item -> item.setPdkRealName(Optional.ofNullable(mapPdkHash.get(item.getPdkHash())).orElse(item.getName())));
    }

    public Page<DataSourceConnectionDto> list(Filter filter, boolean noSchema, UserDetail userDetail) {
        Page<DataSourceConnectionDto> dataSourceConnectionDtoPage = find(filter, userDetail);
        List<DataSourceConnectionDto> items = dataSourceConnectionDtoPage.getItems();

        Map<ObjectId, DataSourceConnectionDto> newResultObj = buildFindResult(noSchema, items, userDetail);
        items = items.stream().map(i -> newResultObj.get(i.getId())).collect(Collectors.toList());

        buildPdkRealName(items, userDetail);

        return dataSourceConnectionDtoPage;
    }

    public DataSourceConnectionDto getById(ObjectId objectId, com.tapdata.tm.base.dto.Field fields, Boolean noSchema, UserDetail user) {
        DataSourceConnectionDto connectionDto = findById(objectId, fields, user);
        if (Objects.isNull(connectionDto)) {
            return null;
        }
        List<DataSourceConnectionDto> items = new ArrayList<>();
        items.add(connectionDto);
        buildPdkRealName(items, user);
        if (!Objects.isNull(noSchema)) {
            Map<ObjectId, DataSourceConnectionDto> map = buildFindResult(noSchema, items, user);
            return map.get(connectionDto.getId());
        } else {
            return connectionDto;
        }

    }

    public void buildDefinitionParam( List<DataSourceConnectionDto> items, UserDetail user) {
        if (CollectionUtils.isEmpty(items)) {
        return;
		}
        List<String> databaseTypes = items.stream().map(DataSourceConnectionDto::getDatabase_type).collect(Collectors.toList());
        List<DataSourceDefinitionDto> definitionDtoList = dataSourceDefinitionService.getByDataSourceType(databaseTypes, user);
        Map<String, DataSourceDefinitionDto> definitionMap = new HashMap<>();
		for (DataSourceDefinitionDto definitionDto : definitionDtoList) {
			definitionMap.putIfAbsent(definitionDto.getPdkHash(), definitionDto);
			definitionMap.putIfAbsent(definitionDto.getType(), definitionDto);
		}

        for (DataSourceConnectionDto item : items) {
            DataSourceDefinitionDto definitionDto = null;
            if (StringUtils.isNotBlank(item.getPdkHash())) {
                definitionDto = definitionMap.get(item.getPdkHash());
            }
            if (definitionDto == null) {
                definitionDto = definitionMap.get(item.getDatabase_type());
            }
            //不需要这个操作了。引擎会更新这个东西，另外每次更新databasetypes的时候，需要更新这个  参考： updateCapabilities方法
            if (definitionDto != null) {
				if (CollectionUtils.isEmpty(item.getCapabilities())) {
					item.setCapabilities(definitionDto.getCapabilities());
				} else {
					if (CollectionUtils.isNotEmpty(definitionDto.getCapabilities())) {
						for (Capability capability : definitionDto.getCapabilities()) {
							if (item.getCapabilities().stream().anyMatch(c -> c.getId().equals(capability.getId()))) {
								continue;
							}
							item.getCapabilities().add(capability);
						}
					}
				}
                item.setDefinitionPdkId(definitionDto.getPdkId());
                item.setPdkType(definitionDto.getPdkType());
                item.setPdkHash(definitionDto.getPdkHash());
                item.setDefinitionPdkId(definitionDto.getPdkId());
                item.setDefinitionGroup(definitionDto.getGroup());
                item.setDefinitionVersion(definitionDto.getVersion());
                item.setDefinitionScope(definitionDto.getScope());
                item.setDefinitionBuildNumber(String.valueOf(definitionDto.getBuildNumber()));
                item.setDefinitionTags(definitionDto.getTags());
                LinkedHashMap<String, Object> properties = definitionDto.getProperties();
                Object connection = properties.get("connection");
                if (connection instanceof LinkedHashMap<?,?>) {
                    modulesService.analyzeApiServerKey(item, (LinkedHashMap) connection, null);
                }
                item.setPasswordTag(passwordFields((Map<?, ?>) ((Map<?, ?>) connection).get("properties")));
            }}
	}

	private Map<ObjectId, DataSourceConnectionDto> buildFindResult(boolean noSchema, List<DataSourceConnectionDto> items, UserDetail user) {
		Map<String, DataSourceConnectionDto> connectMap = new HashMap<>();
		Map<ObjectId, DataSourceConnectionDto> newResultObj = new HashMap<>();

            buildDefinitionParam(items, user);

		for (DataSourceConnectionDto item : items) {
			if (!isAgentReq()) {
				if ((DataSourceEnum.isMongoDB(item.getDatabase_type()) || DataSourceEnum.isGridFs(item.getDatabase_type()))
						&& StringUtils.isNotBlank(item.getDatabase_uri())) {
					item.setDatabase_uri(UriRootConvertUtils.hidePassword(item.getDatabase_uri()));
				}
			}
			desensitizeMongoConnection(item);

            hiddenMqPasswd(item);

            // 访问节点 默认值平台指定
            if (StringUtils.isEmpty(item.getAccessNodeType())) {
                item.setAccessNodeType(AccessNodeTypeEnum.AUTOMATIC_PLATFORM_ALLOCATION.name());
            }

            // --！
            int loadCount = Objects.nonNull(item.getLoadCount()) ? item.getLoadCount() : 0;
            int tableCount = Objects.nonNull(item.getTableCount()) ? item.getTableCount().intValue() : 0;
            if (loadCount > tableCount) {
                item.setLoadCount(tableCount);
            }


            String id = item.getId().toHexString();
            connectMap.put(id, item);
            newResultObj.put(item.getId(), item);
        }
        Set<ObjectId> connectionIdList = newResultObj.keySet();
        if (CollectionUtils.isNotEmpty(connectionIdList) && !noSchema) {
            List<String> metaTypes = Lists.of("database", "apiendpoint", "directory", "ftp");
            Criteria criteria = Criteria.where("source.id").in(connectionIdList).and("metaType").in(metaTypes);
            List<MetadataInstancesDto> instancesDtos = metadataInstancesService.findAllDto(new Query(criteria), user);
            if (CollectionUtils.isNotEmpty(instancesDtos)) {
                Map<String, MetadataInstancesDto> databaseObjs = instancesDtos.stream()
                        .collect(Collectors.toMap(m -> m.getId().toHexString(), Function.identity()));

                Criteria criteria1 = Criteria.where("databaseId").in(databaseObjs.keySet())
                        .and("is_deleted").is(false)
                        .and("metaType").in(Lists.of("collection", "table", "file"));
                Query query = new Query(criteria1);
                query.fields().include("databaseId", "fields", "original_name", "meta_type", "id", "indices", "columnPosition", "source._id", "partitionSet");
                List<MetadataInstancesDto> collections = metadataInstancesService.findAllDto(query, user);

                if (CollectionUtils.isNotEmpty(collections)) {
                    Map<String, List<MetadataInstancesDto>> collectionObjs = collections.stream()
                            .collect(Collectors.groupingBy(MetadataInstancesDto::getDatabaseId));

                    if (!collectionObjs.isEmpty()) {
                        collectionObjs.forEach((databaseId, list) -> {
                            if (CollectionUtils.isNotEmpty(list)) {
                                Schema oldSchema = SchemaTransformUtils.newSchema2oldSchema(list);
                                if (oldSchema != null && CollectionUtils.isNotEmpty(oldSchema.getTables())) {
                                    List<Table> tables = oldSchema.getTables();
                                    for (Table table : tables) {
                                        if (CollectionUtils.isNotEmpty(table.getFields())) {
                                            List<Field> fields = table.getFields().stream().filter(f -> !f.isDeleted()).collect(Collectors.toList());
                                            table.setFields(fields);
                                        }
                                    }

                                    oldSchema.setTables(tables);

                                    String sourceId = databaseObjs.get(databaseId).getSource().getId().toHexString();
                                    DataSourceConnectionDto newConn = connectMap.get(sourceId);
                                    connectMap.remove(sourceId);
                                    if (newConn != null) {
                                        newConn.setSchema(oldSchema);
                                        //newResult.add(newConn);
                                        newResultObj.put(newConn.getId(), newConn);
                                    }
                                }
                            }
                        });

                        connectMap.forEach((k, v) -> newResultObj.put(MongoUtils.toObjectId(k), v));
                    }
                }
            }
        }
        return newResultObj;
    }


    private void checkMongoUri(DataSourceConnectionDto dto) {
        if (dto != null && !Objects.isNull(dto.getConfig())
                && !dto.getConfig().isEmpty()) {
            if (dto.getDatabase_type().toLowerCase(Locale.ROOT).contains("mongo") && dto.getConfig().get("uri") != null) {
                String uri = (String) dto.getConfig().get("uri");
                try {
                    new ConnectionString(uri);
                } catch (Exception e) {
                    if (uri.startsWith("mongodb+srv:")) {
                        try {
                            new ConnectionString(uri.replace("mongodb+srv:", "mongodb:"));
                        } catch (Exception e1) {
                            log.error("Parse MongoDB connection string failed, connectionId = {}", dto.getId());
                            throw new BizException("Datasource.IllegalUserNameOrPasswd");
                        }
                    } else {
                        log.error("Parse MongoDB connection string failed, connectionId = {}", dto.getId());
                        throw new BizException("Datasource.IllegalUserNameOrPasswd");
                    }
                }
            }
        }
    }

    protected void hiddenMqPasswd(DataSourceConnectionDto item) {
        if (item != null && !isAgentReq()) {
            maskConfigAndUri(item);
        }
    }

    private void maskConfigAndUri(DataSourceConnectionDto item) {
        if (item == null || Objects.isNull(item.getConfig()) || item.getConfig().isEmpty()) {
            return;
        }
        Map<String, Object> config = item.getConfig();
        Map<String, Object> mutable = null;
        if (CollectionUtils.isNotEmpty(item.getPasswordTag())) {
            for (String tag : item.getPasswordTag()) {
                if (config.containsKey(tag) && config.get(tag) != null) {
                    if (mutable == null) {
                        mutable = new HashMap<>(config);
                    }
                    mutable.put(tag, null);
                }
            }
        }
        if (config.get("uri") instanceof String uri && StringUtils.isNotBlank(uri)) {
            boolean mongoType = StringUtils.containsIgnoreCase(item.getDatabase_type(), "mongo")
                    || DataSourceEnum.isGridFs(item.getDatabase_type());
            if (mongoType || isCredentialUri(uri)) {
                boolean validMongo = !mongoType || isValidMongoUri(uri, item.getId());
                String masked = validMongo
                        ? UriRootConvertUtils.hidePassword(uri, "******")
                        : UriRootConvertUtils.hidePasswordFailClosed(uri, "******");
                if (!masked.equals(uri)) {
                    if (mutable == null) {
                        mutable = new HashMap<>(config);
                    }
                    mutable.put("uri", masked);
                }
            }
        }
        if (mutable != null) {
            item.setConfig(mutable);
        }
    }

    private boolean isValidMongoUri(String uri, ObjectId id) {
        try {
            String normalized = uri.startsWith("mongodb+srv:") ? uri.replace("mongodb+srv:", "mongodb:") : uri;
            return new ConnectionString(normalized).getHosts() != null;
        } catch (Exception e) {
            log.error("Parse MongoDB connection string failed, connectionId = {}", id);
            return false;
        }
    }

    private static boolean isCredentialUri(String uri) {
        String trimmed = uri.trim();
        return StringUtils.startsWithIgnoreCase(trimmed, "mongodb://")
                || StringUtils.startsWithIgnoreCase(trimmed, "mongodb+srv://")
                || (trimmed.contains("://") && trimmed.contains("@"));
    }


    /**
     * 给数据源连接修改资源分类
     *
     * @param user
     * @param updateTagsDto 跟新tag列表
     * @return
     */

    @Deprecated
    @Transactional
    public void updateTag(UserDetail user, UpdateTagsDto updateTagsDto) {
        //遍历校验分类是否存在
        if (updateTagsDto == null) {
            return;
        }

        if (CollectionUtils.isNotEmpty(updateTagsDto.getListtags())) {
            checkTagList(user, updateTagsDto.getListtags());
        }

        //根据用户id遍历校验所有的数据源连接是否存在，如果不存在
        //将数据源连接设置上所有的标签
        if (CollectionUtils.isNotEmpty(updateTagsDto.getId())) {
            List<String> id = updateTagsDto.getId();
            List<ObjectId> ids = id.stream().map(MongoUtils::toObjectId).collect(Collectors.toList());
            Query query = new Query(Criteria.where("_id").in(ids));
            Update update = Update.update("tagList", updateTagsDto.getListtags());
            update(query, update);

            //更新成功后，需要将模型中的也跟着更新了
            Criteria criteria = Criteria.where("source.id").in(ids).and("metaType").is("database").and("isDeleted").is(false);
            Update classifications = Update.update("classifications", updateTagsDto.getListtags());
            metadataInstancesService.update(new Query(criteria), classifications, user);
        }
    }

    @Deprecated
    private void checkTagList(UserDetail user, List<Tag> tags) {
        log.debug("check classification, tags = {}, user = {}", tags, user == null ? null : user.getUserId());
        for (Tag tag : tags) {
            ClassificationDto classificationDto = classificationService.findById(MongoUtils.toObjectId(tag.getId()), user);
            if (classificationDto == null) {
                throw new BizException("Tag.NotFound", "resource tag not found");
            }
        }
    }


    /**
     * 删除数据源连接
     *
     * @param user
     * @param id
     * @return
     */
    public DataSourceConnectionDto delete(UserDetail user, String id) {
        //根据用户id与数据源连接id检验当前数据源连接是否存在
        DataSourceConnectionDto connectionDto = findById(toObjectId(id), user);
        if (connectionDto == null) {
            throw new BizException("Datasource.NotFound", "connections not found or not belong to current user");
        }

        if (Boolean.TRUE.equals(connectionDto.getIsInit())) {
            throw new BizException("Datasource.IsInit");
        }

        // 如果有心跳任务，先停止后删除
        taskService.deleteHeartbeatByConnId(user, id);

        //根据数据源id查询所有的jobModel, ModulesModel, dataFlowsModel， 如果存在，则不允许删除connection
        //将数据源连接删除

        log.debug("query data source related jobs");
        Criteria jobCriteria1 = Criteria.where("connections.source").is(toObjectId(id));
        Criteria jobCriteria2 = Criteria.where("connections.target").is(toObjectId(id));
        Criteria jobCriteria3 = new Criteria().orOperator(jobCriteria1, jobCriteria2);
        Query jobQuery = new Query(jobCriteria3);
        jobQuery.fields().include("_id", "name", "connections", "status", "user_id");
        List<JobDto> jobDtos = jobService.findAll(jobQuery);

        log.debug("query data source related dataflow");
        Criteria regex = Criteria.where("stages.connectionId").is(id);
        Query dataflowQuery = new Query(regex);
        dataflowQuery.fields().include("_id", "name");
        List<DataFlowDto> dataFlowDtos = dataFlowService.findAll(dataflowQuery);

        if (CollectionUtils.isNotEmpty(jobDtos) || CollectionUtils.isNotEmpty(dataFlowDtos)) {
            log.info("the connection referenced by other jobs, jobs = {}, dataflows = {}", jobDtos.size(), dataFlowDtos.size());
            throw new BizException("Datasource.LinkJobs");
        }

        log.debug("query data source related task");
        Criteria taskCriteria = Criteria.where("is_deleted").is(false).and("status").ne("delete_failed").orOperator(Criteria.where("dag.nodes.connectionId").is(id), Criteria.where("dag.nodes.connectionIds").in(id));
        Query taskQuery = new Query(taskCriteria);
        taskQuery.fields().include("_id", "name");
        List<TaskDto> allDto = taskService.findAll(taskQuery);

        if (CollectionUtils.isNotEmpty(allDto)) {
            log.info("the connection referenced by other jobs, tasks = {}", allDto.size());
            throw new BizException("Datasource.LinkJobs");
        }

        //校验module关联数据
        List<ModulesDto> releatedModules = modulesService.findByConnectionId(id);
        if (CollectionUtils.isNotEmpty(releatedModules)) {
            log.info("the connection referenced by other modules  ");
            throw new BizException("Datasource.LinkModules");
        }

        deleteById(toObjectId(id), user);

        //删除数据源相关的模型
        log.debug("delete data source related model");
        Criteria criteria = Criteria.where("source._id").is(id);
        Query query = new Query(criteria);
        query.fields().include("id", "name", "original_name");
        MetadataInstancesDto one = metadataInstancesService.findOne(query, user);
        if (one != null) {
            Query query1 = new Query(Criteria.where("databaseId").is(one.getId().toHexString()));
            Update update = Update.update("is_deleted", true).unset("relation").unset("lienage").unset("fields_lienage").unset("fields").unset("indexes");
            metadataInstancesService.update(query1, update, user);

            Query query2 = new Query(Criteria.where("id").is(one.getId()));
            Update update2 = Update.update("is_deleted", true);
            metadataInstancesService.update(query2, update2, user);
        }

        defaultDataDirectoryService.removeConnection(id, user);

        return sanitizeBrowserResponse(connectionDto, user);
    }


    /**
     * 复制数据源
     *
     * @param user
     * @param id
     * @param requestURI
     * @return
     */
    public DataSourceConnectionDto copy(UserDetail user, String id, String requestURI) {
        boolean boolValue = SettingsEnum.CONNECTIONS_CREAT_DUPLICATE_SOURCE.getBoolValue(true);
        log.debug("system duplicateCreate param = {}", boolValue);
        if (!boolValue) {
            log.warn("duplicate source");
            throw new BizException("Datasource.DuplicateSource", "duplicate source");
        }

        //根据用户与数据源连接id查询数据源连接
        Optional<DataSourceEntity> optional = repository.findById(toObjectId(id), user);
        if (!optional.isPresent()) {
            log.warn("Data source connection not found");
            throw new BizException("Datasource.NotFound", "data source connection not found");
        }
        //json schemal
        DataSourceEntity entity = optional.get();
        entity.setId(null);
        //将数据源连接的名称修改成为名称后面+_copy
        String connectionName = entity.getName() + " - Copy";
        entity.setLastUpdAt(new Date());
        entity.setStatus("testing");
        Map<String, Object> config = entity.getConfig() != null ? new LinkedHashMap<>(entity.getConfig()) : null;
        while (true) {
            try {
                //插入复制的数据源
                entity.setName(connectionName);
                entity.setStatus(DataSourceEntity.STATUS_INVALID);
                entity.setLoadFieldsStatus(null);
                entity.setLoadCount(0);
                entity.setLoadFieldsStatus("");
                entity = repository.save(entity, user);
                break;
            } catch (Exception e) {
                if (e.getMessage().contains("duplicate key error")) {
                    connectionName = connectionName + " - Copy";
                } else {
                    throw e;
                }
            }
        }
        if (config != null) {
            entity.setConfig(new LinkedHashMap<>(config));
        }
        this.resetWebHookOnCopy(entity, user, requestURI);//重置WebHook URL
        if (entity.getConfig() != null) {
            config = new LinkedHashMap<>(entity.getConfig());
        }

        log.debug("copy datasource success, datasource name = {}", connectionName);

        //将新的数据源连接返回
        DataSourceConnectionDto connectionDto = convertToDto(entity, DataSourceConnectionDto.class);
        connectionDto.setConfig(config);
        sendTestConnection(connectionDto, true, true, user);
        connectionDto.setConfig(null);
        buildPdkRealName(List.of(connectionDto), user);
        defaultDataDirectoryService.addConnection(connectionDto, user);
        return sanitizeBrowserResponse(connectionDto, user);
    }

    /**
     * 复制数据源时，重置WebHook连接（For SaaS）
     * 在数据源JSONSchema中对connection配置了actionOnCopy属性
     *
     * @param entity
     * @param user
     * @param requestURI
     * @Author Gavin
     * @Date 2022-10-17
     */
    private void resetWebHookOnCopy(DataSourceEntity entity, UserDetail user, String requestURI) {
        ObjectId copyId = entity.getId();
        if (null == copyId) entity.setId(copyId = new ObjectId());
        //获取并校验pdkHash,用于获取jsonSchema
        String pdkHash = entity.getPdkHash();
        if (null == pdkHash || "".equals(pdkHash)) {
            log.debug("Reset WebHook URL error, datasource name = {}, message : PdkHash must be not null or not empty.", entity.getName());
            return;
        }
        DataSourceDefinitionDto dataSource = dataSourceDefinitionService.findByPdkHash(pdkHash, Integer.MAX_VALUE, user);
        LinkedHashMap<String, Object> properties = dataSource.getProperties();
        //获取connection配置
        if (null == properties || properties.isEmpty()) {
            log.debug("Reset WebHook URL error, datasource name = {}, message : Connector's jsonSchema must be not null or not empty.", entity.getName());
            return;
        }
        Object connection = properties.get("connection");
        if (null == connection || !(connection instanceof Map) || ((Map<String, Object>) connection).isEmpty()) {
            log.debug("Reset WebHook URL error, datasource name = {}, message : Connector's connection must be not null or not empty.", entity.getName());
            return;
        }
        //获取properties配置信息
        Object connectionPropertiesObj = ((Map<String, Object>) connection).get("properties");
        if (null == connectionPropertiesObj || !(connectionPropertiesObj instanceof Map)) {
            log.debug("Reset WebHook URL error, datasource name = {}, message : Connector's properties must be not null or not empty.", entity.getName());
            return;
        }
        Map<String, Object> connectionProperties = (Map<String, Object>) connectionPropertiesObj;
        String entityId = copyId.toHexString();
        Map<String, Object> config = entity.getConfig();
        if (config == null) {
            return;
        }
        boolean configChanged = false;
        //遍历properties属性，对含有actionOnCopy属性的字段进行重置WebHook操作
        for (Map.Entry<String, Object> entry : connectionProperties.entrySet()) {
            String key = entry.getKey();
            Object propertiesObj = entry.getValue();
            if (null == propertiesObj || !(propertiesObj instanceof Map) || ((Map) propertiesObj).isEmpty()) continue;
            Object actionOnCopyObj = ((Map<String, Object>) propertiesObj).get("actionOnCopy");
            if (null == actionOnCopyObj) continue;
            //对actionOnCopy值为NEW_WEB_HOOK_URL的属性进行WebHook重置操作，使用connection Id生成特有的WebHook url
            if ("NEW_WEB_HOOK_URL".equals(String.valueOf(actionOnCopyObj))) {
                Object keyObjOfCopyConnectionConfig = config.get(key);
                if (null == keyObjOfCopyConnectionConfig) continue;
                String keyValue = String.valueOf(keyObjOfCopyConnectionConfig);
                URL url = null;
                try {
                    url = new URL(keyValue);
                } catch (Throwable ignored) {
                }
                if (null == keyValue || !keyValue.contains("/api/proxy/callback/") || url == null) {
                    config.put(key, "");
                    configChanged = true;
                } else {
                    int lastCharIndex = keyValue.lastIndexOf('/') + 1;
                    SubscribeDto subscribeDto = new SubscribeDto();
                    subscribeDto.setExpireSeconds(Integer.MAX_VALUE);
                    subscribeDto.setSubscribeId("source#" + entityId);

                    ProxyService proxyService = InstanceFactory.bean(ProxyService.class);

                    String token = null;
                    if (productList != null && productList.contains("dfs")) {
                        if (!StringUtils.isBlank(gatewaySecret))
                            token = proxyService.generateStaticToken(user.getUserId(), gatewaySecret);
                        else
                            throw new BizException("gatewaySecret can not be read from @Value(\"${gateway.secret}\")");
                    }
                    SubscribeResponseDto subscribeResponseDto = proxyService.generateSubscriptionToken(subscribeDto, token);
                    String webHookUrl = keyValue.substring(0, lastCharIndex) + subscribeResponseDto.getToken();
                    config.put(key, webHookUrl);
                    configChanged = true;
                }
            }
        }
        if (configChanged) {
            entity.setConfig(new LinkedHashMap<>(config));
            repository.save(entity, user);
            entity.setConfig(config);
        }
    }

    /**
     * mongodb这种类型数据源类型的，存在库里面的就是一个uri,需要解析成为一个标准模式的返回
     *
     * @param id
     * @param tableName
     * @param schema
     * @param user
     * @return
     */
    public DataSourceConnectionDto customQuery(ObjectId id, String tableName, Boolean schema, UserDetail user) {
        Criteria criteriaOne = Criteria.where("id").is(id);
        DataSourceConnectionDto connectionDto = findOne(new Query(criteriaOne), user);
        if (connectionDto == null) {
            return null;
        }


        desensitizeMongoConnection(connectionDto);
        sanitizeBrowserResponse(connectionDto, user);

        if (StringUtils.isNotBlank(tableName)) {
            log.debug("table name is not blank");

            String qualifiedName = MetaDataBuilderUtils.generateQualifiedName("database", connectionDto, tableName);
            Criteria criteria = Criteria.where("qualified_name").is(qualifiedName);
            Query query = new Query(criteria);
            query.fields().include("id");
            MetadataInstancesDto one = metadataInstancesService.findOne(query, user);
            if (one == null) {
                log.warn("table not found, qualifiedName = {}", qualifiedName);
                throw new BizException("Datasource.TableNotFound", "Table not found");
            }

            String databaseId = one.getId().toHexString();
            connectionDto.setConnMetadataInstanceId(databaseId);
            Criteria criteria1 = Criteria.where("databaseId").is(databaseId).and("isDeleted").is(false)
                    .and("originalName").is(tableName);
            Query query1 = new Query(criteria1);
            query1.fields().include("id");
            MetadataInstancesDto one1 = metadataInstancesService.findOne(query1, user);
            if (one1 == null) {
                log.warn("schema not found, databaseId = {}, originalName = {}", databaseId, tableName);
                throw new BizException("Datasource.SchemaNotFound", "Schema not found");
            }
            connectionDto.setTableMetadataInstanceId(one1.getId().toHexString());

        } else if (schema != null && schema) {
            log.debug("schema is true");
            List<String> metaTypes = new ArrayList<>();
            metaTypes.add("collection");
            metaTypes.add("table");
            metaTypes.add("file");

            //TODO 这里的第一个查询参数本来是"source._id": new RegExp(id)
            Criteria criteria = Criteria.where("source._id").is(id.toHexString()).and("metaType").in(metaTypes).and("is_deleted").is(false);
            Query query = new Query(criteria);
            //TODO 这个查询参数可能让id跟_id搞混
            query.fields().include("id", "name", "original_name");
            List<MetadataInstancesDto> tables = metadataInstancesService.findAllDto(query, user);
            if (CollectionUtils.isEmpty(tables)) {
                log.debug("tables is not found, qualified_name like {}, metaType = {}", id.toHexString(), metaTypes);
                throw new BizException("Datasource.TableNotFound", "Tables is not found");
            }

            List<Table> tableSchemas = tables.parallelStream().map(t -> {
                Table table = new Table();
                table.setTableId(t.getId().toHexString());
                table.setTableName(StringUtils.isNotBlank(t.getName()) ? t.getName() : t.getOriginalName());
                table.setCdcEnabled(true);
                return table;
            }).collect(Collectors.toList());

            Schema schemaDto = new Schema();
            schemaDto.setTables(tableSchemas);

            log.debug("schema size = {}", tableSchemas.size());
            connectionDto.setSchema(schemaDto);
        }
        buildPdkRealName(List.of(connectionDto), user);
        return connectionDto;
    }

    public static void desensitizeMongoConnection(DataSourceConnectionDto connectionDto) {
        if (DataSourceEnum.isMongoDB(connectionDto.getDatabase_type()) && !DataSourceEnum.isGridFs(connectionDto.getDatabase_type())) {
            String databaseUri = connectionDto.getDatabase_uri();
            log.debug("parser mongo uri, connectionId = {}", connectionDto.getId());
            if (com.tapdata.manager.common.utils.StringUtils.isBlank(databaseUri))
                return;
            //将databaseUri解析成为标准模式的参数
            ConnectionString connectionString = null;
            try {
                connectionString = new ConnectionString(databaseUri);
            } catch (Exception e) {
                log.error("Parse MongoDB connection string failed, connectionId = {}", connectionDto.getId());
            }

            if (connectionString != null) {
                StringBuilder hosts = new StringBuilder();
                for (String host : connectionString.getHosts()) {
                    if (!host.contains(":")) {
                        host = host + ":" + "27017";
                    }
                    hosts.append(host).append(",");
                }
                connectionDto.setDatabase_host(hosts.substring(0, hosts.length() - 1));
                connectionDto.setDatabase_username(connectionString.getUsername());
                connectionDto.setDatabase_name(connectionString.getDatabase());
            }
            if (databaseUri.contains("?")) {
                int index = databaseUri.indexOf("?");
                connectionDto.setAdditionalString(databaseUri.substring(index + 1));
            }
            //connectionDto.setDatabase_uri("");
            connectionDto.setDatabase_password(null);
        }
    }


    protected void beforeSave(DataSourceConnectionDto connection, UserDetail user) {
        beforeSave(connection, user, false);
    }

    protected void beforeSave(DataSourceConnectionDto connection, UserDetail user, boolean skipRepeatNameCheck) {
        log.debug("create connection before, connectionId = {}, user = {}", connection.getId(), user == null ? null : user.getUserId());
        //校验数据源的名称是否合法
        checkName(connection.getName());

        //根据dataSourceType查询数据源定义是否存在，如果不存在则返回数据源定义不存在的错误
        DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.findByPdkHash(connection.getPdkHash(), Integer.MAX_VALUE, user);
        if (definitionDto == null) {
            throw new BizException("Data source definition not found");
        }

        connection.setDefinitionBuildNumber(String.valueOf(definitionDto.getBuildNumber()));
        connection.setDefinitionVersion(definitionDto.getVersion());
        connection.setDefinitionGroup(definitionDto.getGroup());
        connection.setDefinitionScope(definitionDto.getScope());
        connection.setDefinitionPdkId(definitionDto.getPdkId());
        connection.setDefinitionTags(definitionDto.getTags());
        connection.setCapabilities(definitionDto.getCapabilities());

        //检查是否存在名称相同的数据源连接，存在的话，则不允许。（导入场景跳过，用 _id 保证唯一性）
        if (!skipRepeatNameCheck) {
            checkRepeatName(user, connection.getName(), connection.getId());
        }
        //根据数据源定义信息，使用json schema校验数据源配置信息的格式，如果格式不正确则返回错误
//        boolean ok = JsonSchemaUtils.checkDataSourceDefinition(definitionDto, connection.getConfig());
//        if (!ok) {
//            throw new BizException("Data source connections config is invalid");
//        }

        //设置agentTags
        setAgentTag(connection);

        if (StringUtils.isNotBlank(connection.getPlain_password())) {
            connection.setDatabase_password(AES256Util.Aes256Encode(connection.getPlain_password()));
            connection.setPlain_password("");
        }

        connection.setTransformed(true);

        //schema 不能入库，应该是通过update接口存在metadataInstance里面
        connection.setSchema(null);

        //mongo的特殊处理。导出脱敏会把 host/uri 抹成空串，此时拼出来是 mongodb:///db，
        //ConnectionString 解析失败会变成「无效参数: {0}」。host 为空说明 URI 在 config 里，不要发明非法串。
        if ((DataSourceEnum.isMongoDB(connection.getDatabase_type()) || DataSourceEnum.isGridFs(connection.getDatabase_type()))
                && StringUtils.isBlank(connection.getDatabase_uri())) {
            if (StringUtils.isNotBlank(connection.getDatabase_host())) {
                log.debug("set the uri of the mongo type data source");
                connection.setDatabase_uri(UriRootConvertUtils.constructUri(connection));
                parserMongo(connection);
            }
        } else if (StringUtils.isNotBlank(connection.getDatabase_uri())) {
            parserMongo(connection);
        }

        checkConn(connection, user);

    }

    private void setAgentTag(DataSourceConnectionDto connection) {
        log.debug("set connection agent tag, connectionId = {}", connection.getId());
        List<String> tags = new ArrayList<>();
        if (connection.getPlatformInfo() != null) {
            PlatformInfo platformInfo = connection.getPlatformInfo();
            if (platformInfo.getRegion() != null) {
                tags.add(platformInfo.getRegion());
            }

            if (platformInfo.getZone() != null) {
                tags.add(platformInfo.getZone());
            }

            if (platformInfo.getAgentType() != null) {
                tags.add(platformInfo.getAgentType());
            }

            if (platformInfo.getIsThrough() != null && platformInfo.getIsThrough()) {
                tags.add("internet");
            }
        }
        log.debug("tags = {}", tags);
        connection.setAgentTags(tags);
    }


    private void parserMongo(DataSourceConnectionDto connection) {
        log.debug("parser mongo, connectionId = {}", connection.getId());
        ConnectionString connectionString;
        try {
            //解析mongodb的uri 可以得到Mongo的连接信息
            connectionString = new ConnectionString(connection.getDatabase_uri());
        } catch (Exception e) {
            log.warn("Parse MongoDB connection URI failed, connectionId = {}", connection.getId());
            throw new BizException("IllegalArgument");
        }

        connection.setDatabase_username(connectionString.getUsername());
        if (connectionString.getPassword() != null) {
            StringBuilder psd = new StringBuilder();
            for (char c : connectionString.getPassword()) {
                psd.append(c);
            }
            connection.setDatabase_password(AES256Util.Aes256Encode(psd.toString()));
        }
    }

    /**
     * 根据tagId删除数据源连接中的tag
     *
     * @param tags
     * @param user
     */
    public void deleteTags(List<ObjectId> tags, UserDetail user) {
        log.info("delete connection tags, tags id = {}, user = {}", tags, user == null ? null : user.getUserId());
        Update update = new Update();
        update.pull("tagList", new BasicDBObject("id", new BasicDBObject("$in", tags)));
        UpdateResult updateResult = repository.update(new Query(), update, user);

    }

    //校验数据源连接名称的正确性，这里仅仅根据正则表达式校验名称的规则，不涉及重复命名相关的检验
    private void checkName(String name) {
        log.debug("check connection name, name = {}", name);
        if (name != null) {
            boolean matches = name.matches(connectNameReg);
            if (!matches) {
                log.warn("Illegal name, name = {}", name);
                throw new BizException("Datasource.IllegalName");
            }
        }
    }


    private void deleteModels(String loadFieldsStatus, String datasourceId, Long schemaVersion, UserDetail user) {
        log.debug("delete model, loadFieldsStatus = {}, datasourceId = {}, schemaVersion = {}",
                loadFieldsStatus, datasourceId, schemaVersion);
        if (DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED.equals(loadFieldsStatus) && schemaVersion != null) {
            log.debug("loadFieldsStatus is finished, update model delete flag");
            // handle delete model, not match schemaVersion will update is_deleted to true
            Criteria criteria = Criteria.where("is_deleted").ne(true).and("source._id").is(datasourceId)
                    .and(DataSourceConnectionDto.FIELD_LAST_UPDATE).lt(schemaVersion).and("taskId").exists(false).and("meta_type").ne("database");
            log.info("Delete metadata update filter: {}", criteria);
            Query query = new Query(criteria);
            LiveDataPlatformDto liveDataPlatformDto = liveDataPlatformService.findOne(new Query(), user);
			if (liveDataPlatformDto != null && (datasourceId.equals(liveDataPlatformDto.getMdmStorageConnectionId())
					|| datasourceId.equals(liveDataPlatformDto.getFdmStorageConnectionId()))) {
				query.fields().include("original_name");
				List<MetadataInstancesDto> metas = metadataInstancesService.findAllDto(query, user);
				Set<String> tableNames = ldpService.belongLdpIds(datasourceId, metas, user);
				Set<ObjectId> objectIds = metas.stream()
						.filter(m -> !tableNames.contains(m.getOriginalName()))
						.map(BaseDto::getId)
						.collect(Collectors.toSet());
				if (CollectionUtils.isNotEmpty(objectIds)) {
					Criteria id = Criteria.where("_id").in(objectIds);
					query = new Query(id);Update update = Update.update("is_deleted", true);
             metadataInstancesService.update(query, update, user);
        }
    }else {

				Update update = Update.update("is_deleted", true);
				metadataInstancesService.update(query, update, user);
			}
		}
	}


    public void sendTestConnection(DataSourceConnectionDto connectionDto, boolean updateSchema, Boolean submit, UserDetail user) {
        sendTestConnection(connectionDto, updateSchema, submit, null, user);
    }

    public void sendTestConnection(DataSourceConnectionDto connectionDto, boolean updateSchema, Boolean submit, String partialUpdateFilter, UserDetail user) {
        log.info("send test connection, connection = {}, updateSchema = {}， submit = {}", connectionDto.getName(), updateSchema, submit);

        submit = submit != null && submit;
        if (!submit) {
            return;
        }

        if (StringUtils.isBlank(connectionDto.getPlain_password())) {
            connectionDto.setPlain_password(null);
        }

        List<Worker> availableAgent;
        if (StringUtils.isNotEmpty(connectionDto.getAccessNodeType())
                && AccessNodeTypeEnum.isManually(connectionDto.getAccessNodeType())) {
            availableAgent = workerService.findAvailableAgentByAccessNode(user, agentGroupService.getProcessNodeListWithGroup(connectionDto, user));
            List<String> processIds = availableAgent.stream().map(Worker::getProcessId).collect(Collectors.toList());
            if(StringUtils.isNotEmpty(connectionDto.getPriorityProcessId()) && processIds.contains(connectionDto.getPriorityProcessId())){
                availableAgent = availableAgent.stream().filter(worker -> worker.getProcessId().equals(connectionDto.getPriorityProcessId())).collect(Collectors.toList());
            }
        } else {
            availableAgent = workerService.findAvailableAgent(user);
        }
        if (CollectionUtils.isEmpty(availableAgent)) {
//			Criteria.where("id").is(connectionDto.getId());
//			Update updateInvalid = Update.update("status", "invalid").set("errorMsg", "no agent");
//			updateByIdNotChangeLast(connectionDto.getId(), updateInvalid, user);
            log.info("send test connection, agent not found");
            return;

        }

        String processId = availableAgent.get(0).getProcessId();
        ObjectMapper objectMapper = new ObjectMapper();
        String json;
        Map<String, Object> data;
        try {
            json = objectMapper.writeValueAsString(connectionDto);
            data = objectMapper.readValue(json, Map.class);
        } catch (JsonProcessingException e) {
            log.warn("json parser failed");
            throw new BizException("SystemError");
        }
        data.put("type", "testConnection");
        data.put("editTest", false);
        data.put("updateSchema", updateSchema);
        if (null != partialUpdateFilter) {
            data.put(DataSourceConnectionDto.FIELD_PARTIAL_UPDATE_WITH_SCHEMA_VERSION, connectionDto.getSchemaVersion());
            data.put(DataSourceConnectionDto.FIELD_PARTIAL_UPDATE_FILTER, partialUpdateFilter);
        }
        MessageQueueDto queueDto = new MessageQueueDto();
        queueDto.setReceiver(processId);
        queueDto.setData(data);
        queueDto.setType("pipe");

        log.info("build send test connection websocket context, processId = {}, userId = {}", processId, user.getUserId());
        messageQueueService.sendMessage(queueDto);

        Update update = Update.update("status", "testing").set("testTime", System.currentTimeMillis());
        update(new Query(Criteria.where("_id").is(connectionDto.getId())), update, user);
    }

    public void checkConn(DataSourceConnectionDto connectionDto, UserDetail user) {
        log.debug("check connection duplicate, connectionId = {}", connectionDto.getId());
        boolean duplicateCreate = SettingsEnum.CONNECTIONS_CREAT_DUPLICATE_SOURCE.getBoolValue(true);
        log.debug("system duplicateCreate param = {}", duplicateCreate);
        if (duplicateCreate) {
            log.debug("No check required");
            return;
        }

        Criteria criteria = new Criteria();

        if (connectionDto.getId() != null) {
            criteria.and("id").ne(connectionDto.getId());
        }

        if (DataSourceEnum.isGridFs(connectionDto.getDatabase_type()) || DataSourceEnum.isMongoDB(connectionDto.getDatabase_type())) {
            criteria.and("database_uri").is(connectionDto.getDatabase_uri());
            if (DataSourceEnum.isGridFs(connectionDto.getDatabase_type())) {
                criteria.and("file_type").is(connectionDto.getFile_type());
            }
        } else if (DataSourceDefinitionDto.PDK_TYPE.equals(connectionDto.getPdkType())) {
            criteria.and(DATABASE_TYPE).is(connectionDto.getDatabase_type())
                    .and("pdkType").is(DataSourceDefinitionDto.PDK_TYPE);
            List<DataSourceConnectionDto> candidates = findAllDto(new Query(criteria), user);
            if (CollectionUtils.isNotEmpty(candidates) && connectionDto.getConfig() != null
                    && candidates.stream().anyMatch(c -> Objects.equals(connectionDto.getConfig(), c.getConfig()))) {
                log.info("duplicate source");
                throw new BizException("Datasource.DuplicateSource", "duplicate source");
            }
            return;
        } else {
            criteria.and(DATABASE_TYPE).is(connectionDto.getDatabase_type());
            criteria.and("database_host").is(connectionDto.getDatabase_host());
            criteria.and("database_port").is(connectionDto.getDatabase_port());
            criteria.and("database_name").is(connectionDto.getDatabase_name());
            criteria.and("database_username").is(connectionDto.getDatabase_username());

            if (StringUtils.isNotBlank(connectionDto.getDatabase_owner())) {
                criteria.and("database_owner").is(connectionDto.getDatabase_owner());
            }
        }

        DataSourceConnectionDto one = findOne(new Query(criteria), user);
        if (one != null) {
            log.info("duplicate source");
            throw new BizException("Datasource.DuplicateSource", "duplicate source");
        }
    }

    public long upsertByWhere(Where where, Document update, DataSourceConnectionDto connectionDto, UserDetail user) {
        if (!prepareConnectionUpdate(update, user)) {
            return 0L;
        }

        Boolean submit = null;
        if (where != null && where.get("_id") != null) {

            String id = (String) where.get("_id");
            ObjectId objectId = toObjectId(id);
            if (connectionDto != null) {
                submit = connectionDto.getSubmit();
                connectionDto.setId(objectId);
                updateCheck(user, connectionDto);
            }

//            if (update != null) {
//                update.get("$set").pu(objectId);
//                updateCheck(user, update.getSet());
//            }

            List<TapTable> tables = null;
            boolean hasSchema = false;
            boolean rename = false;
            String oldName = null;
            Document set = null;
            Object status = null;
            if (update != null && update.get("$set") != null) {
                set = setToDocumentByJsonParser(update);
                if (set != null && (set.get("schema.tables") != null
                        || DataSourceConnectionDto.STATUS_INVALID.equals(set.get("status"))
                        || DataSourceConnectionDto.STATUS_READY.equals(set.get("status")))) {
                    status = set.get("status");
                    if (set.get("schema.tables") != null) {
                        String tablesJson = JsonUtil.toJsonUseJackson(set.get("schema.tables"));
                        tables = InstanceFactory.instance(JsonParser.class).fromJson(tablesJson, new TypeHolder<List<TapTable>>() {
                        });
                        set.put("schema.tables", null);
                    }
                    hasSchema = true;
                }
            }

            Criteria criteria = Criteria.where("_id").is(new ObjectId((String) where.get("_id")));
            DataSourceConnectionDto oldConnectionDto = findOne(new Query(criteria));

            boolean accessCode = isAccessCodeSession(user);
            user = userService.loadUserById(MongoUtils.toObjectId(oldConnectionDto.getUserId()));

            DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.getByDataSourceType(oldConnectionDto.getDatabase_type(), user);

            oldConnectionDto.setDefinitionGroup(definitionDto.getGroup());
            oldConnectionDto.setDefinitionPdkId(definitionDto.getPdkId());
            oldConnectionDto.setDefinitionScope(definitionDto.getScope());
            oldConnectionDto.setDefinitionVersion(definitionDto.getVersion());

            if (connectionDto != null) {
                if (oldConnectionDto != null && StringUtils.isNotBlank(oldConnectionDto.getName()) && !oldConnectionDto.getName().equals(connectionDto.getName())) {
                    rename = true;
                    oldName = oldConnectionDto.getName();
                }
            }

            if (oldConnectionDto != null && oldConnectionDto.getId() != null) {
                if (connectionDto != null) {
                    connectionDto.setDatabase_type(oldConnectionDto.getDatabase_type());
                }

                String connectionId = oldConnectionDto.getId().toHexString();
                oldConnectionDto.setBuildModelId(connectionId);

                MetadataInstancesDto databaseModel = MetaDataBuilderUtils.build("database", oldConnectionDto, oldConnectionDto.getUserId(), oldConnectionDto.getCreateUser());

                Criteria criteria1 = Criteria.where("qualified_name").is(databaseModel.getQualifiedName());
                MetadataInstancesDto oldMeta = metadataInstancesService.findOne(new Query(criteria1), user);

                if (set != null) {
                    String tableName = (String) set.get("name");
                    if (StringUtils.isNotBlank(tableName)) {
                        databaseModel.setOriginalName(tableName);
                        if (databaseModel.getSource() != null) {
                            databaseModel.getSource().setName(tableName);
                        }
                    }
                }


                //model.upsertWithWhere
                if (oldMeta != null) {
                    databaseModel.setHistories(oldMeta.getHistories());
                    metadataUtil.addHistory(oldMeta.getId(), databaseModel, oldMeta, user, false);
                }

                databaseModel.setSourceType(SourceTypeEnum.SOURCE.name());
                databaseModel.setDeleted(false);

                try {
                    databaseModel = metadataInstancesService.upsertByWhere(Where.where("qualified_name", databaseModel.getQualifiedName()), databaseModel, user);
                } catch (DuplicateKeyException e) {
                    log.warn("Duplicate key on MetadataInstances upsert for qualified_name={}, falling back to find existing", databaseModel.getQualifiedName());
                    MetadataInstancesDto existingMeta = metadataInstancesService.findByQualifiedNameNotDelete(databaseModel.getQualifiedName(), user);
                    if (existingMeta != null) {
                        databaseModel = existingMeta;
                    }
                }
                String databaseId = databaseModel.getId().toHexString();
                List<String> inValues = new ArrayList<>();
                inValues.add("collection");
                inValues.add("view");
                Criteria criteria2 = Criteria.where("source._id").is(connectionId).and("meta_type").in(inValues);
                metadataInstancesService.update(new Query(criteria2), Update.update("databaseId", databaseId), user);

                Long lastUpdate = null;
                String loadFieldsStatus = null;
                if (null != set) {
                    lastUpdate = (Long) set.get(DataSourceConnectionDto.FIELD_LAST_UPDATE);
                    loadFieldsStatus = (String) set.get(DataSourceConnectionDto.FIELD_LOAD_FIELDS_STATUS);
                    flushDatabaseMetadataInstanceLastUpdate(loadFieldsStatus, connectionId, lastUpdate, user);
                }
                if (hasSchema) {
                    if (CollectionUtils.isNotEmpty(tables)) {
                        Long schemaVersion = (Long) set.get(DataSourceConnectionDto.FIELD_LAST_UPDATE);
                        Boolean loadSchemaField = !Boolean.FALSE.equals(set.get("loadSchemaField"));
                        loadSchema(user, tables, oldConnectionDto, definitionDto.getExpression(), databaseId, loadSchemaField,false);
                        deleteModels(loadFieldsStatus, oldConnectionDto.getId().toHexString(), schemaVersion, user);
                        update.put("loadSchemaTime", new Date());
                    }
                } else {
                    if (null != lastUpdate) {
                        deleteModels(DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED, connectionId, lastUpdate, user);
                    }
                }
            }
            if (connectionDto != null) {
                long count = updateByWhere(where, connectionDto, user);
                if (oldConnectionDto != null) {
                    updateAfter(user, oldConnectionDto, submit);
                }
                return count;
            }
            if (update != null) {
                if (update.get("$set") != null) {
                    setToDocument(update);
                }

                Filter filter = new Filter(where);
                filter.setLimit(0);
                filter.setSkip(0);
                Query query = repository.filterToQuery(filter);
                if (accessCode && !prepareEncryptedConfigUpdate(query, update, user)) {
                    return 0L;
                }
                Update datasourceUpdate = Update.fromDocument(update);

                if (Objects.nonNull(status)) {
                    datasourceUpdate.set("testTime", System.currentTimeMillis());
                    if (DataSourceEntity.STATUS_READY.equals(status.toString())) {
                        datasourceUpdate.set("testCount", 0);
//						CompletableFuture.runAsync(() -> alarmService.connectAlarm(oldConnectionDto.getName(), id, datasourceUpdate.toString(), true));
                    } else {
                        datasourceUpdate.inc("testCount", 1);
//						CompletableFuture.runAsync(() -> alarmService.connectAlarm(oldConnectionDto.getName(), id, datasourceUpdate.toString(), false));
                    }
                }
                return repository.update(query, datasourceUpdate, user).getModifiedCount();
            }
        }

        return 0L;
    }

    @Override
    public long refreshModel(Where where, Document update, DataSourceConnectionDto connectionDto, UserDetail user) {
        if (!prepareConnectionUpdate(update, user)) {
            return 0L;
        }
        Boolean submit = null;
        if (where == null || where.get("_id") == null) {
            return 0L;
        }
        String id = (String) where.get("_id");
        ObjectId objectId = toObjectId(id);
        if (connectionDto != null) {
            connectionDto.setId(objectId);
            updateCheck(user, connectionDto);
            submit = connectionDto.getSubmit();
        }
        boolean hasSchemaTables = false;
        List<TapTable> tables = null;
        Document set = null;
        Object status = null;
        Object setObj = null == update ? null : update.get("$set");
        if (setObj != null) {
            set = setToDocumentByJsonParser(update);
            if (set != null) {
                Object schemaTables = set.get("schema.tables");
                status = set.get("status");
                if (schemaTables != null) {
                    hasSchemaTables = true;
                    set.put("schema.tables", null);
                    JsonParser instance = InstanceFactory.instance(JsonParser.class);
                    tables = instance.fromJson(JsonUtil.toJsonUseJackson(schemaTables), new TypeHolder<List<TapTable>>() {
                    });
                }
            }
        }
        DataSourceConnectionDto oldConnectionDto = findOne(new Query(Criteria.where("_id").is(new ObjectId(id))));
        if (oldConnectionDto == null || oldConnectionDto.getId() == null) {
            return 0L;
        }
        UserDetail connectionUser = userService.loadUserById(MongoUtils.toObjectId(oldConnectionDto.getUserId()));
        String connectionId = oldConnectionDto.getId().toHexString();
        oldConnectionDto.setBuildModelId(connectionId);
        updateDatasourceByWhere(set, update, hasSchemaTables, tables, oldConnectionDto, connectionUser);
        if (connectionDto != null) {
            long count = updateByWhere(where, connectionDto, connectionUser);
            updateAfter(connectionUser, oldConnectionDto, submit);
            return count;
        }
        return updateDatasource(update, setObj, where, status, connectionUser, isAccessCodeSession(user));
    }

    private void updateDatasourceByWhere(Document set, Document update, boolean hasSchemaTables, List<TapTable> tables, DataSourceConnectionDto oldConnectionDto, UserDetail connectionUser) {
        if (!hasSchemaTables || !CollectionUtils.isNotEmpty(tables)) {
            return;
        }
        String connectionId = oldConnectionDto.getId().toHexString();
        DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.getByDataSourceType(oldConnectionDto.getDatabase_type(), connectionUser);
        if (null != definitionDto) {
            oldConnectionDto.setDefinitionGroup(definitionDto.getGroup());
            oldConnectionDto.setDefinitionPdkId(definitionDto.getPdkId());
            oldConnectionDto.setDefinitionScope(definitionDto.getScope());
            oldConnectionDto.setDefinitionVersion(definitionDto.getVersion());
        }
        MetadataInstancesDto databaseModel = MetaDataBuilderUtils.build("database", oldConnectionDto, oldConnectionDto.getUserId(), oldConnectionDto.getCreateUser());
        MetadataInstancesDto oldMeta = metadataInstancesService.findOne(new Query(Criteria.where("qualified_name").is(databaseModel.getQualifiedName())), connectionUser);
        String tableName = (String) set.get("name");
        if (StringUtils.isNotBlank(tableName)) {
            databaseModel.setOriginalName(tableName);
            if (databaseModel.getSource() != null) {
                databaseModel.getSource().setName(tableName);
            }
        }
        if (oldMeta != null) {
            databaseModel.setHistories(oldMeta.getHistories());
            metadataUtil.addHistory(oldMeta.getId(), databaseModel, oldMeta, connectionUser, false);
        }
        databaseModel.setDeleted(false);
        databaseModel.setSourceType(SourceTypeEnum.SOURCE.name());
        try {
            databaseModel = metadataInstancesService.upsertByWhere(Where.where("qualified_name", databaseModel.getQualifiedName()), databaseModel, connectionUser);
        } catch (DuplicateKeyException e) {
            log.warn("Duplicate key on MetadataInstances upsert for qualified_name={}, falling back to find existing", databaseModel.getQualifiedName());
            MetadataInstancesDto existingMeta = metadataInstancesService.findByQualifiedNameNotDelete(databaseModel.getQualifiedName(), connectionUser);
            databaseModel = existingMeta != null ? existingMeta : databaseModel;
        }
        String loadFieldsStatus = (String) set.get(DataSourceConnectionDto.FIELD_LOAD_FIELDS_STATUS);
        Long lastUpdate = (Long) set.get(DataSourceConnectionDto.FIELD_LAST_UPDATE);
        flushDatabaseMetadataInstanceLastUpdate(loadFieldsStatus, connectionId, lastUpdate, connectionUser);
        if (definitionDto != null) {
            Boolean loadSchemaField = !Boolean.FALSE.equals(set.get("loadSchemaField"));
            String databaseId = databaseModel.getId().toHexString();
            loadSchema(connectionUser, tables, oldConnectionDto, definitionDto.getExpression(), databaseId, loadSchemaField, true);
            update.put("loadSchemaTime", new Date());
        }
    }

    private boolean prepareEncryptedConfigUpdate(Query query, Document update, UserDetail user) {
        Document fields = update.get("$set", Document.class);
        if (fields == null || fields.keySet().stream().noneMatch(path -> path.startsWith("config."))) {
            return true;
        }
        return repository.mergeConfigUpdate(query, fields, user);
    }

    private long updateDatasource(Document update, Object setObj, Where where, Object status,
                                  UserDetail connectionUser, boolean accessCode) {
        if (update == null) {
            return 0L;
        }
        if (setObj != null) {
            setToDocument(update);
        }
        Filter filter = new Filter(where);
        filter.setSkip(0);
        filter.setLimit(0);
        Query query = repository.filterToQuery(filter);
        if (accessCode && !prepareEncryptedConfigUpdate(query, update, connectionUser)) {
            return 0L;
        }
        Update datasourceUpdate = Update.fromDocument(update);
        if (Objects.nonNull(status)) {
            int inc = DataSourceEntity.STATUS_READY.equals(status.toString()) ? 0 : 1;
            datasourceUpdate.set("testCount", inc);
            datasourceUpdate.set("testTime", System.currentTimeMillis());
        }
        return repository.update(query, datasourceUpdate, connectionUser).getModifiedCount();
    }

    @Override
    public long updatePartialSchema(String id, String loadFieldsStatus, Long lastUpdate, String fromSchemaVersion, String toSchemaVersion, String filters, UserDetail user) {
        long result = 0;
        // 更新连接加载状态
        DataSourceEntity entity = repository.findAndModify(
            Query.query(Criteria.where("_id").is(id)
                .and(DataSourceConnectionDto.FIELD_SCHEMA_VERSION).is(fromSchemaVersion))
            , Update.update(DataSourceConnectionDto.FIELD_SCHEMA_VERSION, toSchemaVersion)
                .set(DataSourceConnectionDto.FIELD_LAST_UPDATE, lastUpdate)
                .set(DataSourceConnectionDto.FIELD_LOAD_FIELDS_STATUS, loadFieldsStatus)
            , user);

        // 更新连接对应模型的版本（部分更新，需要将没更新的模型版本进行设置）
        if (null != entity) {
            result = 1;
            Criteria where = Criteria.where("source._id").is(id)
                .and("is_deleted").ne(true)
                .and("meta_type").is(MetaType.table)
                .and("sourceType").is(SourceTypeEnum.SOURCE)
                .and("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION).is(fromSchemaVersion);
            if(null != filters) {
                where = where.and("name").nin(Arrays.asList(filters.split(",")));
            }
            UpdateResult updateResult = metadataInstancesService.updateMany(Query.query(where)
                , Update.update("source." + DataSourceConnectionDto.FIELD_SCHEMA_VERSION, toSchemaVersion)
                    .set(DataSourceConnectionDto.FIELD_LAST_UPDATE, lastUpdate)
            );
            result += updateResult.getModifiedCount();
        }

        // 返回数量大于 0，才需要进行模型加载
        return result;
    }

    public void loadSchema(UserDetail user, List<TapTable> tables, DataSourceConnectionDto oldConnectionDto, String expression, String databaseId, Boolean loadSchemaField, Boolean partLoad) {
        for (TapTable table : tables) {
            PdkSchemaConvert.getTableFieldTypesGenerator().autoFill(table.getNameFieldMap() == null ? new LinkedHashMap<>() : table.getNameFieldMap(), DefaultExpressionMatchingMap.map(expression));
        }

        List<MetadataInstancesDto> newModels = tables.stream().map(tapTable -> {
            MetadataInstancesDto instance = PdkSchemaConvert.fromPdk(tapTable);
            instance.setAncestorsName(instance.getOriginalName());
            return instance;
        }).collect(Collectors.toList());
        //List<MetadataInstancesDto> newModels = SchemaTransformUtils.oldSchema2newSchema(schema);
        log.info("upsert new models into MetadataInstance: {}, connection id = {}, connection name = {}",
                newModels.size(), oldConnectionDto.getId().toHexString(), oldConnectionDto.getName());

        if (CollectionUtils.isNotEmpty(newModels)) {
            for (MetadataInstancesDto newModel : newModels) {
                List<Field> fields = newModel.getFields();
                if (CollectionUtils.isNotEmpty(fields)) {
                    for (Field field : fields) {
                        field.setSourceDbType(oldConnectionDto.getDatabase_type());
                        String originalDataType = field.getDataType();
                        if (StringUtils.isEmpty(field.getOriginalDataType())) {
                            field.setOriginalDataType(originalDataType);
                        }
                    }
                }
            }

            oldConnectionDto.setLoadSchemaField(loadSchemaField);
            List<MetadataInstancesDto> newModelList = metadataUtil.modelNext(newModels, oldConnectionDto, databaseId, user,partLoad);
            if (CollectionUtils.isEmpty(newModelList)) {
                log.info("本批无需更新, connection id = {}, connection name = {}",
                        oldConnectionDto.getId().toHexString(), oldConnectionDto.getName());
                return;
            }

            List<String> qualifiedNames = newModelList.stream().filter(Objects::nonNull).map(MetadataInstancesDto::getQualifiedName)
                    .filter(StringUtils::isNotBlank).collect(Collectors.toList());Criteria criteria = Criteria.where("qualified_name").in(qualifiedNames).and("is_deleted").ne(true);
			Query query = new Query(criteria);
			List<MetadataInstancesDto> oldModelList = metadataInstancesService.findAllDto(query,user);
			setDescription(newModelList,oldModelList);
			Pair<Integer, Integer> pair = metadataInstancesService.bulkUpsetByWhere(newModelList, user);
            String name = newModelList.stream().map(MetadataInstancesDto::getOriginalName).collect(Collectors.toList()).toString();
            log.info("Upsert model, model list = {}, values = {}, modify count = {}, insert count = {}"
                    , newModelList.size(), name, pair.getLeft(), pair.getRight());
        }
    }

    private void setDescription(List<MetadataInstancesDto> newModelList ,List<MetadataInstancesDto> oldModelList ){
		if (CollectionUtils.isEmpty(newModelList) || CollectionUtils.isEmpty(oldModelList)) {
			return;
		}
		Map<String, MetadataInstancesDto> newMap = newModelList.stream()
				.filter(Objects::nonNull)
				.collect(Collectors.toMap(MetadataInstancesDto::getQualifiedName, v -> v, (k1, k2) -> k1));
		for (MetadataInstancesDto metadataInstancesDto : oldModelList) {
			if (metadataInstancesDto == null || CollectionUtils.isEmpty(metadataInstancesDto.getFields())) {
				continue;
			}
			Map<String, String> map = new HashMap<>();
			for (Field field : metadataInstancesDto.getFields()) {
				if (field != null) {
					map.put(field.getFieldName(), field.getDescription());
				}
			}

			MetadataInstancesDto newModel = newMap.get(metadataInstancesDto.getQualifiedName());
			if (newModel != null && CollectionUtils.isNotEmpty(newModel.getFields())) {
				newModel.getFields().forEach(field -> {
					if (field != null && map.containsKey(field.getFieldName())) {
						field.setDescription(map.get(field.getFieldName()));
					}
				});
			}
		}
	}

    private Document setToDocumentByJsonParser(Document update) {
        Document set;
        String setJson = JsonUtil.toJsonUseJackson(update.get("$set"));
        set = InstanceFactory.instance(JsonParser.class).fromJson(setJson, Document.class);
        update.put("$set", set);
        return set;
    }

    private Document setToDocument(Document update) {
        Document set;
        String setJson = JsonUtil.toJsonUseJackson(update.get("$set"));
        set = JsonUtil.parseJsonUseJackson(setJson, new TypeReference<Document>() {
        });
        update.put("$set", set);
        return set;
    }


    public void updateAfter(UserDetail user, DataSourceConnectionDto connectionDto, String oldName, Boolean submit) {
//        UserLogs userLogs = new UserLogs();
//        userLogs.setUserId(user.getUserId());
//        userLogs.setModular(MODULAR);
//        userLogs.setOperation("update");
//        userLogs.setParameter1(connectionDto.getName());
//        userLogs.setParameter2("");
//        userLogs.setParameter3("");
//        userLogs.setSourceId(connectionDto.getId());
//
//        if (StringUtils.isNotBlank(oldName)) {
//            userLogs.setRename(true);
//            userLogs.setParameter2(oldName);
//        }
//        //userLogService.add(userLogs);

        if (connectionDto.getId() != null && connectionDto.getName() != null) {
            Criteria criteria = Criteria.where("source.id").is(connectionDto.getId()).and("meta_type").is("database");
            Update update = Update.update("original_name", connectionDto.getName()).set("source.name", connectionDto.getName());
            metadataInstancesService.update(new Query(criteria), update, user);
        }

        //更新数据目录
        if (StringUtils.isNotBlank(oldName)) {
            defaultDataDirectoryService.updateConnection(connectionDto, user);
        }

        sendTestConnection(connectionDto, true, submit, user);
        desensitizeMongoConnection(connectionDto);
    }

    public void updateAfter(UserDetail user, DataSourceConnectionDto connectionDto, Boolean submit) {
        if (connectionDto == null) {
            return;
        }
        String name = connectionDto.getName();
        String sourceId = connectionDto.getId().toHexString();
        sendTestConnection(connectionDto, false, submit, user);
        //userLogService.addUserLog(Modular.CONNECTION, name, OperationType.UPDATE, user, sourceId);
        desensitizeMongoConnection(connectionDto);
        sanitizeBrowserResponse(connectionDto, user);
    }

    private DataSourceConnectionDto sanitizeBrowserResponse(DataSourceConnectionDto dto, UserDetail user) {
        if (dto == null || isAccessCodeSession(user)) {
            return dto;
        }
        if (dto.getConfig() != null) {
            if (StringUtils.isNotBlank(dto.getPdkHash()) || DataSourceDefinitionDto.PDK_TYPE.equals(dto.getPdkType())) {
                preparePasswordTagsForUpdateResponse(dto, user);
            }
            if (dto.getConfig() != null) {
                Map<String, Object> config = dto.getConfig();
                Map<String, Object> mutable = null;
                for (String key : Arrays.asList("password", "passwd", "mqPassword", "secret")) {
                    if (config.containsKey(key) && config.get(key) != null) {
                        if (mutable == null) {
                            mutable = new HashMap<>(config);
                        }
                        mutable.put(key, null);
                    }
                }
                if (mutable != null) {
                    dto.setConfig(mutable);
                }
            }
        }
        if (StringUtils.isNotBlank(dto.getDatabase_uri())) {
            String uri = dto.getDatabase_uri();
            if (DataSourceEnum.isMongoDB(dto.getDatabase_type())
                    || DataSourceEnum.isGridFs(dto.getDatabase_type())
                    || isCredentialUri(uri)) {
                dto.setDatabase_uri(UriRootConvertUtils.hidePassword(uri));
            }
        }
        maskConfigAndUri(dto);
        return dto;
    }

    public List<String> distinct(String field, UserDetail user) {
        List<String> distinct = repository.findDistinct(new Query(), field, user, String.class);
        return distinct;
    }

    /**
     * 获取所有支持的数据库类型
     *
     * @param user
     * @return
     */
    public List<String> databaseType(UserDetail user) {
        Settings settings = settingsService.getByCategoryAndKey(CategoryEnum.FRONTEND, KeyEnum.ALLOW_CONNECTION_TYPE);
        String allowDatabaseType = (String) settings.getValue();
        List<String> supportDbTypeList = Arrays.asList(allowDatabaseType.split(","));
        List<String> allDbType = distinct(DATABASE_TYPE, user);
        allDbType.retainAll(supportDbTypeList);
        return allDbType;
    }

    /**
     * 校验表是否属于某个数据库
     * 查询条件   {is_deleted:false,"source._id":"61e51d6cea6ade24c6bae75c",meta_type:{$in:["table", "collection", "view"]}}
     *
     * @param connectionId
     * @return
     */
    @Override
    @Deprecated
    public ValidateTableVo validateTable(String connectionId, List<String> tableList) {
        ValidateTableVo validateTableVo = new ValidateTableVo();
        //通过管理metaInstance source.id来判断表是否存在
        Criteria criteria = Criteria
                .where("meta_type").in("table", "collection", "view")
//                .and("original_name").in(tableList)
                .and("source._id").is(connectionId)
                .and("is_deleted").is(false);
        Query query = Query.query(criteria);
        List<MetadataInstancesDto> metadataInstances = metadataInstancesService.findAll(query);
        if (CollectionUtils.isNotEmpty(metadataInstances)) {
            List<String> originalNameList = metadataInstances.stream().filter(metadataInstancesDto -> (StringUtils.isNotEmpty(metadataInstancesDto.getOriginalName()))).map(MetadataInstancesDto::getOriginalName).collect(Collectors.toList());
            tableList.removeAll(originalNameList);
        }
        validateTableVo.setTableNotExist(tableList);
        return validateTableVo;
    }

    @Override
    public ValidateTableVo validateTable(String connectionId, List<String> tableList, UserDetail user) {
        ValidateTableVo validateTableVo = new ValidateTableVo();
        List<String> remaining = CollectionUtils.isEmpty(tableList) ? Lists.newArrayList() : new ArrayList<>(tableList);
        if (remaining.isEmpty() || user == null || StringUtils.isBlank(connectionId)) {
            validateTableVo.setTableNotExist(remaining);
            return validateTableVo;
        }
        ObjectId connOid = MongoUtils.toObjectId(connectionId);
        if (connOid == null || findById(connOid, user) == null) {
            validateTableVo.setTableNotExist(remaining);
            return validateTableVo;
        }
        Criteria criteria = Criteria
                .where("meta_type").in("table", "collection", "view")
                .and("source._id").is(connectionId)
                .and("is_deleted").is(false);
        List<MetadataInstancesDto> metadataInstances = metadataInstancesService.findAllDto(Query.query(criteria), user);
        if (CollectionUtils.isNotEmpty(metadataInstances)) {
            List<String> originalNameList = metadataInstances.stream()
                    .filter(metadataInstancesDto -> StringUtils.isNotEmpty(metadataInstancesDto.getOriginalName()))
                    .map(MetadataInstancesDto::getOriginalName)
                    .collect(Collectors.toList());
            remaining.removeAll(originalNameList);
        }
        validateTableVo.setTableNotExist(remaining);
        return validateTableVo;
    }


    public DataSourceConnectionDto findOne(Filter filter, UserDetail user, Boolean noSchema) {
        Query query = repository.filterToQuery(filter);
        DataSourceConnectionDto connectionDto = findOne(query, user);
        if (connectionDto == null) {
            return null;
        }
        List<DataSourceConnectionDto> items = new ArrayList<>();
        items.add(connectionDto);
        buildPdkRealName(items, user);
        if (noSchema != null) {
            Map<ObjectId, DataSourceConnectionDto> map = buildFindResult(noSchema, items, user);
            return map.get(connectionDto.getId());
        } else {
            return connectionDto;
        }
    }

    public List<DataSourceConnectionDto> findInfoByConnectionIdList(List<String> connectionIdList) {
        if (CollectionUtils.isEmpty(connectionIdList)) {
            return Lists.newArrayList();
        }
        Criteria criteria = Criteria.where("_id").in(connectionIdList);
        Query query = new Query(criteria);
        return findAll(query);
    }

    public List<DataSourceConnectionDto> findInfoByConnectionIdList(List<String> connectionIdList, UserDetail user, String... fields) {
        if (CollectionUtils.isEmpty(connectionIdList)) {
            return Lists.newArrayList();
        }
        Criteria criteria = Criteria.where("_id").in(connectionIdList);
        Query query = new Query(criteria);
        query.fields().include(fields);
        return findAllDto(query, user);
    }

    public Map<String, DataSourceConnectionDto> batchImport(List<DataSourceConnectionDto> connectionDtos, UserDetail user, boolean cover) {

        Map<String, DataSourceConnectionDto> conMap = new HashMap<>();
        for (DataSourceConnectionDto connectionDto : connectionDtos) {
            ObjectId dtoId = connectionDto.getId();
            String connId = dtoId != null ? dtoId.toString() : null;
            Query query = new Query(Criteria.where("_id").is(dtoId));
            query.fields().include("_id");
            connectionDto.setListtags(null);
            DataSourceConnectionDto connectionByUser = findOne(query,user);
            if (connectionByUser == null) {
				DataSourceConnectionDto connection = findOne(new Query(Criteria.where("_id").is(dtoId)));
                while (checkRepeatNameBool(user, connectionDto.getName(), null)) {
                    connectionDto.setName(connectionDto.getName() + "_import");
                }
				if(connection != null){
					connectionDto.setId(null);
                }
                if(StringUtils.isNotBlank(connectionDto.getShareCDCExternalStorageId())){
					ExternalStorageDto externalStorageDto = externalStorageService.findById(MongoUtils.toObjectId(connectionDto.getShareCDCExternalStorageId()));
					if(externalStorageDto == null){
						Query query1 = new Query(Criteria.where("defaultStorage").is(true));
						ExternalStorageDto defaultExternalStorage = externalStorageService.findOne(query1);
						connectionDto.setShareCDCExternalStorageId(defaultExternalStorage.getId().toString());
					}

				}
                agentGroupService.importAgentInfo(connectionDto);
                connectionByUser = importEntity(connectionDto, user);
            } else {
                if (cover) {
                    ObjectId objectId = connectionByUser.getId();
                    while (checkRepeatNameBool(user, connectionDto.getName(), objectId)) {
                        connectionDto.setName(connectionDto.getName() + "_import");
                    }
                    agentGroupService.importAgentInfo(connectionDto);
                    connectionByUser = save(connectionDto, user);
                }
            }

            String mapKey = connId != null ? connId
                    : (connectionByUser != null && connectionByUser.getId() != null ? connectionByUser.getId().toString() : null);
            if (mapKey != null) {
                conMap.put(mapKey, connectionByUser);
            }

        }
        return conMap;
    }

    /**
     * 优化的批量导入方法，支持基于名称的匹配和导入模式
     */
    public Map<String, DataSourceConnectionDto> batchImport(List<DataSourceConnectionDto> connectionDtos, UserDetail user,
                                                            com.tapdata.tm.commons.task.dto.ImportModeEnum importMode) {
        log.info("[batchImport] importMode={}, connectionCount={}, operator.userId={}", importMode, connectionDtos.size(), user.getUserId());
        for (DataSourceConnectionDto dto : connectionDtos) {
            log.info("[batchImport] input connection id={}, name={}, userId={}", dto.getId(), dto.getName(), dto.getUserId());
        }
        Map<String, DataSourceConnectionDto> conMap = new HashMap<>();

        if(importMode.equals(ImportModeEnum.CANCEL_IMPORT)){
            List<String> nameList = connectionDtos.stream().map(DataSourceConnectionDto::getName).collect(Collectors.toList());
            Query nameQuery = new Query(Criteria.where("name").in(nameList).and("is_deleted").ne(true));
            long count = count(nameQuery, user);
            if(count > 0){
                throw new BizException("Datasource.RepeatName");
            }
        }

        for (DataSourceConnectionDto connectionDto : connectionDtos) {
            ObjectId dtoId = connectionDto.getId();
            String connId = dtoId != null ? dtoId.toString() : null;
            // 基于名称查找现有连接
            Query nameQuery = new Query(Criteria.where("name").is(connectionDto.getName()).and("is_deleted").ne(true));
            nameQuery.fields().include("_id", "name");
            DataSourceConnectionDto existingConnectionByName = findOne(nameQuery, user);

            DataSourceConnectionDto resultConnection = null;

            switch (importMode) {
                case REPLACE:
                    if (dtoId == null) {
                        throw new BizException("Import.ConnectionMissingId", connectionDto.getName());
                    }
                    if (existingConnectionByName != null) {
                        // 替换模式：保留现有ID，使用导入数据覆盖
                        ObjectId existingId = existingConnectionByName.getId();
                        connectionDto.setId(existingId);
                        restoreMaskedSecretsForOverwrite(connectionDto, user);

                        if (StringUtils.isNotBlank(connectionDto.getShareCDCExternalStorageId())) {
                            ExternalStorageDto externalStorageDto = externalStorageService.findById(MongoUtils.toObjectId(connectionDto.getShareCDCExternalStorageId()));
                            if (externalStorageDto == null) {
                                Query query1 = new Query(Criteria.where("defaultStorage").is(true));
                                ExternalStorageDto defaultExternalStorage = externalStorageService.findOne(query1);
                                connectionDto.setShareCDCExternalStorageId(defaultExternalStorage.getId().toString());
                            }
                        }

                        agentGroupService.importAgentInfo(connectionDto);
                        resultConnection = importSave(connectionDto, user);
                    } else {
                        // 不存在同名连接，作为新连接导入
                        resultConnection = handleImportAsCopyConnection(connectionDto, user);
                    }
                    break;
                case REUSE_EXISTING:
                    if (existingConnectionByName != null) {
                        resultConnection = existingConnectionByName;
                    } else {
                        // 不存在同名连接，作为新连接导入
                        resultConnection = handleImportAsCopyConnection(connectionDto, user);
                    }
                    break;
                case GROUP_IMPORT:
                    // 按 _id 查重：找到则覆盖，未找到则以原 _id 插入
                    resultConnection = handleGroupImportConnection(connectionDto, user);
                    break;


                case IMPORT_AS_COPY:
                    resultConnection = handleImportAsCopyConnection(connectionDto, user);
                    break;

                case CANCEL_IMPORT:
                    // 取消导入，使用原有连接（如果存在）
                    if (existingConnectionByName == null) {
                        resultConnection = handleImportAsCopyConnection(connectionDto, user);
                    }
                    break;

                default:
                    // 默认使用IMPORT_AS_COPY
                    resultConnection = handleImportAsCopyConnection(connectionDto, user);
                    break;
            }
            String mapKey = connId != null ? connId
                    : (resultConnection != null && resultConnection.getId() != null ? resultConnection.getId().toString() : null);
            if (mapKey != null) {
                conMap.put(mapKey, resultConnection);
            }
        }

        return conMap;
    }

    /**
     * 处理复制模式的连接导入
     */
    protected DataSourceConnectionDto handleImportAsCopyConnection(DataSourceConnectionDto connectionDto, UserDetail user) {
        Query idQuery = new Query(Criteria.where("_id").is(connectionDto.getId()).and("is_deleted").ne(true));
        idQuery.fields().include("_id", "name");
        DataSourceConnectionDto existingConnectionById = findOne(idQuery);
        // 检查名称冲突并重命名
        while (checkRepeatNameBool(user, connectionDto.getName(), null)) {
            connectionDto.setName(connectionDto.getName() + "_import");
        }
        if(null != existingConnectionById){
            // 分配新ID
            connectionDto.setId(null);
        }

        if (StringUtils.isNotBlank(connectionDto.getShareCDCExternalStorageId())) {
            ExternalStorageDto externalStorageDto = externalStorageService.findById(MongoUtils.toObjectId(connectionDto.getShareCDCExternalStorageId()));
            if (externalStorageDto == null) {
                Query query1 = new Query(Criteria.where("defaultStorage").is(true));
                ExternalStorageDto defaultExternalStorage = externalStorageService.findOne(query1);
                connectionDto.setShareCDCExternalStorageId(defaultExternalStorage.getId().toString());
            }
        }

        agentGroupService.importAgentInfo(connectionDto);
        DataSourceConnectionDto result = importEntity(connectionDto, user);
        sendTestConnection(connectionDto, true, true, user);
        return result;
    }

    /**
     * GROUP_IMPORT 模式的连接导入处理：按 _id 查重，找到则覆盖更新，未找到则以原 _id 插入。
     * 保持导出与导入环境的 _id 完全一致。
     */
    protected DataSourceConnectionDto handleGroupImportConnection(DataSourceConnectionDto connectionDto, UserDetail user) {
        if (connectionDto.getId() == null) {
            return handleImportAsCopyConnection(connectionDto, user);
        }
        Query idQuery = new Query(Criteria.where("_id").is(connectionDto.getId()).and("is_deleted").ne(true));
        idQuery.fields().include("_id", "name");
        DataSourceConnectionDto existingById = findOne(idQuery);

        if (StringUtils.isNotBlank(connectionDto.getShareCDCExternalStorageId())) {
            ExternalStorageDto externalStorageDto = externalStorageService.findById(MongoUtils.toObjectId(connectionDto.getShareCDCExternalStorageId()));
            if (externalStorageDto == null) {
                Query defaultQuery = new Query(Criteria.where("defaultStorage").is(true));
                ExternalStorageDto defaultExternalStorage = externalStorageService.findOne(defaultQuery);
                connectionDto.setShareCDCExternalStorageId(defaultExternalStorage.getId().toString());
            }
        }
        agentGroupService.importAgentInfo(connectionDto);

        if (existingById != null) {
            // 已存在相同 _id，覆盖更新（保留原始 userId）
            restoreMaskedSecretsForOverwrite(connectionDto, user);
            log.info("[handleGroupImportConnection] existing found for id={}, calling importSave, connectionDto.userId={}", connectionDto.getId(), connectionDto.getUserId());
            DataSourceConnectionDto result = importSave(connectionDto, user);
            log.info("[handleGroupImportConnection] importSave returned, result.userId={}", result.getUserId());
            return result;
        } else {
            // 不存在，以原 _id 插入
            log.info("[handleGroupImportConnection] no existing for id={}, calling importEntity, connectionDto.userId={}", connectionDto.getId(), connectionDto.getUserId());
            DataSourceConnectionDto result = importEntity(connectionDto, user);
            log.info("[handleGroupImportConnection] importEntity returned, result.userId={}", result.getUserId());
            sendTestConnection(connectionDto, true, true, user);
            return result;
        }
    }

    public List<DataSourceConnectionDto> listAll(Filter filter, UserDetail loginUser) {
        Query query = repository.filterToQuery(filter);
        query.skip(0);
        query.limit(0);
        List<DataSourceConnectionDto> dataSourceConnectionDtoList = findAllDto(query, loginUser);
        buildPdkRealName(dataSourceConnectionDtoList, loginUser);
        return dataSourceConnectionDtoList;
    }

    public List<String> findIdByName(String name) {
        List<String> connectionIds = Collections.emptyList();
        Query query = Query.query(Criteria.where("name").regex(name));
        List<DataSourceConnectionDto> dataSourceConnectionDtoList = findAll(query);
        if (CollectionUtils.isNotEmpty(dataSourceConnectionDtoList)) {
            List<ObjectId> connectionObjectIds = dataSourceConnectionDtoList.stream().map(DataSourceConnectionDto::getId).collect(Collectors.toList());
            connectionIds = connectionObjectIds.stream().map(ObjectId::toString).collect(Collectors.toList());
        }
        return connectionIds;
    }

    /**
     * 现在除了 kafka, elasticsearch以外  都支持数据校验
     *
     * @param userDetail
     * @return 数据结构方面最好能够兼容数据源的版本信息
     * 比如这样：
     * [
     * {
     * name: 'mysql',
     * supportList: [
     * {
     * version: '8.0',
     * isSupportValification: true,
     * canBeTarget: true,
     * canBeSource: true
     * <p>
     * },
     * {
     * version: '9.0'
     * }
     * ]
     * }
     * ]
     */
    public List<SupportListVo> supportList(UserDetail userDetail) {
        List<SupportListVo> supportListVoList = new ArrayList<>();
        List<LibSupportedsEntity> libSupportedsEntityList = libSupportedsRepository.getMongoOperations().findAll(LibSupportedsEntity.class);
        libSupportedsEntityList.forEach(libSupportedsEntity -> {
            SupportListVo supportListVo = new SupportListVo(new ArrayList<>());
            supportListVo.setName(libSupportedsEntity.getDatabaseType());

            List<Map<String, Object>> setSupportList = new ArrayList<>();
            Map<String, Object> supportListMap = new HashMap<>();

            supportListMap = (Map<String, Object>) libSupportedsEntity.getSupportedList();
            supportListMap.put("version", "");

            Object supportInspect = supportListMap.remove("supportInspect");
            if (null == supportInspect) {
                supportInspect = false;
            }
            supportListMap.put("supportInspect", supportInspect);
            setSupportList.add(supportListMap);
            supportListVo.setSupportList(setSupportList);
            supportListVoList.add(supportListVo);
        });
        return supportListVoList;

    }

    public List<DataSourceConnectionDto> findAllByIds(List<String> ids) {
        if (CollectionUtils.isEmpty(ids)) {
            return Lists.newArrayList();
        }

        List<ObjectId> objectIds = ids.stream().map(ObjectId::new).collect(Collectors.toList());

        Criteria criteria = Criteria.where("_id").in(objectIds);
        Query query = new Query(criteria);
        return findAll(query);
    }


    public void updateConnectionOptions(ObjectId id, ConnectionOptions options, UserDetail user) {

        if (options == null) {
            options = new ConnectionOptions();
        }

        Criteria criteria = Criteria.where("_id").is(id);
        Query query = new Query(criteria);
        query.fields().include("_id", "database_type", "encryptConfig");
        DataSourceConnectionDto connectionDto = findOne(query, user);
        if (connectionDto == null) {
            return;
        }

        Update update = new Update();

        if (options.getCapabilities() == null) {
            options.setCapabilities(Lists.newArrayList());
        }

        DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.getByDataSourceType(connectionDto.getDatabase_type(), user);
        List<Capability> capabilities = definitionDto.getCapabilities();
        List<Capability> updateCapabilities = options.getCapabilities();
        if (CollectionUtils.isNotEmpty(updateCapabilities)) {
            Set<String> upCapabilitySet = updateCapabilities.stream().map(Capability::getId).collect(Collectors.toSet());
            for (Capability capability : capabilities) {
                if (!upCapabilitySet.contains(capability.getId())) {
                    updateCapabilities.add(capability);
                }
            }
        } else {
            updateCapabilities.addAll(capabilities);
        }
        update.set("capabilities", updateCapabilities);


        if (StringUtils.isNotBlank(options.getConnectionString())) {
            update.set("connectionString", options.getConnectionString());
        }

        if (options.getTimeZone() != null) {
            update.set("timeZone", options.getTimeZone());
        }

        if (null != options.getInstanceUniqueId()) {
            update.set("multiConnectionInstanceId", options.getInstanceUniqueId());
            update.set("namespace", options.getNamespaces());
        }
        if (null != options.getDbVersion()){
            update.set("db_version",options.getDbVersion());
        }
        if (null != options.getTimeDifference()){
            update.set("timeDifference",options.getTimeDifference());
        }
        if (null != options.getDatasourceInstanceInfo()){
            if (StringUtils.isNotBlank(options.getDatasourceInstanceInfo().get("tag"))) {
                update.set("datasourceInstanceTag",options.getDatasourceInstanceInfo().get("tag"));
            }
            if (StringUtils.isNotBlank(options.getDatasourceInstanceInfo().get("id"))) {
                Map<String, Object> config = connectionDto.getConfig();
                config.put("datasourceInstanceId", options.getDatasourceInstanceInfo().get("id"));
                DataSourceEntity dataSourceEntity = convertToEntity(DataSourceEntity.class, connectionDto);
                repository.encryptConfig(dataSourceEntity);
                update.set("encryptConfig", dataSourceEntity.getEncryptConfig());
            }
        }

        updateByIdNotChangeLast(id, update, user);

    }

    public Long countTaskByConnectionId(String connectionId, UserDetail userDetail) {
        return countTaskByConnectionId(connectionId, null, userDetail);
    }

    public Long countTaskByConnectionId(String connectionId, String syncType, UserDetail userDetail) {
        return taskService.count(getTaskQuery(connectionId, syncType), userDetail);
    }

    public List<TaskDto> findTaskByConnectionId(String connectionId, int limit, UserDetail userDetail) {
        return findTaskByConnectionId(connectionId, limit, null, userDetail);
    }

    public List<TaskDto> findTaskByConnectionId(String connectionId, int limit, String syncType, UserDetail userDetail) {
        Query query = getTaskQuery(connectionId, syncType);
        query.limit(limit);
        query.with(Sort.by(Sort.Direction.ASC, "_id"));
        return taskService.findAllDto(query, userDetail);
    }

    private Query getTaskQuery(String connectionId, String syncType) {
        Criteria criteria = new Criteria()
                .andOperator(Criteria.where("is_deleted").is(false), Criteria.where("status").ne("delete_failed"));

        if (StringUtils.equals(syncType, TaskDto.SYNC_TYPE_LOG_COLLECTOR)) {
            criteria.and("dag.nodes.connectionIds").in(connectionId).and("syncType").is(syncType);
        } else if (StringUtils.isEmpty(syncType)) {
            criteria.and("dag.nodes.connectionId").is(connectionId).and("syncType").ne(TaskDto.SYNC_TYPE_CONN_HEARTBEAT);
        } else {
            criteria.and("dag.nodes.connectionId").is(connectionId).and("syncType").is(syncType);
        }
        Query query = new Query(criteria);
        query.fields().include("_id", "name", "syncType", "shareCache");
        return query;
    }

    public ConnectionStats stats(UserDetail userDetail) {

        Aggregation aggregation = Aggregation.newAggregation(
                match(Criteria.where("user_id").is(userDetail.getUserId()).and("customId").is(userDetail.getCustomerId())),
                group("status").count().as("count")
        );

        AggregationResults<Part> result = repository.aggregate(aggregation, Part.class);

        Iterator<Part> it = result.iterator();
        Map<String, Long> data = new HashMap<>();
        while (it.hasNext()) {
            Part part = it.next();
            data.put(part.get_id(), part.getCount());
        }

        ConnectionStats connectionStats = new ConnectionStats();
        if (data.containsKey(DataSourceConnectionDto.STATUS_INVALID)) {
            connectionStats.setInvalid(data.get(DataSourceConnectionDto.STATUS_INVALID));
        }
        if (data.containsKey(DataSourceConnectionDto.STATUS_READY)) {
            connectionStats.setReady(data.get(DataSourceConnectionDto.STATUS_READY));
        }
        if (data.containsKey(DataSourceConnectionDto.STATUS_TESTING)) {
            connectionStats.setTesting(data.get(DataSourceConnectionDto.STATUS_TESTING));
        }
        connectionStats.setTotal(connectionStats.getInvalid() + connectionStats.getReady() + connectionStats.getTesting());

        return connectionStats;
    }

    public void loadPartTables(String connectionId, List<TapTable> tables, UserDetail user) {
        DataSourceConnectionDto connectionDto = findById(toObjectId(connectionId));
        if (connectionDto == null) {
            return;
        }

        DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.getByDataSourceType(connectionDto.getDatabase_type(), user);
        if (definitionDto == null) {
            return;
        }

        String databaseModelId = getDatabaseModelId(connectionId, user);
        if (StringUtils.isBlank(databaseModelId)) {
            return;
        }

        loadSchema(user, tables, connectionDto, definitionDto.getExpression(), databaseModelId, true,true);
    }

    public void loadPartTablesByName(String connectionId, List<String> tables, UserDetail user) {
        DataSourceConnectionDto connectionDto = findById(toObjectId(connectionId));
        if (connectionDto == null) {
            return;
        }

        DataSourceDefinitionDto definitionDto = dataSourceDefinitionService.getByDataSourceType(connectionDto.getDatabase_type(), user);
        if (definitionDto == null) {
            return;
        }

        String databaseModelId = getDatabaseModelId(connectionId, user);
        if (StringUtils.isBlank(databaseModelId)) {
            return;
        }

        Criteria criteria = Criteria.where("source._id").is(connectionId).and("sourceType").is("SOURCE").and("original_name").in(tables);
        Query query = new Query(criteria);
        query.fields().include("original_name");
        List<MetadataInstancesDto> metadataInstancesDtos = metadataInstancesService.findAllDto(query, user);
        List<String> tableNames = new ArrayList<>();
        if (CollectionUtils.isNotEmpty(metadataInstancesDtos)) {
            tables.forEach(t -> {
                if (metadataInstancesDtos.stream().noneMatch(m -> m.getOriginalName().equals(t))) {
                    tableNames.add(t);
                }
            });
        }else{
            tableNames.addAll(tables);
        }

        if (CollectionUtils.isNotEmpty(tableNames)) {
            sendTestConnection(connectionDto, true, true, String.join(",", tableNames), user);
        }
    }

    protected String getDatabaseModelId(String connectionId, UserDetail user) {
        Criteria criteria = Criteria.where("source._id").is(connectionId).and("meta_type").is("database");
        Query query = new Query(criteria);
        query.fields().include("_id");
        MetadataInstancesDto databaseModel = metadataInstancesService.findOne(query, user);
        return databaseModel == null || databaseModel.getId() == null ? null : databaseModel.getId().toHexString();
    }

    public void batchEncryptConfig() {
        Query query = Query.query(Criteria
                .where("config").ne(null)
                .and("encryptConfig").exists(false));
        query.fields().include("_id", "config");
        List<DataSourceEntity> result = repository.findAll(query);
        result.forEach(entity -> {

            repository.encryptConfig(entity);

            if (entity.getEncryptConfig() != null) {
                repository.update(Query.query(Criteria.where("id").is(entity.getId())),
                        Update.update("encryptConfig", entity.getEncryptConfig()).unset("config"));
            }
        });
    }

    @Data
    protected static class Part {
        private String _id;
        private long count;
    }


    public DataSourceConnectionDto importEntity(DataSourceConnectionDto dto, UserDetail userDetail) {
        DataSourceEntity dataSourceEntity = repository.importEntity(convertToEntity(DataSourceEntity.class, dto), userDetail);
        return convertToDto(dataSourceEntity, DataSourceConnectionDto.class);
    }

    /**
     * 导入场景的 save，保留原始 userId 和 createUser。
     * 与 BaseService.save() 流程一致（包括 beforeSave），仅 repository 层调用不同。
     */
    public DataSourceConnectionDto importSave(DataSourceConnectionDto dto, UserDetail userDetail) {
        beforeSave(dto, userDetail, true);
        DataSourceEntity entity = convertToEntity(DataSourceEntity.class, dto);
        entity = repository.importSave(entity, userDetail);
        return convertToDto(entity, DataSourceConnectionDto.class);
    }

    /**
     * 覆盖导入时包内敏感字段已被导出脱敏抹空，不能整文档覆盖成空。
     * 缺值则沿用目标环境已有连接的凭据（与分组导入 {@link ResourceHandler#restoreMissingSecretsFromExisting} 同一套规则）。
     */
    protected void restoreMaskedSecretsForOverwrite(DataSourceConnectionDto incoming, UserDetail user) {
        if (incoming == null || incoming.getId() == null) {
            return;
        }
        DataSourceConnectionDto existing = findById(incoming.getId(), user);
        if (existing == null) {
            return;
        }
        DataSourceDefinitionDto definition = null;
        if (StringUtils.isNotBlank(incoming.getPdkHash()) && dataSourceDefinitionService != null) {
            definition = dataSourceDefinitionService.findByPdkHash(incoming.getPdkHash(), Integer.MAX_VALUE, user);
        }
        List<String> preserved = ResourceHandler.restoreMissingSecretsFromExisting(incoming, existing, definition);
        if (CollectionUtils.isNotEmpty(preserved)) {
            log.warn("Import overwrite: package omits secret field(s) for connection '{}', kept existing value(s): {}",
                    incoming.getName(), preserved);
        }
    }

    public List<TaskDto> findUsingDigginTaskByConnectionId(String connectionId, UserDetail user) {
        if (StringUtils.isBlank(connectionId)) {
            return null;
        }
        List<TaskEntity> tasks = taskService.findAll(getUsingTaskQuery(connectionId, TaskDto.SYNC_TYPE_LOG_COLLECTOR), user);
        return CollectionUtils.isNotEmpty(tasks) ? taskService.convertToDto(tasks, TaskDto.class) : null;
    }

    public Long countUsingDigginTaskByConnectionId(String connectionId, UserDetail user) {
        if (StringUtils.isBlank(connectionId)) {
            return null;
        }
        return taskService.count(getUsingTaskQuery(connectionId, TaskDto.SYNC_TYPE_LOG_COLLECTOR), user);
    }

    private Query getUsingTaskQuery(String connectionId, String syncType) {
        //查询所有的开启挖掘的任务跟，挖掘任务，是否都停止并且重置
        Criteria criteria = Criteria.where("is_deleted").ne(true)
                .and("status").nin(TaskDto.STATUS_EDIT, TaskDto.STATUS_WAIT_START);
        if (StringUtils.equals(syncType, TaskDto.SYNC_TYPE_LOG_COLLECTOR)) {
            criteria = criteria.and("dag.nodes").elemMatch(Criteria.where("type").is("logCollector"))
                    .and("dag.nodes.connectionIds").is(connectionId);
        } else {
            criteria = criteria.and("shareCdcEnable").is(true)
                    .and("dag.nodes.connectionId").is(connectionId);
        }
        Query query = new Query(criteria);
        query.fields().include("_id", "name", "status", "syncType");
        return query;
    }


    public DataSourceConnectionDto addConnection(DataSourceConnectionDto connectionDto, UserDetail userDetail) {

        DataSourceDefinitionDto dataSourceDefinitionDto =
                dataSourceDefinitionService.getMongoDbByDataSourceType(connectionDto.getDatabase_type());
        connectionDto.setPdkType("pdk");
        connectionDto.setPdkHash(dataSourceDefinitionDto.getPdkHash());
        return add(connectionDto, userDetail);
    }

    public DataSourceConnectionDto findByIdByCheck(ObjectId id) {
        return repository.findById(id, new com.tapdata.tm.base.dto.Field()).map(v ->
                BeanUtil.copyProperties(v, DataSourceConnectionDto.class)).orElse(null);
    }


	public DataSourceConnectionDto findById(ObjectId id, String... fields) {
		com.tapdata.tm.base.dto.Field field = new com.tapdata.tm.base.dto.Field();
		if (fields != null && fields.length > 0) {
			for (String f : fields) {
				field.put(f, true);
			}
		}
		return repository.findById(id, field).map(v ->
				BeanUtil.copyProperties(v, DataSourceConnectionDto.class)).orElse(null);
	}

	public Supplier<DataSourceConnectionDto> dataPermissionFindById(ObjectId id, com.tapdata.tm.base.dto.Field fields) {
		return () -> {
			if (null != fields) {
				fields.put("user_id", true);
				fields.put(DataPermissionHelper.FIELD_NAME, true);
			}
			return findById(id, fields);
		};
	}

    @Override
    public void flushDatabaseMetadataInstanceLastUpdate(String loadFieldsStatus, String connectionId, Long lastUpdate, UserDetail userDetail) {
        if (DataSourceConnectionDto.LOAD_FIELD_STATUS_FINISHED.equals(loadFieldsStatus) && lastUpdate != null && StringUtils.isNotBlank(connectionId)) {
            DataSourceConnectionDto connectionDto = findById(toObjectId(connectionId), userDetail);
            if (connectionDto == null) {
                return;
            }
            String qualifiedName = MetaDataBuilderUtils.generateQualifiedName(MetaType.database.name(), connectionDto, null);
            Criteria criteria = Criteria.where("qualified_name").is(qualifiedName);
            Query query = new Query(criteria);
            metadataInstancesService.update(query, Update.update(DataSourceConnectionDto.FIELD_LAST_UPDATE, lastUpdate), userDetail);
        }

    }

    @Override
    public List<Map<String, String>> getDatabaseTypes(UserDetail user) {
        return DataPermissionMenuEnums.Connections.checkAndSetFilter(user, DataPermissionActionEnums.View, () -> bulidGetDatabaseTypes(user));
    }

    protected List<Map<String, String>> bulidGetDatabaseTypes(UserDetail user) {
        final Query query = repository.applyUserDetail(new Query(), user);
        final Document queryObject = query.getQueryObject();
        final Aggregation aggregation = Aggregation.newAggregation(
                Aggregation.match(Criteria.matchingDocumentStructure(new org.springframework.data.mongodb.core.schema.MongoJsonSchema() {
                    @Override
                    public Document schemaDocument() {
                        return queryObject;
                    }
                    @Override
                    public Document toDocument() {
                        return queryObject;
                    }
                })),
                Aggregation.group(DATABASE_TYPE)
                        .first(DATABASE_TYPE).as(DATABASE_TYPE_HUMP)
                        .first(PDK_HASH).as(PDK_HASH)
        );
        final AggregationResults<Document> results = repository.aggregate(aggregation, Document.class);
        final List<Map<String, String>> databaseTypes = new ArrayList<>();
        final Set<String> pdkHashList = new HashSet<>();
        final List<Document> resultsItems = results.getMappedResults();
        for (Document doc : resultsItems) {
            final Map<String, String> result = new HashMap<>();
            result.put(DATABASE_TYPE_HUMP, doc.getString(DATABASE_TYPE_HUMP));
            result.put(PDK_HASH, doc.getString(PDK_HASH));
            Optional.ofNullable(doc.getString(PDK_HASH)).ifPresent(pdkHashList::add);
            databaseTypes.add(result);
        }
        if (pdkHashList.isEmpty()) {
            return databaseTypes;
        }
        final List<DataSourceDefinitionDto> all = dataSourceDefinitionService.findByPdkHashList(pdkHashList, user);
        final Map<String, String> mapPdkHash = all.stream()
                .filter(e -> StringUtils.isNotBlank(e.getRealName()))
                .collect(Collectors.toMap(DataSourceDefinitionDto::getPdkHash, DataSourceDefinitionDto::getRealName, (e1, e2) -> e2));
        databaseTypes.forEach(item -> Optional.ofNullable(mapPdkHash.get(item.get(PDK_HASH))).ifPresent(n -> item.put(DATABASE_TYPE_HUMP, n)));
        return databaseTypes;
    }

    @Override
    public void startDatasourceCronMonitor() {
        Criteria criteria = Criteria.where("dataSourceMonitor").is(true)
                .and("status").is("ready");
        Query dataSourceQuery = new Query(criteria);
        List<DataSourceConnectionDto> dataSourceConnectionDtoList = findAll(dataSourceQuery);
        List<String> userList = dataSourceConnectionDtoList.stream().map(BaseDto::getUserId).toList();
        if (CollectionUtils.isEmpty(userList)) {
            return;
        }
        Map<String, UserDetail> userDetailMap = userService.getUserMapByIdList(userList);
        if (userDetailMap == null || userDetailMap.isEmpty()) {
            return;
        }
        if (CollectionUtils.isNotEmpty(dataSourceConnectionDtoList)) {
            dataSourceConnectionDtoList.forEach(v -> sendScheduleMonitor(v, userDetailMap.get(v.getUserId())));
        }
    }

    @Override
    public Set<CapabilityEnum> checkCapabilities(String connectionId, Set<CapabilityEnum> capabilities) {
        Set<CapabilityEnum> notSupports = new HashSet<>(capabilities);
        Query datasSourceQuery = new Query(Criteria.where("_id").is(MongoUtils.toObjectId(connectionId)));
        datasSourceQuery.fields().include("capabilities");
        DataSourceConnectionDto dto = findOne(datasSourceQuery);
        Optional.ofNullable(dto)
            .map(DataSourceConnectionDto::getCapabilities)
            .ifPresent(list ->
                list.forEach(item ->
                    notSupports.removeIf(capability ->
                        capability.getId().equalsIgnoreCase(item.getId())
                    )
                )
            );
        return notSupports;
    }

    public List<ConnectionWithName> findAllConnections(String serverId, UserDetail loginUser) {
        List<String> connectionsIds = connectionPoolInfoRepository.findDistinct(
                Query.query(new Criteria(ConnectionPoolField.PROCESS_ID.field()).is(serverId)
                        .and(ConnectionPoolField.TIME_GRANULARITY.field()).is(TimeGranularity.SECOND_FIVE.getType())),
                ConnectionPoolField.CONNECTION_ID.field(),
                loginUser,
                String.class
        );
        if (connectionsIds.isEmpty())  {
            return new ArrayList<>();
        }
        List<ObjectId> connectionsOIds = connectionsIds.stream()
                .filter(StringUtils::isNotBlank)
                .map(MongoUtils::toObjectId)
                .filter(Objects::nonNull)
                .toList();
        if (CollectionUtils.isEmpty(connectionsOIds)) {
            return new ArrayList<>();
        }
        Query query = Query.query(new Criteria(BaseEntityFields._ID.field()).in(connectionsOIds));
        query.fields().include(BaseEntityFields._ID.field(), "name");
        List<DataSourceEntity> all = repository.findAll(query, loginUser);
        if (org.springframework.util.CollectionUtils.isEmpty(all)) {
            return new ArrayList<>();
        }
        Query queryModule = Query.query(new Criteria(ModulesField.STATUS.field()).is("active").and(ModulesField.CONNECTION_ID.field()).in(connectionsIds));
        queryModule.fields().include(ModulesField.DATA_SOURCE.field());
        queryModule.with(Sort.by(Sort.Order.desc(ModulesField.LAST_UPDATE_TIME.field())));
        List<ModulesDto> modules = modulesService.findAll(queryModule);
        List<ConnectionWithName> names = new ArrayList<>();
        Map<String, ConnectionWithName> map = new HashMap<>();
        for (int i = 0; i < modules.size(); i++) {
            ModulesDto modulesDto = modules.get(i);
            String connectionId = modulesDto.getDataSource();
            if (!map.containsKey(connectionId)) {
                ConnectionWithName connectionWithName = new ConnectionWithName(connectionId, null);
                connectionWithName.setSort(i);
                names.add(connectionWithName);
                map.put(connectionId, connectionWithName);
            }
        }
        for (DataSourceEntity e : all) {
            String connectionId = e.getId().toHexString();
            String name = e.getName();
            if (map.containsKey(connectionId)) {
                ConnectionWithName connectionWithName = map.get(connectionId);
                assert connectionWithName != null;
                connectionWithName.setName(name);
            } else {
                ConnectionWithName connectionWithName = new ConnectionWithName(connectionId, e.getName());
                connectionWithName.setSort(names.size() + 1);
                names.add(connectionWithName);
            }
        }
        return names.stream().sorted(Comparator.comparing(ConnectionWithName::getSort)).toList();
    }

    @Override
    public void batchLoadConnection(HttpServletResponse response, List<String> connectionIds, UserDetail user) {
        if (CollectionUtils.isEmpty(connectionIds)) {
            throw new BizException("Datasource.NotFound");
        }
        Set<ObjectId> uniqueObjectIds = new LinkedHashSet<>();
        for (String connectionId : connectionIds) {
            ObjectId objectId = MongoUtils.toObjectId(connectionId);
            if (objectId == null) {
                throw new BizException("Datasource.NotFound");
            }
            uniqueObjectIds.add(objectId);
        }
        List<DataSourceConnectionDto> connections = findAllDto(Query.query(Criteria.where("_id").in(uniqueObjectIds)), user);
        Set<ObjectId> foundIds = connections.stream()
                .map(DataSourceConnectionDto::getId)
                .filter(Objects::nonNull)
                .collect(Collectors.toSet());
        if (CollectionUtils.isEmpty(connections) || !foundIds.containsAll(uniqueObjectIds)) {
            throw new BizException("Datasource.NotFound");
        }
        batchUpChecker.checkDataSourceConnection(connections, user,true);
        try {
            byte[] bytes = ExcelUtil.exportConnectionsToExcel(connections,user);
            AtomicReference<String> fileName = new AtomicReference<>("");
            String yyyymmdd = DateUtil.today().replace("-", "");
            FunctionUtils.isTureOrFalse(uniqueObjectIds.size() > 1).trueOrFalseHandle(
                    () -> fileName.set("connection_batch" + "-" + yyyymmdd),
                    () -> fileName.set(connections.get(0).getName() + "-" + yyyymmdd)
            );
            fileService.viewImg1(bytes, response, fileName.get() + ".xlsx");
        }catch (Exception e) {
            throw new BizException("Connection.Export.Error",e,e.getMessage());
        }
    }

    @Override
    public void batchUpConnection(MultipartFile multipartFile, UserDetail user, ImportModeEnum importMode, List<String> tags) {
        String originalFilename = multipartFile.getOriginalFilename();
        if (originalFilename == null || !originalFilename.toLowerCase(java.util.Locale.ROOT).endsWith(".xlsx")) {
            //不支持其他的格式文件
            throw new BizException("Connection.ImportFormatError");
        }
        List<DataSourceConnectionDto> importedConnections = new ArrayList<>();
       try {
           byte[] binaryData = multipartFile.getBytes();
           if (binaryData.length > 0) {
               try (java.io.ByteArrayInputStream bais = new java.io.ByteArrayInputStream(binaryData)) {
                   List<DataSourceConnectionDto> connections = ExcelUtil.importConnectionsFromExcel(bais,user);
                   if(CollectionUtils.isNotEmpty(connections)){
                       importedConnections.addAll(connections);
                   }
               }
           }
       } catch (Exception e) {
           throw new BizException("Connection.Import.Error",e,e.getMessage());
       }
        batchUpChecker.checkDataSourceConnection(importedConnections, user,true);
        batchImport(importedConnections,user,importMode);

    }

    public void sendScheduleMonitor(DataSourceConnectionDto connectionDto, UserDetail user) {
        log.info("send schedule monitor, connection = {}, user = {}", connectionDto.getName(), user == null ? null : user.getUserId());
        if (StringUtils.isBlank(connectionDto.getMonitorCron())) {
            connectionDto.setMonitorCron("0 0 */1 * * ?");
        }
        CronTrigger cronTrigger = TriggerBuilder.newTrigger().withIdentity("Datasource Monitor Date")
                .withSchedule(CronScheduleBuilder.cronSchedule(connectionDto.getMonitorCron())).build();
        Date startTime = cronTrigger.getStartTime();
        Long newScheduleDate = cronTrigger.getFireTimeAfter(startTime).getTime();
        Long scheduleDate = connectionDto.getNextMonitorDate();
        if (scheduleDate == null || newScheduleDate < scheduleDate) {
            connectionDto.setNextMonitorDate(newScheduleDate);
            save(connectionDto, user);
            return;
        }
        if (scheduleDate < new Date().getTime()) {
            List<Worker> availableAgent;
            if (StringUtils.isNotEmpty(connectionDto.getAccessNodeType())
                    && AccessNodeTypeEnum.isManually(connectionDto.getAccessNodeType())) {
                availableAgent = workerService.findAvailableAgentByAccessNode(user, agentGroupService.getProcessNodeListWithGroup(connectionDto, user));
                List<String> processIds = availableAgent.stream().map(Worker::getProcessId).toList();
                if(StringUtils.isNotEmpty(connectionDto.getPriorityProcessId()) && processIds.contains(connectionDto.getPriorityProcessId())){
                    availableAgent = availableAgent.stream().filter(worker -> worker.getProcessId().equals(connectionDto.getPriorityProcessId())).collect(Collectors.toList());
                }
            } else {
                availableAgent = workerService.findAvailableAgent(user);
            }
            if (CollectionUtils.isEmpty(availableAgent)) {
                log.info("send datasource monitor, agent not found");
                return;

            }

            String processId = availableAgent.get(0).getProcessId();
            ObjectMapper objectMapper = new ObjectMapper();
            String json;
            Map<String, Object> data;
            try {
                json = objectMapper.writeValueAsString(connectionDto);
                data = objectMapper.readValue(json, Map.class);
            } catch (JsonProcessingException e) {
                log.warn("json parser failed");
                throw new BizException("SystemError");
            }
            data.put("type", "datasourceMonitor");
            MessageQueueDto queueDto = new MessageQueueDto();
            queueDto.setReceiver(processId);
            queueDto.setData(data);
            queueDto.setType("datasourceMonitor");

            log.info("build send datasource monitor websocket context, processId = {}, userId = {}", processId, user == null ? null : user.getUserId());
            messageQueueService.sendMessage(queueDto);
            connectionDto.setNextMonitorDate(newScheduleDate);
            save(connectionDto, user);
        }
    }

}
